package edu.umass.cs.xdn;

import static org.junit.Assert.assertNotNull;

import edu.umass.cs.eventual.interfaces.CheckpointableApplication;
import edu.umass.cs.gigapaxos.PaxosConfig;
import edu.umass.cs.gigapaxos.interfaces.Replicable;
import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.gigapaxos.paxosutil.LargeCheckpointer;
import edu.umass.cs.nio.interfaces.IntegerPacketType;
import edu.umass.cs.primarybackup.interfaces.BackupableApplication;
import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.reconfiguration.interfaces.InitialStateValidator;
import edu.umass.cs.reconfiguration.interfaces.Reconfigurable;
import edu.umass.cs.reconfiguration.interfaces.ReconfigurableRequest;
import edu.umass.cs.reconfiguration.reconfigurationutils.RequestParseException;
import edu.umass.cs.utils.Config;
import edu.umass.cs.utils.ZipFiles;
import edu.umass.cs.xdn.cluster.ClusterTopology;
import edu.umass.cs.xdn.cluster.ClusterTopologyAware;
import edu.umass.cs.xdn.cluster.SwarmOverlayManager;
import edu.umass.cs.xdn.docker.DockerComposeManager;
import edu.umass.cs.xdn.recorder.*;
import edu.umass.cs.xdn.request.*;
import edu.umass.cs.xdn.service.ServiceComponent;
import edu.umass.cs.xdn.service.ServiceInstance;
import edu.umass.cs.xdn.service.ServiceProperty;
import edu.umass.cs.xdn.utils.PortAllocator;
import edu.umass.cs.xdn.utils.Shell;
import edu.umass.cs.xdn.utils.ShellOutput;
import edu.umass.cs.xdn.utils.Utils;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.*;
import io.netty.util.ReferenceCountUtil;
import java.io.*;
import java.io.File;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.json.JSONException;
import org.json.JSONObject;

public class XdnGigapaxosApp
    implements Replicable,
        Reconfigurable,
        BackupableApplication,
        CheckpointableApplication,
        InitialStateValidator,
        ClusterTopologyAware {

  private final boolean IS_RESTART_UPON_STATE_DIFF_APPLY = false;

  // FUSE recorder binaries, installed by deployment/aws/useast1/create_ar_ami.sh into
  // /usr/local/bin (symlinks to
  // /opt/xdn/bin). These MUST match FuselogStateDiffRecorder's paths -- they were previously
  // hardcoded to a CloudLab home dir (/users/fadhil/fuse/...) that does not exist on AWS, so the
  // FUSELOG recorder's container mount silently failed off-CloudLab.
  private final String FUSELOG_BIN_PATH = "/usr/local/bin/fuselog";
  private final String FUSELOG_APPLY_BIN_PATH = "/usr/local/bin/fuselog-apply";

  private final String myNodeId;
  private final Set<IntegerPacketType> packetTypes;
  private final XdnBandwidthProfiler bandwidthProfiler;
  private final XdnLatencyPerturber latencyPerturber;
  private final ConcurrentHashMap<String, Object> serviceInitLocks = new ConcurrentHashMap<>();

  // TODO: remove this metadata as the port is already stored inside the ServiceInstance.
  private final HashMap<String, Integer> activeServicePorts;

  // FIXME: need to check
  //  (1) multicontainer with primary-backup, how to restart?
  //  (2) multicontainer with primary-backup via FUSE
  //  (3) multicontainer with paxos / active replication
  // private ConcurrentHashMap<String, XDNServiceProperties> serviceProperties;

  // mapping of service name to the current placement epoch
  private final Map<String, Integer> servicePlacementEpoch;

  // mapping of service name to the current instance with its placement epoch
  private final Map<String, Map<Integer, ServiceInstance>> serviceInstances;

  // mapping of service name to the current service instance
  private final Map<String, ServiceInstance> services;

  // mapping of cluster service name to its per-replica topology (ordinal, size, phase).
  // Pushed by StatefulClusterReplicaCoordinator just before restore() so the cluster branch in
  // initContainerizedService2 can build the right XDN_CLUSTER_* env and --network-alias.
  private final ConcurrentHashMap<String, ClusterTopology> clusterTopologies =
      new ConcurrentHashMap<>();

  private final HashMap<String, SocketChannel> fsSocketConnection;
  private final HashMap<String, Boolean> isServiceActive;
  private final String stateDiffRecorderTypeString =
      Config.getGlobalString(ReconfigurationConfig.RC.XDN_PB_STATEDIFF_RECORDER_TYPE);
  private RecorderType recorderType;
  private AbstractStateDiffRecorder stateDiffRecorder;

  // Client to forward HTTP requests into the containerized services.
  // It is specifically designed with Netty, matching HttpActiveReplica, to avoid
  // unnecessary request conversion (e.g., Netty request to OpenJDK request).
  private final XdnHttpForwarderClient httpForwarderClient;

  // HTTP request cache to prevent deserializing an already deserialized request
  // upon coordination. This is useful for the entry replica (i.e., replica that
  // receives the requests from client, not from the coordinator).
  private static final int REQUEST_CACHE_CAPACITY = 4096;
  private final Map<Long, Request> requestCache =
      Collections.synchronizedMap(
          new LinkedHashMap<>(REQUEST_CACHE_CAPACITY, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Long, Request> eldest) {
              return size() > REQUEST_CACHE_CAPACITY;
            }
          });

  // LargeCheckpointer for reconfiguration final state.
  private final LargeCheckpointer largeCheckpointer;

  // Backdoor HTTP header used to emulate NoOp execution by directly returning dummy response.
  // This is used mainly for measuring the coordination, not execution, overhead.
  private static final String DBG_HDR_NO_OP_EXECUTION = "___DNO";

  // When true, adds X-XDN-Timing, X-XDN-Forward, and X-XDN-Pipeline response headers
  // with per-request latency breakdown. Enable via -DXDN_TIMING_HEADERS=true.
  public static final boolean TIMING_HEADERS_ENABLED = Boolean.getBoolean("XDN_TIMING_HEADERS");

  // Maximum number of requests forwarded to the container in parallel within a single
  // batch execution. Limits tail-latency amplification when the backend serializes writes
  // (e.g., SQLite WAL). Requests beyond this limit are processed in sequential chunks.
  private static final int MAX_FORWARD_PARALLELISM =
      Integer.getInteger("XDN_MAX_FORWARD_PARALLELISM", 8);

  private final Logger logger = Logger.getLogger(XdnGigapaxosApp.class.getName());

  public XdnGigapaxosApp(String[] args) {
    assert args.length > 0
        : "expecting args for XdnGigapaxosApp, with the last arg being the nodeId";
    this.myNodeId = args[args.length - 1].toLowerCase();
    logger.log(
        Level.INFO,
        "{0}:{1} Initializing with args: {2}",
        new Object[] {myNodeId, XdnGigapaxosApp.class.getSimpleName(), Arrays.toString(args)});

    this.bandwidthProfiler = new XdnBandwidthProfiler(this.myNodeId);
    this.latencyPerturber = new XdnLatencyPerturber(this.myNodeId, this.bandwidthProfiler);
    this.serviceInstances = new ConcurrentHashMap<>();
    this.servicePlacementEpoch = new ConcurrentHashMap<>();
    this.activeServicePorts = new HashMap<>();
    this.services = new ConcurrentHashMap<>();
    this.fsSocketConnection = new HashMap<>();
    this.isServiceActive = new HashMap<>();
    this.httpForwarderClient = new XdnHttpForwarderClient();
    this.largeCheckpointer =
        new LargeCheckpointer(String.format("/tmp/xdn/final/%s/", this.myNodeId), this.myNodeId);

    // Validate and initialize the stateDiff recorder for Primary Backup.
    // We need to check the Operating System as currently FUSE (i.e., Fuselog)
    // is only supported on Linux.
    if (stateDiffRecorderTypeString.equalsIgnoreCase(RecorderType.RSYNC.toString())) {
      recorderType = RecorderType.RSYNC;
    } else if (stateDiffRecorderTypeString.equalsIgnoreCase(RecorderType.FUSELOG.toString())) {
      recorderType = RecorderType.FUSELOG;
    } else if (stateDiffRecorderTypeString.equalsIgnoreCase(RecorderType.FUSENODE.toString())) {
      recorderType = RecorderType.FUSENODE;
    } else if (stateDiffRecorderTypeString.equalsIgnoreCase(RecorderType.ZIP.toString())) {
      recorderType = RecorderType.ZIP;
    } else if (stateDiffRecorderTypeString.equalsIgnoreCase(RecorderType.FUSERUST.toString())) {
      recorderType = RecorderType.FUSERUST;
    } else {
      String errMsg = "[ERROR] Unknown StateDiff recorder type of " + stateDiffRecorderTypeString;
      logger.log(Level.SEVERE, errMsg);
      throw new RuntimeException(errMsg);
    }

    if (recorderType.equals(RecorderType.FUSELOG)
        || recorderType.equals(RecorderType.FUSENODE)
        || recorderType.equals(RecorderType.FUSERUST)) {
      String osName = System.getProperty("os.name");
      if (!osName.equalsIgnoreCase("linux")) {
        String errMsg = "[WARNING] FUSE can only be used in Linux. Failing back to rsync.";
        logger.log(Level.WARNING, errMsg);
        recorderType = RecorderType.RSYNC;
      }
    }

    switch (recorderType) {
      case RSYNC:
        this.stateDiffRecorder = new RsyncStateDiffRecorder(myNodeId);
        break;
      case ZIP:
        this.stateDiffRecorder = new ZipStateDiffRecorder(myNodeId);
        break;
      case FUSELOG:
        this.stateDiffRecorder = new FuselogStateDiffRecorder(myNodeId);
        break;
      case FUSENODE:
        this.stateDiffRecorder = new FusenodeStateDiffRecorder(myNodeId);
        break;
      case FUSERUST:
        this.stateDiffRecorder = new FuseRustStateDiffRecorder(myNodeId);
        break;
      default:
        String errMessage = "unknown stateDiff recorder " + recorderType;
        throw new RuntimeException(errMessage);
    }

    // Set app request type
    this.packetTypes = new HashSet<>();
    this.packetTypes.add(XdnRequestType.XDN_SERVICE_HTTP_REQUEST);
    this.packetTypes.add(XdnRequestType.XDN_HTTP_REQUEST_BATCH);
    this.packetTypes.add(XdnRequestType.XDN_STOP_REQUEST);
  }

  // TODO: complete this implementation
  public static boolean checkSystemRequirements() {
    boolean isDockerAvailable = isDockerAvailable();
    if (!isDockerAvailable) {
      String exceptionMessage =
          """
                    docker is unavailable for xdn, common reasons include:\s
                    (1) docker is not yet installed,
                    (2) docker needs to be accessed with sudo,
                    (3) docker daemon is not yet started.""";
      throw new RuntimeException(exceptionMessage);
    }

    // TODO:
    //  - Validate docker version
    //  - Validate fuselog and fuselog-apply exist
    //  - Validate fuserust and fuserust-apply exist
    //  - Validate fuse3 is installed for FUSE-based recorder
    //  - Validate rsync exist
    return true;
  }

  private static boolean isDockerAvailable() {
    String cmd = "docker version";
    int exitCode = Shell.runCommand(cmd);
    return exitCode == 0;
  }

  @Override
  public void setClusterTopology(String serviceName, ClusterTopology topology) {
    if (topology == null) {
      this.clusterTopologies.remove(serviceName);
    } else {
      this.clusterTopologies.put(serviceName, topology);
    }
  }

  @Override
  public void clearClusterTopology(String serviceName) {
    this.clusterTopologies.remove(serviceName);
  }

  @Override
  public boolean execute(Request request) {
    long startExecuteTimeNs = System.nanoTime();
    String serviceName = request.getServiceName();

    // Prepare XdnHttpRequest
    boolean isXdnHttpReq = request instanceof XdnHttpRequest;
    XdnHttpRequest xdnHttpRequest = null;
    if (isXdnHttpReq) {
      xdnHttpRequest = (XdnHttpRequest) request;
    }

    // Debug: skip execution and return dummy response to emulate NoOp.
    if (isXdnHttpReq
        && xdnHttpRequest.getHttpRequest().headers().contains(DBG_HDR_NO_OP_EXECUTION)) {
      ByteBuf content = Unpooled.copiedBuffer("NoOp".getBytes());
      FullHttpResponse dummyResponse =
          new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, content);
      dummyResponse.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, content.readableBytes());
      xdnHttpRequest.setHttpResponse(dummyResponse);
      return true;
    }

    // The actual HTTP request execution.
    if (isXdnHttpReq) {
      long preFwdTimeNs = System.nanoTime();
      forwardHttpRequestToContainerizedService(xdnHttpRequest);
      if (xdnHttpRequest.getHttpResponse() == null) {
        logger.warning(serviceName + " - null response after forward, service not ready yet");
        return true;
      }
      releaseHttpResponseOnNonEntryReplica(xdnHttpRequest);
      long endFwdTimeNs = System.nanoTime();

      requestCache.remove(xdnHttpRequest.getRequestID());
      long endRmCacheTimeNs = System.nanoTime();

      long endTime = System.nanoTime();
      double fwdMs = (endFwdTimeNs - preFwdTimeNs) / 1_000_000.0;
      double totalExecMs = (endTime - startExecuteTimeNs) / 1_000_000.0;
      logger.log(
          Level.INFO,
          "{0}:{1} - execution within {2}ms, {3} {4}:{5} " + "(fwd={6}ms rmc={7}ms) [id: {8}]",
          new Object[] {
            this.myNodeId.toLowerCase(),
            this.getClass().getSimpleName(),
            totalExecMs,
            xdnHttpRequest.getHttpRequest().method(),
            serviceName,
            xdnHttpRequest.getHttpRequest().uri(),
            fwdMs,
            (endRmCacheTimeNs - endFwdTimeNs) / 1_000_000.0,
            String.valueOf(xdnHttpRequest.getRequestID())
          });

      // Instrumentation: add timing breakdown as response header for latency analysis.
      if (TIMING_HEADERS_ENABLED && xdnHttpRequest.getHttpResponse() != null) {
        xdnHttpRequest
            .getHttpResponse()
            .headers()
            .set("X-XDN-Timing", String.format("exec=%.2fms;fwd=%.2fms", totalExecMs, fwdMs));
      }
      // Post-execution timestamp for HttpActiveReplica to measure callback→response delay.
      if (xdnHttpRequest.getHttpResponse() != null) {
        String headerKey = String.format("X-E-EXC-TS-%s", this.myNodeId);
        xdnHttpRequest
            .getHttpResponse()
            .headers()
            .set(headerKey, String.valueOf(System.nanoTime()));
      }

      return true;
    }

    if (request instanceof XdnHttpRequestBatch xdnBatch) {
      long startTime = System.nanoTime();
      forwardHttpRequestBatchToContainerizedService(xdnBatch);
      releaseHttpResponsesOnNonEntryReplica(xdnBatch);
      requestCache.remove(xdnBatch.getRequestID());
      long elapsedTime = System.nanoTime() - startTime;
      logger.log(
          Level.INFO,
          "{0}:{1} - batch execution within {2}ms, size={3} service={4}",
          new Object[] {
            this.myNodeId,
            this.getClass().getSimpleName(),
            (elapsedTime / 1_000_000.0),
            xdnBatch.size(),
            serviceName
          });
      return true;
    }

    if (request instanceof XdnStopRequest stopRequest) {
      int stoppedPlacementEpoch = stopRequest.getEpochNumber();

      boolean isCaptureSuccess =
          this.captureContainerizedServiceFinalState(serviceName, stoppedPlacementEpoch);
      assert isCaptureSuccess : "failed to store the final state before stopping";
      return this.stopContainerizedServiceInstance(serviceName, stoppedPlacementEpoch);
    }

    String exceptionMessage =
        String.format(
            "%s:XdnGigapaxosApp executing unknown request %s",
            this.myNodeId, request.getClass().getSimpleName());
    throw new RuntimeException(exceptionMessage);
  }

  //  Releasing buffer for httpResponse is tricky because
  //  the release depends on the replica's role. If the replica
  //  is the entry replica, then HttpActiveReplica is responsible
  //  to release the response after writing it for the end client.
  //  However, if the replica is not the entry replica, then we can
  //  immediately release the response here as it will be discarded.
  //  .
  //  Our approach is to have a flag inside XdnHttpRequest (i.e., isCreatedFromString)
  //  that indicates whether it is created in HttpActiveReplica (and
  //  is in the entry replica) or it is created by XdnGigapaxosApp.getRequest()
  //  in a non-entry replica.
  //  .
  //  Another complexity is regarding the requests in our cache.
  private void releaseHttpResponseOnNonEntryReplica(XdnHttpRequest xdnHttpRequest) {
    if (xdnHttpRequest == null) return;
    if (xdnHttpRequest.getHttpResponse() == null) return;
    if (!shouldReleaseResponseOnNonEntryReplica(xdnHttpRequest.getServiceName())) {
      return;
    }
    if (xdnHttpRequest.isCreatedFromString()) {
      ReferenceCountUtil.release(xdnHttpRequest.getHttpResponse());
    }
  }

  private void releaseHttpResponsesOnNonEntryReplica(XdnHttpRequestBatch batch) {
    if (batch == null) return;
    if (!shouldReleaseResponseOnNonEntryReplica(batch.getServiceName())) {
      return;
    }
    if (!batch.isCreatedFromBytes()) return;
    for (var requestWithResponse : batch.getRequestList()) {
      if (requestWithResponse.getHttpResponse() == null) {
        continue;
      }
      assert ReferenceCountUtil.refCnt(requestWithResponse.getHttpResponse()) == 1
          : String.format(
              "Unexpected refCnt of response after execution (%d!=1)",
              ReferenceCountUtil.refCnt(requestWithResponse.getHttpResponse()));
      ReferenceCountUtil.release(requestWithResponse.getHttpResponse());
    }
  }

  private boolean shouldReleaseResponseOnNonEntryReplica(String serviceName) {
    if (serviceName == null) {
      return true;
    }
    ServiceProperty property = getServiceProperty(serviceName);
    if (property == null) {
      logger.log(
          Level.WARNING,
          "Unknown service property when deciding response release for " + serviceName);
      return true;
    }
    // Non-deterministic services use primary-backup; responses must be forwarded to entry replica,
    // and thus should not be released here.
    return property.isDeterministic();
  }

  private ServiceProperty getServiceProperty(String serviceName) {
    Map<Integer, ServiceInstance> currServiceInstance = this.serviceInstances.get(serviceName);
    if (currServiceInstance == null) {
      return null;
    }
    Integer currServicePlacementEpoch = this.servicePlacementEpoch.get(serviceName);
    if (currServicePlacementEpoch == null) {
      return null;
    }
    ServiceInstance currInstance = currServiceInstance.get(currServicePlacementEpoch);
    return currInstance != null ? currInstance.property : null;
  }

  @Deprecated
  private void activate(String serviceName) {
    System.out.println(">> " + myNodeId + " activate...");

    // without FUSE (i.e., using Zip archive, we need the service container to be running
    if (!recorderType.equals(RecorderType.FUSELOG)) {
      return;
    }

    // mount the filesystem
    String containerName = String.format("%s.%s.xdn.io", serviceName, this.myNodeId);
    String stateDirPath = String.format("/tmp/xdn/fuselog/state/%s/", containerName);
    String fsSocketDir = "/tmp/xdn/fuselog/socket/";
    String fsSocketFile = String.format("%s%s.sock", fsSocketDir, containerName);
    String mountCommand =
        String.format("%s -o allow_other -f -s %s", FUSELOG_BIN_PATH, stateDirPath);
    var t =
        new Thread() {
          public void run() {
            Map<String, String> envVars = new HashMap<>();
            envVars.put("FUSELOG_SOCKET_FILE", fsSocketFile);
            int exitCode = runShellCommand(mountCommand, false, envVars);
            if (exitCode != 0) {
              System.err.println("failed to mount filesystem");
              return;
            }
          }
        };
    t.start();

    try {
      TimeUnit.MILLISECONDS.sleep(10);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }

    // connect into filesystem socket
    try {
      UnixDomainSocketAddress address = UnixDomainSocketAddress.of(Path.of(fsSocketFile));
      SocketChannel socketChannel = SocketChannel.open(StandardProtocolFamily.UNIX);
      boolean isConnEstablished = socketChannel.connect(address);
      if (!isConnEstablished) {
        System.err.println("failed to connect to the filesystem");
        return;
      }

      fsSocketConnection.put(serviceName, socketChannel);
    } catch (IOException e) {
      e.printStackTrace();
      return;
    }

    // start container
    String startCommand = String.format("docker start %s", containerName);
    int exitCode = runShellCommand(startCommand, false);
    if (exitCode != 0) {
      System.err.println("failed to start container");
      return;
    }
  }

  @Override
  public boolean execute(Request request, boolean doNotReplyToClient) {
    return this.execute(request);
  }

  @Override
  public String checkpoint(String name) {
    // TODO: implement me
    return "dummyXdnServiceCheckpoint";
  }

  @Override
  public boolean restore(String name, String state) {
    System.out.println(
        ">> XdnGigapaxosApp:" + this.myNodeId + " - restore name=" + name + " state=" + state);

    // A corner case when name is empty, which fundamentally must not happen.
    if (name == null || name.isEmpty()) {
      String exceptionMessage =
          String.format(
              "%s:XdnGigapaxosApp's restore(.) is called " + "with empty service name",
              this.myNodeId);
      throw new RuntimeException(exceptionMessage);
    }

    // Case-1: Gigapaxos started meta service with name == XdnGigaPaxosApp0 and state == {}
    if (name.equals(PaxosConfig.getDefaultServiceName()) && state != null && state.equals("{}")) {
      return true;
    }

    // Case-2: initialize a brand-new service name.
    // Note that in gigapaxos, initialization is a special case of restore
    // with state == initialState. In XDN, the initialState is always started with "xdn:init:".
    // Example of the initState is "xdn:init:bookcatalog:8000:linearizable:true:/app/data",
    if (state != null && state.startsWith(ServiceProperty.XDN_INITIAL_STATE_PREFIX)) {
      boolean isServiceCreated = createServiceInstance(name, state);
      if (!isServiceCreated) {
        throw new RuntimeException(
            String.format("%s: Failed to create service %s", this.myNodeId, name));
      }

      boolean isServiceInitialized = initContainerizedService2(name);
      if (isServiceInitialized) isServiceActive.put(name, true);
      return isServiceInitialized;
    }

    // Case-3: restore with null state implies terminating the service. This is used by
    // PaxosInstanceStateMachine.nullifyAppState(.).
    if (state == null) {
      return true;
      // FIXME: should we remove the running container here?
      // return deleteContainerizedService(name);
    }

    // Case-4: the actual restore, i.e., initialize service in new epoch (>0) with state
    // obtained from the latest checkpoint (possibly from different active replica).
    if (state.startsWith(ServiceProperty.XDN_CHECKPOINT_PREFIX)) {
      // TODO: implement me
      throw new RuntimeException("unimplemented! restore(.) with latest checkpoint state");
    }

    // Case-5: handle the reconfiguration case in a new higher placement epoch
    if (state.startsWith(ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX)) {
      // format: xdn:final:<epoch>::<serviceProperty>::<finalState>
      String[] raw = state.split("::");
      assert raw.length == 3;
      String encodedServiceProperty = raw[1];
      String encodedFinalState = raw[2]; // FIXME: handle if finalState has :: in it.
      String[] prefixRaw = raw[0].split(":");
      assert prefixRaw.length == 3;
      int prevPlacementEpoch = Integer.parseInt(prefixRaw[2]);
      int newPlacementEpoch = prevPlacementEpoch + 1; // FIXME: this is prone to error!
      return this.reviveContainerizedService(
          name, encodedServiceProperty, encodedFinalState, newPlacementEpoch);
    }

    // Case-6: handle create service for non-deterministic initialization in primary-backup.
    if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_CREATE_PREFIX)) {
      state = state.substring(ServiceProperty.NON_DETERMINISTIC_CREATE_PREFIX.length());
      boolean isServiceCreated = createServiceInstance(name, state);
      if (!isServiceCreated) {
        throw new RuntimeException(
            String.format("%s: Failed to create service %s", this.myNodeId, name));
      }
      return true;
    }

    // Case-7: handle start Fuselog in backup (non-deterministic init)
    if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_START_BACKUP_PREFIX)) {
      System.out.println("Running postInitialization() in backup");
      int placementEpoch = 0;

      return this.stateDiffRecorder.postInitialization(name, placementEpoch);
    }

    // Case-8: handle start a created service (non-deterministic init)
    if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_START_PREFIX)) {
      boolean isServiceInitialized = initContainerizedService2(name);
      if (isServiceInitialized) isServiceActive.put(name, true);
      return isServiceInitialized;
    }

    // Unknown cases, should not be triggered
    String exceptionMessage =
        String.format(
            "unknown case for %s:XdnGigapaxosApp's restore(.)" + " with name=%s state=%s",
            this.myNodeId, name, state);
    throw new RuntimeException(exceptionMessage);
  }

  @Override
  public Request getRequest(String stringified) throws RequestParseException {
    XdnRequestType packetType = XdnRequest.getQuickPacketTypeFromEncodedPacket(stringified);
    assert packetType != null
        : "Unknown XDN Request handled by XdnGigapaxosApp. Request: '" + stringified + "'";

    if (packetType.equals(XdnRequestType.XDN_SERVICE_HTTP_REQUEST)) {
      Long cachedId = XdnHttpRequest.parseRequestIdQuickly(stringified);
      if (cachedId != null) {
        Request cached = requestCache.get(cachedId);
        if (cached instanceof XdnHttpRequest xdnHttpRequest) {
          if (xdnHttpRequest.getHttpResponse() == null
              && XdnHttpRequest.doesHasResponse(stringified)) {
            HttpResponse parsedResponse = XdnHttpRequest.parseHttpResponse(stringified);
            if (parsedResponse != null) {
              ((XdnHttpRequest) cached).setHttpResponse(parsedResponse);
            }
          }
          return cached;
        }
      }
      XdnHttpRequest httpRequest = XdnHttpRequest.createFromString(stringified);
      return configureHttpRequest(httpRequest);
    }

    if (packetType.equals(XdnRequestType.XDN_HTTP_REQUEST_BATCH)) {
      Long cachedId = XdnHttpRequestBatch.parseRequestIdQuickly(stringified);
      if (cachedId != null) {
        Request cached = requestCache.get(cachedId);
        if (cached instanceof XdnHttpRequestBatch) {
          // TODO: handle parsed response quickly.
          return cached;
        }
      }
      XdnHttpRequestBatch batch =
          XdnHttpRequestBatch.createFromBytes(stringified.getBytes(StandardCharsets.ISO_8859_1));
      for (XdnHttpRequest request : batch.getRequestList()) {
        configureHttpRequest(request);
      }
      return batch;
    }

    if (packetType.equals(XdnRequestType.XDN_STOP_REQUEST)) {
      return XdnStopRequest.createFromString(stringified);
    }

    throw new RuntimeException("Unknown encoded request or packet format: " + stringified);
  }

  public void cacheRequest(Request request) {
    if (request == null) {
      return;
    }
    if (request instanceof XdnHttpRequest xdnHttpRequest) {
      requestCache.put(xdnHttpRequest.getRequestID(), xdnHttpRequest);
    } else if (request instanceof XdnHttpRequestBatch batch) {
      requestCache.put(batch.getRequestID(), batch);
    }
  }

  private XdnHttpRequest configureHttpRequest(XdnHttpRequest httpRequest) {
    if (httpRequest == null) {
      return null;
    }

    String serviceName = httpRequest.getServiceName();
    Map<Integer, ServiceInstance> currServiceInstance = this.serviceInstances.get(serviceName);
    if (currServiceInstance == null) {
      logger.log(Level.WARNING, "Deserializing http request for unknown service " + serviceName);
      return httpRequest;
    }
    Integer currServicePlacementEpoch = this.servicePlacementEpoch.get(serviceName);
    if (currServicePlacementEpoch == null) {
      logger.log(
          Level.WARNING, "Deserializing http request for unknown epoch of service " + serviceName);
      return httpRequest;
    }
    ServiceInstance currInstance = currServiceInstance.get(currServicePlacementEpoch);
    if (currInstance == null) {
      logger.log(
          Level.WARNING,
          "Deserializing http request for unknown instance of epoch "
              + currServicePlacementEpoch
              + " from service "
              + serviceName);
    } else {
      ServiceProperty serviceProperty = currInstance.property;
      httpRequest.setRequestMatchers(serviceProperty.getRequestMatchers());
    }
    return httpRequest;
  }

  @Override
  public Set<IntegerPacketType> getRequestTypes() {
    return this.packetTypes;
  }

  /**
   * Create service instance from initial state. This method is invoked by the restore() method
   * during replica-group creation. The service containers are not started yet, this method only
   * assigns the port number in the ServiceInstance.
   *
   * <p>Accepted valid initial state formats: - xdn:init:<servicePropertyJsonString> -
   * xdn:final:<epoch>::<servicePropertyJsonString>::<finalState> -
   * nondeter:create:<servicePropertyJsonString>
   *
   * @param serviceName name of the to-be-initialized service.
   * @param initialState the initial state with "xdn:init:", "xdn:final", or "nondeter:create"
   *     prefix.
   */
  private boolean createServiceInstance(String serviceName, String initialState) {
    if (initialState.startsWith(ServiceProperty.NON_DETERMINISTIC_CREATE_PREFIX)) {
      initialState =
          initialState.substring(ServiceProperty.NON_DETERMINISTIC_CREATE_PREFIX.length());
    }

    if (initialState.startsWith(ServiceProperty.NON_DETERMINISTIC_START_BACKUP_PREFIX)) {
      initialState =
          initialState.substring(ServiceProperty.NON_DETERMINISTIC_START_BACKUP_PREFIX.length());
    }

    // validate the initial state
    boolean isReconfiguration = false;
    if (initialState.startsWith(ServiceProperty.XDN_INITIAL_STATE_PREFIX)) {
      initialState = initialState.substring(ServiceProperty.XDN_INITIAL_STATE_PREFIX.length());
    } else if (initialState.startsWith(ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX)) {
      isReconfiguration = true;
    } else {
      throw new RuntimeException("Invalid initial state");
    }

    ServiceProperty property = null;
    String networkName = String.format("net::%s:%s", myNodeId, serviceName);
    ServiceInstance service;
    int initialPlacementEpoch = 0;

    if (isReconfiguration) {
      // Format: xdn:final:<epoch>::<serviceProperty>::<finalState>
      // Note that the <finalState> can either be a base64-encoded string (if small)
      // or a URL to LargeCheckpointer (if large).
      String[] raw = initialState.split("::");
      assert raw.length == 3 : "Invalid reconfiguration initial state format";
      String encodedServiceProperty = raw[1];
      String encodedFinalState = raw[2]; // FIXME: handle if finalState has :: in it.
      String[] prefixRaw = raw[0].split(":");
      assert prefixRaw.length == 3 : "Invalid reconfiguration initial state format";
      int prevPlacementEpoch = Integer.parseInt(prefixRaw[2]);
      int newPlacementEpoch = prevPlacementEpoch + 1; // FIXME: this is prone to error!
      initialPlacementEpoch = newPlacementEpoch;

      try {
        property = ServiceProperty.createFromJsonString(encodedServiceProperty);
      } catch (JSONException e) {
        throw new RuntimeException(e);
      }

      // Cluster reconfiguration is deferred (Component 6): the xdn:final: branch needs to
      // recompute the persistent ordinal map, signal XDN_CLUSTER_PHASE=join for fresh
      // members, and run the per-service add/remove-replica commands declared in the spec
      // YAML (see project_cluster_reconfig_hooks memory) before starting the new container.
      // Until that lands, cluster services launch with pinned placement at epoch 0; trying
      // to reconfigure fails fast here instead of silently corrupting cluster state.
      if (property.isClusterManaged()) {
        throw new UnsupportedOperationException(
            "cluster service reconfiguration is not yet supported for "
                + serviceName
                + " — pin placement at launch (Component 6 follow-up)");
      }

      // prepare statediff directory, if required
      String stateDirMountSource =
          stateDiffRecorder.getTargetDirectory(serviceName, newPlacementEpoch);
      String stateDirMountTarget = property.getStatefulComponentDirectory();
      if (!property.isDeterministic()) {
        stateDiffRecorder.preInitialization(serviceName, newPlacementEpoch);
      }

      // Validates the previous epoch final state, then put it into the to-be-mounted dir.
      // First, prepare the mounted dir.
      if (!property.isDeterministic()) {
        stateDiffRecorder.removeServiceRecorder(serviceName, newPlacementEpoch);
      }
      String mountDir = stateDiffRecorder.getTargetDirectory(serviceName, newPlacementEpoch);
      String removeDirCommand = String.format("rm -rf %s", mountDir);
      int rmDirRetCode = Shell.runCommand(removeDirCommand);
      assert rmDirRetCode == 0;
      String createDirCommand = String.format("mkdir -p %s", mountDir);
      int mkDirRetCode = Shell.runCommand(createDirCommand);
      assert mkDirRetCode == 0;

      // write the previous epoch final state into .tar file
      String destinationDirPath =
          String.format("/tmp/xdn/final/%s/%s/", this.myNodeId, serviceName);
      int code = Shell.runCommand(String.format("mkdir -p %s ", destinationDirPath));
      assert code == 0;
      String destinationTarFilePath =
          String.format(
              "/tmp/xdn/final/%s/%s/rcv_final_state::%d.tar",
              this.myNodeId, serviceName, newPlacementEpoch);

      // if < 500 Kb
      if (encodedFinalState.startsWith("url:")) {
        String finalStateUrl = encodedFinalState.substring("url:".length());
        LargeCheckpointer.restoreCheckpointHandle(finalStateUrl, destinationTarFilePath);
      } else {
        byte[] prevEpochFinalStateBytes = Base64.getDecoder().decode(encodedFinalState);
        try {
          Files.write(
              Paths.get(destinationTarFilePath),
              prevEpochFinalStateBytes,
              StandardOpenOption.CREATE,
              StandardOpenOption.DSYNC);
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }

      // un-archive the .tar file into the target mount dir
      ZipFiles.unzip(destinationTarFilePath, mountDir);

      List<String> containerNames = new ArrayList<>();
      int idx = 0;
      for (ServiceComponent c : property.getComponents()) {
        String containerName =
            String.format("c%d.e%d.%s.%s.xdn.io", idx, newPlacementEpoch, serviceName, myNodeId);
        containerNames.add(containerName);
        idx++;
      }

      int allocatedPort = PortAllocator.allocate();
      service =
          new ServiceInstance(property, serviceName, networkName, allocatedPort, containerNames);
    } else {
      // Create service instance for initialization
      try {
        property = ServiceProperty.createFromJsonString(initialState);
      } catch (JSONException e) {
        throw new RuntimeException("Invalid initial state as JSON: " + e);
      }

      // Cluster services share a swarm overlay so peers see each other at replica-N;
      // replicated services use the per-node bridge as before.
      if (property.isClusterManaged()) {
        networkName = SwarmOverlayManager.networkName(serviceName);
      }

      // Statediff is XDN's mechanism for blackbox state capture. Cluster services replicate
      // their state via the cluster's own protocol, so the recorder is skipped entirely.
      if (!property.isClusterManaged()) {
        if (!property.isDeterministic()) {
          stateDiffRecorder.preInitialization(serviceName, initialPlacementEpoch);
        } else {
          String dir = stateDiffRecorder.getTargetDirectory(serviceName, initialPlacementEpoch);
          Shell.runCommand("rm -rf " + dir);
          Shell.runCommand("mkdir -p " + dir);
        }
      }
      // Prepare container names for each service component.
      // Format  : c<component-id>.e<reconfiguration-epoch>.<service-name>.<node-id>.xdn.io
      // Example : c0.e2.bookcatalog.ar2.xdn.io
      List<String> containerNames = new ArrayList<>();
      int epoch = 0; // initial reconfiguration/placement epoch is 0
      for (int idx = 0; idx < property.getComponents().size(); idx++) {
        String containerName =
            String.format("c%d.e%d.%s.%s.xdn.io", idx, epoch, serviceName, myNodeId);
        containerNames.add(containerName);
      }

      // Prepare the created ServiceInstance
      service = new ServiceInstance(property, serviceName, networkName, containerNames);
    }

    // Store service instance metadata: serviceName => current placementEpoch.
    this.services.put(serviceName, service);
    this.servicePlacementEpoch.put(serviceName, initialPlacementEpoch);

    // Store service instance metadata: (serviceName, placementEpoch) => serviceInstance.
    if (this.serviceInstances.containsKey(serviceName)) {
      this.serviceInstances.get(serviceName).put(initialPlacementEpoch, service);
    } else {
      Map<Integer, ServiceInstance> epochToInstanceMap = new ConcurrentHashMap<>();
      epochToInstanceMap.put(initialPlacementEpoch, service);
      this.serviceInstances.put(serviceName, epochToInstanceMap);
    }

    logger.log(
        Level.FINE,
        "{0}:{1} created {2} ServiceInstance for {3}",
        new Object[] {
          this.myNodeId.toUpperCase(),
          this.getClass().getSimpleName(),
          serviceName,
          (isReconfiguration ? "reconfiguration" : "initialization")
        });

    return true;
  }

  /**
   * initContainerizedService2 initializes a containerized service, in idempotent manner. This is a
   * new implementation of initContainerizedService, but with support on service with multiple
   * container components.
   *
   * @param serviceName name of the to-be-initialized service.
   * @return false if failed to initialize the service.
   */
  private boolean initContainerizedService2(String serviceName) {
    // Serialize per-service initialization. Two ways it can re-enter destructively: (1) the
    // reconfigurator resends START_EPOCH when a slow first pass (image pull, MySQL first boot
    // behind the readiness gate) outlives its ack timeout; (2) PrimaryBackupManager can spawn
    // duplicate primary-init threads. Either way, concurrent runs each rm -rf + mkdir the
    // bind-mount source (recorder preInitialization), so one thread's `docker run` keeps landing
    // inside the other's wipe window -- livelocking on "bind source path does not exist" and
    // destroying e.g. a forming Group Replication group or stranding the bandwidth probe in the
    // old network namespace. Re-entries block here, then the initializationSucceed early-return
    // turns the duplicate invocation into a no-op.
    synchronized (this.serviceInitLocks.computeIfAbsent(serviceName, k -> new Object())) {
      return initContainerizedService2Serialized(serviceName);
    }
  }

  private boolean initContainerizedService2Serialized(String serviceName) {
    int initialPlacementEpoch = this.servicePlacementEpoch.get(serviceName);
    assertNotNull("initialPlacementEpoch must not be null", initialPlacementEpoch);

    // decode the initial state, containing the service property
    ServiceInstance service = this.serviceInstances.get(serviceName).get(initialPlacementEpoch);
    if (service == null) {
      throw new RuntimeException("Service instance not found");
    }

    if (service.initializationSucceed) {
      logger.log(
          Level.FINE,
          "{0}:{1} initContainerizedService2 {2} service already initialized. Cancelling new"
              + " initialization",
          new Object[] {this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName});
      return true;
    }

    // Cluster services take a dedicated path: swarm overlay network, stable replica-N alias,
    // XDN_CLUSTER_* env, and no XDN-managed statediff (the cluster handles its own state).
    if (service.property.isClusterManaged()) {
      return initContainerizedClusterService(service, serviceName, initialPlacementEpoch);
    }

    int allocatedPort = PortAllocator.allocate();
    service.allocatedHttpPort = allocatedPort;

    // Remove already running containers, if any
    for (String name : service.containerNames) {
      String command = String.format("docker rm -f %s", name);
      int code = Shell.runCommand(command, true);
      if (code == 0) {
        logger.log(
            Level.INFO,
            "{0}:{1} failed to remove {2}. Container doesn't exist",
            new Object[] {this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), name});
      } else if (code == 1) {
        logger.log(
            Level.INFO,
            "{0}:{1} - {2} successfully removed",
            new Object[] {this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), name});
      }
    }

    // create docker network, via command line
    int exitCode = createDockerNetwork(service.networkName);
    if (exitCode != 0) {
      return false;
    }

    // TODO: prepare statediff directory, if required
    String stateDirMountSource =
        stateDiffRecorder.getTargetDirectory(serviceName, initialPlacementEpoch);
    String stateDirMountTarget = service.property.getStatefulComponentDirectory();

    // TODO: Fix ordering. Must be:
    // preInitialization -> startContainer -> postInitialization
    if (!service.property.isDeterministic()) {
      stateDiffRecorder.preInitialization(serviceName, initialPlacementEpoch);
      stateDiffRecorder.postInitialization(serviceName, initialPlacementEpoch);
      // Docker Desktop (macOS) validates bind sources eagerly at `docker run` (Linux dockerd
      // would auto-create them as root), so ensure the mount source exists even when the
      // recorder implementation did not create it.
      try {
        Files.createDirectories(Paths.get(stateDirMountSource));
      } catch (IOException e) {
        logger.log(
            Level.WARNING,
            "{0}:{1} failed to pre-create bind source {2}: {3}",
            new Object[] {
              this.myNodeId.toUpperCase(),
              this.getClass().getSimpleName(),
              stateDirMountSource,
              e.getMessage()
            });
      }
    } else {
      Shell.runCommand("rm -rf " + stateDirMountSource);
      Shell.runCommand("mkdir -p " + stateDirMountSource);
    }

    if (service.property.getComponents().size() > 1) {
      // Multi-component services use docker compose for consistent multi-container lifecycle.
      String composeFilePath =
          DockerComposeManager.buildComposeFilePath(
              this.myNodeId, serviceName, initialPlacementEpoch);
      String composeProjectName =
          DockerComposeManager.buildComposeProjectName(
              this.myNodeId, serviceName, initialPlacementEpoch);
      String composeYaml =
          DockerComposeManager.generateComposeFile(
              service,
              initialPlacementEpoch,
              allocatedPort,
              stateDirMountSource,
              stateDirMountTarget,
              this.myNodeId);

      try {
        Path composeDir = Paths.get(composeFilePath).getParent();
        if (composeDir != null) {
          Files.createDirectories(composeDir);
        }
        // Overwrite the compose file to keep the definition deterministic per epoch.
        Files.writeString(
            Paths.get(composeFilePath),
            composeYaml,
            StandardCharsets.UTF_8,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING);
      } catch (IOException e) {
        throw new RuntimeException("failed to write compose file for " + serviceName, e);
      }

      service.composeFilePath = composeFilePath;
      service.composeProjectName = composeProjectName;
      boolean isSuccess = DockerComposeManager.composeUp(composeFilePath, composeProjectName);
      if (!isSuccess) {
        throw new RuntimeException("failed to start compose project for " + serviceName);
      }
    } else {
      // Single-component services keep the existing docker run path unchanged.
      service.composeFilePath = null;
      service.composeProjectName = null;

      // actually start the service, run each component as container, in the same order as they
      // are specified in the declared service property.
      int idx = 0;
      for (ServiceComponent c : service.property.getComponents()) {
        boolean isSuccess =
            startContainer(
                c.getImageName(),
                service.containerNames.get(idx),
                service.networkName,
                c.getComponentName(),
                c.getExposedPort(),
                c.getEntryPort(),
                c.isEntryComponent() ? allocatedPort : null,
                c.isStateful() ? stateDirMountSource : null,
                c.isStateful() ? stateDirMountTarget : null,
                c.getEnvironmentVariables());
        if (!isSuccess) {
          throw new RuntimeException(
              "failed to start container for component " + c.getComponentName());
        }

        idx++;
      }
    }

    // Handle non-deterministic initialization,
    //  e.g., a node that initialize a filename with current time or random number.
    if (!service.property.isDeterministic()) {
      System.err.println("WARNING:  " + "initial state");
      logger.log(
          Level.WARNING,
          "{0}:{1} non-deterministic service {2} can generate different initial state",
          new Object[] {
            this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), service.serviceName
          });
    } else {
      // For deterministic services, no FUSE to drain — just mark init complete.
      service.initializationSucceed = true;
    }

    // Hold off returning until the entry port answers HTTP, mirroring the cluster path's
    // gate. This matters most during restart recovery: gigapaxos rolls the paxos log
    // forward immediately after restore() returns, and an execute() that reaches a
    // still-booting container fails; after HANDLE_REQUEST_RETRY_LIMIT (10) retries at
    // 100ms the instance is force-stopped and the committed decision is silently dropped,
    // leaving this replica's container state permanently diverged from its peers.
    // Best-effort on timeout: a pathologically slow image keeps today's behavior instead
    // of failing the epoch start.
    long readinessStartMs = System.currentTimeMillis();
    if (waitForHttpReadiness(allocatedPort, 60_000)) {
      logger.log(
          Level.INFO,
          "{0}:{1} service {2} entry port {3} answered HTTP in {4}ms",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            String.valueOf(allocatedPort),
            String.valueOf(System.currentTimeMillis() - readinessStartMs)
          });
    } else {
      logger.log(
          Level.WARNING,
          "{0}:{1} service {2} entry port {3} not answering HTTP after 60s; proceeding",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            String.valueOf(allocatedPort)
          });
    }

    // store all the current service metadata
    this.activeServicePorts.put(serviceName, allocatedPort);
    return true;
  }

  /**
   * Initializes a self-clustering ({@code mode: cluster}) service.
   *
   * <p>Diverges from the regular path in four ways: (1) attaches the container to a Docker swarm
   * overlay network ({@code xdn-cluster-<svc>}) instead of the per-node bridge so peers see each
   * other clusterwide; (2) gives the container a stable {@code replica-<ordinal>} hostname and
   * network alias so peers can address it the same way from every host; (3) injects the {@code
   * XDN_CLUSTER_*} env contract so the image (or a thin entrypoint wrapper) can wire itself up; (4)
   * skips the statediff recorder entirely — the cluster replicates its state via its own protocol
   * (e.g. etcd's Raft), so XDN has no blackbox state to capture.
   */
  private boolean initContainerizedClusterService(
      ServiceInstance service, String serviceName, int placementEpoch) {

    int allocatedPort = PortAllocator.allocate();
    service.allocatedHttpPort = allocatedPort;

    // This node hosts the member again (epoch 0, or a joiner that had handed off earlier and
    // now inherits a member): any forward target left from that earlier departure is stale.
    this.clusterForwardTargets.remove(serviceName);
    this.completedHandoffs.remove(serviceName);

    // idempotent restart: drop any stale containers from a previous attempt
    for (String name : service.containerNames) {
      Shell.runCommand("docker rm -f " + name, true);
    }

    // ensure the swarm overlay exists. Created on the manager and propagates to workers on
    // attach; idempotent so any AR can race here without a coordinator.
    String overlay = SwarmOverlayManager.networkName(serviceName);
    if (!SwarmOverlayManager.ensureOverlay(overlay)) {
      logger.log(
          Level.SEVERE,
          "{0}:{1} failed to create overlay network {2}; is `docker swarm init` run on this"
              + " node?",
          new Object[] {this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), overlay});
      return false;
    }

    // bind-mount state dir lives under /tmp/xdn/cluster/state — distinct from the statediff
    // recorder's tree because cluster services don't use the recorder at all.
    String stateDirMountSource =
        String.format(
            "/tmp/xdn/cluster/state/%s/%s/e%d/", this.myNodeId, serviceName, placementEpoch);
    String stateDirMountTarget = service.property.getStatefulComponentDirectory();
    Shell.runCommand("rm -rf " + stateDirMountSource, true);
    Shell.runCommand("mkdir -p " + stateDirMountSource, true);

    ClusterTopology topology = this.clusterTopologies.get(serviceName);
    if (topology == null) {
      throw new RuntimeException(
          "missing cluster topology for "
              + serviceName
              + " — coordinator must call setClusterTopology() before restore()");
    }

    // Persist this epoch's nodeId -> ordinal map in the instance's property: getFinalState()
    // serializes the property into the xdn:final: payload, which is how the next epoch learns
    // which ordinals to preserve (see ClusterOrdinals).
    service.property.setOrdinalMap(new LinkedHashMap<>(topology.ordinalMap()));
    service.clusterStateDirHost = stateDirMountSource;
    recordClusterEpochProperty(serviceName, placementEpoch, service.property);

    // Identity-preserving relocation: this replica takes over a departing member. Stop that
    // member at its old host (freeing the replica-N alias) and pull its data dir into our
    // freshly prepared mount source, so the container below restarts as the SAME cluster
    // member from its own on-disk state -- peers see a member come back at a new address, not
    // a membership change, and the blackbox itself is never told it moved.
    if (topology.isHandoff()) {
      pullClusterMemberState(
          service, serviceName, placementEpoch - 1, topology, stateDirMountSource);
    }

    // Identify the cluster member (the stateful component — the one whose Raft joins peers
    // across the overlay) and the entry component (whose port gets published to the host so
    // XDN's HTTP frontend can reach it). In a single-image cluster both are the same
    // component; in a multi-component cluster (e.g. bookcatalog + local rqlite) they are
    // different and the sidecars share the cluster member's network namespace.
    ServiceComponent clusterMember = service.property.getStatefulComponent();
    ServiceComponent entry = service.property.getEntryComponent();
    if (clusterMember == null) {
      clusterMember = entry;
    }
    int clusterIdx = service.property.getComponents().indexOf(clusterMember);
    String clusterContainerName = service.containerNames.get(clusterIdx);

    // Build XDN_CLUSTER_* env for the cluster member.
    Map<String, String> clusterEnv = new LinkedHashMap<>();
    if (clusterMember.getEnvironmentVariables() != null) {
      clusterEnv.putAll(clusterMember.getEnvironmentVariables());
    }
    String stableName = "replica-" + topology.myOrdinal();
    StringBuilder peers = new StringBuilder();
    for (int i = 0; i < topology.clusterSize(); i++) {
      if (i > 0) peers.append(',');
      peers.append("replica-").append(i);
    }
    clusterEnv.put("XDN_CLUSTER_ORDINAL", String.valueOf(topology.myOrdinal()));
    clusterEnv.put("XDN_CLUSTER_SIZE", String.valueOf(topology.clusterSize()));
    clusterEnv.put("XDN_CLUSTER_SELF", stableName);
    clusterEnv.put("XDN_CLUSTER_PEERS", peers.toString());
    if (service.property.getPeerPort() != null) {
      clusterEnv.put("XDN_CLUSTER_PEER_PORT", String.valueOf(service.property.getPeerPort()));
    }
    clusterEnv.put(
        "XDN_CLUSTER_PHASE", topology.phase() == ClusterTopology.Phase.JOIN ? "join" : "bootstrap");

    // The published host port maps to whichever component is the entry. In a multi-component
    // cluster the entry sidecar shares the cluster member's network namespace, so binding
    // alloc:<entry-port> on the cluster member's docker run routes external traffic into the
    // sidecar listening on that port inside the namespace.
    Integer publishedContainerPort = entry != null ? entry.getEntryPort() : null;

    boolean isSuccess =
        startClusterContainer(
            clusterMember.getImageName(),
            clusterContainerName,
            overlay,
            stableName,
            publishedContainerPort,
            allocatedPort,
            clusterMember.isStateful() ? stateDirMountSource : null,
            clusterMember.isStateful() ? stateDirMountTarget : null,
            clusterEnv,
            this.inheritedOverlayIps.remove(serviceName));
    if (!isSuccess) {
      throw new RuntimeException("failed to start cluster member for " + serviceName);
    }

    // Start any sidecar components sharing the cluster member's network namespace, in their
    // declared order. Each sidecar inherits the cluster member's hostname, network aliases,
    // and published ports — so a sidecar listening on the entry port becomes externally
    // reachable, and a sidecar that connects to 127.0.0.1:<cluster-member-port> talks to the
    // local cluster member with zero hops.
    for (int i = 0; i < service.property.getComponents().size(); i++) {
      if (i == clusterIdx) {
        continue;
      }
      ServiceComponent sidecar = service.property.getComponents().get(i);
      Map<String, String> sidecarEnv =
          sidecar.getEnvironmentVariables() != null
              ? new LinkedHashMap<>(sidecar.getEnvironmentVariables())
              : new LinkedHashMap<>();
      // The XDN_CLUSTER_* contract goes to every container in the pod, not just the cluster
      // member: entry frontends need the topology too (route writes to the chain head or the
      // GR primary, name the local Erlang node, bootstrap from ordinal 0).
      for (Map.Entry<String, String> e : clusterEnv.entrySet()) {
        if (e.getKey().startsWith("XDN_CLUSTER_")) {
          sidecarEnv.put(e.getKey(), e.getValue());
        }
      }
      boolean ok =
          startClusterSidecar(
              sidecar.getImageName(),
              service.containerNames.get(i),
              clusterContainerName,
              sidecarEnv);
      if (!ok) {
        throw new RuntimeException("failed to start cluster sidecar " + sidecar.getComponentName());
      }
    }

    // Attach the bandwidth probe sidecar and start profiling this member's traffic. Any
    // failure here only disables profiling; the service itself is unaffected.
    if (Config.getGlobalBoolean(ReconfigurationConfig.RC.XDN_CLUSTER_BW_TRACER_ENABLED)) {
      String probeImage =
          Config.getGlobalString(ReconfigurationConfig.RC.XDN_CLUSTER_BW_PROBE_IMAGE);
      String probeName = "bwprobe." + clusterContainerName;
      if (startClusterSidecar(probeImage, probeName, clusterContainerName, null)) {
        this.latencyPerturber.clearStale(probeName);
        this.bandwidthProfiler.register(
            serviceName,
            probeName,
            topology.clusterSize(),
            publishedContainerPort != null ? publishedContainerPort : 0);
      } else {
        logger.log(
            Level.WARNING,
            "{0}:{1} bandwidth probe failed to start; profiling disabled for {2}",
            new Object[] {
              this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName
            });
      }
    }

    // Hold off marking the service live until the entry port answers HTTP. Without this, a
    // request can reach XdnHttpForwarderClient before the container binds its port; on Linux
    // that fails fast (RST) and the client retries, but Docker Desktop's port forwarder
    // accepts the connection and leaves it hanging, wedging the serial batch pipeline behind
    // a request that never completes. Best-effort on timeout: a slow-booting image keeps
    // today's behavior instead of failing the epoch start.
    long readinessStartMs = System.currentTimeMillis();
    // The restart heal below exists for Docker Desktop only: its port forwarder occasionally
    // never wires a freshly published port (container healthy inside, host port accepts TCP,
    // no bytes ever flow) and a container restart re-programs the forward. On Linux a dead
    // port just means the app is still booting, and restarting a self-clustering member
    // mid-formation is destructive (a restarted MySQL GR joiner never re-joins its group;
    // a memory-mode corfu member loses its bootstrapped layout), so Linux waits the same
    // total budget in one stretch and never restarts.
    boolean healEnabled = System.getProperty("os.name", "").toLowerCase().contains("mac");
    boolean entryReady = waitForEntryPortReadiness(allocatedPort, healEnabled ? 30_000 : 60_000);
    if (!entryReady && healEnabled) {
      // Sidecars restart after the member so they re-join its fresh network namespace.
      logger.log(
          Level.WARNING,
          "{0}:{1} cluster service {2} entry port {3} dead after 30s; restarting container(s)"
              + " to re-program the port forward",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            String.valueOf(allocatedPort)
          });
      Shell.runCommand("docker restart " + clusterContainerName, true);
      for (int i = 0; i < service.containerNames.size(); i++) {
        if (i != clusterIdx) {
          Shell.runCommand("docker restart " + service.containerNames.get(i), true);
        }
      }
      entryReady = waitForEntryPortReadiness(allocatedPort, 30_000);
    }
    if (entryReady) {
      logger.log(
          Level.INFO,
          "{0}:{1} cluster service {2} entry port {3} answered HTTP in {4}ms",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            String.valueOf(allocatedPort),
            String.valueOf(System.currentTimeMillis() - readinessStartMs)
          });
    } else {
      logger.log(
          Level.WARNING,
          "{0}:{1} cluster service {2} entry port {3} not answering HTTP after 60s; proceeding",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            String.valueOf(allocatedPort)
          });
    }

    service.composeFilePath = null;
    service.composeProjectName = null;
    service.clusterServingSinceMs = System.currentTimeMillis();
    service.initializationSucceed = true;
    this.activeServicePorts.put(serviceName, allocatedPort);
    return true;
  }

  /**
   * Cluster-mode counterpart of {@link #reviveContainerizedService}: moves a cluster service to a
   * new placement epoch on this node according to the replica's role in the relocation.
   *
   * <ul>
   *   <li><b>Survivor</b> (node in both epochs, no handoff): the running member is adopted into the
   *       new epoch untouched -- same container, same alias, same data dir. Only the bookkeeping
   *       moves, so the old-epoch drop finds nothing to delete and the blackbox never notices.
   *   <li><b>Joiner</b> (node new to this epoch): a fresh instance is created and initialized like
   *       epoch 0, except that with a handoff source the member's data dir is pulled from the
   *       departing node before start (identity-preserving relocation), and a fresh joiner without
   *       a partner starts in JOIN phase.
   * </ul>
   */
  private boolean reviveClusterService(
      String serviceName, ServiceProperty property, int placementEpoch) {
    ClusterTopology topology = this.clusterTopologies.get(serviceName);
    if (topology == null) {
      throw new RuntimeException(
          "missing cluster topology for "
              + serviceName
              + " — coordinator must call setClusterTopology() before restore()");
    }
    property.setOrdinalMap(new LinkedHashMap<>(topology.ordinalMap()));
    String overlay = SwarmOverlayManager.networkName(serviceName);
    int prevEpoch = placementEpoch - 1;
    Map<Integer, ServiceInstance> epochs =
        this.serviceInstances.computeIfAbsent(serviceName, k -> new ConcurrentHashMap<>());
    ServiceInstance previous = epochs.get(prevEpoch);

    if (!topology.isHandoff() && previous != null && !previous.initializationSucceed) {
      // This node joined in the previous epoch and that join may still be in flight (the
      // reconfigurator declares an epoch ready on the survivors' majority, before a joiner has
      // pulled its state). The join holds the init lock; wait for it, then adopt the member.
      System.out.printf(
          ">> %s:XdnGigapaxosApp waiting for the epoch %d join of %s before adopting it into"
              + " epoch %d\n",
          this.myNodeId, prevEpoch, serviceName, placementEpoch);
      synchronized (this.serviceInitLocks.computeIfAbsent(serviceName, k -> new Object())) {
        // the lock is released only once initContainerizedClusterService returned
      }
    }

    if (!topology.isHandoff() && previous != null && previous.initializationSucceed) {
      // Survivor: adopt the running member into the new epoch.
      ServiceInstance adopted =
          new ServiceInstance(
              property, serviceName, overlay, previous.allocatedHttpPort, previous.containerNames);
      adopted.initializationSucceed = true;
      adopted.clusterStateDirHost = previous.clusterStateDirHost;
      adopted.clusterServingSinceMs = previous.clusterServingSinceMs;
      recordClusterEpochProperty(serviceName, placementEpoch, property);
      epochs.put(placementEpoch, adopted);
      epochs.remove(prevEpoch); // the old-epoch drop must not tear down what we still run
      this.services.put(serviceName, adopted);
      this.servicePlacementEpoch.put(serviceName, placementEpoch);
      this.activeServicePorts.put(serviceName, adopted.allocatedHttpPort);
      this.isServiceActive.put(serviceName, true);
      System.out.printf(
          ">> %s:XdnGigapaxosApp cluster survivor adopted %s into epoch %d (replica-%d,"
              + " containers=%s)\n",
          this.myNodeId, serviceName, placementEpoch, topology.myOrdinal(), adopted.containerNames);
      return true;
    }

    // A node that is in both epochs but has no live member (its earlier join failed, or the
    // process restarted) must NOT be started as a fresh empty member under an existing Raft
    // identity: a voter that lost its log breaks the protocol's safety assumptions. Fail the
    // epoch start instead so the reconfigurator's retry / a later placement can recover it.
    if (!topology.isHandoff() && topology.phase() != ClusterTopology.Phase.JOIN) {
      throw new IllegalStateException(
          String.format(
              "%s: refusing to start %s replica-%d from empty state: this node is a survivor of"
                  + " epoch %d but has no running member (previous instance %s)",
              this.myNodeId,
              serviceName,
              topology.myOrdinal(),
              prevEpoch,
              previous == null ? "missing" : "not initialized"));
    }

    // Joiner: new instance for this epoch, initialized on the cluster path.
    List<String> containerNames = new ArrayList<>();
    for (int idx = 0; idx < property.getComponents().size(); idx++) {
      containerNames.add(
          String.format("c%d.e%d.%s.%s.xdn.io", idx, placementEpoch, serviceName, myNodeId));
    }
    ServiceInstance service = new ServiceInstance(property, serviceName, overlay, containerNames);
    epochs.put(placementEpoch, service);
    this.services.put(serviceName, service);
    this.servicePlacementEpoch.put(serviceName, placementEpoch);
    System.out.printf(
        ">> %s:XdnGigapaxosApp cluster joiner starting %s epoch %d as replica-%d%s\n",
        this.myNodeId,
        serviceName,
        placementEpoch,
        topology.myOrdinal(),
        topology.isHandoff()
            ? " (inheriting from node " + topology.handoffSourceNodeId() + ")"
            : "");
    boolean ok;
    try {
      synchronized (this.serviceInitLocks.computeIfAbsent(serviceName, k -> new Object())) {
        ok = initContainerizedClusterService(service, serviceName, placementEpoch);
      }
    } catch (RuntimeException e) {
      // The reconfigurator declares the epoch READY on the survivors' majority and does not
      // re-send START_EPOCH to a straggler, so a failed handoff would silently leave the cluster
      // degraded. Keep retrying in the background (the departing node retains the archive);
      // rethrow so gigapaxos' own epoch-start retry also runs. Both are idempotent.
      scheduleClusterJoinRetry(service, serviceName, placementEpoch, topology);
      throw e;
    }
    if (ok) this.isServiceActive.put(serviceName, true);
    return ok;
  }

  private final Set<String> clusterJoinRetriesInFlight = ConcurrentHashMap.newKeySet();

  private void scheduleClusterJoinRetry(
      ServiceInstance service, String serviceName, int placementEpoch, ClusterTopology topology) {
    if (!this.clusterJoinRetriesInFlight.add(serviceName)) return; // already retrying
    Thread t =
        new Thread(
            () -> {
              try {
                for (int attempt = 1; attempt <= 60; attempt++) {
                  try {
                    Thread.sleep(10_000);
                  } catch (InterruptedException ie) {
                    return;
                  }
                  ServiceInstance current =
                      this.serviceInstances.getOrDefault(serviceName, Map.of()).get(placementEpoch);
                  if (current != service || service.initializationSucceed)
                    return; // superseded / done
                  if (!topology.equals(this.clusterTopologies.get(serviceName))) return;
                  try {
                    synchronized (
                        this.serviceInitLocks.computeIfAbsent(serviceName, k -> new Object())) {
                      if (service.initializationSucceed) return;
                      System.out.printf(
                          ">> %s:XdnGigapaxosApp retrying cluster join of %s epoch %d (attempt"
                              + " %d)\n",
                          this.myNodeId, serviceName, placementEpoch, attempt);
                      if (initContainerizedClusterService(service, serviceName, placementEpoch)) {
                        this.isServiceActive.put(serviceName, true);
                        return;
                      }
                    }
                  } catch (RuntimeException e) {
                    logger.log(
                        Level.WARNING,
                        "{0} cluster join retry {1} for {2} failed: {3}",
                        new Object[] {this.myNodeId, attempt, serviceName, e.getMessage()});
                  }
                }
              } finally {
                this.clusterJoinRetriesInFlight.remove(serviceName);
              }
            },
            "xdn-cluster-join-retry-" + serviceName);
    t.setDaemon(true);
    t.start();
  }

  /** Request header carried by the joiner's handoff control request (value: joiner node id). */
  public static final String CLUSTER_HANDOFF_HEADER = "X-XDN-Cluster-Handoff";

  /** Header stamped on requests one AR proxies to another, to prevent proxy loops. */
  public static final String PROXIED_BY_HEADER = "X-XDN-Proxied-By";

  /**
   * serviceName -> "host:httpPort" of the AR frontend that now serves a cluster member this node
   * handed off. Survives the old epoch's drop so a client still pinned to this frontend keeps being
   * served (by proxy) until DNS/its own re-resolution moves it.
   */
  private final Map<String, String> clusterForwardTargets = new ConcurrentHashMap<>();

  /**
   * Pulls a departing cluster member's on-disk state from its old host into {@code destDir}, after
   * that member is stopped there so its {@code replica-N} alias is released before we claim it.
   *
   * <p>Protocol: one HTTP control request to the departing AR's frontend ({@link
   * #CLUSTER_HANDOFF_HEADER}), which stops the member, tars its data dir, and answers with a
   * gigapaxos LargeCheckpointer handle; we fetch the tar through that handle and unpack it. The
   * departing AR learns from the same request where the member went, so it can keep serving its own
   * clients by proxy. Any failure throws, which fails this epoch start so the reconfigurator
   * retries rather than starting a member on empty state.
   */
  private void pullClusterMemberState(
      ServiceInstance service,
      String serviceName,
      int prevEpoch,
      ClusterTopology topology,
      String destDir) {
    String sourceNode = topology.handoffSourceNodeId();
    String[] hp = splitHostPort(topology.handoffSourceAddress());
    long t0 = System.currentTimeMillis();
    System.out.printf(
        ">> %s:XdnGigapaxosApp handoff %s replica-%d: requesting member state of node %s at %s\n",
        this.myNodeId,
        serviceName,
        topology.myOrdinal(),
        sourceNode,
        topology.handoffSourceAddress());

    DefaultFullHttpRequest req =
        new DefaultFullHttpRequest(
            HttpVersion.HTTP_1_1, HttpMethod.POST, "/_xdn/cluster/handoff", Unpooled.EMPTY_BUFFER);
    req.headers().set("XDN", serviceName);
    req.headers().set(CLUSTER_HANDOFF_HEADER, this.myNodeId);
    req.headers().set(HttpHeaderNames.HOST, topology.handoffSourceAddress());
    req.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
    FullHttpResponse resp;
    try {
      resp = httpForwarderClient.execute(hp[0], Integer.parseInt(hp[1]), req);
    } catch (Exception e) {
      throw new RuntimeException(
          String.format(
              "%s: handoff request for %s to node %s (%s) failed: %s",
              this.myNodeId, serviceName, sourceNode, topology.handoffSourceAddress(), e),
          e);
    }
    String body = resp.content().toString(StandardCharsets.UTF_8);
    if (resp.status().code() != 200) {
      throw new RuntimeException(
          String.format(
              "%s: handoff of %s from node %s refused: HTTP %d %s",
              this.myNodeId, serviceName, sourceNode, resp.status().code(), body));
    }
    String handle;
    try {
      JSONObject respJson = new JSONObject(body);
      handle = respJson.getString("handle");
      String overlayIp = respJson.optString("overlayIp", "");
      if (!overlayIp.isEmpty()
          && Config.getGlobalBoolean(ReconfigurationConfig.RC.XDN_CLUSTER_HANDOFF_PIN_IP)) {
        this.inheritedOverlayIps.put(serviceName, overlayIp);
      }
    } catch (JSONException e) {
      throw new RuntimeException("invalid handoff response: " + body, e);
    }

    String tarPath =
        String.format(
            "/tmp/xdn/final/%s/%s/handoff_e%d.tar", this.myNodeId, serviceName, prevEpoch);
    Shell.runCommand("mkdir -p " + Paths.get(tarPath).getParent(), true);
    long tFetch = System.currentTimeMillis();
    LargeCheckpointer.restoreCheckpointHandle(handle, tarPath);
    long tUnpack = System.currentTimeMillis();
    // -xf auto-detects gzip, so the source's XDN_CLUSTER_HANDOFF_GZIP setting does not matter here
    int code = Shell.runCommand(Arrays.asList("tar", "-C", destDir, "-xf", tarPath), true);
    long tDone = System.currentTimeMillis();
    System.out.printf(
        ">> %s:XdnGigapaxosApp handoff %s replica-%d timing: request %d ms, fetch %d ms (%d bytes),"
            + " unpack %d ms\n",
        this.myNodeId,
        serviceName,
        topology.myOrdinal(),
        tFetch - t0,
        tUnpack - tFetch,
        new File(tarPath).length(),
        tDone - tUnpack);
    Shell.runCommand("rm -f " + tarPath, true);
    if (code != 0) {
      throw new RuntimeException(
          String.format(
              "%s: failed to unpack handoff state %s (exit %d)", this.myNodeId, tarPath, code));
    }
    System.out.printf(
        ">> %s:XdnGigapaxosApp handoff %s replica-%d complete in %d ms\n",
        this.myNodeId, serviceName, topology.myOrdinal(), System.currentTimeMillis() - t0);
  }

  /**
   * Departing side of a relocation: stops this node's member of {@code serviceName} (probe,
   * sidecars, then the member gracefully), releases its overlay alias, tars its data dir, and
   * returns a LargeCheckpointer handle the joiner fetches it through. Records {@code toHttpAddress}
   * so this frontend proxies later client requests there. Idempotent: a repeated call returns the
   * same handle.
   */
  public String clusterHandoff(String serviceName, String toHttpAddress) {
    // Taken under the service's init lock: an archive already in progress (the first handoff
    // request, or drop-epoch archiving a member whose successor was slow) holds it, and the
    // drop path unlinks the instance before it archives, so a retried request that looked up
    // the instance without the lock saw none and failed although the archive was seconds away.
    synchronized (this.serviceInitLocks.computeIfAbsent(serviceName, k -> new Object())) {
      // A retried/late handoff request (the joiner's epoch-start task retries; the reconfigurator
      // may already have dropped our epoch and deleted the instance) must still get the archive.
      String completed = this.completedHandoffs.get(serviceName);
      if (completed != null && new File(completed).exists()) {
        this.clusterForwardTargets.put(serviceName, toHttpAddress);
        return this.largeCheckpointer.createCheckpointHandle(this.myNodeId, completed);
      }
      Integer epoch = this.servicePlacementEpoch.get(serviceName);
      Map<Integer, ServiceInstance> epochs = this.serviceInstances.get(serviceName);
      ServiceInstance instance = (epoch != null && epochs != null) ? epochs.get(epoch) : null;
      if (instance == null || !instance.property.isClusterManaged()) {
        throw new IllegalStateException(
            this.myNodeId + " hosts no cluster member of " + serviceName + " to hand off");
      }
      this.clusterForwardTargets.put(serviceName, toHttpAddress);
      String tarPath = archiveClusterMember(serviceName, instance, epoch, toHttpAddress);
      return this.largeCheckpointer.createCheckpointHandle(this.myNodeId, tarPath);
    }
  }

  /**
   * Stops this node's member of a cluster service (probe, sidecars, then the member, verified via
   * {@code docker inspect}), releases its overlay alias, and archives its data dir to {@code
   * /tmp/xdn/final/<node>/<svc>/<epoch>/cluster_state.tar[.gz]}. Idempotent per epoch; the archive
   * path is remembered in {@code completedHandoffs} so any later handoff request is served from it.
   * Used by the handoff request AND by drop-epoch, so a member whose epoch is dropped before its
   * successor asked for it is preserved rather than destroyed.
   */
  private String archiveClusterMember(
      String serviceName, ServiceInstance instance, int epoch, String toHttpAddress) {
    boolean gzip = Config.getGlobalBoolean(ReconfigurationConfig.RC.XDN_CLUSTER_HANDOFF_GZIP);
    String tarPath =
        String.format(
            "/tmp/xdn/final/%s/%s/%d/cluster_state.tar%s",
            this.myNodeId, serviceName, epoch, gzip ? ".gz" : "");
    synchronized (this.serviceInitLocks.computeIfAbsent(serviceName, k -> new Object())) {
      if (!new File(tarPath).exists()) {
        long t0 = System.currentTimeMillis();
        ServiceComponent member = instance.property.getStatefulComponent();
        if (member == null) member = instance.property.getEntryComponent();
        int memberIdx = instance.property.getComponents().indexOf(member);
        String memberContainer = instance.containerNames.get(memberIdx);
        // Remember the member's overlay address so the joiner can re-attach with the same IP --
        // read it BEFORE stopping: a stopped container reports an empty IPAddress.
        // (Full `docker inspect` JSON: Shell splits commands on whitespace, so a Go template
        // with spaces cannot be passed.)
        ShellOutput inspect = Shell.runCommandWithOutput("docker inspect " + memberContainer, true);
        if (inspect != null && inspect.exitCode == 0 && inspect.stdout != null) {
          try {
            JSONObject nets =
                new org.json.JSONArray(inspect.stdout)
                    .getJSONObject(0)
                    .getJSONObject("NetworkSettings")
                    .getJSONObject("Networks");
            JSONObject ov = nets.optJSONObject(SwarmOverlayManager.networkName(serviceName));
            String ip = ov != null ? ov.optString("IPAddress", "") : "";
            if (!ip.isEmpty()) this.handedOffOverlayIps.put(serviceName, ip);
          } catch (JSONException e) {
            logger.log(
                Level.FINE,
                "could not read overlay IP of {0}: {1}",
                new Object[] {memberContainer, e});
          }
        }
        // The stateless probe ignores SIGTERM and would eat the whole stop grace period.
        Shell.runCommand("docker kill bwprobe." + memberContainer, true);
        long tProbe = System.currentTimeMillis();
        for (int i = 0; i < instance.containerNames.size(); i++) {
          if (i != memberIdx) {
            Shell.runCommand("docker stop -t 5 " + instance.containerNames.get(i), true);
          }
        }
        long tSidecars = System.currentTimeMillis();
        // The archive must be taken from a quiescent data dir: a large member (big SQLite/Raft
        // files) can outlive `docker stop`'s grace, and tar of a live dir fails with "file
        // changed as we read it". Confirm the container is not running before archiving.
        dumpContainerLog(memberContainer, "before stop");
        int grace = instance.property.getStopGraceSeconds();
        int stopCode = Shell.runCommand("docker stop -t " + grace + " " + memberContainer, true);
        long tStop = System.currentTimeMillis();
        dumpContainerLog(memberContainer, "after stop");
        boolean stoppedInTime = waitUntilContainerStopped(memberContainer, 5_000L + 1000L * grace);
        if (!stoppedInTime) {
          Shell.runCommand("docker kill " + memberContainer, true);
          waitUntilContainerStopped(memberContainer, 5_000);
        }
        long stoppedAt = System.currentTimeMillis();
        System.out.printf(
            ">> %s:XdnGigapaxosApp stop breakdown for %s: probe-kill %d ms, sidecars %d ms,"
                + " docker-stop %d ms (exit %d), wait %d ms%s\n",
            this.myNodeId,
            memberContainer,
            tProbe - t0,
            tSidecars - tProbe,
            tStop - tSidecars,
            stopCode,
            stoppedAt - tStop,
            stoppedInTime ? "" : " (killed)");
        Shell.runCommand(
            "docker network disconnect "
                + SwarmOverlayManager.networkName(serviceName)
                + " "
                + memberContainer,
            true);
        Shell.runCommand("mkdir -p " + Paths.get(tarPath).getParent(), true);
        String tmpTar = tarPath + ".part";
        int code = -1;
        for (int attempt = 1; attempt <= 2 && code != 0; attempt++) {
          List<String> tar = new ArrayList<>();
          tar.add("tar");
          if (isGnuTar()) tar.add("--warning=no-file-changed"); // bsdtar (macOS) has no such flag
          tar.addAll(
              Arrays.asList(
                  "-C", instance.clusterStateDirHost, gzip ? "-czf" : "-cf", tmpTar, "."));
          code = Shell.runCommand(tar, true);
          // GNU tar exit 1 = "some files differ": only possible if something still wrote to the
          // dir; with the container confirmed stopped the archive is complete, so accept it --
          // but only when an archive was actually produced (a usage error also exits 1).
          if (code == 1 && isGnuTar() && new File(tmpTar).length() > 0) code = 0;
        }
        if (code != 0 || !new File(tmpTar).renameTo(new File(tarPath))) {
          throw new RuntimeException(
              String.format(
                  "%s: failed to archive %s state for handoff (exit %d)",
                  this.myNodeId, serviceName, code));
        }
        System.out.printf(
            ">> %s:XdnGigapaxosApp archived %s member %s for %s in %d ms (stop %d ms, archive %d"
                + " ms, %d bytes)\n",
            this.myNodeId,
            serviceName,
            memberContainer,
            toHttpAddress != null
                ? "handoff to " + toHttpAddress
                : "a late handoff (epoch dropped)",
            System.currentTimeMillis() - t0,
            stoppedAt - t0,
            System.currentTimeMillis() - stoppedAt,
            new File(tarPath).length());
      }
      this.completedHandoffs.put(serviceName, tarPath);
    }
    return tarPath;
  }

  /** serviceName -> archive of the member this node handed off (kept for retried requests). */
  private final Map<String, String> completedHandoffs = new ConcurrentHashMap<>();

  /** serviceName -> overlay IP the handed-off member had here (returned to the joiner). */
  private final Map<String, String> handedOffOverlayIps = new ConcurrentHashMap<>();

  /** serviceName -> overlay IP this joiner should pin when attaching the inherited member. */
  private final Map<String, String> inheritedOverlayIps = new ConcurrentHashMap<>();

  /** Overlay IP of the member this node handed off, or null. */
  public String getHandedOffOverlayIp(String serviceName) {
    return this.handedOffOverlayIps.get(serviceName);
  }

  /**
   * serviceName -> (placement epoch -> serialized ServiceProperty incl. that epoch's ordinal map).
   * A surviving cluster member adopts its instance into the new epoch and drops the old-epoch
   * entry, but a joiner may still ask it for the OLD epoch's final state (the departing node may be
   * slow, partitioned, or paused); the answer must carry the old ordinal map, so it is kept here.
   */
  private final Map<String, Map<Integer, String>> clusterEpochProperties =
      new ConcurrentHashMap<>();

  private void recordClusterEpochProperty(String serviceName, int epoch, ServiceProperty p) {
    this.clusterEpochProperties
        .computeIfAbsent(serviceName, k -> new ConcurrentHashMap<>())
        .put(epoch, p.toJsonString());
  }

  /** Last lines of a member's own log, for diagnosing slow shutdowns during a handoff. */
  private void dumpContainerLog(String container, String when) {
    // bounded: --since alone replays every line of a chatty member (etcd logs each write)
    ShellOutput out =
        Shell.runCommandWithOutput("docker logs --since 45s --tail 80 " + container, true);
    String text =
        out == null
            ? "(no output)"
            : ((out.stdout == null ? "" : out.stdout) + (out.stderr == null ? "" : out.stderr));
    System.out.printf(
        ">> %s:XdnGigapaxosApp %s log %s:\n%s\n",
        this.myNodeId,
        container,
        when,
        text.length() > 6000 ? text.substring(text.length() - 6000) : text);
  }

  private static volatile Boolean gnuTar;

  /** True for GNU tar (Linux); false for bsdtar (macOS), whose flags differ. */
  private static boolean isGnuTar() {
    Boolean g = gnuTar;
    if (g == null) {
      ShellOutput out = Shell.runCommandWithOutput("tar --version", true);
      g = out != null && out.stdout != null && out.stdout.contains("GNU tar");
      gnuTar = g;
    }
    return g;
  }

  private boolean waitUntilContainerStopped(String containerName, long timeoutMs) {
    long deadline = System.currentTimeMillis() + timeoutMs;
    while (System.currentTimeMillis() < deadline) {
      ShellOutput out =
          Shell.runCommandWithOutput("docker inspect -f {{.State.Running}} " + containerName, true);
      String running = out != null && out.stdout != null ? out.stdout.trim() : "";
      if (!running.equals("true")) return true; // stopped, or gone
      try {
        Thread.sleep(250);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    return false;
  }

  /** "host:httpPort" of the frontend now serving a member this node handed off, or null. */
  public String getClusterForwardTarget(String serviceName) {
    return this.clusterForwardTargets.get(serviceName);
  }

  /**
   * Proxies a client's HTTP request to another AR frontend (a live replica of the service), keeping
   * the XDN routing header and stamping {@link #PROXIED_BY_HEADER}. Returns null on failure.
   */
  public FullHttpResponse proxyHttpRequest(XdnHttpRequest xdnRequest, String hostPort) {
    String[] hp = splitHostPort(hostPort);
    FullHttpRequest copy = copyHttpRequest(xdnRequest);
    copy.headers().set(PROXIED_BY_HEADER, this.myNodeId);
    copy.headers().set(HttpHeaderNames.HOST, hostPort);
    try {
      return httpForwarderClient.execute(hp[0], Integer.parseInt(hp[1]), copy);
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0}:{1} - proxy to {2} failed for {3}: {4}",
          new Object[] {
            this.myNodeId,
            this.getClass().getSimpleName(),
            hostPort,
            xdnRequest.getServiceName(),
            e.getMessage()
          });
      return null;
    }
  }

  /** Plain HTTP GET against {@code hostPort}; returns the body or null. Used for RC lookups. */
  public String httpGet(String hostPort, String path) {
    String[] hp = splitHostPort(hostPort);
    DefaultFullHttpRequest req =
        new DefaultFullHttpRequest(
            HttpVersion.HTTP_1_1, HttpMethod.GET, path, Unpooled.EMPTY_BUFFER);
    req.headers().set(HttpHeaderNames.HOST, hostPort);
    try {
      FullHttpResponse resp = httpForwarderClient.execute(hp[0], Integer.parseInt(hp[1]), req);
      return resp.status().code() == 200 ? resp.content().toString(StandardCharsets.UTF_8) : null;
    } catch (Exception e) {
      return null;
    }
  }

  /** Splits "host:port" / "[v6]:port" into {host, port}. */
  static String[] splitHostPort(String hostPort) {
    int i = hostPort.lastIndexOf(':');
    String host = hostPort.substring(0, i);
    if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
    return new String[] {host, hostPort.substring(i + 1)};
  }

  /**
   * Starts a sidecar container that shares the cluster member's network namespace.
   *
   * <p>The sidecar gets no {@code --network-alias}, {@code --hostname}, or {@code --publish} flags
   * — those are inherited from the cluster member that owns the namespace. The sidecar just runs
   * its image with its own env; from inside, it sees the cluster member as {@code 127.0.0.1} (and
   * conversely, a port the sidecar binds inside the namespace becomes reachable on the host through
   * whatever {@code --publish} the cluster member set).
   */
  private boolean startClusterSidecar(
      String imageName,
      String containerName,
      String namespaceOwnerContainerName,
      Map<String, String> env) {

    Shell.runCommand("docker container rm --force " + containerName, true);

    List<String> cmd = new ArrayList<>();
    cmd.add("docker");
    cmd.add("run");
    cmd.add("-d");
    cmd.add("--restart");
    cmd.add("unless-stopped");
    cmd.add("--name=" + containerName);
    cmd.add("--network=container:" + namespaceOwnerContainerName);
    if (env != null) {
      for (Map.Entry<String, String> e : env.entrySet()) {
        cmd.add("--env");
        cmd.add(e.getKey() + "=" + e.getValue());
      }
    }
    cmd.add(imageName);

    int exitCode = Shell.runCommand(cmd, false);
    if (exitCode != 0) {
      logger.log(
          Level.SEVERE,
          "{0}:{1} failed to start cluster sidecar {2} sharing namespace of {3}",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            containerName,
            namespaceOwnerContainerName
          });
      return false;
    }
    logger.log(
        Level.INFO,
        "{0}:{1} - {2} sidecar started (sharing namespace of {3})",
        new Object[] {
          this.myNodeId.toUpperCase(),
          this.getClass().getSimpleName(),
          containerName,
          namespaceOwnerContainerName
        });
    return true;
  }

  private boolean isContainerRunning(String containerName) {
    // If container is already running, the docker inspect command will return 0.
    String inspectCommand = String.format("docker inspect --type=container %s", containerName);
    int code = Shell.runCommand(inspectCommand, true);
    return code != 0;
  }

  /**
   * Revives containerized service instance with a new higher placement-epoch.
   *
   * @param serviceName
   * @param encodedServiceProperty
   * @param prevEpochFinalState
   * @param placementEpoch
   * @return
   */
  private boolean reviveContainerizedService(
      String serviceName,
      String encodedServiceProperty,
      String prevEpochFinalState,
      int placementEpoch) {
    assert serviceName != null && !serviceName.isEmpty();
    assert encodedServiceProperty != null && !encodedServiceProperty.isEmpty();
    assert placementEpoch > 0 : "expecting non initial epoch";

    Integer currEpoch = this.getEpoch(serviceName);
    if (currEpoch != null && currEpoch >= placementEpoch) {
      return true;
    }

    System.out.printf(
        ">> %s:XdnGigapaxosApp reviveService name=%s epoch=%d state=%s\n",
        this.myNodeId, serviceName, placementEpoch, prevEpochFinalState);

    // Validate and parse the encoded service property
    ServiceProperty property;
    try {
      property = ServiceProperty.createFromJsonString(encodedServiceProperty);
    } catch (JSONException e) {
      throw new RuntimeException(e);
    }

    // Cluster services replicate their own state: no statediff, no tar restore. Relocation is
    // handled per replica role (survivor adopts, joiner inherits a departing member).
    if (property.isClusterManaged()) {
      return reviveClusterService(serviceName, property, placementEpoch);
    }

    // prepare statediff directory, if required
    String stateDirMountSource = stateDiffRecorder.getTargetDirectory(serviceName, placementEpoch);
    String stateDirMountTarget = property.getStatefulComponentDirectory();
    if (!property.isDeterministic()) {
      stateDiffRecorder.preInitialization(serviceName, placementEpoch);
    }

    // Validates the previous epoch final state, then put it into the to-be-mounted dir.
    // First, prepare the mounted dir.
    // TODO: test with fuse
    if (!property.isDeterministic()) {
      stateDiffRecorder.removeServiceRecorder(serviceName, placementEpoch);
    }
    String mountDir = stateDiffRecorder.getTargetDirectory(serviceName, placementEpoch);
    String removeDirCommand = String.format("rm -rf %s", mountDir);
    int rmDirRetCode = Shell.runCommand(removeDirCommand);
    assert rmDirRetCode == 0;
    String createDirCommand = String.format("mkdir -p %s", mountDir);
    int mkDirRetCode = Shell.runCommand(createDirCommand);
    assert mkDirRetCode == 0;

    // write the previous epoch final state into .tar file
    String destinationDirPath = String.format("/tmp/xdn/final/%s/%s/", this.myNodeId, serviceName);
    int code = Shell.runCommand(String.format("mkdir -p %s ", destinationDirPath));
    assert code == 0;
    String destinationTarFilePath =
        String.format(
            "/tmp/xdn/final/%s/%s/rcv_final_state::%d.tar",
            this.myNodeId, serviceName, placementEpoch);
    byte[] prevEpochFinalStateBytes = Base64.getDecoder().decode(prevEpochFinalState);
    try {
      Files.write(
          Paths.get(destinationTarFilePath),
          prevEpochFinalStateBytes,
          StandardOpenOption.CREATE,
          StandardOpenOption.DSYNC);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    // un-archive the .tar file into the target mount dir
    ZipFiles.unzip(destinationTarFilePath, mountDir);

    // Prepares container names for each service component.
    // Format  : c<component-id>.e<reconfiguration-epoch>.<service-name>.<node-id>.xdn.io
    // Example : c0.e2.bookcatalog.ar2.xdn.io
    List<String> containerNames = new ArrayList<>();
    int idx = 0;
    for (ServiceComponent c : property.getComponents()) {
      String containerName =
          String.format("c%d.e%d.%s.%s.xdn.io", idx, placementEpoch, serviceName, myNodeId);
      containerNames.add(containerName);
      idx++;
    }

    // prepare the initialized service
    String networkName = String.format("net::%s:%s", myNodeId, serviceName);
    int allocatedPort = PortAllocator.allocate();
    ServiceInstance service =
        new ServiceInstance(property, serviceName, networkName, allocatedPort, containerNames);

    // create docker network, via command line
    int exitCode = createDockerNetwork(networkName);
    if (exitCode != 0) {
      return false;
    }

    if (property.getComponents().size() > 1) {
      // Multi-component services use docker compose to preserve shared lifecycle behavior.
      String composeFilePath =
          DockerComposeManager.buildComposeFilePath(this.myNodeId, serviceName, placementEpoch);
      String composeProjectName =
          DockerComposeManager.buildComposeProjectName(this.myNodeId, serviceName, placementEpoch);
      String composeYaml =
          DockerComposeManager.generateComposeFile(
              service,
              placementEpoch,
              allocatedPort,
              stateDirMountSource,
              stateDirMountTarget,
              this.myNodeId);

      try {
        Path composeDir = Paths.get(composeFilePath).getParent();
        if (composeDir != null) {
          Files.createDirectories(composeDir);
        }
        // Overwrite the compose file to keep the definition deterministic per epoch.
        Files.writeString(
            Paths.get(composeFilePath),
            composeYaml,
            StandardCharsets.UTF_8,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING);
      } catch (IOException e) {
        throw new RuntimeException("failed to write compose file for " + serviceName, e);
      }

      service.composeFilePath = composeFilePath;
      service.composeProjectName = composeProjectName;
      boolean isSuccess = DockerComposeManager.composeUp(composeFilePath, composeProjectName);
      if (!isSuccess) {
        throw new RuntimeException("failed to start compose project for " + serviceName);
      }
    } else {
      // Single-component services keep the existing docker run path unchanged.
      service.composeFilePath = null;
      service.composeProjectName = null;

      // actually start the service, run each component as container, in the same order as they
      // are specified in the declared service property.
      idx = 0;
      for (ServiceComponent c : property.getComponents()) {
        boolean isSuccess =
            startContainer(
                c.getImageName(),
                containerNames.get(idx),
                networkName,
                c.getComponentName(),
                c.getExposedPort(),
                c.getEntryPort(),
                c.isEntryComponent() ? allocatedPort : null,
                c.isStateful() ? stateDirMountSource : null,
                c.isStateful() ? stateDirMountTarget : null,
                c.getEnvironmentVariables());
        if (!isSuccess) {
          throw new RuntimeException(
              "failed to start container for component " + c.getComponentName());
        }

        idx++;
      }
    }

    // TODO: need to handle non-deterministic initialization,
    //  e.g., a node that initialize a filename with current time or random number.
    if (!property.isDeterministic()) {
      System.err.println(
          "WARNING: non-deterministic service can generate different " + "initial state");
    }
    if (!property.isDeterministic()) {
      stateDiffRecorder.postInitialization(serviceName, placementEpoch);
    }

    this.services.put(serviceName, service);
    this.activeServicePorts.put(serviceName, allocatedPort);

    // store the service placement epoch metadata
    this.servicePlacementEpoch.put(serviceName, placementEpoch);
    Map<Integer, ServiceInstance> epochToInstanceMap =
        this.serviceInstances.computeIfAbsent(serviceName, k -> new ConcurrentHashMap<>());
    epochToInstanceMap.put(placementEpoch, service);

    return true;
  }

  private boolean deleteContainerizedServiceInstance(String serviceName, int placementEpoch) {
    assert serviceName != null && !serviceName.isEmpty();
    assert placementEpoch >= 0;
    System.out.println(
        ">>> Deleting a containerized service name=" + serviceName + " epoch=" + placementEpoch);

    // validate and get the service metadata for the provided serviceName and placementEpoch
    if (!this.serviceInstances.containsKey(serviceName)) {
      Logger.getGlobal()
          .log(
              Level.WARNING,
              "Ignoring delete request for unknown service with name=" + serviceName);
      return true;
    }
    ServiceInstance serviceInstance = this.serviceInstances.get(serviceName).get(placementEpoch);
    if (serviceInstance == null) {
      Logger.getGlobal()
          .log(
              Level.WARNING,
              String.format(
                  "Ignoring delete request for unknown " + "epoch=%d for service with name=%s",
                  placementEpoch, serviceName));
      return true;
    }

    // get the container names and mount dir, then remove the in-memory service metadata
    List<String> toBeRemovedContainerNames = serviceInstance.containerNames;
    String toBeRemovedMountDir = stateDiffRecorder.getTargetDirectory(serviceName, placementEpoch);
    this.serviceInstances.get(serviceName).remove(placementEpoch);
    if (this.serviceInstances.get(serviceName).isEmpty()) {
      this.serviceInstances.remove(serviceName);
    }

    // Terminate service containers for this epoch
    if (serviceInstance.composeFilePath != null) {
      // Compose-managed services are removed as a project for idempotent cleanup.
      boolean isSuccess =
          DockerComposeManager.composeDown(
              serviceInstance.composeFilePath, serviceInstance.composeProjectName);
      assert isSuccess : "failed to remove compose project " + serviceInstance.composeProjectName;

      Path composeDir = Paths.get(serviceInstance.composeFilePath).getParent();
      if (composeDir != null) {
        List<String> removeCommand = Arrays.asList("rm", "-rf", composeDir.toString());
        int exitCode = Shell.runCommand(removeCommand, true);
        assert exitCode == 0 : "failed to remove compose directory " + composeDir;
      }
    } else {
      boolean clusterStatePreserved = true;
      if (serviceInstance.property.isClusterManaged()) {
        // The reconfigurator drops our epoch as soon as the new epoch has a majority -- which can
        // be BEFORE our successor asked for this member's state (slow joiner, paused/partitioned
        // node). Never destroy a member that has not been handed off: archive it first so the
        // successor's (retried) handoff request can still be served from the archive.
        if (!this.completedHandoffs.containsKey(serviceName)
            && serviceInstance.clusterStateDirHost != null) {
          try {
            archiveClusterMember(serviceName, serviceInstance, placementEpoch, null);
          } catch (RuntimeException e) {
            clusterStatePreserved = false;
            logger.log(
                Level.SEVERE,
                "{0} could not archive cluster member {1} before dropping epoch {2}; keeping"
                    + " its data dir: {3}",
                new Object[] {this.myNodeId, serviceName, placementEpoch, e.getMessage()});
          }
        }
        this.latencyPerturber.clear(serviceName);
        this.bandwidthProfiler.deregister(serviceName);
        for (String containerName : toBeRemovedContainerNames) {
          Shell.runCommand("docker container rm --force bwprobe." + containerName, true);
        }
      }
      for (String containerName : toBeRemovedContainerNames) {
        boolean isSuccess = this.removeContainer(containerName);
        assert isSuccess : "failed to remove container " + containerName;
      }
      // A cluster member's data dir lives outside the recorder tree; drop it with the epoch,
      // but only once its contents are safe in the handoff archive.
      if (serviceInstance.property.isClusterManaged()
          && serviceInstance.clusterStateDirHost != null
          && clusterStatePreserved) {
        Shell.runCommand("rm -rf " + serviceInstance.clusterStateDirHost, true);
      }
    }

    // clean the mounted dir for this epoch
    if (!serviceInstance.property.isDeterministic()) {
      stateDiffRecorder.removeServiceRecorder(serviceName, placementEpoch);
    }
    String removeDirCommand = String.format("rm -rf %s", toBeRemovedMountDir);
    int code = Shell.runCommand(removeDirCommand);
    assert code == 0;
    // prune the now-empty per-service parent; rmdir refuses non-empty dirs, so
    // this is a no-op while another epoch's state still lives here
    Shell.runCommand("rmdir " + Paths.get(toBeRemovedMountDir).getParent());

    logger.log(
        Level.FINE,
        "{0}:{1} successfully deleted ServiceInstance for {2}:{3}",
        new Object[] {
          this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName, placementEpoch
        });

    return true;
  }

  private boolean stopContainerizedServiceInstance(String serviceName, int placementEpoch) {
    assert serviceName != null && !serviceName.isEmpty();
    assert placementEpoch >= 0;

    System.out.printf(
        ">> %s:XdnGigapaxosApp stopServiceInstance name=%s epoch=%d\n",
        this.myNodeId, serviceName, placementEpoch);

    // validate and get the service metadata for the provided serviceName and placementEpoch
    if (!this.serviceInstances.containsKey(serviceName)) {
      Logger.getGlobal()
          .log(Level.WARNING, "Ignoring stop request for unknown service with name=" + serviceName);
      return true;
    }
    ServiceInstance serviceInstance = this.serviceInstances.get(serviceName).get(placementEpoch);
    if (serviceInstance == null) {
      Logger.getGlobal()
          .log(
              Level.WARNING,
              String.format(
                  "Ignoring stop request for unknown " + "epoch=%d for service with name=%s",
                  placementEpoch, serviceName));
      return true;
    }

    if (serviceInstance.composeFilePath != null) {
      // Compose-managed services stop as a project to keep lifecycle consistent.
      boolean isSuccess =
          DockerComposeManager.composeStop(
              serviceInstance.composeFilePath, serviceInstance.composeProjectName);
      assert isSuccess : "failed to stop compose project " + serviceInstance.composeProjectName;
    } else {
      List<String> toBeStoppedContainerNames = serviceInstance.containerNames;
      for (String containerName : toBeStoppedContainerNames) {
        boolean isSuccess = this.stopContainer(containerName);
        assert isSuccess : "failed to stop container " + containerName;
      }
    }

    logger.log(
        Level.FINE,
        "{0}:{1} successfully stopped docker instance for {2}:{3}",
        new Object[] {
          this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName, placementEpoch
        });

    return true;
  }

  /**
   * Stop (WITHOUT deleting state) the running container for a service on this node, at its current
   * placement epoch. Used when a PRIMARY steps down to BACKUP on a primary change: a backup runs no
   * container, so the demoted node must stop serving / capturing. The state dir is preserved so the
   * node can resume as a backup (apply mode) via the subsequent InitBackupPacket.
   */
  public boolean stopServiceContainerOnDemotion(String serviceName) {
    Integer placementEpoch = this.servicePlacementEpoch.get(serviceName);
    if (placementEpoch == null) {
      logger.log(
          Level.WARNING,
          "{0}:{1} - cannot stop container on demotion; unknown placement epoch for {2}",
          new Object[] {this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName});
      return false;
    }
    return this.stopContainerizedServiceInstance(serviceName, placementEpoch);
  }

  /** startContainer runs the bash command below to start running a docker container. */
  private boolean startContainer(XdnServiceProperties properties, String networkName) {
    if (recorderType.equals(RecorderType.FUSELOG)) {
      return startContainerWithFSMount(properties, networkName);
    }

    String containerName = String.format("%s.%s.xdn.io", properties.serviceName, this.myNodeId);
    String startCommand =
        String.format(
            "docker run -d --name=%s --network=%s --publish=%d:%d %s",
            containerName,
            networkName,
            properties.mappedPort,
            properties.exposedPort,
            properties.dockerImages.get(0));
    int exitCode = runShellCommand(startCommand, false);
    if (exitCode != 0) {
      System.err.println("failed to start container");
      return false;
    }

    return true;
  }

  private boolean startContainerWithFSMount(XdnServiceProperties properties, String networkName) {
    String containerName = String.format("%s.%s.xdn.io", properties.serviceName, this.myNodeId);

    // remove previous directory, if exist
    String stateDirPath = String.format("/tmp/xdn/fuselog/state/%s/", containerName);
    String cleanupCommand = String.format("rm -rf %s", stateDirPath);
    int exitCode = runShellCommand(cleanupCommand, false);
    if (exitCode != 0) {
      System.err.println("failed to remove previous state directory");
      return false;
    }

    // prepare state directory
    String mkdirCommand = String.format("mkdir -p %s", stateDirPath);
    exitCode = runShellCommand(mkdirCommand, false);
    if (exitCode != 0) {
      System.err.println("failed to create state directory");
      return false;
    }

    // TODO: copy initial state from the image into the host directory

    // prepare socket file for the filesystem
    String fsSocketDir = "/tmp/xdn/fuselog/socket/";
    String fsSocketFile = String.format("%s%s.sock", fsSocketDir, containerName);
    mkdirCommand = String.format("mkdir -p %s", fsSocketDir);
    exitCode = runShellCommand(mkdirCommand, false);
    if (exitCode != 0) {
      System.err.println("failed to create socket directory");
      return false;
    }

    // mount the filesystem
    String mountCommand =
        String.format("%s -o allow_other -f -s %s", FUSELOG_BIN_PATH, stateDirPath);
    var t =
        new Thread() {
          public void run() {
            Map<String, String> envVars = new HashMap<>();
            envVars.put("FUSELOG_SOCKET_FILE", fsSocketFile);
            int exitCode = runShellCommand(mountCommand, false, envVars);
            if (exitCode != 0) {
              System.err.println("failed to mount filesystem");
              return;
            }
          }
        };
    t.start();

    try {
      TimeUnit.MILLISECONDS.sleep(10);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }

    // establish connection to the filesystem
    try {
      UnixDomainSocketAddress address = UnixDomainSocketAddress.of(Path.of(fsSocketFile));
      SocketChannel socketChannel = SocketChannel.open(StandardProtocolFamily.UNIX);
      boolean isConnEstablished = socketChannel.connect(address);
      if (!isConnEstablished) {
        System.err.println("failed to connect to the filesystem");
        return false;
      }

      fsSocketConnection.put(properties.serviceName, socketChannel);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    // start the docker container
    String startCommand =
        String.format(
            "docker run -d --name=%s --network=%s --publish=%d:%d"
                + " --mount type=bind,source=%s,target=%s %s",
            containerName,
            networkName,
            properties.mappedPort,
            properties.exposedPort,
            stateDirPath,
            properties.stateDir,
            properties.dockerImages.get(0));
    exitCode = runShellCommand(startCommand, false);
    if (exitCode != 0) {
      System.err.println("failed to start container");
      return false;
    }

    return true;
  }

  private boolean stopContainer(String containerName) {
    String stopCommand = String.format("docker container stop %s", containerName);
    int exitCode = runShellCommand(stopCommand, true);
    if (exitCode != 0 && exitCode != 1) {
      // 1 is the exit code of stopping a non-existent container
      System.err.println("Failed to stop container");
      return false;
    }

    return true;
  }

  private boolean removeContainer(String containerName) {
    String removeCommand = String.format("docker container rm --force %s", containerName);
    int exitCode = runShellCommand(removeCommand, true);
    if (exitCode != 0 && exitCode != 1) {
      // 1 is the exit code of removing a non-existent container
      System.err.println("Failed to remove container");
      return false;
    }

    return true;
  }

  private int createDockerNetwork(String networkName) {
    String createNetCmd = String.format("docker network create %s", networkName);
    int exitCode = runShellCommand(createNetCmd, true);
    if (exitCode != 0 && exitCode != 1) {
      // 1 is the exit code of creating already exist network
      System.err.println("Error: failed to create network");
      return exitCode;
    }
    return 0;
  }

  private String copyContainerDirectory(String serviceName) {
    ServiceInstance service = services.get(serviceName);
    if (service == null) {
      throw new RuntimeException("unknown service " + serviceName);
    }

    // gather the required service properties
    String serviceStatediffName = String.format("%s.%s.xdn.io", serviceName, myNodeId);
    String statediffDirPath = String.format("/tmp/xdn/statediff/%s", serviceStatediffName);
    String statediffZipPath = String.format("/tmp/xdn/zip/%s.zip", serviceStatediffName);

    // create /tmp/xdn/statediff/ and /tmp/xdn/zip/ directories, if needed
    createXDNStatediffDirIfNotExist();

    // remove previous statediff, if any
    int exitCode = runShellCommand(String.format("rm -rf %s", statediffDirPath), false);
    if (exitCode != 0) {
      System.err.println("failed to remove previous statediff");
      return null;
    }

    // remove previous statediff archive, if any
    exitCode = runShellCommand(String.format("rm -rf %s", statediffZipPath), false);
    if (exitCode != 0) {
      System.err.println("failed to remove previous statediff archive");
      return null;
    }

    // get the statediff into statediffDirPath
    String command =
        String.format(
            "docker cp %s:%s %s",
            service.statefulContainer, service.stateDirectory + "/.", statediffDirPath + "/");
    exitCode = runShellCommand(command, false);
    if (exitCode != 0) {
      System.err.println("failed to copy statediff");
      return "null";
    }

    // archive the statediff into statediffZipPath
    ZipFiles.zipDirectory(new File(statediffDirPath), statediffZipPath);

    // convert the archive into String
    try {
      byte[] statediffBytes = Files.readAllBytes(Path.of(statediffZipPath));
      return String.format(
          "xdn:statediff:%s:%s",
          this.myNodeId, new String(statediffBytes, StandardCharsets.ISO_8859_1));
    } catch (IOException e) {
      e.printStackTrace();
      return null;
    }
  }

  private String captureStatediffWithFuse(XdnServiceProperties properties) {
    try {
      SocketChannel fsConn = fsSocketConnection.get(properties.serviceName);

      // send get statediff command (g) to the filesystem
      fsConn.write(ByteBuffer.wrap("g\n".getBytes()));

      // wait for response indicating the size of the statediff
      ByteBuffer sizeBuffer = ByteBuffer.allocate(8);
      sizeBuffer.order(ByteOrder.LITTLE_ENDIAN);
      sizeBuffer.clear();
      System.out.println(">> reading response ...");
      int numRead = fsConn.read(sizeBuffer);
      if (numRead < 8) {
        System.err.println("failed to read size of the statediff");
        return null;
      }
      long statediffSize = sizeBuffer.getLong(0);
      System.out.println(">> statediff size=" + statediffSize);

      // read all the statediff
      ByteBuffer statediffBuffer = ByteBuffer.allocate((int) statediffSize);
      numRead = 0;
      while (numRead < statediffSize) {
        numRead += fsConn.read(statediffBuffer);
      }
      System.out.println("complete reading statediff ...");

      return String.format(
          "xdn:statediff:%s:%s",
          this.myNodeId, new String(statediffBuffer.array(), StandardCharsets.ISO_8859_1));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void createXDNStatediffDirIfNotExist() {
    try {
      String xdnDirPath = "/tmp/xdn";
      String xdnStateDirPath = "/tmp/xdn/state";
      Files.createDirectories(Paths.get(xdnDirPath));
      Files.createDirectories(Paths.get(xdnStateDirPath));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    try {
      String statediffDirPath = "/tmp/xdn/statediff";
      Files.createDirectories(Paths.get(statediffDirPath));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    try {
      String statediffDirPath = "/tmp/xdn/zip";
      Files.createDirectories(Paths.get(statediffDirPath));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Retrieves docker container IDs for all components in the service by inspecting each known
   * container name.
   */
  public List<String> getContainerIds(String serviceName) {
    ServiceInstance service = services.get(serviceName);
    if (service == null) {
      return null;
    }

    List<String> containerIds = new ArrayList<>(service.containerNames.size());
    for (String containerName : service.containerNames) {
      ProcessBuilder pb =
          new ProcessBuilder(
              "docker", "container", "inspect", "--format", "{{.Id}}", containerName);
      pb.redirectErrorStream(true);
      try {
        Process process = pb.start();
        String output;
        try (InputStream inputStream = process.getInputStream()) {
          output = new String(inputStream.readAllBytes(), StandardCharsets.ISO_8859_1).trim();
        }
        int exitCode = process.waitFor();
        if (exitCode == 0 && !output.isEmpty()) {
          containerIds.add(output);
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }
    return containerIds;
  }

  /**
   * Get human readable uptime duration for all components in the service.
   *
   * @param serviceName Name of the service to get container uptimes for
   * @return List of container uptime durations (e.g. "5 minutes ago", "3 days ago"), or null if
   *     service not found
   */
  public List<String> getContainerCreatedAtInfo(String serviceName) {
    ServiceInstance service = services.get(serviceName);
    if (service == null) {
      return null;
    }

    List<String> createdAtInfo = new ArrayList<>(service.containerNames.size());
    for (String containerName : service.containerNames) {
      ProcessBuilder pb =
          new ProcessBuilder(
              "docker", "container", "inspect", "--format", "{{.State.StartedAt}}", containerName);
      pb.redirectErrorStream(true);
      try {
        Process process = pb.start();
        String output;
        try (InputStream inputStream = process.getInputStream()) {
          output = new String(inputStream.readAllBytes(), StandardCharsets.ISO_8859_1).trim();
        }
        int exitCode = process.waitFor();
        if (exitCode == 0 && !output.isEmpty()) {
          // Parse the ISO 8601 timestamp and convert to human readable format
          try {
            Instant startedAt = Instant.parse(output);
            Duration duration = Duration.between(startedAt, Instant.now());

            // Format duration in human readable form
            String humanReadable;
            if (duration.toDays() > 365) {
              long years = duration.toDays() / 365;
              humanReadable = years + (years == 1 ? " year" : " years") + " ago";
            } else if (duration.toDays() > 30) {
              long months = duration.toDays() / 30;
              humanReadable = months + (months == 1 ? " month" : " months") + " ago";
            } else if (duration.toDays() > 0) {
              long days = duration.toDays();
              humanReadable = days + (days == 1 ? " day" : " days") + " ago";
            } else if (duration.toHours() > 0) {
              long hours = duration.toHours();
              humanReadable = hours + (hours == 1 ? " hour" : " hours") + " ago";
            } else if (duration.toMinutes() > 0) {
              long minutes = duration.toMinutes();
              humanReadable = minutes + (minutes == 1 ? " minute" : " minutes") + " ago";
            } else {
              long seconds = duration.getSeconds();
              humanReadable = seconds + (seconds == 1 ? " second" : " seconds") + " ago";
            }
            createdAtInfo.add(humanReadable);
          } catch (DateTimeParseException e) {
            // If parsing fails, just add the original timestamp
            createdAtInfo.add(output);
          }
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }
    return createdAtInfo;
  }

  /**
   * Get container status for all components in the service.
   *
   * @param serviceName Name of the service to get container status for
   * @return List of container status strings (e.g. "running", "exited", "created"), or null if
   *     service not found
   */
  public List<String> getContainerStatus(String serviceName) {
    ServiceInstance service = services.get(serviceName);
    if (service == null) {
      return null;
    }

    List<String> statusInfo = new ArrayList<>(service.containerNames.size());
    for (String containerName : service.containerNames) {
      ProcessBuilder pb =
          new ProcessBuilder(
              "docker", "container", "inspect", "--format", "{{.State.Status}}", containerName);
      pb.redirectErrorStream(true);
      try {
        Process process = pb.start();
        String output;
        try (InputStream inputStream = process.getInputStream()) {
          output = new String(inputStream.readAllBytes(), StandardCharsets.ISO_8859_1).trim();
        }
        int exitCode = process.waitFor();
        if (exitCode == 0 && !output.isEmpty()) {
          statusInfo.add(output);
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }
    return statusInfo;
  }

  public ServiceInstance getServiceInstance(String serviceName) {
    return services.get(serviceName);
  }

  /**********************************************************************************************
   *             Begin implementation methods for BackupableApplication interface               *
   *********************************************************************************************/

  @Override
  public byte[] captureStatediff(String serviceName) {
    long startCaptureTimeNs = System.nanoTime();
    int currentPlacementEpoch = this.getEpoch(serviceName);

    // Guard: skip captureStateDiff if service initialization is not yet complete.
    // For non-deterministic services (e.g., MySQL+WordPress), ~213MB of init data
    // accumulates in the fuselog buffer until initContainerSync drains it.  If
    // captureStateDiff is called before that, the 5-second payload timeout fires,
    // leaving fuselog stuck in write_all and the socket protocol desynchronized.
    // Also guard when svc == null (preInitialization not called yet) to prevent
    // downstream AssertionError in FuselogStateDiffRecorder.
    Map<Integer, ServiceInstance> epochs = this.serviceInstances.get(serviceName);
    ServiceInstance svc = (epochs != null) ? epochs.get(currentPlacementEpoch) : null;
    if (svc == null || !svc.initializationSucceed) {
      logger.log(
          Level.WARNING,
          "{0}:{1} captureStatediff skipped: {2} epoch={3} init not yet complete (svc={4})",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            currentPlacementEpoch,
            svc
          });
      return null;
    }

    byte[] stateDiff = stateDiffRecorder.captureStateDiff(serviceName, currentPlacementEpoch);
    if (stateDiff == null) {
      logger.log(
          Level.WARNING,
          "{0}:{1} - recorder returned null for service={2} epoch={3}, treating as empty diff",
          new Object[] {
            this.myNodeId, this.getClass().getSimpleName(), serviceName, currentPlacementEpoch
          });
      return null;
    }
    long endCaptureTimeNs = System.nanoTime();

    logger.log(
        Level.FINE,
        "{0}:{1} - capture stateDiff within {2}ms, size={3}bytes service={4}",
        new Object[] {
          this.myNodeId,
          this.getClass().getSimpleName(),
          (endCaptureTimeNs - startCaptureTimeNs) / 1_000_000.0,
          stateDiff.length,
          serviceName
        });

    return stateDiff;
  }

  @Override
  public boolean applyStatediff(String serviceName, byte[] statediff) {
    ServiceInstance service = services.get(serviceName);
    if (service == null) {
      throw new RuntimeException("unknown service " + serviceName);
    }

    // Skip if the stateDiff is null or empty (primary's captureStatediff was skipped).
    if (statediff == null || statediff.length == 0) {
      return true;
    }

    // apply the stateDiff
    Integer currentPlacementEpoch = this.getEpoch(serviceName);
    assert currentPlacementEpoch != null;
    boolean isApplySuccess =
        stateDiffRecorder.applyStateDiff(serviceName, currentPlacementEpoch, statediff);
    if (!isApplySuccess) {
      throw new RuntimeException("failed to apply stateDiff");
    }

    // restart the container
    if (IS_RESTART_UPON_STATE_DIFF_APPLY) {
      String restartCommand =
          String.format("docker container restart %s", service.statefulContainer);
      int exitCode = runShellCommand(restartCommand, true);
      if (exitCode != 0) {
        System.err.println("Fail to restart the container with exit code " + exitCode);
        return false;
      }
    }

    return true;
  }

  // ==================== CheckpointableApplication (eventual consistency) ====================
  // Whole-state checkpoint capture/restore used by LazyReplicaCoordinator's frontier-based
  // anti-entropy. Capture archives the recorder's state directory of the LIVE service (the
  // coordinator excludes writes while capturing, and CSM crash-consistency covers snapshots
  // taken at request boundaries). Restore stops the containers, replaces the state directory,
  // restarts the containers, and waits until the service answers HTTP again, because
  // execute() silently no-ops while the container is unreachable.

  @Override
  public byte[] captureCheckpoint(String serviceName) {
    String tarPath = this.captureCheckpointTar(serviceName);
    if (tarPath == null) return null;
    try {
      return Files.readAllBytes(Paths.get(tarPath));
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to read captured checkpoint of " + serviceName, e);
      return null;
    }
  }

  @Override
  public String captureCheckpointHandle(String serviceName) {
    String tarPath = this.captureCheckpointTar(serviceName);
    if (tarPath == null) return null;
    return this.largeCheckpointer.createCheckpointHandle(this.myNodeId, tarPath);
  }

  @Override
  public boolean applyCheckpoint(String serviceName, byte[] checkpoint) {
    if (checkpoint == null || checkpoint.length == 0) return false;
    String tarPath =
        String.format("/tmp/xdn/eventual/%s/%s/rcv_ckpt.tar", this.myNodeId, serviceName);
    try {
      Files.createDirectories(Paths.get(tarPath).getParent());
      Files.write(
          Paths.get(tarPath),
          checkpoint,
          StandardOpenOption.CREATE,
          StandardOpenOption.TRUNCATE_EXISTING,
          StandardOpenOption.DSYNC);
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to persist received checkpoint of " + serviceName, e);
      return false;
    }
    return this.restoreServiceFromCheckpointTar(serviceName, tarPath);
  }

  @Override
  public boolean applyCheckpointHandle(String serviceName, String handle) {
    if (handle == null || handle.isEmpty()) return false;
    String tarPath =
        String.format("/tmp/xdn/eventual/%s/%s/rcv_ckpt.tar", this.myNodeId, serviceName);
    try {
      Files.createDirectories(Paths.get(tarPath).getParent());
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to prepare checkpoint dir of " + serviceName, e);
      return false;
    }
    String fetchedTarPath = LargeCheckpointer.restoreCheckpointHandle(handle, tarPath);
    if (fetchedTarPath == null) {
      logger.log(Level.SEVERE, "Failed to fetch checkpoint handle of " + serviceName);
      return false;
    }
    return this.restoreServiceFromCheckpointTar(serviceName, tarPath);
  }

  @Override
  public byte[] getStateDigest(String serviceName) {
    Integer epoch = this.getEpoch(serviceName);
    if (epoch == null) return null;
    Path mountDir = Paths.get(stateDiffRecorder.getTargetDirectory(serviceName, epoch));
    if (!Files.isDirectory(mountDir)) return null;
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      List<Path> paths;
      try (var walked = Files.walk(mountDir)) {
        paths =
            walked
                .sorted(Comparator.comparing(p -> mountDir.relativize(p).toString()))
                .collect(Collectors.toList());
      }
      for (Path path : paths) {
        String relative = mountDir.relativize(path).toString();
        if (relative.isEmpty()) continue;
        digest.update(relative.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) 0);
        if (Files.isRegularFile(path)) {
          digest.update(Files.readAllBytes(path));
        }
      }
      return digest.digest();
    } catch (NoSuchAlgorithmException | IOException e) {
      logger.log(Level.WARNING, "Failed to compute state digest of " + serviceName, e);
      return null;
    }
  }

  /** Archives the current state directory of the service; returns the tar path or null. */
  private String captureCheckpointTar(String serviceName) {
    Integer epoch = this.getEpoch(serviceName);
    ServiceInstance service = this.services.get(serviceName);
    if (epoch == null || service == null) {
      logger.log(Level.WARNING, "Ignoring checkpoint capture for unknown service=" + serviceName);
      return null;
    }

    String captureDirPath =
        String.format("/tmp/xdn/eventual/%s/%s/cap/", this.myNodeId, serviceName);
    int code = Shell.runCommand(String.format("rm -rf %s", captureDirPath), true);
    assert code == 0;
    code = Shell.runCommand(String.format("mkdir -p %s", captureDirPath), true);
    assert code == 0;

    // Copy the state with rsync (see captureContainerizedServiceFinalState for why rsync
    // and not `cp -a`), retrying since the service may be mutating background files.
    String mountDir = stateDiffRecorder.getTargetDirectory(serviceName, epoch);
    String copyCommand = String.format("rsync -a %s %s", mountDir, captureDirPath);
    int attempts = 0;
    while (true) {
      if (++attempts >= 10) {
        logger.log(
            Level.WARNING,
            "{0}:{1} rsync failed to capture checkpoint of {2} after {3} attempts",
            new Object[] {
              this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName, attempts
            });
        return null;
      }
      int exitCode = Shell.runCommand(copyCommand, true);
      if (exitCode == 0) break;
    }

    String tarPath = String.format("/tmp/xdn/eventual/%s/%s/ckpt.tar", this.myNodeId, serviceName);
    code = Shell.runCommand(String.format("rm -f %s", tarPath), true);
    assert code == 0;
    ZipFiles.zipDirectory(new File(captureDirPath), tarPath);
    return tarPath;
  }

  /** Stops the service, replaces its state directory with the tar contents, restarts it. */
  private boolean restoreServiceFromCheckpointTar(String serviceName, String tarPath) {
    Integer epoch = this.getEpoch(serviceName);
    ServiceInstance service = this.services.get(serviceName);
    if (epoch == null || service == null) {
      logger.log(Level.WARNING, "Ignoring checkpoint restore for unknown service=" + serviceName);
      return false;
    }

    // Stop the containers; app memory caches (e.g., database page caches) make an
    // in-place file overwrite of a running service unsafe.
    if (service.composeFilePath != null) {
      boolean isStopped =
          DockerComposeManager.composeStop(service.composeFilePath, service.composeProjectName);
      if (!isStopped) {
        logger.log(Level.SEVERE, "Failed to stop compose project of " + serviceName);
        return false;
      }
    } else {
      for (String containerName : service.containerNames) {
        int exitCode =
            runShellCommand(String.format("docker container stop %s", containerName), true);
        if (exitCode != 0 && exitCode != 1) {
          logger.log(Level.SEVERE, "Failed to stop container " + containerName);
          return false;
        }
      }
    }

    // Replace the state directory with the checkpoint contents.
    String mountDir = stateDiffRecorder.getTargetDirectory(serviceName, epoch);
    int code = Shell.runCommand(String.format("rm -rf %s", mountDir), true);
    assert code == 0;
    code = Shell.runCommand(String.format("mkdir -p %s", mountDir), true);
    assert code == 0;
    ZipFiles.unzip(tarPath, mountDir);

    // Restart the containers; docker preserves port bindings across stop/start.
    if (service.composeFilePath != null) {
      boolean isStarted =
          DockerComposeManager.composeUp(service.composeFilePath, service.composeProjectName);
      if (!isStarted) {
        logger.log(Level.SEVERE, "Failed to restart compose project of " + serviceName);
        return false;
      }
    } else {
      for (String containerName : service.containerNames) {
        int exitCode = runShellCommand(String.format("docker start %s", containerName), true);
        if (exitCode != 0) {
          logger.log(Level.SEVERE, "Failed to restart container " + containerName);
          return false;
        }
      }
    }

    // Wait until the service answers HTTP again: execute() returns true with a null
    // response while the container is unreachable, which would silently drop the
    // coordinator's own-write re-application after this restore.
    Integer httpPort = this.activeServicePorts.get(serviceName);
    if (httpPort == null) httpPort = service.allocatedHttpPort;
    if (waitForHttpReadiness(httpPort, 30_000)) {
      return true;
    }
    logger.log(
        Level.SEVERE, "Service " + serviceName + " did not become ready after checkpoint restore");
    return false;
  }

  /**
   * Polls the entry port until the service behind it proves it is alive, or the timeout elapses.
   *
   * <p>A TCP accept alone does not count: Docker Desktop's port forwarder accepts connections on a
   * published port even while nothing is bound inside the container. But requiring an HTTP response
   * is too strict for cluster services speaking binary protocols (Redis RESP, MySQL, Cassandra
   * CQL), which can never satisfy an HTTP probe and would burn the full gate plus a needless heal
   * restart. So the probe sends a CRLF pair and accepts <em>any bytes back or an orderly close</em>
   * as proof of life: an HTTP server answers 400, Redis answers -ERR, MySQL sends its greeting
   * unprompted, Cassandra closes the bad frame -- while a dead forward hangs silently and an
   * unbound Linux port refuses outright.
   */
  private boolean waitForEntryPortReadiness(int port, long timeoutMs) {
    long deadline = System.currentTimeMillis() + timeoutMs;
    byte[] probe = "\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    while (System.currentTimeMillis() < deadline) {
      try (java.net.Socket s = new java.net.Socket()) {
        s.connect(new java.net.InetSocketAddress("127.0.0.1", port), 500);
        s.setSoTimeout(500);
        s.getOutputStream().write(probe);
        s.getOutputStream().flush();
        // Any byte, or an orderly EOF (-1), means something live handled the connection.
        s.getInputStream().read();
        return true;
      } catch (java.net.SocketTimeoutException e) {
        // Accepted but silent: a half-open forward. Keep polling.
      } catch (IOException e) {
        // Connection refused or reset before proof of life. Keep polling.
      }
      try {
        TimeUnit.MILLISECONDS.sleep(200);
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    return false;
  }

  /**
   * Polls {@code http://127.0.0.1:<httpPort>/} until any HTTP status is returned or the timeout
   * elapses. A TCP accept alone does not count: Docker Desktop's port forwarder accepts connections
   * on a published port even while nothing is bound inside the container yet, so only a completed
   * HTTP response proves the service is up. The short per-attempt read timeout is what makes the
   * poll converge instead of hanging on such half-open forwards.
   */
  private boolean waitForHttpReadiness(int httpPort, long timeoutMs) {
    long deadline = System.currentTimeMillis() + timeoutMs;
    while (System.currentTimeMillis() < deadline) {
      try {
        HttpURLConnection connection =
            (HttpURLConnection) new URL("http://127.0.0.1:" + httpPort + "/").openConnection();
        connection.setConnectTimeout(500);
        connection.setReadTimeout(500);
        connection.getResponseCode(); // any HTTP status means the service is up
        connection.disconnect();
        return true;
      } catch (IOException e) {
        try {
          TimeUnit.MILLISECONDS.sleep(200);
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
    }
    return false;
  }

  @Deprecated
  private boolean applyStatediffWithFuse(String serviceName, String statediff) {
    // TODO: when applying statediff the service need to be stopped/paused, the filesystem need to
    // be stopped.

    try {
      // gather the required service properties
      String containerName = String.format("%s.%s.xdn.io", serviceName, this.myNodeId);

      // store statediff into an external file
      runShellCommand("mkdir -p /tmp/xdn/fuselog/statediff/", false);
      String tempStatediffFilePath = String.format("/tmp/xdn/fuselog/statediff/%s", containerName);
      FileOutputStream outputStream = new FileOutputStream(tempStatediffFilePath);
      outputStream.write(statediff.getBytes(StandardCharsets.ISO_8859_1));
      outputStream.flush();
      outputStream.close();

      String stateDir = String.format("/tmp/xdn/fuselog/state/%s/", containerName);
      String applyCommand = String.format("%s %s", FUSELOG_APPLY_BIN_PATH, stateDir);
      Map<String, String> env = new HashMap<>();
      env.put("FUSELOG_STATEDIFF_FILE", tempStatediffFilePath);
      int errCode = runShellCommand(applyCommand, false, env);
      if (errCode != 0) {
        System.err.println("failed to apply statediff");
        return false;
      }

    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return true;
  }

  /**********************************************************************************************
   *             End of implementation methods for BackupableApplication interface              *
   *********************************************************************************************/

  @Override
  public void validateInitialState(String initialState) throws InvalidInitialStateException {
    String validInitialStatePrefix = ServiceProperty.XDN_INITIAL_STATE_PREFIX;

    // validate the prefix of the initialState
    if (!initialState.startsWith(validInitialStatePrefix)) {
      throw new InvalidInitialStateException(
          "Invalid prefix for the initial state, expecting " + validInitialStatePrefix);
    }

    // try to decode the initialState (without prefix), containing the service property encoded
    // as JSON data
    initialState = initialState.substring(validInitialStatePrefix.length());
    ServiceProperty property = null;
    try {
      property = ServiceProperty.createFromJsonString(initialState);
    } catch (JSONException e) {
      throw new InvalidInitialStateException(
          "Invalid initial state, expecting valid JSON data. Error: " + e.getMessage());
    }

    // try to validate all the provided container image names
    Set<String> containerNames = new HashSet<>();
    for (ServiceComponent c : property.getComponents()) {
      containerNames.add(c.getImageName());
    }
    for (String imageName : containerNames) {
      String command = String.format("docker pull %s", imageName);
      int errCode = Shell.runCommand(command, true);
      if (errCode != 0) {
        String exceptionMessage =
            String.format(
                "Unknown container image with name '%s'. Ensure the image is accessible "
                    + "at Docker Hub, our default container registry. An example of "
                    + "container available from Docker Hub is "
                    + "'fadhilkurnia/xdn-bookcatalog'. You can also use container from "
                    + "other registries (e.g., ghcr.io, quay.io, etc).",
                imageName);
        throw new InvalidInitialStateException(exceptionMessage);
      }
    }
  }

  /**********************************************************************************************
   *                  Begin implementation methods for Replicable interface                     *
   *********************************************************************************************/

  @Override
  public ReconfigurableRequest getStopRequest(String name, int epoch) {
    return new XdnStopRequest(name, epoch);
  }

  /**
   * Captures the final state of a containerized service at specific placement epoch, then put the
   * captured final state into a temporary archive at
   * /tmp/xdn/final/<nodeId>/<serviceName>/<epoch>/final_state.tar.
   *
   * @param serviceName name of the service which final state want to be captured.
   * @param epoch the placement epoch whose final state want to be captured.
   * @return true on success.
   */
  private boolean captureContainerizedServiceFinalState(String serviceName, int epoch) {
    String finalStateDirPath =
        String.format("/tmp/xdn/final_tmp/%s/%s/%d/", this.myNodeId, serviceName, epoch);

    // Validate the service instance
    Map<Integer, ServiceInstance> epochToInstanceMap = this.serviceInstances.get(serviceName);
    if (epochToInstanceMap == null) {
      Logger.getGlobal()
          .log(
              Level.WARNING,
              "Ignoring capture final state request for an unknown service with name="
                  + serviceName);
      return true;
    }
    ServiceInstance serviceInstance = epochToInstanceMap.get(epoch);
    if (serviceInstance == null) {
      Logger.getGlobal()
          .log(
              Level.WARNING,
              String.format(
                  "Ignoring capture final state request for an unknown " + "epoch=%d for name=%s",
                  epoch, serviceName));
      return true;
    }

    // Cluster services own their state via their own protocol — there is nothing for XDN to
    // capture as a blackbox tar, so skip the rsync+tar pipeline entirely.
    if (serviceInstance.property.isClusterManaged()) {
      logger.log(
          Level.FINE,
          "{0}:{1} skipping final-state capture for cluster service {2}:{3}",
          new Object[] {
            this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName, epoch
          });
      return true;
    }

    // Remove the previously captured final state, if any.
    String removeCommand = String.format("rm -rf %s", finalStateDirPath);
    int code = Shell.runCommand(removeCommand, true);
    assert code == 0;

    // Create the directory to store the final state.
    String createDirCommand = String.format("mkdir -p %s", finalStateDirPath);
    code = Shell.runCommand(createDirCommand, true);
    assert code == 0;

    // Copy the service state into the prepared directory. Use rsync (NOT `cp -a`):
    // hostMountDir ends in a slash, and `cp -a <dir>/ <existingDir>/` nests the
    // contents under an extra <dir> level (the dest already exists via mkdir -p
    // above), so the restored state lands at /app/data/e<epoch>/... instead of
    // /app/data/... and the app sees an empty state dir. rsync's trailing-slash
    // semantics ("copy the directory's CONTENTS") are well-defined and identical
    // across GNU/Linux and BSD/macOS, regardless of whether the dest exists.
    String hostMountDir = stateDiffRecorder.getTargetDirectory(serviceName, epoch);
    String stateCopyCommand = String.format("rsync -a %s %s", hostMountDir, finalStateDirPath);
    int count = 0;
    while (true) {
      if (++count >= 10) {
        logger.log(
            Level.WARNING,
            "{0}:{1} rsync failed to capture {2}:{3} final state after {4} iterations",
            new Object[] {
              this.myNodeId.toUpperCase(),
              this.getClass().getSimpleName(),
              serviceName,
              epoch,
              count
            });
        break;
      }

      logger.log(
          Level.INFO,
          ">>>>>>>>>> {0}:{1} begin running rsync to copy {2}:{3} final state to {4}",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            epoch,
            finalStateDirPath
          });

      int exitCode = Shell.runCommand(stateCopyCommand, true);
      if (exitCode == 0) break;
    }

    // Archive the final state into a tar file
    String finalStateTarDirPath =
        String.format("/tmp/xdn/final/%s/%s/%d/", this.myNodeId, serviceName, epoch);
    String removeTarDirCommand = String.format("rm -rf %s", finalStateTarDirPath);
    code = Shell.runCommand(removeTarDirCommand, true);
    assert code == 0;
    String createTarDirCommand = String.format("mkdir -p %s", finalStateTarDirPath);
    code = Shell.runCommand(createTarDirCommand, true);
    assert code == 0;
    String finalStateTarFilePath = finalStateTarDirPath + "final_state.tar";
    ZipFiles.zipDirectory(new File(finalStateDirPath), finalStateTarFilePath);

    logger.log(
        Level.FINE,
        "{0}:{1} successfully stored {2}:{3} final state in {4}",
        new Object[] {
          this.myNodeId.toUpperCase(),
          this.getClass().getSimpleName(),
          serviceName,
          epoch,
          finalStateTarFilePath
        });

    return true;
  }

  @Override
  public String getFinalState(String name, int epoch) {
    // TODO: validate whether this works with PrimaryBackup or not
    System.out.println(
        ">>> "
            + this.myNodeId
            + ":XdnGigapaxosApp - getFinalState name="
            + name
            + " epoch="
            + epoch);

    // Cluster services: the payload is the epoch's property (with its ordinal map) plus a token.
    // Answer from the per-epoch record so a survivor that already adopted its instance into a
    // newer epoch still serves a joiner asking for the old one.
    Map<Integer, String> clusterProps = this.clusterEpochProperties.get(name);
    if (clusterProps != null && clusterProps.get(epoch) != null) {
      return String.format(
          "%s%d::%s::cluster",
          ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX, epoch, clusterProps.get(epoch));
    }

    // Validate the service instance
    Map<Integer, ServiceInstance> epochToInstanceMap = this.serviceInstances.get(name);
    if (epochToInstanceMap == null) {
      Logger.getGlobal()
          .log(
              Level.WARNING,
              "Ignoring capture final state request for an unknown service with name=" + name);
      return null;
    }
    ServiceInstance serviceInstance = epochToInstanceMap.get(epoch);
    if (serviceInstance == null) {
      Logger.getGlobal()
          .log(
              Level.WARNING,
              String.format(
                  "Ignoring capture final state request for an unknown " + "epoch=%d for name=%s",
                  epoch, name));
      return null;
    }

    // Cluster services carry no blackbox state in the epoch payload -- the joiner pulls the
    // departing member's data dir directly (pullClusterMemberState). What the payload MUST
    // carry is the service property with this epoch's ordinal map, plus a non-empty state
    // token so the "xdn:final:<epoch>::<property>::<state>" split stays 3-way.
    if (serviceInstance.property.isClusterManaged()) {
      return String.format(
          "%s%d::%s::cluster",
          ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX,
          epoch,
          serviceInstance.property.toJsonString());
    }

    // Check if the final state is already captured previously
    String finalStatePath =
        String.format("/tmp/xdn/final/%s/%s/%d/final_state.tar", this.myNodeId, name, epoch);
    File finalStateArchive = new File(finalStatePath);
    if (!finalStateArchive.exists()) {
      boolean isCaptureSuccess = this.captureContainerizedServiceFinalState(name, epoch);
      assert isCaptureSuccess;
    }

    // Equivalent to 500 Kb
    int maxBytes = 62500;
    String finalStatePrefix =
        String.format("%s%d:", ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX, epoch);
    if (finalStateArchive.length() <= maxBytes) {
      // Convert the final state archive into String
      // Read the archive and convert into string
      byte[] finalStateBytes = null;
      try {
        finalStateBytes = Files.readAllBytes(Paths.get(finalStatePath));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }

      // combine the prefix with the actual final state
      // format: xdn:final:<epoch>::<serviceProperty>::<finalState>
      return String.format(
          "%s:%s::%s",
          finalStatePrefix,
          serviceInstance.property.toJsonString(),
          Base64.getEncoder().encodeToString(finalStateBytes));
    } else {
      // send directory path.
      String finalStateUrl =
          this.largeCheckpointer.createCheckpointHandle(this.myNodeId, finalStatePath);

      // format: xdn:final:<epoch>::<serviceProperty>::url:<finalStateUrl>
      return String.format(
          "%s:%s::url:%s",
          finalStatePrefix, serviceInstance.property.toJsonString(), finalStateUrl);
    }
  }

  @Override
  public void putInitialState(String name, int epoch, String state) {
    var exceptionMessage =
        String.format(
            "XDNGigapaxosApp.putInitialState is unimplemented, serviceName=%s epoch=%d state=%s",
            name, epoch, state);
    throw new RuntimeException(exceptionMessage);
  }

  @Override
  public boolean deleteFinalState(String name, int epoch) {
    System.out.println(
        ">> XdnGigapaxosApp:"
            + this.myNodeId
            + " -- deleteFinalState(name="
            + name
            + ",epoch="
            + epoch
            + ")");
    return this.deleteContainerizedServiceInstance(name, epoch);
  }

  @Override
  public Integer getEpoch(String name) {
    assert name != null && !name.isEmpty();
    Integer currentPlacementEpoch = this.servicePlacementEpoch.get(name);
    return currentPlacementEpoch;
  }

  /**
   * True iff this node currently hosts a service instance for the given service (any epoch). A
   * reconfiguration drop removes the instance from {@code serviceInstances}
   * (deleteContainerizedServiceInstance), so a node dropped from the placement returns false here
   * even while its PB role bookkeeping is momentarily stale. Used to keep role queries honest.
   */
  public boolean hostsService(String serviceName) {
    Map<Integer, ServiceInstance> instances = this.serviceInstances.get(serviceName);
    return instances != null && !instances.isEmpty();
  }

  /**
   * True when this node's instance of a cluster service is live and serving locally: it exists, its
   * initialization (container start + entry-port readiness) completed, and it has not been handed
   * off to another node. A joiner mid-handoff and a departing node both return false, so the
   * frontend proxies their clients to a live replica instead of forwarding into a dead port.
   */
  public boolean isClusterMemberServing(String serviceName) {
    if (this.clusterForwardTargets.containsKey(serviceName)) return false;
    Integer epoch = this.servicePlacementEpoch.get(serviceName);
    Map<Integer, ServiceInstance> epochs = this.serviceInstances.get(serviceName);
    ServiceInstance instance = (epoch != null && epochs != null) ? epochs.get(epoch) : null;
    if (instance == null
        || !instance.property.isClusterManaged()
        || !Boolean.TRUE.equals(instance.initializationSucceed)) {
      return false;
    }
    // A member that just (re)started answers on its port before it has re-established contact
    // with the cluster leader; keep proxying its clients to live replicas for a short grace.
    long grace = Config.getGlobalLong(ReconfigurationConfig.RC.XDN_CLUSTER_JOINER_GRACE_MS);
    return instance.clusterServingSinceMs == 0
        || System.currentTimeMillis() - instance.clusterServingSinceMs >= grace;
  }

  /**
   * Milliseconds this node's member of a cluster service has been serving locally (its container
   * started and the entry port answered), or -1 when it is not serving: no instance, a joiner still
   * mid-handoff, or a departed member whose clients are forwarded elsewhere. The reconfigurator
   * reads this through replica-info before it moves the next member.
   */
  public long getClusterServingForMs(String serviceName) {
    if (this.clusterForwardTargets.containsKey(serviceName)) return -1;
    Integer epoch = this.servicePlacementEpoch.get(serviceName);
    Map<Integer, ServiceInstance> epochs = this.serviceInstances.get(serviceName);
    ServiceInstance instance = (epoch != null && epochs != null) ? epochs.get(epoch) : null;
    if (instance == null
        || !instance.property.isClusterManaged()
        || !Boolean.TRUE.equals(instance.initializationSucceed)) {
      return -1;
    }
    return instance.clusterServingSinceMs == 0
        ? Long.MAX_VALUE / 2
        : Math.max(0, System.currentTimeMillis() - instance.clusterServingSinceMs);
  }

  /** True when this node hosts {@code serviceName} as a cluster-mode service (any state). */
  public boolean hostsClusterService(String serviceName) {
    Map<Integer, ServiceInstance> epochs = this.serviceInstances.get(serviceName);
    if (epochs == null) return false;
    for (ServiceInstance i : epochs.values()) if (i.property.isClusterManaged()) return true;
    return false;
  }

  /**
   * Returns this replica's bandwidth edge snapshot for a profiled cluster service, or null when the
   * service is not profiled (tracer disabled, probe failed, or not cluster-managed).
   */
  public org.json.JSONObject getBandwidthSnapshot(String serviceName) {
    return this.bandwidthProfiler.snapshot(serviceName);
  }

  /**
   * The overlay name ({@code replica-N}) of this node's member of a cluster-mode service, or null
   * when this node hosts no such member.
   */
  public String getClusterReplicaName(String serviceName) {
    ServiceInstance service = this.services.get(serviceName);
    Map<String, Integer> ordinals = service != null ? service.property.getOrdinalMap() : null;
    if (ordinals == null) {
      return null;
    }
    for (Map.Entry<String, Integer> e : ordinals.entrySet()) {
      if (e.getKey().equalsIgnoreCase(this.myNodeId)) {
        return "replica-" + e.getValue();
      }
    }
    return null;
  }

  /** This node's latency perturber for cluster-mode services (see {@link XdnLatencyPerturber}). */
  public XdnLatencyPerturber getLatencyPerturber() {
    return this.latencyPerturber;
  }

  /**********************************************************************************************
   *                   End implementation methods for Replicable interface                      *
   *********************************************************************************************/

  /**********************************************************************************************
   *                                  Begin utility methods                                     *
   *********************************************************************************************/

  private boolean startContainer(
      String imageName,
      String containerName,
      String networkName,
      String hostName,
      Integer exposedPort,
      Integer publishedPort,
      Integer allocatedHttpPort,
      String mountDirSource,
      String mountDirTarget,
      Map<String, String> env) {

    String publishPortSubCmd = "";
    if (publishedPort != null && allocatedHttpPort != null) {
      publishPortSubCmd = String.format("--publish=%d:%d", allocatedHttpPort, publishedPort);
    }
    if (publishedPort != null && allocatedHttpPort == null) {
      publishPortSubCmd = String.format("--publish=%d:%d", publishedPort, publishedPort);
    }

    // Note that the exposed port will be ignored if there is published port
    String exposePortSubCmd = "";
    if (exposedPort != null && publishPortSubCmd.isEmpty()) {
      exposePortSubCmd = String.format("--expose=%d", exposedPort);
    }

    String mountSubCmd = "";
    if (mountDirSource != null
        && !mountDirSource.isEmpty()
        && mountDirTarget != null
        && !mountDirTarget.isEmpty()) {
      mountSubCmd = String.format("type=bind,source=%s,target=%s", mountDirSource, mountDirTarget);
    }

    String userSubCmd = "";
    int uid = Utils.getUid();
    int gid = Utils.getGid();

    // Run with arbitrary user if the container is stateful
    // Only been tested on PostgreSQL, MySQL, MariaDb
    // --cap-add is for MySQL reconfiguration to allow it to handle errors silently
    if (uid != 0 && mountDirTarget != null && !mountDirTarget.isEmpty()) {
      userSubCmd =
          String.format("-v /etc/passwd:/etc/passwd:ro --user=%d:%d --cap-add=sys_nice", uid, gid);
    }

    String clearCommand = String.format("docker container rm --force %s", containerName);
    Shell.runCommand(clearCommand, true);

    List<String> startCommand = new ArrayList<>();
    startCommand.add("docker");
    startCommand.add("run");
    startCommand.add("-d");
    startCommand.add("--restart");
    startCommand.add("unless-stopped");
    startCommand.add("--name=" + containerName);
    startCommand.add("--hostname=" + hostName);
    startCommand.add("--network=" + networkName);
    if (!publishPortSubCmd.isEmpty()) {
      startCommand.add(publishPortSubCmd);
    }
    if (!exposePortSubCmd.isEmpty()) {
      startCommand.add(exposePortSubCmd);
    }
    if (!mountSubCmd.isEmpty()) {
      startCommand.add("--mount");
      startCommand.add(mountSubCmd);
    }
    if (env != null) {
      for (Map.Entry<String, String> keyVal : env.entrySet()) {
        startCommand.add("--env");
        startCommand.add(keyVal.getKey() + "=" + keyVal.getValue());
      }
    }
    if (!userSubCmd.isEmpty()) {
      for (String token : userSubCmd.split("\\s+")) {
        if (!token.isEmpty()) {
          startCommand.add(token);
        }
      }
    }
    startCommand.add(imageName);
    int exitCode = Shell.runCommand(startCommand, false);
    if (exitCode != 0) {
      throw new RuntimeException(
          String.format(
              "%s:%s failed to start container %s",
              this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), containerName));
    }

    logger.log(
        Level.INFO,
        "{0}:{1} - {2} docker instance started",
        new Object[] {this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), containerName});

    return true;
  }

  /**
   * Starts a cluster-mode container dual-homed on the default bridge and the swarm overlay network,
   * reachable by peers under its stable {@code replica-<ordinal>} overlay alias.
   *
   * <p>Dual-homing serves each path with the network that can actually carry it: the HTTP entry
   * port is {@code --publish}ed via the <em>bridge</em>, so the local XDN frontend can forward to
   * {@code 127.0.0.1:<allocatedHttpPort>} on every platform (Docker Desktop on macOS cannot route
   * published ports of a {@code docker run} container attached only to an overlay — the classic
   * publish path needs a bridge interface, and the routing mesh only serves swarm services);
   * cluster-internal peer traffic rides the <em>overlay</em> via Docker's embedded DNS (e.g. {@code
   * replica-2:2380}), which is what spans hosts. The peer port is never published.
   *
   * <p>The container is {@code docker create}d on the default bridge, the overlay is attached with
   * the {@code replica-<ordinal>} alias, and only then is it started — both networks are in place
   * before the process's first instruction (a {@code run}-then-{@code connect} sequence would race
   * the entrypoint). Bridge must be the create-time network: Docker Desktop programs the host port
   * forward against it, and both the initial wire-up and the restart heal below are unreliable when
   * the container was created on the overlay.
   *
   * <p>The container's {@code --hostname} is deliberately the <em>container name</em>, not the
   * replica alias: Docker maps the hostname in {@code /etc/hosts} to the create-time network's IP,
   * and an {@code /etc/hosts} entry would shadow the overlay alias in DNS. Services that bind the
   * address their own name resolves to (e.g. MySQL Group Replication's XCom via {@code
   * group_replication_local_address = replica-N:port}) must get the overlay IP peers actually dial.
   * With the hostname decoupled, {@code replica-N} resolves — from every replica, including its own
   * container — through Docker's embedded DNS to the overlay IP.
   *
   * <p>This is intentionally a separate method from the regular {@link #startContainer} so the
   * cluster path stays focused on a single component, with no statediff plumbing or healthcheck
   * dependencies.
   */
  private boolean startClusterContainer(
      String imageName,
      String containerName,
      String overlayNetwork,
      String replicaName,
      Integer entryPort,
      int allocatedHttpPort,
      String mountDirSource,
      String mountDirTarget,
      Map<String, String> env) {
    return startClusterContainer(
        imageName,
        containerName,
        overlayNetwork,
        replicaName,
        entryPort,
        allocatedHttpPort,
        mountDirSource,
        mountDirTarget,
        env,
        null);
  }

  /**
   * As above; {@code pinnedOverlayIp} (may be null) is the overlay address a relocated member had
   * at its previous node, requested via {@code --ip} so address-identified protocols see the same
   * endpoint. If Docker refuses (address not released yet), the attach is retried without it.
   */
  private boolean startClusterContainer(
      String imageName,
      String containerName,
      String overlayNetwork,
      String replicaName,
      Integer entryPort,
      int allocatedHttpPort,
      String mountDirSource,
      String mountDirTarget,
      Map<String, String> env,
      String pinnedOverlayIp) {

    Shell.runCommand("docker container rm --force " + containerName, true);

    // Pre-create the bind-mount source: Linux dockerd would auto-create a missing source
    // (as root, breaking the --user mapping below), and Docker Desktop refuses outright
    // ("bind source path does not exist") — worse, Docker Desktop caches that failed
    // lookup, so the source must exist before the daemon ever sees the path.
    if (mountDirSource != null && !mountDirSource.isEmpty()) {
      try {
        Files.createDirectories(Paths.get(mountDirSource));
      } catch (IOException e) {
        logger.log(
            Level.SEVERE,
            "{0}:{1} failed to create bind-mount source {2}: {3}",
            new Object[] {
              this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), mountDirSource, e
            });
        return false;
      }
    }

    // Create on the default bridge (where the host port forward is reliable); the overlay
    // carrying the replica alias is attached below, before the container starts. The hostname
    // is the container name so the replica alias never lands in /etc/hosts (see javadoc).
    List<String> cmd = new ArrayList<>();
    cmd.add("docker");
    cmd.add("create");
    cmd.add("--restart");
    cmd.add("unless-stopped");
    cmd.add("--name=" + containerName);
    cmd.add("--hostname=" + containerName);
    if (entryPort != null) {
      cmd.add(String.format("--publish=%d:%d", allocatedHttpPort, entryPort));
    }
    if (mountDirSource != null && !mountDirSource.isEmpty() && mountDirTarget != null) {
      cmd.add("--mount");
      cmd.add(String.format("type=bind,source=%s,target=%s", mountDirSource, mountDirTarget));
    }
    if (env != null) {
      for (Map.Entry<String, String> e : env.entrySet()) {
        cmd.add("--env");
        cmd.add(e.getKey() + "=" + e.getValue());
      }
    }
    int uid = Utils.getUid();
    int gid = Utils.getGid();
    if (uid != 0 && mountDirTarget != null && !mountDirTarget.isEmpty()) {
      cmd.add("-v");
      cmd.add("/etc/passwd:/etc/passwd:ro");
      cmd.add(String.format("--user=%d:%d", uid, gid));
      cmd.add("--cap-add=sys_nice");
    }
    cmd.add(imageName);

    int exitCode = Shell.runCommand(cmd, false);
    if (exitCode != 0) {
      logger.log(
          Level.SEVERE,
          "{0}:{1} failed to create cluster container {2}",
          new Object[] {
            this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), containerName
          });
      return false;
    }

    // Attach the overlay with the stable replica alias before the process starts (and, on
    // relocation, with the member's previous overlay IP when it can be pinned).
    String connectCommand =
        String.format(
            "docker network connect --alias %s %s %s", replicaName, overlayNetwork, containerName);
    if (pinnedOverlayIp != null && !pinnedOverlayIp.isEmpty()) {
      String pinned =
          String.format(
              "docker network connect --alias %s --ip %s %s %s",
              replicaName, pinnedOverlayIp, overlayNetwork, containerName);
      exitCode = Shell.runCommand(pinned, false);
      if (exitCode == 0) {
        System.out.printf(
            ">> %s:XdnGigapaxosApp %s re-attached to %s as %s with inherited IP %s\n",
            this.myNodeId, containerName, overlayNetwork, replicaName, pinnedOverlayIp);
      } else {
        logger.log(
            Level.WARNING,
            "{0}:{1} could not pin overlay IP {2} for {3}; attaching with a dynamic address",
            new Object[] {
              this.myNodeId.toUpperCase(),
              this.getClass().getSimpleName(),
              pinnedOverlayIp,
              containerName
            });
        exitCode = Shell.runCommand(connectCommand, false);
      }
    } else {
      exitCode = Shell.runCommand(connectCommand, false);
    }
    if (exitCode != 0) {
      logger.log(
          Level.SEVERE,
          "{0}:{1} failed to attach cluster container {2} to overlay {3}",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            containerName,
            overlayNetwork
          });
      Shell.runCommand("docker container rm --force " + containerName, true);
      return false;
    }

    exitCode = Shell.runCommand("docker start " + containerName, false);
    if (exitCode != 0) {
      logger.log(
          Level.SEVERE,
          "{0}:{1} failed to start cluster container {2} on overlay {3}",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            containerName,
            overlayNetwork
          });
      return false;
    }
    logger.log(
        Level.INFO,
        "{0}:{1} - {2} cluster container started ({3} dual-homed on bridge + {4})",
        new Object[] {
          this.myNodeId.toUpperCase(),
          this.getClass().getSimpleName(),
          containerName,
          replicaName,
          overlayNetwork
        });
    return true;
  }

  /**
   * Forwards the HttpRequest and HttpRequestContent inside xdnRequest into the containerized
   * service. When there is no error, xdnRequest contains the response from the service. NOTE: It is
   * the responsibility of the caller of this method to release the buffer
   *
   * <pre>{@code
   * forwardHttpRequestToContainerizedService(xdnRequest);
   * ...
   * ReferenceCountUtil.release(xdnRequest.getHttpResponse());
   * }</pre>
   *
   * @param xdnRequest non-null XdnHttpRequest that contains valid HttpRequest.
   */
  private void forwardHttpRequestToContainerizedService(XdnHttpRequest xdnRequest) {
    Objects.requireNonNull(xdnRequest, "xdnRequest");
    Objects.requireNonNull(xdnRequest.getHttpRequest(), "xdnRequest.httpRequest");
    Objects.requireNonNull(xdnRequest.getHttpRequestContent(), "xdnRequest.httpRequestContent");
    assert xdnRequest.getHttpResponse() == null;

    long startTime = System.nanoTime();
    String serviceName = xdnRequest.getServiceName();
    assert serviceName != null;
    Integer targetPort = this.activeServicePorts.get(serviceName);
    if (targetPort == null) {
      logger.log(
          Level.WARNING,
          "{0}:{1} - no active port for service {2}, dropping request",
          new Object[] {this.myNodeId, this.getClass().getSimpleName(), serviceName});
      return;
    }
    long endValidationTime = System.nanoTime();

    String requestRcvTimestampStr =
        xdnRequest.getHttpRequest().headers().get("X-S-EXC-TS-" + myNodeId);
    if (requestRcvTimestampStr != null) {
      long requestRcvTimestamp = Long.parseLong(requestRcvTimestampStr);
      long preExecutionElapsedTime = System.nanoTime() - requestRcvTimestamp;
      logger.log(
          Level.FINE,
          "{0}:{1} - HTTP pre-execution over {2}ms",
          new Object[] {
            this.myNodeId, this.getClass().getSimpleName(), (preExecutionElapsedTime / 1_000_000.0)
          });
    }

    FullHttpRequest forwardedHttpRequest = copyHttpRequest(xdnRequest);
    long endRequestCreationTime = System.nanoTime();

    long endRequestResponseTime;
    long endConversionTime;
    long endResponseStoreTime;
    try {
      // forward request to the underlying containerized service
      FullHttpResponse httpResponse =
          httpForwarderClient.execute("127.0.0.1", targetPort, forwardedHttpRequest);
      endRequestResponseTime = System.nanoTime();

      // store the response
      xdnRequest.setHttpResponse(httpResponse);
      endConversionTime = System.nanoTime();
      endResponseStoreTime = System.nanoTime();
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0}:{1} - forward to container failed for {2}: {3}",
          new Object[] {
            this.myNodeId, this.getClass().getSimpleName(), serviceName, e.getMessage()
          });
      // Leave xdnRequest.httpResponse as null — callers handle null responses.
      return;
    }

    double proxyTotalMs = (endResponseStoreTime - startTime) / 1_000_000.0;
    double containerMs = (endRequestResponseTime - endRequestCreationTime) / 1_000_000.0;
    double copyReqMs = (endRequestCreationTime - endValidationTime) / 1_000_000.0;

    logger.log(
        Level.FINE,
        "{0}:{1} - docker proxy takes {2}ms (val={3}ms crt={4}ms "
            + "exc={5}ms conv={6}ms sto={7}ms)",
        new Object[] {
          this.myNodeId,
          this.getClass().getSimpleName(),
          proxyTotalMs,
          (endValidationTime - startTime) / 1_000_000.0,
          copyReqMs,
          containerMs,
          (endConversionTime - endRequestResponseTime) / 1_000_000.0,
          (endResponseStoreTime - endConversionTime) / 1_000_000.0
        });

    // Instrumentation: add forwarding breakdown as response header. When the
    // forwarder published its sub-stage split, decompose the container
    // round-trip into XDN plumbing (conn acquire + request write) vs. the
    // container's own processing time (respwait), the two stages the latency
    // breakdown work isolated.
    if (TIMING_HEADERS_ENABLED && xdnRequest.getHttpResponse() != null) {
      String forwardHeader =
          String.format(
              "container=%.2fms;proxy=%.2fms;copyreq=%.2fms", containerMs, proxyTotalMs, copyReqMs);
      double[] sub = XdnHttpForwarderClient.LAST_FORWARD_SUBSTAGES.get();
      XdnHttpForwarderClient.LAST_FORWARD_SUBSTAGES.remove();
      if (sub != null) {
        forwardHeader +=
            String.format(";acquire=%.3fms;write=%.3fms;respwait=%.3fms", sub[0], sub[1], sub[2]);
      }
      xdnRequest.getHttpResponse().headers().set("X-XDN-Forward", forwardHeader);
    }
  }

  private void forwardHttpRequestBatchToContainerizedService(XdnHttpRequestBatch batch) {
    List<XdnHttpRequest> requests = batch.getRequestList();

    // Fast path: single request — no pipelining overhead.
    if (requests.size() == 1) {
      XdnHttpRequest httpRequest = requests.get(0);
      forwardHttpRequestToContainerizedService(httpRequest);
      if (httpRequest.getHttpResponse() == null) {
        logger.warning(
            "null response for batch req, service not ready: " + httpRequest.getServiceName());
      }
      return;
    }

    // All requests in a batch target the same service, so they share the same port.
    String serviceName = requests.get(0).getServiceName();
    Integer targetPort = this.activeServicePorts.get(serviceName);
    if (targetPort == null) {
      logger.warning(myNodeId + " - no active port for service " + serviceName);
      return;
    }

    // Build the list of FullHttpRequests for pipelining.
    List<FullHttpRequest> forwardRequests = new java.util.ArrayList<>(requests.size());
    for (XdnHttpRequest xdnReq : requests) {
      forwardRequests.add(copyHttpRequest(xdnReq));
    }

    try {
      // Use HTTP/1.1 pipelining: write all requests to one connection, then read all responses.
      List<FullHttpResponse> responses =
          httpForwarderClient.executePipelined("127.0.0.1", targetPort, forwardRequests);

      // Match responses to requests in order.
      for (int i = 0; i < requests.size(); i++) {
        XdnHttpRequest xdnReq = requests.get(i);
        if (i < responses.size()) {
          xdnReq.setHttpResponse(responses.get(i));
        } else {
          logger.warning("null response for pipelined batch req: " + xdnReq.getServiceName());
        }
      }
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0} - pipelined batch forward failed for {1}: {2}",
          new Object[] {myNodeId, serviceName, e.getMessage()});
      // Fall back to sequential forwarding for remaining requests without responses.
      for (XdnHttpRequest xdnReq : requests) {
        if (xdnReq.getHttpResponse() == null) {
          forwardHttpRequestToContainerizedService(xdnReq);
        }
      }
    }
  }

  private FullHttpRequest copyHttpRequest(XdnHttpRequest httpRequest) {
    ByteBuf content = httpRequest.getHttpRequestContent().content();
    ByteBuf copiedContent;
    try {
      copiedContent =
          content != null && content.refCnt() > 0 && content.isReadable()
              ? content.copy()
              : Unpooled.EMPTY_BUFFER;
    } catch (io.netty.util.IllegalReferenceCountException e) {
      // ByteBuf was released between our check and the copy — use empty content.
      copiedContent = Unpooled.EMPTY_BUFFER;
    }

    DefaultFullHttpRequest copy =
        new DefaultFullHttpRequest(
            httpRequest.getHttpRequest().protocolVersion(),
            httpRequest.getHttpRequest().method(),
            httpRequest.getHttpRequest().uri(),
            copiedContent);
    copy.headers().set(httpRequest.getHttpRequest().headers());
    // Drop XDN-layer signals from the outbound copy so the containerized
    // service never sees them. The header is preserved on the original
    // request so followers can still reconstruct the parsed geolocation.
    copy.headers().remove(XdnHttpRequest.X_CLIENT_LOCATION_HEADER);
    if (httpRequest.getHttpRequest() instanceof FullHttpRequest fullHttpRequest) {
      copy.trailingHeaders().set(fullHttpRequest.trailingHeaders());
    }
    if (copiedContent != Unpooled.EMPTY_BUFFER) {
      HttpUtil.setContentLength(copy, copiedContent.readableBytes());
    } else {
      copy.headers().remove(HttpHeaderNames.CONTENT_LENGTH);
    }
    return copy;
  }

  public static java.net.http.HttpRequest createOutboundHttpRequest(
      HttpRequest originalRequest, HttpContent originalContent, int targetPort) {
    assert originalRequest != null;
    String uri = originalRequest.uri();
    if (uri == null || uri.isEmpty()) {
      uri = "/";
    }

    if (uri.startsWith("http://") || uri.startsWith("https://")) {
      int startIdx = uri.indexOf("//");
      int pathIdx = startIdx >= 0 ? uri.indexOf('/', startIdx + 2) : -1;
      uri = pathIdx >= 0 ? uri.substring(pathIdx) : "/";
    }

    byte[] payload = null;
    if (originalContent != null
        && originalContent.content() != null
        && originalContent.content().isReadable()) {
      ByteBuf buffer = originalContent.content();
      payload = new byte[buffer.readableBytes()];
      buffer.getBytes(buffer.readerIndex(), payload);
    }

    URI targetUri = URI.create("http://127.0.0.1:" + targetPort + uri);
    java.net.http.HttpRequest.Builder builder =
        java.net.http.HttpRequest.newBuilder(targetUri).timeout(Duration.ofSeconds(10));

    HttpHeaders originalHeaders = originalRequest.headers();
    Iterator<Map.Entry<String, String>> iterator = originalHeaders.iteratorAsString();
    while (iterator.hasNext()) {
      Map.Entry<String, String> entry = iterator.next();
      CharSequence name = entry.getKey();
      if (HttpHeaderNames.HOST.contentEqualsIgnoreCase(name)
          || HttpHeaderNames.CONTENT_LENGTH.contentEqualsIgnoreCase(name)
          || HttpHeaderNames.TRANSFER_ENCODING.contentEqualsIgnoreCase(name)
          || HttpHeaderNames.CONNECTION.contentEqualsIgnoreCase(name)) {
        continue;
      }
      builder.header(name.toString(), entry.getValue());
    }

    builder.header(HttpHeaderNames.HOST.toString(), String.format("127.0.0.1:%d", targetPort));
    builder.header(HttpHeaderNames.CONNECTION.toString(), HttpHeaderValues.KEEP_ALIVE.toString());

    boolean hasBody = payload != null && payload.length > 0;
    if (hasBody) {
      builder.header(HttpHeaderNames.CONTENT_LENGTH.toString(), Integer.toString(payload.length));
    }

    java.net.http.HttpRequest.BodyPublisher publisher =
        hasBody
            ? java.net.http.HttpRequest.BodyPublishers.ofByteArray(payload)
            : java.net.http.HttpRequest.BodyPublishers.noBody();

    builder.method(originalRequest.method().name(), publisher);
    return builder.build();
  }

  public static FullHttpResponse toNettyHttpResponse(java.net.http.HttpResponse<byte[]> response) {
    byte[] body = response.body() != null ? response.body() : new byte[0];
    ByteBuf content = Unpooled.wrappedBuffer(body);
    HttpResponseStatus status = HttpResponseStatus.valueOf(response.statusCode());
    DefaultFullHttpResponse nettyResponse =
        new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);

    response
        .headers()
        .map()
        .forEach(
            (name, values) -> {
              if (name == null || values == null) {
                return;
              }
              for (String value : values) {
                if (value != null) {
                  nettyResponse.headers().add(name, value);
                }
              }
            });

    if (!nettyResponse.headers().contains(HttpHeaderNames.CONTENT_LENGTH)) {
      HttpUtil.setContentLength(nettyResponse, body.length);
    }
    if (!nettyResponse.headers().contains(HttpHeaderNames.CONNECTION)) {
      nettyResponse.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
    }
    return nettyResponse;
  }

  private io.netty.handler.codec.http.HttpResponse createNettyHttpErrorResponse(Exception e) {
    StringWriter sw = new StringWriter();
    sw.write("{\"error\":\"Failed to get response from the containerized service.\",");
    sw.write("\"message\":\"");
    sw.write(e.getMessage());
    sw.write("\"}");
    DefaultFullHttpResponse response =
        new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1,
            HttpResponseStatus.INTERNAL_SERVER_ERROR,
            Unpooled.copiedBuffer(sw.toString().getBytes()));
    response.headers().add(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
    return response;
  }

  private int runShellCommand(String command, boolean isSilent) {
    return Shell.runCommand(command, isSilent, null);
  }

  private int runShellCommand(
      String command, boolean isSilent, Map<String, String> environmentVariables) {
    return Shell.runCommand(command, isSilent, environmentVariables);
  }

  /**********************************************************************************************
   *                                  End utility methods                                     *
   *********************************************************************************************/

  /**********************************************************************************************
   *                        Non-Deterministic Initialization Methods                            *
   *********************************************************************************************/
  // This function is only called by the primary replica
  public void nonDeterministicInitialization(
      String serviceName, Map<String, InetAddress> ipAddresses, String sshKey) {
    int placementEpoch = this.servicePlacementEpoch.get(serviceName);
    assertNotNull("placementEpoch must not be null", placementEpoch);

    ServiceInstance service = this.serviceInstances.get(serviceName).get(placementEpoch);
    if (service == null)
      throw new RuntimeException(String.format("%s: service %s not found.", myNodeId, serviceName));

    if (service.initializationSucceed) {
      logger.log(
          Level.FINE,
          "{0}:{1} cancelling non-deterministic initializaition for {2}:{3}. Service already"
              + " initialized.",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            placementEpoch
          });
      return;
    }

    logger.log(
        Level.FINE,
        "{0}:{1} starting non-deterministic initializaition for {2}:{3}",
        new Object[] {
          this.myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName, placementEpoch
        });

    // Strip the :tag suffix from the image reference (e.g., "mysql:5.7" -> "mysql").
    // The tag separator is the last ':' after the last '/'; earlier ':' belongs to
    // a registry port such as "registry.io:5000/image".
    String fullImageName = service.property.getStatefulComponent().getImageName();
    int lastSlash = fullImageName.lastIndexOf('/');
    int tagSep = fullImageName.lastIndexOf(':');
    String databaseImage = tagSep > lastSlash ? fullImageName.substring(0, tagSep) : fullImageName;

    // There's no way to detect if SQLite is used
    String dbReadyMsg = null;
    int migrateWaitTime = Integer.getInteger("XDN_MIGRATE_WAIT_SEC", 5);
    int numOfLines = 10;
    switch (databaseImage) {
      case "mysql":
        dbReadyMsg = "mysqld: ready for connections";
        if (migrateWaitTime == 5) migrateWaitTime = 60; // default for MySQL
        break;
      case "postgres":
        dbReadyMsg = "database system is ready to accept connections";
        migrateWaitTime = 10;
        break;
      case "mariadb":
        dbReadyMsg = "mariadbd: ready for connections";
        migrateWaitTime = 30;
        break;
      case "mongo":
        dbReadyMsg = "Waiting for connections";
        migrateWaitTime = 30;
        numOfLines = 100;
        break;
      default:
        System.out.printf(
            "Database unknown. Timeout for 5 seconds to wait for database to initialize...\n");
        try {
          Thread.sleep(5000);
        } catch (InterruptedException e) {
          e.printStackTrace();
        }
    }

    if (dbReadyMsg != null) {
      Pattern p = Pattern.compile(dbReadyMsg);

      int iter = 0;
      int MAX_ITER = 100;

      // Use the resolved stateful container name to avoid relying on component order.
      String statefulContainerName = service.statefulContainer;
      if (statefulContainerName == null && !service.containerNames.isEmpty()) {
        // Fallback to the first container when a stateful component is not defined.
        statefulContainerName = service.containerNames.getFirst();
      }

      ShellOutput commandOutput = null;

      if (statefulContainerName == null) {
        logger.log(
            Level.WARNING,
            "{0}:{1} unable to detect stateful container for {2}:{3}; skipping DB readiness check",
            new Object[] {
              this.myNodeId.toUpperCase(),
              this.getClass().getSimpleName(),
              serviceName,
              placementEpoch
            });
      } else {
        do {
          iter++;
          commandOutput =
              Shell.runCommandWithOutput(
                  String.format("docker logs --tail %d %s", numOfLines, statefulContainerName),
                  true);

          String output =
              ((commandOutput.stdout == null) ? "" : commandOutput.stdout)
                  + ((commandOutput.stderr == null) ? "" : commandOutput.stderr);
          Matcher matcher = p.matcher(output);

          if (commandOutput.exitCode != 0) {
            System.out.println("Command failed to run");
          } else if (!matcher.find()) {
            System.out.printf("Failed detecting database initialization (iter=%d)\n", iter);
            if (iter >= MAX_ITER) {
              System.out.printf(
                  "Failed detecting database initialization after %d iterations. Forcefully exit"
                      + " loop\n",
                  iter);
              break;
            }
          } else {
            break;
          }

          try {
            Thread.sleep(3000);
          } catch (InterruptedException e) {
            e.printStackTrace();
          }
        } while (true);
      }

      System.out.println("Database initialized");
    }

    System.out.printf("Waiting another %d seconds for migration...\n", migrateWaitTime);
    try {
      Thread.sleep(migrateWaitTime * 1000);
    } catch (InterruptedException e) {
      e.printStackTrace();
    }

    // Synchronize initialized state to backup replicas to keep non-deterministic state aligned.
    // When XDN_SKIP_INIT_SYNC=true, skip the rsync but still mark initialization as complete.
    // This allows the PB pipeline to function (captureStateDiff enabled) without waiting for
    // the full initial state transfer. Backups won't have the initial state but will receive
    // statediffs going forward. Use only for benchmarking.
    //
    // RECORDER init-sync mode ALSO skips the rsync here, but (unlike XDN_SKIP_INIT_SYNC) the
    // PrimaryBackupManager then captures the bootstrap state via the configured recorder and ships
    // it in-band as the first ApplyStateDiff -- so backups DO get the initial state, atomically and
    // without the rsync seam. Marking init complete here is what lets that capture run (the
    // captureStatediff guard requires initializationSucceed).
    boolean recorderInitSync =
        "RECORDER"
            .equalsIgnoreCase(
                Config.getGlobalString(ReconfigurationConfig.RC.XDN_PB_INIT_SYNC_MODE));
    boolean skipInitSync = Boolean.getBoolean("XDN_SKIP_INIT_SYNC") || recorderInitSync;
    if (skipInitSync) {
      System.out.println(
          "Skipping rsync initContainerSync for "
              + serviceName
              + " (recorderInitSync="
              + recorderInitSync
              + ")");
      System.out.println("Completed initContainerSync for " + serviceName);
      service.initializationSucceed = true;
    } else {
      logger.log(
          Level.INFO,
          "{0}:{1} starting initContainerSync for {2}:{3}",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            placementEpoch
          });
      this.stateDiffRecorder.initContainerSync(
          this.myNodeId, serviceName, ipAddresses, placementEpoch, sshKey);
      logger.log(
          Level.INFO,
          "{0}:{1} completed initContainerSync for {2}:{3}",
          new Object[] {
            this.myNodeId.toUpperCase(),
            this.getClass().getSimpleName(),
            serviceName,
            placementEpoch
          });
      System.out.println("Completed initContainerSync for " + serviceName);
      service.initializationSucceed = true;
    }
  }

  /**********************************************************************************************
   *                      End Non-Deterministic Initialization Methods                          *
   *********************************************************************************************/

}
