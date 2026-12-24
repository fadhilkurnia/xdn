package edu.umass.cs.xdn;

import edu.umass.cs.causal.CausalReplicaCoordinator;
import edu.umass.cs.clientcentric.BayouReplicaCoordinator;
import edu.umass.cs.eventual.LazyReplicaCoordinator;
import edu.umass.cs.gigapaxos.PaxosConfig;
import edu.umass.cs.gigapaxos.PaxosManager;
import edu.umass.cs.gigapaxos.interfaces.AppRequestParser;
import edu.umass.cs.gigapaxos.interfaces.ExecutedCallback;
import edu.umass.cs.gigapaxos.interfaces.Replicable;
import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.nio.interfaces.IntegerPacketType;
import edu.umass.cs.nio.interfaces.Messenger;
import edu.umass.cs.nio.interfaces.NodeConfig;
import edu.umass.cs.nio.interfaces.Stringifiable;
import edu.umass.cs.pram.PramReplicaCoordinator;
import edu.umass.cs.primarybackup.PrimaryBackupManager;
import edu.umass.cs.primarybackup.PrimaryBackupReplicaCoordinator;
import edu.umass.cs.primarybackup.interfaces.BackupableApplication;
import edu.umass.cs.primarybackup.packets.ChangePrimaryPacket;
import edu.umass.cs.reconfiguration.AbstractReconfiguratorDB;
import edu.umass.cs.reconfiguration.AbstractReplicaCoordinator;
import edu.umass.cs.reconfiguration.PaxosReplicaCoordinator;
import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.reconfiguration.reconfigurationpackets.ClientReconfigurationPacket;
import edu.umass.cs.reconfiguration.reconfigurationpackets.ReplicableClientRequest;
import edu.umass.cs.reconfiguration.reconfigurationpackets.SetCoordinatorNodeRequest;
import edu.umass.cs.reconfiguration.reconfigurationutils.RequestParseException;
import edu.umass.cs.sequential.AwReplicaCoordinator;
import edu.umass.cs.utils.Config;
import edu.umass.cs.xdn.cluster.StatefulClusterReplicaCoordinator;
import edu.umass.cs.xdn.interfaces.behavior.RequestBehaviorType;
import edu.umass.cs.xdn.request.XdnGetReplicaInfoRequest;
import edu.umass.cs.xdn.request.XdnHttpRequest;
import edu.umass.cs.xdn.request.XdnHttpRequestBatch;
import edu.umass.cs.xdn.request.XdnRequestType;
import edu.umass.cs.xdn.service.ConsistencyModel;
import edu.umass.cs.xdn.service.RequestMatcher;
import edu.umass.cs.xdn.service.ServiceInstance;
import edu.umass.cs.xdn.service.ServiceProperty;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.*;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * XdnReplicaCoordinator is a wrapper of multiple replica coordinators supported by XDN.
 *
 * @param <NodeIDType>
 */
public class XdnReplicaCoordinator<NodeIDType> extends AbstractReplicaCoordinator<NodeIDType> {

  /**
   * The request matchers of every service this node hosts, for code outside the coordinator that
   * must classify a request as a read or a write with the service's own declarations (the
   * geo-demand profiler: its sample is taken on a path where the request may still carry the
   * default matchers, so etcd's POSTed range reads were counted as writes on 2026-11-09).
   */
  private static final java.util.concurrent.ConcurrentHashMap<String, List<RequestMatcher>>
      MATCHERS_BY_SERVICE = new java.util.concurrent.ConcurrentHashMap<>();

  private static void registerMatchers(String serviceName, ServiceProperty property) {
    if (property != null && property.getRequestMatchers() != null) {
      MATCHERS_BY_SERVICE.put(serviceName, property.getRequestMatchers());
    }
  }

  /** Declared request matchers of a hosted service, or null when unknown here. */
  public static List<RequestMatcher> declaredMatchers(String serviceName) {
    return MATCHERS_BY_SERVICE.get(serviceName);
  }

  // ── Sampling-based latency profiler (enable via -DXDN_COORD_PROFILER=true) ──
  private static final boolean COORD_PROFILER_ENABLED =
      Boolean.parseBoolean(System.getProperty("XDN_COORD_PROFILER", "false"));
  private static final int PROFILER_SAMPLE_INTERVAL = 1000; // print every N requests
  private static final java.util.concurrent.atomic.AtomicLong profilerCount =
      new java.util.concurrent.atomic.AtomicLong();
  private static final java.util.concurrent.atomic.AtomicLong profilerSumTotal =
      new java.util.concurrent.atomic.AtomicLong();
  private static final java.util.concurrent.atomic.AtomicLong profilerSumGetCoord =
      new java.util.concurrent.atomic.AtomicLong();
  private static final java.util.concurrent.atomic.AtomicLong profilerSumPrepReq =
      new java.util.concurrent.atomic.AtomicLong();
  private static final java.util.concurrent.atomic.AtomicLong profilerSumMatcher =
      new java.util.concurrent.atomic.AtomicLong();
  private static final java.util.concurrent.atomic.AtomicLong profilerSumCache =
      new java.util.concurrent.atomic.AtomicLong();
  private static final java.util.concurrent.atomic.AtomicLong profilerSumCoord =
      new java.util.concurrent.atomic.AtomicLong();
  private static final java.util.concurrent.atomic.AtomicLong profilerSumCallback =
      new java.util.concurrent.atomic.AtomicLong();

  // Bounded poll used when this node is asked to become the Paxos coordinator for a service.
  private static final long PAXOS_LEADER_CHANGE_POLL_INTERVAL_MS = 500L;
  private static final long PAXOS_LEADER_CHANGE_TIMEOUT_MS = 10_000L;

  private final String myNodeID;
  private final XdnGigapaxosApp xdnGigapaxosApp;

  // list of all coordination managers supported in XDN
  private final AbstractReplicaCoordinator<NodeIDType> primaryBackupCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> paxosCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> chainReplicationCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> pramReplicaCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> awReplicaCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> clientCentricReplicaCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> causalReplicaCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> lazyReplicaCoordinator;
  private final AbstractReplicaCoordinator<NodeIDType> statefulClusterCoordinator;

  // mapping between service name to the service's coordination manager
  private final Map<String, AbstractReplicaCoordinator<NodeIDType>> serviceCoordinator;

  // mapping between service name to the service property
  private final Map<String, ServiceProperty> serviceProperties;

  private final Set<IntegerPacketType> requestTypes;

  private final Logger logger = Logger.getLogger(XdnReplicaCoordinator.class.getName());

  public XdnReplicaCoordinator(
      Replicable app,
      NodeIDType myID,
      Stringifiable<NodeIDType> unstringer,
      Messenger<NodeIDType, JSONObject> messenger) {
    super(app, messenger);

    System.out.printf(">> XdnReplicaCoordinator - init at node %s\n", myID);

    assert app.getClass().getSimpleName().equals(XdnGigapaxosApp.class.getSimpleName())
        : "XdnReplicaCoordinator must be used with XdnGigapaxosApp";
    assert myID.getClass().getSimpleName().equals(String.class.getSimpleName())
        : "XdnReplicaCoordinator must use String as the NodeIDType";

    this.myNodeID = myID.toString();
    this.xdnGigapaxosApp = (XdnGigapaxosApp) app;

    try {
      if (!XdnGigapaxosApp.checkSystemRequirements())
        throw new AssertionError("system requirement is unsatisfied");
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    // Pre-process the application.
    // This step is needed especially for PrimaryBackupReplicaCoordinator that require
    // a middleware application as the Paxos's app. The Middleware app does Primary Backup logic
    // before handing/forwarding some of the AppRequest to the actual App: XdnGigapaxosApp.
    BackupableApplication backupableApplication = (BackupableApplication) app;
    Replicable preProcessedApp = PrimaryBackupManager.PrimaryBackupMiddlewareApp.wrapApp(app);

    // Pre-process PaxosManager that will be used by multiple coordinators.
    PrimaryBackupManager.setupPaxosConfiguration();
    PaxosManager<NodeIDType> paxosManager =
        new PaxosManager<>(myID, unstringer, messenger, preProcessedApp);

    // Initialize all the wrapped coordinators, using the pre-processed app and paxos manager.
    PaxosReplicaCoordinator<NodeIDType> paxosReplicaCoordinator =
        new PaxosReplicaCoordinator<>(app, myID, unstringer, messenger, paxosManager);
    PrimaryBackupReplicaCoordinator<NodeIDType> primaryBackupReplicaCoordinator =
        new PrimaryBackupReplicaCoordinator<>(
            preProcessedApp, myID, unstringer, messenger, paxosManager);
    AwReplicaCoordinator<NodeIDType> awReplicaCoordinator =
        new AwReplicaCoordinator<>(app, myID, unstringer, messenger, paxosManager);
    PramReplicaCoordinator<NodeIDType> pramReplicaCoordinator =
        new PramReplicaCoordinator<>(app, myID, unstringer, messenger);
    BayouReplicaCoordinator<NodeIDType> bayouReplicaCoordinator =
        new BayouReplicaCoordinator<>(app, myID, unstringer, messenger);
    CausalReplicaCoordinator<NodeIDType> causalReplicaCoordinator =
        new CausalReplicaCoordinator<>(app, myID, unstringer, messenger);
    LazyReplicaCoordinator<NodeIDType> lazyReplicaCoordinator =
        new LazyReplicaCoordinator<>(app, myID, unstringer, messenger);
    StatefulClusterReplicaCoordinator<NodeIDType> statefulClusterCoordinator =
        new StatefulClusterReplicaCoordinator<>(app, myID, unstringer, messenger);

    this.primaryBackupCoordinator = primaryBackupReplicaCoordinator;
    this.paxosCoordinator = paxosReplicaCoordinator;
    this.chainReplicationCoordinator = null; // not used for now
    this.pramReplicaCoordinator = pramReplicaCoordinator;
    this.awReplicaCoordinator = awReplicaCoordinator;
    this.clientCentricReplicaCoordinator = bayouReplicaCoordinator;
    this.causalReplicaCoordinator = causalReplicaCoordinator;
    this.lazyReplicaCoordinator = lazyReplicaCoordinator;
    this.statefulClusterCoordinator = statefulClusterCoordinator;

    // initialize empty service -> coordinator mapping
    this.serviceCoordinator = new ConcurrentHashMap<>();

    // initialize empty service -> service-property mapping
    this.serviceProperties = new ConcurrentHashMap<>();
    MATCHERS_BY_SERVICE.clear();

    // registering all request types handled by XDN,
    // including all request types of each coordination managers.
    Set<IntegerPacketType> types = new HashSet<>();
    types.add(XdnRequestType.XDN_SERVICE_HTTP_REQUEST);
    types.addAll(PrimaryBackupManager.getAllPrimaryBackupPacketTypes());
    types.addAll(PramReplicaCoordinator.getAllPramRequestTypes());
    this.requestTypes = types;

    // get request
    this.setGetRequestImpl(
        new AppRequestParser() {
          @Override
          public Request getRequest(String stringified) {
            return null;
          }

          @Override
          public Set<IntegerPacketType> getRequestTypes() {
            return null;
          }
        });
  }

  @Override
  public Set<IntegerPacketType> getRequestTypes() {
    return requestTypes;
  }

  public boolean usesPrimaryBackup(String serviceName) {
    var coordinator = this.lookupCoordinator(serviceName);
    return coordinator != null && coordinator == this.primaryBackupCoordinator;
  }

  public List<RequestMatcher> getRequestMatchersForService(String serviceName) {
    // lookupCoordinator repopulates serviceProperties after a restart-recovery.
    this.lookupCoordinator(serviceName);
    ServiceProperty sp = this.serviceProperties.get(serviceName);
    return sp != null ? sp.getRequestMatchers() : null;
  }

  // True for gigapaxos' default service group and the reconfigurator's node-config
  // record groups replicated at ActiveReplicas (AR_AR_NODES, AR_RC_NODES). These are
  // coordinated by plain paxos in vanilla gigapaxos but have no per-service coordinator
  // in XDN; XDN keeps them as phantoms (see createReplicaGroup()).
  private boolean isInternalReconfigurationGroup(String serviceName) {
    return serviceName.equals(PaxosConfig.getDefaultServiceName())
        || serviceName.equals(AbstractReconfiguratorDB.RecordNames.AR_AR_NODES.toString())
        || serviceName.equals(AbstractReconfiguratorDB.RecordNames.AR_RC_NODES.toString());
  }

  @Override
  public boolean coordinateRequest(Request request, ExecutedCallback callback)
      throws IOException, RequestParseException {
    long startCoordinationTimeNs = System.nanoTime();

    // gets service name and its coordinator
    var serviceName = request.getServiceName();

    // Cluster-mode relocation traffic: the joiner's handoff control request, and client requests
    // that reach a frontend whose member was handed off (or that never hosted the service) and
    // must be proxied to a live replica so the client never sees the move.
    Request unwrappedForRelocation =
        (request instanceof ReplicableClientRequest rcr) ? rcr.getRequest() : request;
    if (unwrappedForRelocation instanceof XdnHttpRequest
        || unwrappedForRelocation instanceof XdnHttpRequestBatch) {
      if (handleClusterRelocationTraffic(serviceName, unwrappedForRelocation, callback)) {
        return true;
      }
    }

    var coordinator = this.lookupCoordinator(serviceName);
    if (coordinator == null) {
      // Gigapaxos' default group and the reconfigurator's node-config meta-records
      // (AR_AR_NODES, AR_RC_NODES) have no per-service XDN coordinator -- XDN keeps
      // them as phantoms (createReplicaGroup() no-ops them). Symmetrically, ACK their
      // requests here -- notably the STOP_EPOCH issued whenever an ActiveReplica is
      // added/removed -- instead of returning 404. A 404 throws and never fires the
      // callback, so the reconfigurator's WaitAckStopEpoch resends STOP forever and
      // the whole add/remove wedges (see WaitAckStopEpoch's "appears WEDGED" alarm).
      if (isInternalReconfigurationGroup(serviceName)) {
        Request inner =
            (request instanceof ReplicableClientRequest rcr) ? rcr.getRequest() : request;
        if (callback != null) {
          callback.executed(inner, true);
        }
        return true;
      }
      // returns 404 not found back to client
      return createNotFoundResponse(request, callback);
    }
    long endGetCoordinatorTimeNs = System.nanoTime();

    // one edge case, handling XdnGetProtocolRoleRequest
    if (request instanceof XdnGetReplicaInfoRequest xdnGetReplicaInfoRequest) {
      this.handleXdnGetProtocolRoleRequest(xdnGetReplicaInfoRequest, callback);
      return true;
    }

    if (request instanceof SetCoordinatorNodeRequest<?> setCoordinatorNodeRequest) {
      this.handleSetCoordinatorNodeRequest(setCoordinatorNodeRequest, callback);
      return true;
    }

    // prepare gigapaxos' request
    ReplicableClientRequest gpRequest = null;
    if (request instanceof ReplicableClientRequest rcr) {
      gpRequest = rcr;
    } else {
      gpRequest = ReplicableClientRequest.wrap(request);
    }
    long endRequestPrepTimeNs = System.nanoTime();

    // TODO: validate what client address to set here. We need to explicitly set the
    //  client's address because down the pipeline that is being used for equals() method.
    if (gpRequest.getClientAddress() == null) {
      gpRequest.setClientAddress(messenger.getListeningSocketAddress());
    }

    // set the service's request matcher for this request
    if (gpRequest.getRequest() instanceof XdnHttpRequest xdnHttpRequest) {
      List<RequestMatcher> serviceRequestMatchers = new ArrayList<>();
      ServiceProperty serviceProperty = this.serviceProperties.get(serviceName);
      if (serviceProperty == null) {
        logger.log(Level.WARNING, "Unknown service property for service=" + serviceName);
      }
      if (serviceProperty != null) {
        serviceRequestMatchers = serviceProperty.getRequestMatchers();
      }
      xdnHttpRequest.setRequestMatchers(serviceRequestMatchers);
      xdnHttpRequest.getBehaviors(); // populate cached behaviors
    }

    if (gpRequest.getRequest() instanceof XdnHttpRequestBatch xdnHttpRequestBatch) {
      ServiceProperty serviceProperty = this.serviceProperties.get(serviceName);
      List<RequestMatcher> serviceRequestMatchers =
          (serviceProperty != null)
              ? serviceProperty.getRequestMatchers()
              : XdnHttpRequest.defaultSingletonRequestMatchers;
      for (XdnHttpRequest req : xdnHttpRequestBatch.getRequests()) {
        req.setRequestMatchers(serviceRequestMatchers);
        req.getBehaviors();
      }
      xdnHttpRequestBatch.getBehaviors();
    }

    long endPrepReqMatcherTimeNs = System.nanoTime();

    // cache the request in XdnGigapaxosApp, avoiding expensive deserialization
    xdnGigapaxosApp.cacheRequest(gpRequest.getRequest());
    long endReqCacheTimeNs = System.nanoTime();

    // Cluster-mode services keep a window of recent request latencies for coordination
    // inference. Requests answered above (control endpoints, relocation proxying) never get
    // here, so the window holds only requests the local member served.
    XdnLatencyWindow latencyWindow =
        coordinator == this.statefulClusterCoordinator
            ? this.clusterLatencyWindows.computeIfAbsent(serviceName, k -> new XdnLatencyWindow())
            : null;

    // prepare updated callback that logs the elapsed time
    ReplicableClientRequest finalGpRequest = gpRequest;
    long preCoordTimeNs = System.nanoTime();
    ExecutedCallback loggedCallback =
        (response, handled) -> {
          long endTimeNs = System.nanoTime();
          logger.log(
              Level.FINE,
              "{0}:{1} - request coordination within {2}ms "
                  + "(gcor={3}ms prp={4}ms mtc={5}ms cch={6}ms cor={7}ms) [id: {8}]",
              new Object[] {
                this.myNodeID.toLowerCase(),
                this.getClass().getSimpleName(),
                (endTimeNs - startCoordinationTimeNs) / 1_000_000.0,
                (endGetCoordinatorTimeNs - startCoordinationTimeNs) / 1_000_000.0,
                (endRequestPrepTimeNs - endGetCoordinatorTimeNs) / 1_000_000.0,
                (endPrepReqMatcherTimeNs - endRequestPrepTimeNs) / 1_000_000.0,
                (endReqCacheTimeNs - endPrepReqMatcherTimeNs) / 1_000_000.0,
                (endTimeNs - endReqCacheTimeNs) / 1_000_000.0,
                String.valueOf(finalGpRequest.getRequestID())
              });

          // ── Sampling profiler ──
          // Breakdown: total = wrapper_overhead + coordinator_and_execute
          //   wrapper_overhead = getCoord + prepReq + matcher + cache + lambdaCreation
          //   coordinator_and_execute = endTime - preCoordTime (includes coordinator dispatch +
          // app.execute + callback overhead)
          if (COORD_PROFILER_ENABLED) {
            long wrapperNs = preCoordTimeNs - startCoordinationTimeNs;
            long coordAndExecNs = endTimeNs - preCoordTimeNs;
            profilerSumTotal.addAndGet(endTimeNs - startCoordinationTimeNs);
            profilerSumGetCoord.addAndGet(endGetCoordinatorTimeNs - startCoordinationTimeNs);
            profilerSumPrepReq.addAndGet(endRequestPrepTimeNs - endGetCoordinatorTimeNs);
            profilerSumMatcher.addAndGet(endPrepReqMatcherTimeNs - endRequestPrepTimeNs);
            profilerSumCache.addAndGet(endReqCacheTimeNs - endPrepReqMatcherTimeNs);
            profilerSumCoord.addAndGet(wrapperNs);
            profilerSumCallback.addAndGet(coordAndExecNs);
            long n = profilerCount.incrementAndGet();
            if (n % PROFILER_SAMPLE_INTERVAL == 0) {
              System.err.printf(
                  "[XDN-PROFILER] n=%d avg_total=%.1fus (wrapper=%.1fus [getCoord=%.1fus"
                      + " prepReq=%.1fus matcher=%.1fus cache=%.1fus] coordExec=%.1fus)%n",
                  n,
                  profilerSumTotal.get() / 1000.0 / n,
                  profilerSumCoord.get() / 1000.0 / n,
                  profilerSumGetCoord.get() / 1000.0 / n,
                  profilerSumPrepReq.get() / 1000.0 / n,
                  profilerSumMatcher.get() / 1000.0 / n,
                  profilerSumCache.get() / 1000.0 / n,
                  profilerSumCallback.get() / 1000.0 / n);
            }
          }

          if (latencyWindow != null) {
            recordClusterLatency(
                latencyWindow, finalGpRequest.getRequest(), endTimeNs - startCoordinationTimeNs);
          }

          callback.executed(response, handled);
        };

    // asynchronously coordinate the request
    boolean isCoordinated = coordinator.coordinateRequest(gpRequest, loggedCallback);
    if (!isCoordinated) {
      logger.log(
          Level.FINE,
          "{0}:{1} - fail coordinating request with {2}",
          new Object[] {
            this.myNodeID.toLowerCase(),
            this.getClass().getSimpleName(),
            coordinator.getClass().getSimpleName()
          });
    }
    return isCoordinated;
  }

  private void handleSetCoordinatorNodeRequest(
      SetCoordinatorNodeRequest<?> setCoordinatorNodeRequest, ExecutedCallback callback) {
    String serviceName = setCoordinatorNodeRequest.getServiceName();
    if (serviceName == null || serviceName.isEmpty()) {
      setCoordinatorNodeRequest.setFailed(
          ClientReconfigurationPacket.ResponseCodes.NONEXISTENT_NAME_ERROR);
      setCoordinatorNodeRequest.setResponseMessage("Unknown serviceName");
      callback.executed(setCoordinatorNodeRequest, true);
      return;
    }

    var coordinator = this.lookupCoordinator(serviceName);
    if (coordinator == null) {
      setCoordinatorNodeRequest.setFailed(
          ClientReconfigurationPacket.ResponseCodes.ACTIVE_REPLICA_EXCEPTION);
      setCoordinatorNodeRequest.setResponseMessage("Unknown coordinator for " + serviceName);
      callback.executed(setCoordinatorNodeRequest, true);
      return;
    }

    if (coordinator instanceof PaxosReplicaCoordinator<NodeIDType> pc
        && setCoordinatorNodeRequest.getNewCoordinatorNodeId().equals(myNodeID)) {
      if (pc.isPaxosCoordinator(serviceName)) {
        setCoordinatorNodeRequest.setResponseMessage("OK");
        callback.executed(setCoordinatorNodeRequest, true);
        return;
      }
      long deadline = System.currentTimeMillis() + PAXOS_LEADER_CHANGE_TIMEOUT_MS;
      int attempts = 0;
      while (true) {
        pc.tryToBeCoordinator(serviceName);
        attempts++;
        try {
          Thread.sleep(PAXOS_LEADER_CHANGE_POLL_INTERVAL_MS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(
              "Interrupted while waiting to become Paxos coordinator for " + serviceName, e);
        }
        if (pc.isPaxosCoordinator(serviceName)) {
          setCoordinatorNodeRequest.setResponseMessage("OK");
          callback.executed(setCoordinatorNodeRequest, true);
          return;
        }
        if (System.currentTimeMillis() >= deadline) {
          throw new RuntimeException(
              "Failed to become Paxos coordinator for service '"
                  + serviceName
                  + "' after "
                  + PAXOS_LEADER_CHANGE_TIMEOUT_MS
                  + "ms ("
                  + attempts
                  + " attempts)");
        }
      }
    }

    if (coordinator instanceof PrimaryBackupReplicaCoordinator<NodeIDType> pb
        && setCoordinatorNodeRequest.getNewCoordinatorNodeId().equals(myNodeID)) {
      ChangePrimaryPacket cpPacket = new ChangePrimaryPacket(serviceName, myNodeID);
      try {
        if (pb.isPrimary(serviceName)) {
          setCoordinatorNodeRequest.setResponseMessage("OK");
          callback.executed(setCoordinatorNodeRequest, true);
        } else {
          primaryBackupCoordinator.coordinateRequest(
              cpPacket,
              (response, handled) -> {
                assert handled : "Unhandled ChangePrimaryPacket";
                setCoordinatorNodeRequest.setResponseMessage("OK");
                callback.executed(setCoordinatorNodeRequest, true);
              });
        }
      } catch (IOException | RequestParseException e) {
        throw new RuntimeException(e);
      }
      return;
    }

    setCoordinatorNodeRequest.setResponseMessage("OK");
    callback.executed(setCoordinatorNodeRequest, true);
  }

  private boolean createNotFoundResponse(Request request, ExecutedCallback callback) {
    // Unwrap the XDN payload. Single requests and batches follow different shapes.
    String serviceName = request.getServiceName();
    System.out.printf(
        ">> XDNReplicaCoordinator:%s@%x 404 for name=%s known=%s%n",
        myNodeID, System.identityHashCode(this), serviceName, this.serviceCoordinator.keySet());
    Request innerRequest = request;
    if (request instanceof ReplicableClientRequest rcr) {
      innerRequest = rcr.getRequest();
    }

    // Build the shared 404 payload.
    String errorMessage =
        String.format("Service '%s' does not exist in this XDN deployment", serviceName);
    HttpHeaders headers = new DefaultHttpHeaders();
    headers.add(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);

    if (innerRequest instanceof XdnHttpRequest httpRequest) {
      httpRequest.setHttpResponse(buildNotFoundResponse(errorMessage, headers));
      callback.executed(httpRequest, true);
      return true;
    }

    if (innerRequest instanceof XdnHttpRequestBatch batch) {
      // Every request in the batch targets the same missing service; respond 404 to each.
      for (XdnHttpRequest req : batch.getRequests()) {
        req.setHttpResponse(buildNotFoundResponse(errorMessage, headers));
      }
      callback.executed(batch, true);
      return true;
    }

    // Replica-info queries carry their own error channel; report the missing service as 404.
    if (innerRequest instanceof XdnGetReplicaInfoRequest infoRequest) {
      infoRequest.setHttpErrorCode(404);
      infoRequest.setErrorMessage(errorMessage);
      if (callback != null) {
        callback.executed(infoRequest, true);
      }
      return true;
    }

    // The service is instantiated locally but its coordinator has not registered yet (a slow
    // cluster restore is still inside createReplicaGroup). Acking an epoch message here would
    // let the reconfigurator's retry/abort machinery advance against a half-created service;
    // throwing makes it retry until registration completes.
    if (this.xdnGigapaxosApp != null && this.xdnGigapaxosApp.hostsService(serviceName)) {
      throw new RuntimeException(
          "Coordinator not yet registered for name="
              + serviceName
              + " with request type of "
              + request.getClass().getSimpleName());
    }

    // Non-HTTP requests (e.g. an XdnStopRequest delivered by a create/delete handshake for a
    // name this replica never coordinated — a stale record from before a restart) must be
    // ACKed, not thrown: an exception here never fires the callback, so the reconfigurator
    // resends the epoch message forever and the reconfiguration wedges (same failure mode as
    // the internal phantom groups handled above).
    logger.log(
        Level.INFO,
        "{0} acking {1} for unknown service {2}",
        new Object[] {this.myNodeID, request.getClass().getSimpleName(), serviceName});
    if (callback != null) {
      callback.executed(innerRequest, true);
    }
    return true;
  }

  // ---------------------------------------------------------------------------------------
  // Cluster-mode relocation: handoff control requests and client-transparent proxying
  // ---------------------------------------------------------------------------------------

  /** Cached RC placement lookups: serviceName -> (fetch time, frontends "host:port"). */
  private final Map<String, Map.Entry<Long, List<String>>> placementCache =
      new ConcurrentHashMap<>();

  private static final long PLACEMENT_CACHE_MS = 2_000;

  /** Frontends that have answered a proxied request successfully (the joiner once it is live). */
  private final Set<String> readyFrontends = ConcurrentHashMap.newKeySet();

  /** Last time we tried the not-yet-ready joiner first, per frontend. */
  private final Map<String, Long> joinerProbeAt = new ConcurrentHashMap<>();

  /**
   * Handles relocation-related HTTP traffic for cluster services. Returns true when the request (or
   * batch) has been fully answered here.
   *
   * <ol>
   *   <li>A request carrying {@link XdnGigapaxosApp#CLUSTER_HANDOFF_HEADER} is the joiner asking
   *       this node to hand over its member: stop it, archive its state, answer with a handle.
   *   <li>If this node handed its member off, or does not host the service at all, client requests
   *       are proxied to a live replica's frontend (the handoff target, else the RC's current
   *       placement) so a client pinned to this frontend keeps working through the move.
   * </ol>
   */
  private boolean handleClusterRelocationTraffic(
      String serviceName, Request inner, ExecutedCallback callback) {
    XdnHttpRequest[] requests =
        (inner instanceof XdnHttpRequestBatch batch)
            ? batch.getRequests()
            : new XdnHttpRequest[] {(XdnHttpRequest) inner};

    List<XdnHttpRequest> pending = new ArrayList<>();
    boolean handledAny = false;
    for (XdnHttpRequest r : requests) {
      if (r.getHttpRequest().headers().contains(XdnGigapaxosApp.CLUSTER_HANDOFF_HEADER)) {
        handleClusterHandoffRequest(serviceName, r);
        handledAny = true;
      } else if (isPerturbRequest(r)) {
        // Answered by THIS node even when it does not host the member: proxying it onward
        // would perturb a different replica than the caller addressed.
        handleClusterPerturbRequest(serviceName, r);
        handledAny = true;
      } else {
        pending.add(r);
      }
    }

    if (!pending.isEmpty()) {
      List<String> targets = null;
      String handoffTarget = this.xdnGigapaxosApp.getClusterForwardTarget(serviceName);
      AbstractReplicaCoordinator<NodeIDType> coord = this.lookupCoordinator(serviceName);
      boolean notServingHere =
          handoffTarget != null
              || coord == null
              || (coord == this.statefulClusterCoordinator
                  && !this.xdnGigapaxosApp.isClusterMemberServing(serviceName));
      if (notServingHere) {
        // Either our member was handed off, or we never hosted the service (stale DNS, or the
        // client still knows an old node). Candidates come from the RC's current placement.
        targets = new ArrayList<>();
        List<String> placement = resolveFrontendsFromReconfigurator(serviceName);
        // The joiner that took over our member is the natural successor for our clients, but it
        // is not serving until its handoff + start completes (~10 s). Until it has answered once
        // we proxy to the survivors and only probe the joiner every PLACEMENT_CACHE_MS.
        boolean joinerFirst =
            handoffTarget != null
                && (this.readyFrontends.contains(handoffTarget)
                    || System.currentTimeMillis()
                            - this.joinerProbeAt.getOrDefault(handoffTarget, 0L)
                        > PLACEMENT_CACHE_MS);
        if (joinerFirst) {
          targets.add(handoffTarget);
          this.joinerProbeAt.put(handoffTarget, System.currentTimeMillis());
        }
        for (String f : placement) {
          if (!f.equals(handoffTarget)) targets.add(f);
        }
        if (handoffTarget != null && !joinerFirst) targets.add(handoffTarget);
      }
      if (targets == null || targets.isEmpty()) {
        if (!handledAny) return false; // normal path
        // mixed batch: handoff done but nothing to proxy to yet -- fail the rest fast
        for (XdnHttpRequest r : pending) {
          r.setHttpResponse(
              buildTextResponse(
                  HttpResponseStatus.SERVICE_UNAVAILABLE, "replica relocating; retry"));
        }
      } else {
        for (XdnHttpRequest r : pending) {
          r.setHttpResponse(proxyToAnyFrontend(r, targets));
        }
      }
    }
    callback.executed(inner, true);
    return true;
  }

  private void handleClusterHandoffRequest(String serviceName, XdnHttpRequest r) {
    String joinerId = r.getHttpRequest().headers().get(XdnGigapaxosApp.CLUSTER_HANDOFF_HEADER);
    try {
      String joinerFrontend = frontendAddressOf(joinerId);
      String handle = this.xdnGigapaxosApp.clusterHandoff(serviceName, joinerFrontend);
      // fresh relocation cycle: forget which frontends answered during earlier ones
      this.readyFrontends.clear();
      this.joinerProbeAt.clear();
      this.placementCache.remove(serviceName);
      JSONObject body = new JSONObject();
      body.put("handle", handle);
      body.put("to", joinerFrontend);
      String overlayIp = this.xdnGigapaxosApp.getHandedOffOverlayIp(serviceName);
      if (overlayIp != null) body.put("overlayIp", overlayIp);
      r.setHttpResponse(buildTextResponse(HttpResponseStatus.OK, body.toString()));
      System.out.printf(
          ">> XDNReplicaCoordinator:%s handed off %s to node %s (%s)%n",
          myNodeID, serviceName, joinerId, joinerFrontend);
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0} handoff of {1} to {2} failed: {3}",
          new Object[] {myNodeID, serviceName, joinerId, e.toString()});
      r.setHttpResponse(
          buildTextResponse(HttpResponseStatus.INTERNAL_SERVER_ERROR, "handoff failed: " + e));
    }
  }

  /** Recent request latencies of the cluster-mode services this node serves, by service name. */
  private final Map<String, XdnLatencyWindow> clusterLatencyWindows = new ConcurrentHashMap<>();

  /** Adds the just-completed request (each request of a batch) to the service's latency window. */
  private static void recordClusterLatency(
      XdnLatencyWindow window, Request request, long latencyNs) {
    XdnHttpRequest[] requests =
        (request instanceof XdnHttpRequestBatch batch)
            ? batch.getRequests()
            : (request instanceof XdnHttpRequest single) ? new XdnHttpRequest[] {single} : null;
    if (requests == null) return;
    for (XdnHttpRequest r : requests) {
      HttpResponse response = r.getHttpResponse();
      if (response == null || response.status().code() >= 500) {
        continue; // a failure is not a measurement of how long the service takes
      }
      Set<RequestBehaviorType> behaviors = r.getBehaviors();
      boolean isWrite =
          behaviors != null
              && (behaviors.contains(RequestBehaviorType.WRITE_ONLY)
                  || behaviors.contains(RequestBehaviorType.READ_MODIFY_WRITE));
      window.record(isWrite, latencyNs);
    }
  }

  private static final Pattern PERTURB_PATH =
      Pattern.compile("/api/v2/services/[^/]+/replica/perturb/?");

  private static boolean isPerturbRequest(XdnHttpRequest r) {
    String uri = r.getHttpRequest().uri();
    return uri.startsWith("/api/v2/services/")
        && PERTURB_PATH.matcher(new QueryStringDecoder(uri).path()).matches();
  }

  /**
   * Control endpoint for coordination inference, {@code /api/v2/services/{name}/replica/perturb} on
   * this node's HTTP frontend (gated by {@code XDN_CLUSTER_PERTURB_ENABLED}):
   *
   * <ul>
   *   <li>{@code POST} with {@code {"peers":["replica-1",2],"delayMs":50,"ttlMs":30000}} delays the
   *       local member's packets toward those peers (names or ordinals), replacing any earlier
   *       perturbation; it lapses by itself after {@code ttlMs} (default 30000).
   *   <li>{@code DELETE} removes the perturbation now.
   *   <li>{@code GET} reports it.
   * </ul>
   *
   * Every answer is the perturbation's status as JSON, or {@code {"error":...}}.
   */
  private void handleClusterPerturbRequest(String serviceName, XdnHttpRequest r) {
    HttpResponseStatus status = HttpResponseStatus.OK;
    JSONObject body;
    try {
      XdnLatencyPerturber perturber = this.xdnGigapaxosApp.getLatencyPerturber();
      HttpMethod method = r.getHttpRequest().method();
      if (!Config.getGlobalBoolean(ReconfigurationConfig.RC.XDN_CLUSTER_PERTURB_ENABLED)) {
        status = HttpResponseStatus.FORBIDDEN;
        body = new JSONObject().put("error", "perturbation is disabled on this node");
      } else if (HttpMethod.GET.equals(method)) {
        body = perturber.status(serviceName);
      } else if (HttpMethod.DELETE.equals(method)) {
        perturber.clear(serviceName);
        body = perturber.status(serviceName);
      } else if (HttpMethod.POST.equals(method)) {
        JSONObject spec =
            new JSONObject(r.getHttpRequestContent().content().toString(StandardCharsets.UTF_8));
        JSONArray peerArray = spec.getJSONArray("peers");
        List<String> peers = new ArrayList<>();
        for (int i = 0; i < peerArray.length(); i++) {
          Object peer = peerArray.get(i);
          peers.add(peer instanceof Number ? "replica-" + peer : peer.toString());
        }
        body =
            perturber.perturb(
                serviceName, peers, spec.getInt("delayMs"), spec.optLong("ttlMs", 30_000));
      } else {
        status = HttpResponseStatus.METHOD_NOT_ALLOWED;
        body = new JSONObject().put("error", "use GET, POST, or DELETE");
      }
    } catch (JSONException | IllegalArgumentException e) {
      status = HttpResponseStatus.BAD_REQUEST;
      body = errorJson(e.getMessage());
    } catch (RuntimeException e) {
      logger.log(
          Level.WARNING,
          "{0} perturbation of {1} failed: {2}",
          new Object[] {myNodeID, serviceName, e.toString()});
      status =
          e instanceof IllegalStateException
              ? HttpResponseStatus.CONFLICT
              : HttpResponseStatus.INTERNAL_SERVER_ERROR;
      body = errorJson(e.getMessage());
    }
    HttpResponse response = buildTextResponse(status, body.toString());
    response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
    r.setHttpResponse(response);
  }

  private static JSONObject errorJson(String message) {
    try {
      return new JSONObject().put("error", String.valueOf(message));
    } catch (JSONException e) {
      return new JSONObject();
    }
  }

  /** "host:httpPort" of another AR's HTTP frontend, from the node config. */
  @SuppressWarnings("unchecked")
  private String frontendAddressOf(String nodeId) {
    NodeConfig<NodeIDType> nodeConfig = (NodeConfig<NodeIDType>) this.messenger.getNodeConfig();
    // XDN uses String node ids (asserted in the constructor). The app lowercases its node id
    // (e.g. "ar0" for config id "AR0"), so resolve case-insensitively against the config.
    NodeIDType id = (NodeIDType) nodeId;
    InetAddress addr = nodeConfig.getNodeAddress(id);
    if (addr == null) {
      for (NodeIDType candidate : nodeConfig.getNodeIDs()) {
        if (candidate.toString().equalsIgnoreCase(nodeId)) {
          id = candidate;
          addr = nodeConfig.getNodeAddress(id);
          break;
        }
      }
    }
    if (addr == null) throw new IllegalStateException("unknown node " + nodeId);
    String host = addr.getHostAddress();
    int port = nodeConfig.getNodePort(id) + ReconfigurationConfig.getHTTPPortClearOffset();
    return (host.contains(":") ? "[" + host + "]" : host) + ":" + port;
  }

  /** Current frontends of the service according to the reconfigurator, excluding this node. */
  private List<String> resolveFrontendsFromReconfigurator(String serviceName) {
    Map.Entry<Long, List<String>> cached = this.placementCache.get(serviceName);
    if (cached != null && System.currentTimeMillis() - cached.getKey() < PLACEMENT_CACHE_MS) {
      return cached.getValue();
    }
    List<String> frontends = new ArrayList<>();
    try {
      InetSocketAddress rc = ReconfigurationConfig.getReconfigurators().values().iterator().next();
      String rcHost = rc.getAddress().getHostAddress();
      String rcFrontend =
          (rcHost.contains(":") ? "[" + rcHost + "]" : rcHost)
              + ":"
              + (rc.getPort() + ReconfigurationConfig.getHTTPPortClearOffset());
      String body =
          this.xdnGigapaxosApp.httpGet(
              rcFrontend, "/api/v2/services/" + serviceName + "/placement");
      if (body != null) {
        JSONArray nodes = new JSONObject(body).getJSONObject("DATA").getJSONArray("NODES");
        for (int i = 0; i < nodes.length(); i++) {
          JSONObject n = nodes.getJSONObject(i);
          if (myNodeID.equals(n.optString("ID"))) continue;
          String http = n.optString("HTTP_ADDRESS", "");
          if (http.startsWith("/")) http = http.substring(1);
          if (!http.isEmpty()) frontends.add(http);
        }
      }
    } catch (Exception e) {
      logger.log(
          Level.FINE,
          "{0} placement lookup for {1} failed: {2}",
          new Object[] {myNodeID, serviceName, e});
    }
    this.placementCache.put(serviceName, Map.entry(System.currentTimeMillis(), frontends));
    return frontends;
  }

  /** Proxies to the first frontend that answers with something other than 404/5xx. */
  private HttpResponse proxyToAnyFrontend(XdnHttpRequest r, List<String> targets) {
    if (r.getHttpRequest().headers().contains(XdnGigapaxosApp.PROXIED_BY_HEADER)) {
      // never bounce a proxied request a second time
      return buildTextResponse(HttpResponseStatus.SERVICE_UNAVAILABLE, "replica relocating; retry");
    }
    HttpResponse last = null;
    for (String target : targets) {
      FullHttpResponse resp = this.xdnGigapaxosApp.proxyHttpRequest(r, target);
      if (resp == null) continue;
      last = resp;
      int code = resp.status().code();
      if (code != 404 && code < 500) {
        this.readyFrontends.add(target);
        return resp;
      }
    }
    return last != null
        ? last
        : buildTextResponse(HttpResponseStatus.SERVICE_UNAVAILABLE, "no reachable replica");
  }

  private static HttpResponse buildTextResponse(HttpResponseStatus status, String body) {
    ByteBuf content = Unpooled.copiedBuffer(body.getBytes());
    HttpHeaders headers = new DefaultHttpHeaders();
    headers.set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
    headers.setInt(HttpHeaderNames.CONTENT_LENGTH, content.readableBytes());
    return new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1, status, content, headers, new DefaultHttpHeaders());
  }

  private static HttpResponse buildNotFoundResponse(String errorMessage, HttpHeaders headers) {
    ByteBuf body = Unpooled.copiedBuffer(errorMessage.getBytes());
    // Content-Length is required for correct framing: the HTTP frontend may override the
    // Connection header to keep-alive, and a keep-alive response without explicit framing
    // leaves the client blocked waiting for EOF to delimit the body.
    headers.setInt(HttpHeaderNames.CONTENT_LENGTH, body.readableBytes());
    return new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1,
        HttpResponseStatus.NOT_FOUND,
        body,
        headers,
        new DefaultHttpHeaders());
  }

  private void handleXdnGetProtocolRoleRequest(
      XdnGetReplicaInfoRequest request, ExecutedCallback callback) {
    String serviceName = request.getServiceName();
    assert serviceName != null : "Unknown service name";
    ServiceProperty currServiceProperty = this.serviceProperties.get(serviceName);
    if (currServiceProperty == null) {
      request.setHttpErrorCode(404);
      request.setErrorMessage("Unknown service '" + serviceName + "'");
      callback.executed(request, true);
      return;
    }
    // A node dropped from the placement keeps its serviceProperties/serviceCoordinator entries (the
    // reconfiguration drop tears down the container + app service instance, but not these maps), so
    // it would otherwise report a stale role. Report honestly that this replica no longer hosts the
    // service. Active backups still host it -- they keep a service instance (just no container).
    if (xdnGigapaxosApp != null && !xdnGigapaxosApp.hostsService(serviceName)) {
      request.setHttpErrorCode(404);
      request.setErrorMessage("Replica no longer hosts service '" + serviceName + "'");
      callback.executed(request, true);
      return;
    }
    AbstractReplicaCoordinator<NodeIDType> coordinator = this.lookupCoordinator(serviceName);

    // prepare for the response
    String protocolName = coordinator != null ? coordinator.getClass().getSimpleName() : "?";
    String requestedConsistency =
        currServiceProperty.isClusterManaged()
            ? "cluster-managed"
            : currServiceProperty.getConsistencyModel().toString();
    String offeredConsistency = getConsistencyModelFromCoordinator(serviceName, coordinator);
    String roleName = "replica";

    // paxos, sequential, and primary-backup internally handle the request to know the role
    // in this replica.
    if (coordinator instanceof PaxosReplicaCoordinator<NodeIDType> paxos) {
      boolean isCoordinator = paxos.isPaxosCoordinator(serviceName);
      roleName = isCoordinator ? "leader" : "follower";
    }
    if (coordinator instanceof AwReplicaCoordinator<NodeIDType> sequentialCoordinator) {
      boolean isCoordinator = sequentialCoordinator.isPaxosCoordinator(serviceName);
      roleName = isCoordinator ? "leader" : "follower";
    }
    if (coordinator instanceof PrimaryBackupReplicaCoordinator<NodeIDType> pbCoordinator) {
      boolean isPrimary = pbCoordinator.isPrimary(serviceName);
      roleName = isPrimary ? "primary" : "backup";
    }

    if (xdnGigapaxosApp != null) {
      List<String> containerIds = xdnGigapaxosApp.getContainerIds(serviceName);
      List<String> createdAtInfo = xdnGigapaxosApp.getContainerCreatedAtInfo(serviceName);
      List<String> containerStatus = xdnGigapaxosApp.getContainerStatus(serviceName);

      ServiceInstance instance = xdnGigapaxosApp.getServiceInstance(serviceName);
      boolean isDeterministic = false;
      String entryComponent = null;
      String stateDirectory = null;
      String statefulComponent = null;
      List<String> componentNames = null;
      List<String> imageNames = null;
      List<Integer> entryPorts = null;
      if (instance != null) {
        isDeterministic = instance.property.isDeterministic();
        stateDirectory = instance.stateDirectory;
        componentNames = new ArrayList<>();
        imageNames = new ArrayList<>();
        entryPorts = new ArrayList<>();
        for (var c : instance.property.getComponents()) {
          var componentName =
              c.getComponentName() != null ? c.getComponentName() : c.getImageName();
          componentNames.add(componentName);
          imageNames.add(c.getImageName());
          entryPorts.add(c.getEntryPort());
          if (c.isEntryComponent()) {
            entryComponent = componentName;
          }
          if (c.isStateful()) {
            statefulComponent = componentName;
          }
        }
      }

      Integer epoch = xdnGigapaxosApp.getEpoch(serviceName);

      request.setContainerMetadata(
          epoch,
          isDeterministic,
          entryComponent,
          stateDirectory,
          statefulComponent,
          componentNames,
          imageNames,
          entryPorts,
          containerIds,
          createdAtInfo,
          containerStatus);
    }

    request.setRequestBehaviors(currServiceProperty.getRequestMatchers());
    if (coordinator instanceof StatefulClusterReplicaCoordinator<NodeIDType>
        && this.xdnGigapaxosApp != null) {
      request.setBandwidth(this.xdnGigapaxosApp.getBandwidthSnapshot(serviceName));
      request.setClusterReplica(this.xdnGigapaxosApp.getClusterReplicaName(serviceName));
      request.setClusterServingForMs(this.xdnGigapaxosApp.getClusterServingForMs(serviceName));
      request.setLatency(
          this.clusterLatencyWindows
              .computeIfAbsent(serviceName, k -> new XdnLatencyWindow())
              .snapshot(request.getLatencyWindowMs()));
    }
    request.setResponse(
        this.myNodeID, protocolName, requestedConsistency, offeredConsistency, roleName);
    callback.executed(request, true);
  }

  private String getConsistencyModelFromCoordinator(
      String serviceName, AbstractReplicaCoordinator<NodeIDType> coordinator) {
    if (coordinator instanceof PaxosReplicaCoordinator<NodeIDType>) {
      return ConsistencyModel.LINEARIZABILITY.toString();
    }
    if (coordinator instanceof AwReplicaCoordinator<NodeIDType>) {
      return ConsistencyModel.SEQUENTIAL.toString();
    }
    if (coordinator instanceof PrimaryBackupReplicaCoordinator<NodeIDType>) {
      return ConsistencyModel.LINEARIZABILITY.toString();
    }
    if (coordinator instanceof CausalReplicaCoordinator<NodeIDType>) {
      return ConsistencyModel.CAUSAL.toString();
    }
    if (coordinator instanceof PramReplicaCoordinator<NodeIDType>) {
      return ConsistencyModel.PRAM.toString();
    }
    if (coordinator instanceof BayouReplicaCoordinator<NodeIDType> bayou) {
      return bayou.getServiceConsistencyModel(serviceName);
    }
    if (coordinator instanceof LazyReplicaCoordinator<NodeIDType>) {
      return ConsistencyModel.EVENTUAL.toString();
    }
    if (coordinator instanceof StatefulClusterReplicaCoordinator<NodeIDType>) {
      // Consistency is owned by the cluster itself (e.g. etcd's Raft), not by XDN.
      return "cluster-managed";
    }
    return "?";
  }

  @Override
  public boolean createReplicaGroup(
      String serviceName,
      int epoch,
      String state,
      Set<NodeIDType> nodes,
      String placementMetadata) {
    logger.log(
        Level.FINEST,
        "{0}:XdnReplicaCoordinator - createReplicaGroup "
            + "name={1}, epoch={2}, state={3}, nodes={4}, metadata={5}",
        new Object[] {myNodeID, serviceName, epoch, state, nodes, placementMetadata});

    // These are the default replica groups from Gigapaxos
    if (serviceName.equals(PaxosConfig.getDefaultServiceName())
        || serviceName.equals(AbstractReconfiguratorDB.RecordNames.AR_AR_NODES.toString())
        || serviceName.equals(AbstractReconfiguratorDB.RecordNames.AR_RC_NODES.toString())) {
      // FIXME: we need to consider how to handle these default service and meta-name.
      // boolean isSuccess = this.paxosCoordinator.createReplicaGroup(serviceName, epoch, state,
      // nodes);
      // assert isSuccess : "failed to create default services";
      // this.serviceCoordinator.put(serviceName, this.paxosCoordinator);
      return true;
    }

    return this.initializeReplicaGroup(serviceName, state, nodes, epoch, placementMetadata);
  }

  private boolean initializeReplicaGroup(
      String serviceName,
      String initialState,
      Set<NodeIDType> nodes,
      int placementEpoch,
      String placementMetadata) {
    // Validates the serviceName, initialState, and nodes
    assert serviceName != null && !serviceName.isEmpty()
        : "Cannot initialize an XDN service with null or empty service name";
    assert nodes != null && !nodes.isEmpty()
        : "Cannot initialize an XDN service with unknown target nodes";
    assert initialState != null && !initialState.isEmpty()
        : "Cannot initialize an XDN service with null or empty initial state";
    final String validInitialStatePrefix = "xdn:init:";
    final String validEpochFinalStatePrefix = "xdn:final:";
    assert initialState.startsWith(validInitialStatePrefix)
            || initialState.startsWith(validEpochFinalStatePrefix)
        : "Incorrect initial state prefix: " + initialState;

    // Parse and validate the service's properties
    String encodedProperties = null;
    if (initialState.startsWith(validInitialStatePrefix)) {
      encodedProperties = initialState.substring(validInitialStatePrefix.length());
    }
    if (initialState.startsWith(validEpochFinalStatePrefix)) {
      // format: xdn:final:<epoch>::<serviceProperty>::<finalState>
      String[] raw = initialState.split("::");
      assert raw.length >= 2;
      encodedProperties = raw[1];
    }
    assert encodedProperties != null;
    ServiceProperty serviceProperty = null;
    try {
      serviceProperty = ServiceProperty.createFromJsonString(encodedProperties);
    } catch (JSONException e) {
      logger.log(Level.SEVERE, "Invalid service properties given: " + encodedProperties);
      throw new RuntimeException(e);
    }

    // Infer the replica coordinator based on the declared properties
    AbstractReplicaCoordinator<NodeIDType> coordinator =
        inferCoordinatorByProperties(serviceProperty);
    assert coordinator != null
        : "XDN does not know what coordinator to be used for the specified service";

    // Create the replica group using the coordinator
    boolean isSuccess;
    if (isClientCentricConsistency(serviceProperty.getConsistencyModel())) {
      // A special case for client-centric replica coordinator, Bayou, that require
      // us to specify the client-centric consistency model because Bayou support
      // four different client-centric consistency models.
      assert coordinator instanceof BayouReplicaCoordinator<NodeIDType>;
      isSuccess =
          ((BayouReplicaCoordinator<NodeIDType>) coordinator)
              .createReplicaGroup(
                  getBayouConsistencyModel(serviceProperty.getConsistencyModel()),
                  serviceName,
                  placementEpoch,
                  initialState,
                  nodes);
      // TODO: handle placement metadata for Bayou, if there is any. For now it is not
      //   needed because there is no "preferred" coordinator for Client Centric Consistency.
    } else {
      // for all other coordinators, we use the generic createReplicaGroup method.
      isSuccess =
          coordinator.createReplicaGroup(
              serviceName, placementEpoch, initialState, nodes, placementMetadata);
    }
    assert isSuccess : "failed to initialize service";

    // Store the service->coordinator mapping
    this.serviceCoordinator.put(serviceName, coordinator);

    // Store the service->service-property mapping
    this.serviceProperties.put(serviceName, serviceProperty);
    registerMatchers(serviceName, serviceProperty);

    System.out.printf(
        ">> XDNReplicaCoordinator:%s@%x name=%s coordinator=%s\n",
        myNodeID,
        System.identityHashCode(this),
        serviceName,
        coordinator.getClass().getSimpleName());
    return true;
  }

  private boolean isClientCentricConsistency(ConsistencyModel consistencyModel) {
    return consistencyModel.equals(ConsistencyModel.MONOTONIC_READS)
        || consistencyModel.equals(ConsistencyModel.MONOTONIC_WRITES)
        || consistencyModel.equals(ConsistencyModel.READ_YOUR_WRITES)
        || consistencyModel.equals(ConsistencyModel.WRITES_FOLLOW_READS);
  }

  private edu.umass.cs.clientcentric.ConsistencyModel getBayouConsistencyModel(
      ConsistencyModel xdnClientCentricConsistencyModel) {
    switch (xdnClientCentricConsistencyModel) {
      case MONOTONIC_READS -> {
        return edu.umass.cs.clientcentric.ConsistencyModel.MONOTONIC_READS;
      }
      case MONOTONIC_WRITES -> {
        return edu.umass.cs.clientcentric.ConsistencyModel.MONOTONIC_WRITES;
      }
      case READ_YOUR_WRITES -> {
        return edu.umass.cs.clientcentric.ConsistencyModel.READ_YOUR_WRITES;
      }
      case WRITES_FOLLOW_READS -> {
        return edu.umass.cs.clientcentric.ConsistencyModel.WRITES_FOLLOW_READS;
      }
      default -> {
        return BayouReplicaCoordinator.DEFAULT_CLIENT_CENTRIC_CONSISTENCY_MODEL;
      }
    }
  }

  private AbstractReplicaCoordinator<NodeIDType> inferCoordinatorByProperties(
      ServiceProperty serviceProperties) {
    // Cluster services run their own consensus inside the containers; XDN only places, names,
    // and routes. Picked before the determinism/consistency branches because those fields are
    // meaningless for a self-clustering service.
    if (serviceProperties.isClusterManaged()) {
      return this.statefulClusterCoordinator;
    }

    // An explicitly declared EVENTUAL consistency always uses the anti-entropy
    // LazyReplicaCoordinator, regardless of determinism or declared behaviors:
    // frontier-based checkpoint transfer converges replicas to identical state even
    // for non-deterministic, non-commutative services (see edu.umass.cs.eventual).
    // Primary-backup remains the default only for strong consistency on
    // non-deterministic services.
    if (serviceProperties.getConsistencyModel().equals(ConsistencyModel.EVENTUAL)) {
      return this.lazyReplicaCoordinator;
    }

    // For non-deterministic service we otherwise use primary-backup, the only coordinator
    // we have implemented that can handle non-determinism under strong consistency.
    if (!serviceProperties.isDeterministic()) {
      return this.primaryBackupCoordinator;
    }

    // For deterministic service, we have more options based on the consistency model,
    // especially when the service only has read-only and write-only requests.
    // TODO: introduce new coordinator for different consistency models.
    else {
      ConsistencyModel declaredConsModel = serviceProperties.getConsistencyModel();
      Set<RequestBehaviorType> allDeclaredBehaviors = serviceProperties.getAllBehaviors();

      if (declaredConsModel.equals(ConsistencyModel.LINEARIZABILITY)
          || declaredConsModel.equals(ConsistencyModel.LINEARIZABLE)) {
        return this.paxosCoordinator;
      }

      // Our sequential consistency protocol does not have many constraints, it coordinates
      // all non read-oly requests using Paxos, and execute all read-only requests locally.
      if (declaredConsModel.equals(ConsistencyModel.SEQUENTIAL)) {
        return this.awReplicaCoordinator;
      }

      // Our protocol implementing client-centric consistency models support almost all
      // behaviors. It generally treats all non-read-only requests as write.
      Set<ConsistencyModel> clientCentricConsModels =
          new HashSet<>(
              Arrays.asList(
                  ConsistencyModel.MONOTONIC_READS,
                  ConsistencyModel.MONOTONIC_WRITES,
                  ConsistencyModel.READ_YOUR_WRITES,
                  ConsistencyModel.WRITES_FOLLOW_READS));
      if (clientCentricConsModels.contains(declaredConsModel)) {
        return this.clientCentricReplicaCoordinator;
      }

      // Our implemented causal consistency protocol supports all behaviors other than
      // read-modify-write requests. which can cause diverging state between replica and
      // thus require reconciliation mechanism, which is generally hard with blackbox service
      // (i.e., we need to know the state semantics to "merge" the state). We fall back to
      // sequential consistency protocol, which support ready-modify-write operations.
      Set<RequestBehaviorType> nonRmwBehaviors =
          new HashSet<>(
              Arrays.asList(
                  RequestBehaviorType.READ_ONLY, RequestBehaviorType.WRITE_ONLY,
                  RequestBehaviorType.NIL_EXTERNAL, RequestBehaviorType.MONOTONIC));
      if (declaredConsModel.equals(ConsistencyModel.CAUSAL)
          && nonRmwBehaviors.containsAll(allDeclaredBehaviors)) {
        return this.causalReplicaCoordinator;
      }
      if (declaredConsModel.equals(ConsistencyModel.CAUSAL)
          && !nonRmwBehaviors.containsAll(allDeclaredBehaviors)) {
        return this.awReplicaCoordinator;
      }

      // Our implemented protocol for PRAM does not support read-modify-write as it
      // can cause diverging state across replicas, similar reasoning as in the causal
      // consistency protocol. We fall back to sequential consistency if the service has
      // read-modify-write operations.
      if (declaredConsModel.equals(ConsistencyModel.PRAM)
          && nonRmwBehaviors.containsAll(allDeclaredBehaviors)) {
        return this.pramReplicaCoordinator;
      }
      if (declaredConsModel.equals(ConsistencyModel.PRAM)
          && !nonRmwBehaviors.containsAll(allDeclaredBehaviors)) {
        return this.awReplicaCoordinator;
      }

      // It is always safe to fall back with sequential consistency, if the service
      // does not have any read-only operations, it essentially similar to Paxos with
      // linearizability.
      return this.awReplicaCoordinator;
    }
  }

  @Override
  public boolean deleteReplicaGroup(String serviceName, int epoch) {
    AbstractReplicaCoordinator<NodeIDType> coordinator = this.lookupCoordinator(serviceName);
    if (coordinator == null) {
      return true;
    }
    this.serviceProperties.remove(serviceName);
    MATCHERS_BY_SERVICE.remove(serviceName);
    return coordinator.deleteReplicaGroup(serviceName, epoch);
  }

  @Override
  public boolean deleteFinalState(String serviceName, int epoch) {
    // App-level cleanup: remove this epoch's containers and state directories.
    boolean isAppStateDeleted = this.xdnGigapaxosApp.deleteFinalState(serviceName, epoch);

    // Paxos-level cleanup: remove the epoch-final checkpoint from the paxos logger.
    // Without this, re-creating a destroyed service under the same name is refused
    // forever: the on-disk stopped epoch trips gigapaxos' going-back-in-time check
    // (createPaxosInstanceFinal's equalOrHigherVersionStopped), every AR throws
    // PaxosInstanceCreationException, and the reconfigurator resends START_EPOCH
    // indefinitely. The paxos, primary-backup, and sequential (Aw) coordinators all
    // share one PaxosManager, so delegating to paxosCoordinator covers every
    // paxos-backed service; for services without paxos state this is a no-op that
    // returns true.
    boolean isPaxosStateDeleted = this.paxosCoordinator.deleteFinalState(serviceName, epoch);

    return isAppStateDeleted && isPaxosStateDeleted;
  }

  @Override
  public Set<NodeIDType> getReplicaGroup(String serviceName) {
    var coordinator = this.lookupCoordinator(serviceName);
    if (coordinator == null) {
      return null;
    }
    return coordinator.getReplicaGroup(serviceName);
  }

  // Looks up the service's coordinator, lazily re-registering it after a process restart.
  private AbstractReplicaCoordinator<NodeIDType> lookupCoordinator(String serviceName) {
    AbstractReplicaCoordinator<NodeIDType> coordinator = this.serviceCoordinator.get(serviceName);
    if (coordinator != null) {
      return coordinator;
    }
    return this.recoverServiceRegistration(serviceName);
  }

  // On a process restart, gigapaxos log recovery replays straight into
  // XdnGigapaxosApp.restore(), which re-creates the service instance (and its containers)
  // without ever calling createReplicaGroup() -- the only writer of the serviceCoordinator
  // map -- so the node would 404 every request for a service it still hosts. Rebuild the
  // mapping from what recovery left behind: the app retains the ServiceProperty, and the
  // inferred sub-coordinator has already recovered the replica group from its own logs.
  // Registration is refused while the sub-coordinator has no recovered group (a restore
  // still in flight, or a service this node truly never hosted) so requests are never
  // routed into a coordinator that would drop them.
  private synchronized AbstractReplicaCoordinator<NodeIDType> recoverServiceRegistration(
      String serviceName) {
    AbstractReplicaCoordinator<NodeIDType> coordinator = this.serviceCoordinator.get(serviceName);
    if (coordinator != null) {
      return coordinator;
    }
    ServiceInstance instance = this.xdnGigapaxosApp.getServiceInstance(serviceName);
    if (instance == null || instance.property == null) {
      return null;
    }
    AbstractReplicaCoordinator<NodeIDType> inferred =
        this.inferCoordinatorByProperties(instance.property);
    if (inferred == null) {
      return null;
    }
    Set<NodeIDType> group = inferred.getReplicaGroup(serviceName);
    if (group == null || group.isEmpty()) {
      logger.log(
          Level.WARNING,
          "{0}:XdnReplicaCoordinator - cannot re-register recovered service {1}: "
              + "{2} has no replica group for it (yet)",
          new Object[] {myNodeID, serviceName, inferred.getClass().getSimpleName()});
      return null;
    }
    this.serviceCoordinator.put(serviceName, inferred);
    this.serviceProperties.put(serviceName, instance.property);
    registerMatchers(serviceName, instance.property);
    System.out.printf(
        ">> XDNReplicaCoordinator:%s re-registered recovered service %s with %s (group=%s)%n",
        myNodeID, serviceName, inferred.getClass().getSimpleName(), group);
    return inferred;
  }
}
