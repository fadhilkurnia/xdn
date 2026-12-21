package edu.umass.cs.xdn.service;

import edu.umass.cs.gigapaxos.interfaces.ExecutedCallback;
import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.reconfiguration.interfaces.ReconfigurableRequest;
import edu.umass.cs.utils.ZipFiles;
import edu.umass.cs.xdn.XdnHttpForwarderClient;
import edu.umass.cs.xdn.recorder.AbstractStateDiffRecorder;
import edu.umass.cs.xdn.request.XdnHttpRequest;
import edu.umass.cs.xdn.request.XdnHttpRequestBatch;
import edu.umass.cs.xdn.request.XdnStopRequest;
import edu.umass.cs.xdn.sandbox.SandboxManager;
import edu.umass.cs.xdn.utils.Shell;
import edu.umass.cs.xdn.utils.ShellOutput;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.*;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * NonDeterministicService handles all non-deterministic services in XDN.
 *
 * <p>Non-deterministic services use primary-backup replication: - Only the primary executes
 * requests against its Docker container. - After execution, the recorder captures the filesystem
 * state diff. - BlueGreenPrimaryBackupManager proposes the diff via Paxos to all replicas. - Backup
 * replicas apply the diff via applyStatediff().
 *
 * <p>State transfer during reconfiguration uses the getFinalState() → restore() path (rsync + tar),
 * bypassing GigaPaxos's checkpoint() mechanism entirely. checkpoint() returns a stub — it is
 * intentionally unused for this service type.
 *
 * <p>Lifecycle (restore() cases): xdn:init:… → createServiceInstance() only (no container yet) PBM
 * handles actual container startup via nondeter:start: and nondeter:startbackup: prefixes
 * nondeter:create:… → same as xdn:init:, legacy PBM prefix nondeter:start: →
 * initContainerizedService2() on primary nondeter:startbackup: → postInitialization() on backup
 * (recorder apply-side) xdn:final:… → reviveContainerizedService() on reconfiguration null → wipe
 * state (epoch end)
 */
public class NonDeterministicService {

  /**
   * Returned by checkpoint() for non-deterministic services. GigaPaxos uses checkpoint() only for
   * Paxos log truncation and single-node crash recovery. For non-deterministic services,
   * reconfiguration state transfer uses getFinalState() instead, so a stub here is intentional.
   *
   * <p>Note: single-node crash recovery is a known gap — see paxos-reconfiguration.md.
   */
  public static final String CHECKPOINT_STUB = "xdn:nondeter:checkpoint:stub";

  private final String myNodeId;

  // serviceName → current placement epoch
  private final Map<String, Integer> servicePlacementEpoch = new ConcurrentHashMap<>();

  // serviceName → ServiceInstance
  private final Map<String, ServiceInstance> serviceInstances = new ConcurrentHashMap<>();

  // Shared HTTP request cache
  private final Map<Long, Request> requestCache;

  // HTTP forwarder: sends requests to the local container
  private final XdnHttpForwarderClient httpForwarderClient;

  // Backup ports for forwarder client switch
  private final ConcurrentHashMap<String, Integer> backup1AllocatedPort = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Integer> backup2AllocatedPort = new ConcurrentHashMap<>();

  // serviceName+suffix ("-b1"/"-b2") → the ServiceInstance actually started as that backup.
  // Needed because serviceInstances only ever stores the primary instance.
  private final ConcurrentHashMap<String, ServiceInstance> backupInstances =
      new ConcurrentHashMap<>();

  // State diff recorder: captures and applies filesystem changes
  // Initialized lazily per service via SandboxManager
  private final AbstractStateDiffRecorder stateDiffRecorder;

  private final SandboxManager sandboxManager;

  private static final String DBG_HDR_NO_OP_EXECUTION = "___DNO";
  public static final boolean TIMING_HEADERS_ENABLED = Boolean.getBoolean("XDN_TIMING_HEADERS");

  private final Logger logger = Logger.getLogger(NonDeterministicService.class.getName());

  public NonDeterministicService(
      String myNodeId,
      Map<Long, Request> requestCache,
      SandboxManager sandboxManager,
      AbstractStateDiffRecorder stateDiffRecorder) {
    this.myNodeId = myNodeId;
    this.requestCache = requestCache;
    this.sandboxManager = sandboxManager;
    this.stateDiffRecorder = stateDiffRecorder;
    this.httpForwarderClient = new XdnHttpForwarderClient();
  }

  // -------------------------------------------------------------------------
  // execute()
  // -------------------------------------------------------------------------

  /**
   * Called by GigaPaxos (via PBM) on the primary after it wins the right to execute the request.
   * Forwards to the local container.
   *
   * <p>Backup replicas do not call execute() for HTTP requests — they receive state diffs via
   * applyStatediff() instead.
   */
  public boolean execute(Request request) {
    String serviceName = request.getServiceName();

    if (request instanceof XdnHttpRequest xdnHttpRequest) {
      if (xdnHttpRequest.getHttpRequest().headers().contains(DBG_HDR_NO_OP_EXECUTION)) {
        xdnHttpRequest.setHttpResponse(buildNoOpResponse());
        return true;
      }

      forwardToContainer(xdnHttpRequest);
      requestCache.remove(xdnHttpRequest.getRequestID());
      return true;
    }

    if (request instanceof XdnHttpRequestBatch batch) {
      forwardBatchToContainer(batch);
      requestCache.remove(batch.getRequestID());
      return true;
    }

    if (request instanceof XdnStopRequest stopRequest) {
      int epoch = stopRequest.getEpochNumber();
      // Capture final state before stopping. This is consumed by
      // getFinalState() during the reconfiguration START phase.
      captureFinalState(serviceName, epoch);
      return stopContainerInstance(serviceName, epoch);
    }

    logger.log(
        Level.WARNING,
        "{0}:NonDeterministicService unknown request type={1}",
        new Object[] {myNodeId, request.getClass().getSimpleName()});
    return false;
  }

  // -------------------------------------------------------------------------
  // checkpoint() — intentional stub
  // -------------------------------------------------------------------------

  /**
   * Not used for state transfer. Returns a stub so GigaPaxos does not crash on nil checkpoints. See
   * CHECKPOINT_STUB javadoc.
   */
  public String checkpoint(String name) {
    return CHECKPOINT_STUB;
  }

  // -------------------------------------------------------------------------
  // restore()
  // -------------------------------------------------------------------------

  /**
   * Routes based on state prefix:
   *
   * <p>null → wipe state xdn:init:… → createServiceInstance() only, no container non-deter:load:… →
   * same as above (legacy PBM prefix) non-deter:start-primary: → start container on primary
   * non-deter:start-backup1: → start recorder apply-side on backup + start container if eventual
   * non-deter:start-backup2: → start recorder apply-side on backup + start container if eventual
   * xdn:final:… → revive container from previous epoch state
   */
  public boolean restore(String name, String state) {
    if (state == null) {
      Integer epoch = servicePlacementEpoch.get(name);
      if (epoch == null) return true;
      return deleteContainerInstance(name, epoch);
    }

    // Strip legacy non-deter:load: prefix (added by PBM before passing to Paxos)
    if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_LOAD_PREFIX)) {
      state = state.substring(ServiceProperty.NON_DETERMINISTIC_LOAD_PREFIX.length());
    }

    if (state.startsWith(ServiceProperty.XDN_INITIAL_STATE_PREFIX)) {
      return createServiceInstance(name, state);
    }

    if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_START_PRIMARY_PREFIX)) {
      // Primary won the election — start the container
      return startContainerAsPrimary(name);
    }

    if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_START_BACKUP_PB_PREFIX)) {
      AbstractStateDiffRecorder.LiveDirType backup = null;
      if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_START_BACKUP1_PREFIX)) {
        backup = AbstractStateDiffRecorder.LiveDirType.BACKUP1;
      } else if (state.startsWith(ServiceProperty.NON_DETERMINISTIC_START_BACKUP2_PREFIX)) {
        backup = AbstractStateDiffRecorder.LiveDirType.BACKUP2;
      } else {
        throw new RuntimeException("Unknown backup prefix: " + state);
      }
      return startContainerAsBackup(name, backup);
    }

    if (state.startsWith(ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX)) {
      // Reconfiguration: restore from previous epoch's final state
      return reviveFromFinalState(name, state);
    }

    logger.log(
        Level.WARNING,
        "{0}:NonDeterministicService restore() unknown prefix for {1}: {2}",
        new Object[] {myNodeId, name, state});
    return false;
  }

  // -------------------------------------------------------------------------
  // BackupableApplication methods
  // -------------------------------------------------------------------------

  /**
   * Called by PBM's capture thread after a batch of requests complete. Atomically gets and clears
   * all filesystem changes since the last capture.
   */
  public byte[] captureStatediff(String serviceName) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService captureStatediff() unknown service={1}",
          new Object[] {myNodeId, serviceName});
      return null;
    }
    return stateDiffRecorder.captureStateDiff(serviceName, epoch);
  }

  public boolean saveStatediff(String serviceName, byte[] statediff, String filename) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService saveStatediff() unknown service={1}",
          new Object[] {myNodeId, serviceName});
      return false;
    }
    return stateDiffRecorder.saveStateDiff(serviceName, epoch, statediff, filename);
  }

  public boolean applySnpDiff(String serviceName, String filename) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService applySnpDiff() unknown service={1}",
          new Object[] {myNodeId, serviceName});
      return false;
    }
    return stateDiffRecorder.applySnpDiff(serviceName, epoch, filename);
  }

  public boolean writeToPrpDiff(String serviceName, String filename, byte[] encodedState) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) return false;
    return stateDiffRecorder.writeToPrpDiff(serviceName, epoch, filename, encodedState);
  }

  public String getPrpDiffFilePath(String serviceName, String filename) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) return null;
    return stateDiffRecorder.getPrpDiffFilePath(serviceName, epoch, filename);
  }

  public String getPrpDiffFilePath(String nodeID, String serviceName, String filename) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) return null;
    return stateDiffRecorder.getServiceBaseDir(nodeID, serviceName, epoch)
        + AbstractStateDiffRecorder.DIR_PROPOSED_STATEDIFF
        + filename;
  }

  public boolean linkPrpDiffToCmtDiff(String serviceName, String filename) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) return false;
    return stateDiffRecorder.linkPrpDiffToCmtDiff(serviceName, epoch, filename);
  }

  // -------------------------------------------------------------------------
  // Reconfigurable helpers
  // -------------------------------------------------------------------------

  public ReconfigurableRequest getStopRequest(String name, int epoch) {
    return new XdnStopRequest(name, epoch);
  }

  /**
   * Called by AR.handleRequestEpochFinalState() during reconfiguration. Tars the container's
   * bind-mounted state directory and returns it as a Base64 string (or a URL for large states).
   *
   * <p>Format: xdn:final:<epoch>::<servicePropertyJSON>::<base64tar> or url:<url>
   */
  public String getFinalState(String name, int epoch) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService getFinalState() unknown service={1}",
          new Object[] {myNodeId, name});
      return null;
    }

    // Ensure final state is captured (may already exist from XdnStopRequest)
    String finalStatePath =
        String.format("/tmp/xdn/final/%s/%s/%d/final_state.tar", myNodeId, name, epoch);
    if (!new java.io.File(finalStatePath).exists()) {
      boolean captured = captureFinalState(name, epoch);
      if (!captured) return null;
    }

    String finalStatePrefix =
        String.format("%s%d", ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX, epoch);

    java.io.File archive = new java.io.File(finalStatePath);
    int maxInlineBytes = 62500; // 62.5 KB (500 kbit)

    if (archive.length() <= maxInlineBytes) {
      try {
        byte[] bytes = Files.readAllBytes(Paths.get(finalStatePath));
        return String.format(
            "%s::%s::%s",
            finalStatePrefix,
            instance.property.toJsonString(),
            Base64.getEncoder().encodeToString(bytes));
      } catch (IOException e) {
        logger.log(
            Level.WARNING,
            "{0}:NonDeterministicService getFinalState() I/O error: {1}",
            new Object[] {myNodeId, e.getMessage()});
        return null;
      }
    } else {
      // Large state: pass by URL instead of inline Base64
      return ((edu.umass.cs.xdn.sandbox.DockerSandboxManager) sandboxManager)
          .buildFinalStateString(name, epoch, finalStatePath, instance.property.toJsonString());
    }
  }

  public boolean deleteFinalState(String name, int epoch) {
    return deleteContainerInstance(name, epoch);
  }

  public Integer getEpoch(String name) {
    return servicePlacementEpoch.get(name);
  }

  // -------------------------------------------------------------------------
  // Public helpers
  // -------------------------------------------------------------------------

  public boolean hostsService(String serviceName) {
    return serviceInstances.containsKey(serviceName);
  }

  public ServiceInstance getServiceInstance(String serviceName) {
    return serviceInstances.get(serviceName);
  }

  public ServiceInstance getBackupInstance(
      String serviceName, AbstractStateDiffRecorder.LiveDirType backup) {
    String suffix = backup == AbstractStateDiffRecorder.LiveDirType.BACKUP1 ? "-b1" : "-b2";
    return backupInstances.get(serviceName + suffix);
  }

  public boolean isPrimary(String serviceName) {
    // Delegated from XdnApp; actual primary tracking is in PBM.
    // NonDeterministicService itself does not track role — PBM does.
    // This method exists so XdnApp can expose it without knowing PBM directly.
    // XdnReplicaCoordinator queries PBM via PBRC.isPrimary() instead.
    return false; // placeholder — XRC queries PBRC directly
  }

  public Integer getActiveBackupPort(String name, AbstractStateDiffRecorder.LiveDirType backup) {
    if (backup == AbstractStateDiffRecorder.LiveDirType.BACKUP1) {
      return backup1AllocatedPort.get(name);
    } else {
      return backup2AllocatedPort.get(name);
    }
  }

  public String getServiceBaseDir(String serviceName) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) return null;
    return stateDiffRecorder.getServiceBaseDir(serviceName, epoch);
  }

  public String getStateDiffDir(String serviceName) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) return null;
    return stateDiffRecorder.getStateDiffDir(serviceName, epoch);
  }

  // -------------------------------------------------------------------------
  // Private: service lifecycle
  // -------------------------------------------------------------------------

  /**
   * Parses and stores the ServiceInstance metadata. Does NOT start the container — PBM drives that
   * separately via nondeter:start: (primary) or nondeter:startbackup: (backup).
   */
  private boolean createServiceInstance(String name, String state) {
    String encoded = state.substring(ServiceProperty.XDN_INITIAL_STATE_PREFIX.length());
    ServiceProperty property;
    try {
      property = ServiceProperty.createFromJsonString(encoded);
    } catch (Exception e) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService failed to parse ServiceProperty: {1}",
          new Object[] {myNodeId, e.getMessage()});
      return false;
    }

    int epoch = 0;
    int allocatedPort = sandboxManager.allocatePort();
    String networkName = String.format("net::%s:%s", myNodeId, name);
    List<String> containerNames = buildContainerNames(name, epoch, property);
    ServiceInstance instance =
        new ServiceInstance(property, name, networkName, allocatedPort, containerNames);

    sandboxManager.prepareStateDirectory(name, epoch);
    stateDiffRecorder.prepareServiceDirectories(name, epoch);
    // Note: preInitialization() is now called inside startContainerAsPrimary(),
    // not here - it mounts fuselog on primaryLive/ which only happens on primary.

    serviceInstances.put(name, instance);
    servicePlacementEpoch.put(name, epoch);

    logger.log(
        Level.INFO,
        "{0}:NonDeterministicService created instance for {1} (no container yet)",
        new Object[] {myNodeId, name});
    return true;
  }

  private final ConcurrentHashMap<String, Object> serviceInitLocks = new ConcurrentHashMap<>();

  /**
   * Starts the Docker container on the primary. Called from restore("nondeter:start:") after PBM
   * confirms this node is primary.
   */
  private boolean startContainerAsPrimary(String name) {
    synchronized (serviceInitLocks.computeIfAbsent(name, k -> new Object())) {
      return startContainerAsPrimaryLocked(name);
    }
  }

  private boolean startContainerAsPrimaryLocked(String name) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService startContainerAsPrimary() "
              + "called before createServiceInstance() for {1}",
          new Object[] {myNodeId, name});
      return false;
    }

    Integer epoch = servicePlacementEpoch.get(name);
    if (epoch == null) return false;

    // Step 1: rsync snapshot/ -> primaryLive/ to seed the FUSE mount with latest state.
    // --delete makes primaryLive/ match snapshot/ exactly. For a brand-new service, snapshot/
    // is empty, so primaryLive/ ends up empty.
    String snapshotDir = stateDiffRecorder.getSnapshotDir(name, epoch);
    String primaryLiveDir =
        stateDiffRecorder.getTargetDirectory(
            name, epoch, AbstractStateDiffRecorder.LiveDirType.PRIMARY);

    // A fuselog mount from an earlier run may still be on primaryLive/. The rsync below would
    // write through it, and --delete would remove files through it. Unmount first, and stop if
    // the directory is still a mount point.
    Shell.runCommand("sudo umount " + primaryLiveDir);
    if (Shell.runCommand("mountpoint -q " + primaryLiveDir) == 0) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService {1} is still a mount point, refusing to seed it for {2}",
          new Object[] {myNodeId, primaryLiveDir, name});
      return false;
    }

    Shell.runCommand("mkdir -p " + primaryLiveDir);
    Shell.runCommand(String.format("rsync -a --delete %s %s", snapshotDir, primaryLiveDir));

    // Step 2: Mount fuselog on primaryLive/ — start capturing writes.
    boolean preInit = stateDiffRecorder.preInitialization(name, epoch);
    if (!preInit) return false;

    // Step 3: Start the container with primaryLive/ as the volume mount.
    sandboxManager.createNetwork(name);
    boolean started = sandboxManager.startService(instance, epoch, primaryLiveDir);
    if (!started) return false;

    logger.log(
        Level.INFO,
        "{0}:NonDeterministicService container started as primary for {1}",
        new Object[] {myNodeId, name});
    return true;
  }

  /**
   * Starts the recorder apply-side on a backup node. Called from
   * restore("non-deter:start-backup1:") after PBM sends InitBackupPacket. No container is started -
   * backups only apply state diffs.
   */
  private boolean startContainerAsBackup(
      String name, AbstractStateDiffRecorder.LiveDirType backup) {
    logger.log(
        Level.WARNING,
        "{0}:NonDeterministicService.startContainerAsBackup({1}, {2})",
        new Object[] {myNodeId, name, backup});

    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService startContainerAsBackup() "
              + "called before createServiceInstance() for {1}",
          new Object[] {myNodeId, name});
      return false;
    }

    Integer epoch = servicePlacementEpoch.get(name);
    if (epoch == null) return false;

    // Step 1: Check if the live directory was already seeded from snp/ by initializeLiveDirectory()
    String backupLiveDir = stateDiffRecorder.getTargetDirectory(name, epoch, backup);
    if (!new java.io.File(backupLiveDir).isDirectory()) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService startContainerAsBackup() {2} is missing for {1},"
              + " initializeLiveDirectory() must run first",
          new Object[] {myNodeId, name, backupLiveDir});
      return false;
    }

    // Step 2: Start the container with backupLiveDir as the volume mount.
    // No recorder setup - backups receive diffs via applyStateDiff() → fuselog-apply.
    int allocatedPort = sandboxManager.allocatePort();
    if (backup == AbstractStateDiffRecorder.LiveDirType.BACKUP1) {
      backup1AllocatedPort.put(name, allocatedPort);
    } else {
      backup2AllocatedPort.put(name, allocatedPort);
    }

    sandboxManager.createNetwork(name);

    // Build backup-specific container names to avoid conflict between backup1 and backup2
    String suffix = backup == AbstractStateDiffRecorder.LiveDirType.BACKUP1 ? "-b1" : "-b2";
    List<String> backupContainerNames = buildContainerNames(name, epoch, instance.property, suffix);
    ServiceInstance backupInstance =
        new ServiceInstance(
            instance.property,
            name,
            String.format("net::%s:%s", myNodeId, name),
            allocatedPort,
            backupContainerNames);
    backupInstances.put(name + suffix, backupInstance);
    boolean started =
        sandboxManager.startService(backupInstance, epoch, backupLiveDir, allocatedPort);
    if (!started) return false;

    logger.log(
        Level.INFO,
        "{0}:NonDeterministicService container started as {2} backup for {1}",
        new Object[] {myNodeId, name, backup});
    return true;
  }

  public boolean stopContainerAsBackup(String name, AbstractStateDiffRecorder.LiveDirType backup) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return false;

    Integer epoch = servicePlacementEpoch.get(name);
    if (epoch == null) return false;

    // Stop each container by name
    String suffix = backup == AbstractStateDiffRecorder.LiveDirType.BACKUP1 ? "-b1" : "-b2";
    List<String> backupContainerNames = buildContainerNames(name, epoch, instance.property, suffix);
    for (String containerName : backupContainerNames) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService stopContainerAsBackup removing {1}",
          new Object[] {myNodeId, containerName});
      sandboxManager.stopContainer(containerName);
    }

    // Clear the backup live directory
    String backupLiveDir = stateDiffRecorder.getTargetDirectory(name, epoch, backup);
    Shell.runCommand("rm -rf " + backupLiveDir);

    // Clear stored port
    if (backup == AbstractStateDiffRecorder.LiveDirType.BACKUP1) {
      backup1AllocatedPort.remove(name);
    } else {
      backup2AllocatedPort.remove(name);
    }
    backupInstances.remove(name + suffix);

    return true;
  }

  public boolean deleteStateDiff(String serviceName, String filename) {
    Integer epoch = servicePlacementEpoch.get(serviceName);
    if (epoch == null) return false;
    return stateDiffRecorder.deleteStateDiff(serviceName, epoch, filename);
  }

  public void initializeLiveDirectory(String name, AbstractStateDiffRecorder.LiveDirType type) {
    Integer epoch = servicePlacementEpoch.get(name);
    if (epoch == null) throw new IllegalStateException("no placement epoch for " + name);

    String snapshotDir = stateDiffRecorder.getSnapshotDir(name, epoch); // ends with "/"
    String liveDir = stateDiffRecorder.getTargetDirectory(name, epoch, type); // ends with "/"

    // Refuse if a running container uses liveDir.
    ShellOutput ps = Shell.runCommandWithOutput("docker ps -q");
    if (ps.exitCode != 0) {
      throw new IllegalStateException("docker ps failed: " + ps.stderr.trim());
    }
    if (!ps.stdout.isBlank()) {
      String details = Shell.runCommandWithOutput("docker inspect " + ps.stdout.trim()).stdout;
      String dir = liveDir.replaceAll("/+$", "");
      if (details.contains("\"" + dir + "\"") || details.contains("\"" + dir + "/\"")) {
        throw new IllegalStateException(liveDir + " is already mounted by a running container");
      }
    }

    // The primary directory gets a fuselog mount. Writing into it would record diffs.
    if (type == AbstractStateDiffRecorder.LiveDirType.PRIMARY
        && Shell.runCommand("mountpoint -q " + liveDir) == 0) {
      throw new IllegalStateException(liveDir + " is still a mount point");
    }

    if (Shell.runCommand("mkdir -p " + liveDir) != 0
        || Shell.runCommand(String.format("rsync -a --delete %s %s", snapshotDir, liveDir)) != 0) {
      throw new IllegalStateException("failed to copy " + snapshotDir + " to " + liveDir);
    }
  }

  public boolean stopContainerAsPrimary(String name) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return false;
    Integer epoch = servicePlacementEpoch.get(name);
    if (epoch == null) return false;

    for (String containerName : instance.containerNames) {
      sandboxManager.stopContainer(containerName);
    }

    // If the unmount fails, stop here. Never rm -rf a live mount.
    if (!stateDiffRecorder.stopPrimaryRecorder(name, epoch)) return false;

    String primaryLiveDir =
        stateDiffRecorder.getTargetDirectory(
            name, epoch, AbstractStateDiffRecorder.LiveDirType.PRIMARY);
    Shell.runCommand("rm -rf " + primaryLiveDir);
    return true;
  }

  /**
   * Restores a service from a previous epoch's final state during reconfiguration. Unpacks the tar
   * into the new epoch's state directory, then starts the container.
   *
   * <p>Format: xdn:final:<epoch>::<servicePropertyJSON>::<base64tar|url:...>
   */
  private boolean reviveFromFinalState(String name, String state) {
    String[] parts = state.split("::");
    if (parts.length < 3) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService malformed xdn:final state for {1}",
          new Object[] {myNodeId, name});
      return false;
    }

    String prefixPart = parts[0];
    String encodedProperty = parts[1];
    String encodedState = parts[2];

    int prevEpoch;
    try {
      String[] tokens = prefixPart.split(":");
      prevEpoch = Integer.parseInt(tokens[tokens.length - 1]);
    } catch (NumberFormatException e) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService could not parse epoch from: {1}",
          new Object[] {myNodeId, prefixPart});
      return false;
    }
    int newEpoch = prevEpoch + 1;

    ServiceProperty property;
    try {
      property = ServiceProperty.createFromJsonString(encodedProperty);
    } catch (Exception e) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService failed to parse ServiceProperty: {1}",
          new Object[] {myNodeId, e.getMessage()});
      return false;
    }

    // Create the new epoch's directories, then seed snp/ with the previous epoch's final state.
    // No container is started here. The Blue-Green manager drives that after the epoch starts.
    sandboxManager.prepareStateDirectory(name, newEpoch);
    stateDiffRecorder.prepareServiceDirectories(name, newEpoch);

    String snapshotDir = stateDiffRecorder.getSnapshotDir(name, newEpoch);
    boolean stateRestored =
        sandboxManager.restoreStateFromSnapshot(name, newEpoch, encodedState, snapshotDir);
    if (!stateRestored) return false;

    int allocatedPort = sandboxManager.allocatePort();
    String networkName = String.format("net::%s:%s", myNodeId, name);
    List<String> containerNames = buildContainerNames(name, newEpoch, property);
    ServiceInstance instance =
        new ServiceInstance(property, name, networkName, allocatedPort, containerNames);

    serviceInstances.put(name, instance);
    servicePlacementEpoch.put(name, newEpoch);
    return true;
  }

  private boolean stopContainerInstance(String name, int epoch) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return true;
    return sandboxManager.stopService(instance);
  }

  private boolean deleteContainerInstance(String name, int epoch) {
    Integer liveEpoch = servicePlacementEpoch.get(name);
    if (liveEpoch != null && liveEpoch != epoch) {
      // A drop for an older epoch on a node that already moved on. The old containers went with
      // the stop. Remove only the old epoch's directories and keep the live instance.
      stateDiffRecorder.removeServiceRecorder(name, epoch);
      Shell.runCommand(
          "rm -rf "
              + ((edu.umass.cs.xdn.sandbox.DockerSandboxManager) sandboxManager)
                  .getStateDirectory(name, epoch));
      Shell.runCommand(
          "rm -rf "
              + ((edu.umass.cs.xdn.sandbox.DockerSandboxManager) sandboxManager)
                  .getFinalStateDirectory(name, epoch));
      return true;
    }

    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return true;

    boolean deleted = sandboxManager.deleteService(instance);
    if (deleted) {
      serviceInstances.remove(name);
      servicePlacementEpoch.remove(name);
      stateDiffRecorder.removeServiceRecorder(name, epoch);
      // Nothing else removes the empty e<epoch> directory made by getStateDirectory()
      String stateDir =
          ((edu.umass.cs.xdn.sandbox.DockerSandboxManager) sandboxManager)
              .getStateDirectory(name, epoch);
      Shell.runCommand("rm -rf " + stateDir);
      // The final state tar, its staging copy and any received tar of this epoch
      Shell.runCommand(
          "rm -rf "
              + ((edu.umass.cs.xdn.sandbox.DockerSandboxManager) sandboxManager)
                  .getFinalStateDirectory(name, epoch));
    }
    return deleted;
  }

  /** Captures the final state of the current placement epoch. Called by the manager's stop work. */
  public boolean captureFinalState(String name) {
    Integer epoch = servicePlacementEpoch.get(name);
    if (epoch == null) return false;
    return captureFinalState(name, epoch);
  }

  /**
   * Tars the contents of snp/ into the final state archive. Called by the stop work through the
   * overload above, and by getFinalState() when the stop work left no tar. snp/ holds every
   * committed diff after the drain, and nothing writes it once the apply thread is stopped.
   */
  private boolean captureFinalState(String name, int epoch) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return false;
    String snapshotDir = stateDiffRecorder.getSnapshotDir(name, epoch);
    String capturedPath = sandboxManager.captureStateSnapshot(name, epoch, snapshotDir);
    return capturedPath != null;
  }

  // -------------------------------------------------------------------------
  // Private: request forwarding
  // -------------------------------------------------------------------------

  private void forwardToContainer(XdnHttpRequest xdnRequest) {
    String serviceName = xdnRequest.getServiceName();
    ServiceInstance instance = serviceInstances.get(serviceName);
    if (instance == null) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService no instance for service={1}",
          new Object[] {myNodeId, serviceName});
      return;
    }
    try {
      FullHttpResponse response =
          httpForwarderClient.execute(
              "127.0.0.1", instance.allocatedHttpPort, copyHttpRequest(xdnRequest));
      xdnRequest.setHttpResponse(response);

      if (TIMING_HEADERS_ENABLED && response != null) {
        response.headers().set("X-E-EXC-TS-" + myNodeId, String.valueOf(System.nanoTime()));
      }
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService forward failed for {1}: {2}",
          new Object[] {myNodeId, serviceName, e.getMessage()});
    }
  }

  private void forwardBatchToContainer(XdnHttpRequestBatch batch) {
    String serviceName = batch.getServiceName();
    ServiceInstance instance = serviceInstances.get(serviceName);
    if (instance == null) return;
    try {
      java.util.List<FullHttpRequest> requests = new java.util.ArrayList<>();
      for (XdnHttpRequest r : batch.getRequestList()) {
        requests.add(copyHttpRequest(r));
      }
      java.util.List<FullHttpResponse> responses =
          httpForwarderClient.executePipelined("127.0.0.1", instance.allocatedHttpPort, requests);
      java.util.List<XdnHttpRequest> batchRequests = batch.getRequestList();
      for (int i = 0; i < batchRequests.size() && i < responses.size(); i++) {
        batchRequests.get(i).setHttpResponse(responses.get(i));
      }
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService batch forward failed for {1}: {2}",
          new Object[] {myNodeId, serviceName, e.getMessage()});
    }
  }

  private FullHttpRequest copyHttpRequest(XdnHttpRequest xdnRequest) {
    HttpRequest original = xdnRequest.getHttpRequest();
    HttpContent content = xdnRequest.getHttpRequestContent();
    FullHttpRequest copy =
        new DefaultFullHttpRequest(
            original.protocolVersion(),
            original.method(),
            original.uri(),
            content.content().copy());
    copy.headers().setAll(original.headers());
    copy.headers().set("X-XDN-ReqId", String.valueOf(xdnRequest.getRequestID()));
    return copy;
  }

  private FullHttpResponse buildNoOpResponse() {
    io.netty.buffer.ByteBuf content = Unpooled.copiedBuffer("NoOp".getBytes());
    FullHttpResponse r =
        new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, content);
    r.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, content.readableBytes());
    return r;
  }

  private List<String> buildContainerNames(
      String serviceName, int epoch, ServiceProperty property) {
    return buildContainerNames(serviceName, epoch, property, "");
  }

  private List<String> buildContainerNames(
      String serviceName, int epoch, ServiceProperty property, String suffix) {
    List<String> names = new java.util.ArrayList<>();
    for (int i = 0; i < property.getComponents().size(); i++) {
      names.add(String.format("c%d.e%d.%s.%s%s.xdn.io", i, epoch, serviceName, myNodeId, suffix));
    }
    return names;
  }

  // -------------------------------------------------------------------------
  // Public: request forwarding
  // -------------------------------------------------------------------------
  public boolean forwardToBackupContainer(
      String name, int port, XdnHttpRequest xdnRequest, ExecutedCallback callback) {
    try {
      FullHttpResponse response =
          httpForwarderClient.execute("127.0.0.1", port, copyHttpRequest(xdnRequest));
      if (response == null) {
        logger.log(
            Level.WARNING,
            "{0}:NonDeterministicService forwardToBackupContainer null response for {1}",
            new Object[] {myNodeId, name});
        return false;
      }
      xdnRequest.setHttpResponse(response);
      callback.executed(xdnRequest, true);
      return true;
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService forwardToBackupContainer failed for {1}: {2}",
          new Object[] {myNodeId, name, e.getMessage()});
      return false;
    }
  }

  public boolean forwardToBackupContainer(
      String name, int port, XdnHttpRequestBatch batch, ExecutedCallback callback) {
    try {
      List<XdnHttpRequest> inner = batch.getRequestList();
      List<FullHttpRequest> requests = new java.util.ArrayList<>();
      for (XdnHttpRequest r : inner) {
        requests.add(copyHttpRequest(r));
      }
      List<FullHttpResponse> responses =
          httpForwarderClient.executePipelined("127.0.0.1", port, requests);

      // Check everything before touching the batch, so a bad result leaves it unchanged
      boolean isComplete = responses.size() == inner.size();
      for (FullHttpResponse response : responses) {
        if (response == null) isComplete = false;
      }
      if (!isComplete) {
        logger.log(
            Level.WARNING,
            "{0}:NonDeterministicService forwardToBackupContainer incomplete batch response for"
                + " {1}",
            new Object[] {myNodeId, name});
        return false;
      }

      for (int i = 0; i < inner.size(); i++) {
        inner.get(i).setHttpResponse(responses.get(i));
      }
      callback.executed(batch, true);
      return true;
    } catch (Exception e) {
      logger.log(
          Level.WARNING,
          "{0}:NonDeterministicService forwardToBackupContainer batch failed for {1}: {2}",
          new Object[] {myNodeId, name, e.getMessage()});
      return false;
    }
  }

  // -------------------------------------------------------------------------
  // Public: LazyReplicaCoordinator (anti entropy)
  // -------------------------------------------------------------------------
  public byte[] getLazyAntiEntropyStateDigest(String name) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return null;
    if (!instance.property.getConsistencyModel().equals(ConsistencyModel.EVENTUAL)) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService refusing Lazy-only digest for non-EVENTUAL service {1}",
          new Object[] {myNodeId, name});
      return null;
    }
    Integer epoch = servicePlacementEpoch.get(name);
    if (epoch == null) return null;
    String primaryLiveDir =
        stateDiffRecorder.getTargetDirectory(
            name, epoch, AbstractStateDiffRecorder.LiveDirType.PRIMARY);
    Path mountDir = Paths.get(primaryLiveDir);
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
        if (Files.isRegularFile(path)) digest.update(Files.readAllBytes(path));
      }
      return digest.digest();
    } catch (NoSuchAlgorithmException | IOException e) {
      return null;
    }
  }

  public byte[] captureLazyAntiEntropyCheckpoint(String name) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return null;
    if (!instance.property.getConsistencyModel().equals(ConsistencyModel.EVENTUAL)) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService refusing Lazy-only checkpoint capture for "
              + "non-EVENTUAL service {1}",
          new Object[] {myNodeId, name});
      return null;
    }
    String tarPath = captureCheckpointTar(name);
    if (tarPath == null) return null;
    try {
      return Files.readAllBytes(Paths.get(tarPath));
    } catch (IOException e) {
      return null;
    }
  }

  private String captureCheckpointTar(String name) {
    Integer epoch = servicePlacementEpoch.get(name);
    ServiceInstance instance = serviceInstances.get(name);
    if (epoch == null || instance == null) return null;
    String primaryLiveDir =
        stateDiffRecorder.getTargetDirectory(
            name, epoch, AbstractStateDiffRecorder.LiveDirType.PRIMARY);
    String captureDirPath = String.format("/tmp/xdn/eventual/%s/%s/cap/", myNodeId, name);
    Shell.runCommand("rm -rf " + captureDirPath, true);
    Shell.runCommand("mkdir -p " + captureDirPath, true);
    String copyCommand = String.format("rsync -a %s %s", primaryLiveDir, captureDirPath);
    int attempts = 0;
    while (true) {
      if (++attempts >= 10) return null;
      if (Shell.runCommand(copyCommand, true) == 0) break;
    }
    String tarPath = String.format("/tmp/xdn/eventual/%s/%s/ckpt.tar", myNodeId, name);
    Shell.runCommand("rm -f " + tarPath, true);
    ZipFiles.zipDirectory(new File(captureDirPath), tarPath);
    return tarPath;
  }

  public boolean applyLazyAntiEntropyCheckpoint(String name, byte[] checkpoint) {
    ServiceInstance instance = serviceInstances.get(name);
    if (instance == null) return false;
    if (!instance.property.getConsistencyModel().equals(ConsistencyModel.EVENTUAL)) {
      logger.log(
          Level.SEVERE,
          "{0}:NonDeterministicService refusing Lazy-only checkpoint install for "
              + "non-EVENTUAL service {1}",
          new Object[] {myNodeId, name});
      return false;
    }
    if (checkpoint == null || checkpoint.length == 0) return false;
    String tarPath = String.format("/tmp/xdn/eventual/%s/%s/rcv_ckpt.tar", myNodeId, name);
    try {
      Files.createDirectories(Paths.get(tarPath).getParent());
      Files.write(
          Paths.get(tarPath),
          checkpoint,
          StandardOpenOption.CREATE,
          StandardOpenOption.TRUNCATE_EXISTING);
    } catch (IOException e) {
      return false;
    }
    return installCheckpointTar(name, tarPath);
  }

  private boolean installCheckpointTar(String name, String tarPath) {
    Integer epoch = servicePlacementEpoch.get(name);
    ServiceInstance instance = serviceInstances.get(name);
    if (epoch == null || instance == null) return false;
    if (!stopContainerInstance(name, epoch)) return false;
    String primaryLiveDir =
        stateDiffRecorder.getTargetDirectory(
            name, epoch, AbstractStateDiffRecorder.LiveDirType.PRIMARY);
    Shell.runCommand("rm -rf " + primaryLiveDir, true);
    Shell.runCommand("mkdir -p " + primaryLiveDir, true);
    ZipFiles.unzip(tarPath, primaryLiveDir);
    return sandboxManager.startService(instance, epoch, primaryLiveDir);
  }
}
