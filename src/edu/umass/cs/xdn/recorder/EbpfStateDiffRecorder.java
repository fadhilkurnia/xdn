package edu.umass.cs.xdn.recorder;

import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.utils.Config;
import edu.umass.cs.xdn.utils.Shell;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * State-diff recorder backed by {@code statediff_vfs}. This implementation intentionally mirrors
 * {@link FuselogStateDiffRecorder}. The native capturer does not daemonize. It remains a child of
 * XDN, and XDN retains its {@link Process} together with its command socket. This allows XDN to
 * detect startup failures. The native parent check also prevents orphaned BPF attachments if the
 * JVM exits. eBPF-specific behavior includes the explicit incomplete-capture marker and draining
 * replay writes after {@link #applyStateDiff(String, int, byte[])}.
 */
public class EbpfStateDiffRecorder extends AbstractStateDiffRecorder {

  // These binaries are a producer/consumer pair.
  // Their encoded state diffs are not interchangeable with fuselog-apply.
  private static final String EBPF_BIN_PATH = "/usr/local/bin/statediff_vfs";
  private static final String EBPF_APPLY_BIN_PATH = "/usr/local/bin/statediff_apply_vfs";

  private static final String defaultWorkingBasePath = "/tmp/xdn/state/ebpf/";

  // the default working base directory is /tmp/xdn/state/ebpf/
  private static final String workingBasePath =
      Config.getGlobalString(ReconfigurationConfig.RC.XDN_EBPF_BASE_DIR);

  private final String baseMountDirPath;
  private final String baseSocketDirPath;
  private final String baseDiffDirPath;

  // Few important state and working directories are defined as below.
  //  In the primary replica, there is the directory observed by the eBPF capturer.
  //  Because there can be multiple placement epochs for the same service, we put the epoch number
  //  in the path to differentiate them:
  //    /tmp/xdn/state/ebpf/<node-id>/
  //    /tmp/xdn/state/ebpf/<node-id>/mnt/
  //    /tmp/xdn/state/ebpf/<node-id>/mnt/<service-name>/e<epoch>/
  //
  //  Still in the primary replica, for each service and epoch, there is a socket file for the
  //  capturer to receive commands (e.g., capture stateDiff):
  //    /tmp/xdn/state/ebpf/<node-id>/sock/
  //    /tmp/xdn/state/ebpf/<node-id>/sock/<service-name>::e<epoch>.sock
  //
  //  In the backup replicas, there is a diff directory to store the latest stateDiff file received
  //  from the primary replica, which will be applied to the target directory by the
  //  statediff_apply_vfs program:
  //    /tmp/xdn/state/ebpf/<node-id>/diff/
  //    /tmp/xdn/state/ebpf/<node-id>/diff/<service-name>::e<epoch>.diff
  //
  //  TODO: introduce blob directory to decouple statediff transfer and order agreement.
  //  Using blob directory, the primary replica can write the captured stateDiff into a blob file
  //  and only returns the blob's digest in the captureStateDiff() method. Then the backup replicas
  //  can fetch the stateDiff blob file from the primary replica based on the digest and apply it to
  //  the target directory. This can avoid the extra overhead of transferring large stateDiff via
  //  the coordination layer (e.g., paxos) can make the stateDiff transfer more robust by leveraging
  //  existing blob transfer protocols (i.e., rsync). The blob directory is defined as below:
  //   /tmp/xdn/state/ebpf/<node-id>/blobs/<service-name>::e<epoch>::<digest>.blob

  // The process and command socket share one lifecycle.
  private record Capturer(Process process, SocketChannel socket) {}

  // mapping service name and epoch into its eBPF capturer (mirrors Fuselog's serviceFsSocket)
  private final Map<String, Map<Integer, Capturer>> serviceFsCapturer;

  private final Logger logger = Logger.getLogger(EbpfStateDiffRecorder.class.getSimpleName());

  public EbpfStateDiffRecorder(String nodeID) {
    super(nodeID, workingBasePath + nodeID + "/");
    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - initializing eBPF stateDiff recorder (bin=%s, apply=%s)",
            nodeID,
            EbpfStateDiffRecorder.class.getSimpleName(),
            EBPF_BIN_PATH,
            EBPF_APPLY_BIN_PATH));

    // Ensure that the recorder and apply binaries exist.
    File ebpf = new File(EBPF_BIN_PATH);
    if (!ebpf.exists()) {
      String errMessage = "recorder binary does not exist at " + EBPF_BIN_PATH;
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", nodeID, EbpfStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }
    File ebpfApplicator = new File(EBPF_APPLY_BIN_PATH);
    if (!ebpfApplicator.exists()) {
      String errMessage = "apply binary does not exist at " + EBPF_APPLY_BIN_PATH;
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", nodeID, EbpfStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }

    // Create working state dir, if not yet exist.
    // e.g., /tmp/xdn/state/ebpf/node1/mnt/
    this.baseMountDirPath = this.baseDirectoryPath + "mnt/";
    try {
      Files.createDirectories(Paths.get(this.baseMountDirPath));
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to create state directory: " + this.baseMountDirPath, e);
      throw new RuntimeException(e);
    }

    // Create socket dir, if not yet exist.
    // e.g., /tmp/xdn/state/ebpf/node1/sock/
    this.baseSocketDirPath = workingBasePath + nodeID + "/sock/";
    try {
      Files.createDirectories(Paths.get(this.baseSocketDirPath));
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to create socket directory: " + this.baseSocketDirPath, e);
      throw new RuntimeException(e);
    }

    // Create diff dir, if not yet exist.
    // e.g., /tmp/xdn/state/ebpf/node1/diff/
    this.baseDiffDirPath = workingBasePath + nodeID + "/diff/";
    try {
      Files.createDirectories(Paths.get(this.baseDiffDirPath));
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to create diff directory: " + this.baseDiffDirPath, e);
      throw new RuntimeException(e);
    }

    // Initialize mapping between serviceName to the capturer so we can send commands to the
    // capturer to capture stateDiff later.
    this.serviceFsCapturer = new ConcurrentHashMap<>();
  }

  @Override
  public String getTargetDirectory(String serviceName, int placementEpoch) {
    // Location: <base>/<node-id>/mnt/<service-name>/e<epoch>/
    return String.format("%s%s/e%d/", baseMountDirPath, serviceName, placementEpoch);
  }

  /** Returns the running capturer for this service and epoch, or null if there is none. */
  private Capturer getCapturer(String serviceName, int placementEpoch) {
    Map<Integer, Capturer> epochToCapturerMap = serviceFsCapturer.get(serviceName);
    return epochToCapturerMap == null ? null : epochToCapturerMap.get(placementEpoch);
  }

  @Override
  public boolean preInitialization(String serviceName, int placementEpoch) {
    String targetDir = this.getTargetDirectory(serviceName, placementEpoch);
    String socketFile = baseSocketDirPath + serviceName + "::" + placementEpoch + ".sock";

    // A backup being promoted to primary already holds the exact-byte replicated state at
    // targetDir. The rm below discards it (the new capture directory starts empty), so snapshot it
    // first and restore it after the capturer is relaunched. That way the promoted container opens
    // the previous primary's latest committed data (data.db + WAL) instead of an empty directory,
    // and -- because the restore is written while the new capturer is already running -- the
    // restored state becomes this primary's first captured diff, exactly as under Fuselog. For a
    // fresh primary targetDir is empty, so this is a no-op. snapshotDir is a sibling of mnt/ so
    // the rm below cannot touch it.
    String snapshotDir = targetDir.replaceFirst("/mnt/", "/promote-snapshot/");
    String[] existingFiles = new File(targetDir).list();
    boolean hadExistingState = existingFiles != null && existingFiles.length > 0;
    if (hadExistingState) {
      Shell.runCommand("rm -rf " + snapshotDir);
      Shell.runCommand("mkdir -p " + snapshotDir);
      int snapCode = Shell.runCommand(String.format("rsync -a %s %s", targetDir, snapshotDir));
      hadExistingState = (snapCode == 0);
      logger.log(
          Level.INFO,
          String.format(
              "%s:%s - snapshotted existing state for %s:%d before relaunch (promotion); rsync=%d",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch,
              snapCode));
    }

    // eBPF has no mount to unmount; stop the capturer before replacing its target directory.
    Capturer previous = getCapturer(serviceName, placementEpoch);
    if (previous != null) {
      stopCapturer(previous);
      serviceFsCapturer.get(serviceName).remove(placementEpoch);
    }

    // Create target state dir, if not yet exist.
    // e.g., /tmp/xdn/state/ebpf/node1/mnt/service1/
    Shell.runCommand("rm -rf " + targetDir);
    int code = Shell.runCommand("mkdir -p " + targetDir);
    if (code != 0) {
      String errMessage =
          String.format(
              "failed to create target state directory %s with exit code %d", targetDir, code);
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }

    // Initialize the capturer over the state dir, preparing its socket file.
    assert targetDir.length() > 1 : "invalid target state directory";
    assert targetDir.endsWith("/") : "target state directory should end with '/'";
    // remove the trailing '/' at the end of targetDir
    String targetDirPath = targetDir.substring(0, targetDir.length() - 1);

    // Shell.runCommand() waits for the command to exit. Because statediff_vfs runs for the
    // recorder's lifetime, start it directly and retain its Process for startup health checks and
    // shutdown.
    Process process;
    try {
      Files.deleteIfExists(Path.of(socketFile));
      ProcessBuilder processBuilder =
          new ProcessBuilder(EBPF_BIN_PATH, "--socket", socketFile, targetDirPath);
      // Discard stdout so an unread child pipe cannot fill. Inherit stderr for diagnostics.
      processBuilder.redirectOutput(ProcessBuilder.Redirect.DISCARD);
      processBuilder.redirectError(ProcessBuilder.Redirect.INHERIT);
      process = processBuilder.start();
    } catch (IOException e) {
      String errMessage =
          String.format("failed to start the eBPF capturer at %s: %s", targetDir, e.getMessage());
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage, e);
    }

    // The socket appears only after the BPF programs are loaded and attached. Retry the startup
    // race, but fail immediately if the child process exits.
    UnixDomainSocketAddress address = UnixDomainSocketAddress.of(Path.of(socketFile));
    SocketChannel socketChannel = null;
    final int maxAttempts = 100; // ~10s at 100ms intervals
    IOException lastError = null;
    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      // Fail immediately if the capturer exits before its socket becomes ready.
      if (!process.isAlive()) {
        throw new RuntimeException(
            String.format(
                "%s:%s - the eBPF capturer exited with code %d before opening %s; XDN must run as"
                    + " root to load BPF programs",
                this.nodeID,
                EbpfStateDiffRecorder.class.getSimpleName(),
                process.exitValue(),
                socketFile),
            lastError);
      }
      try {
        socketChannel = SocketChannel.open(StandardProtocolFamily.UNIX);
        if (socketChannel.connect(address)) {
          lastError = null;
          break;
        }
      } catch (IOException e) {
        lastError = e;
        try {
          socketChannel.close();
        } catch (IOException ignored) {
        }
        socketChannel = null;
      }
      try {
        Thread.sleep(100);
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(ie);
      }
    }
    if (socketChannel == null) {
      process.destroyForcibly();
      throw new RuntimeException(
          String.format(
              "%s:%s - failed to connect to the capturer socket at %s after %d attempts",
              this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), socketFile, maxAttempts),
          lastError);
    }

    // Update the capturer metadata.
    if (!serviceFsCapturer.containsKey(serviceName)) {
      serviceFsCapturer.put(serviceName, new ConcurrentHashMap<>());
    }
    serviceFsCapturer.get(serviceName).put(placementEpoch, new Capturer(process, socketChannel));

    // Restore the snapshotted state into the fresh capture directory (promotion), exact bytes. The
    // promoted container opens the previous primary's latest committed state (it recovers the WAL
    // on open regardless of the carried-over -shm). Writing while the new capturer is already
    // attached makes this restored state the new primary's initial captured state (propagated to
    // backups). Database-agnostic: no awareness of file internals.
    if (hadExistingState) {
      int restoreCode = Shell.runCommand(String.format("rsync -a %s %s", snapshotDir, targetDir));
      Shell.runCommand("rm -rf " + snapshotDir);
      logger.log(
          Level.INFO,
          String.format(
              "%s:%s - restored snapshotted state into capture dir for %s:%d (promotion);"
                  + " rsync=%d",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch,
              restoreCode));
    }

    return true;
  }

  @Override
  public boolean postInitialization(String serviceName, int placementEpoch) {
    assert serviceName != null : "serviceName should not be null";
    assert placementEpoch >= 0 : "placementEpoch should be non-negative";

    // Clear the accumulated init state diff so that subsequent captureStateDiff calls
    // only capture incremental writes from user requests. Without this, the first
    // captureStateDiff after a service like MySQL initializes would try to transfer
    // all init writes (potentially hundreds of MB), blocking the PrimaryEpoch lock.
    //
    // EXCEPTION: in RECORDER init-sync mode the bootstrap (init) state is exactly what we ship
    // in-band as the first ApplyStateDiff, so it must NOT be drained here -- the
    // PrimaryBackupManager captures and proposes it right after init. Only RSYNC init-sync drains
    // (it ships the init state out-of-band, making the buffered diffs redundant).
    boolean recorderInitSync =
        "RECORDER"
            .equalsIgnoreCase(
                Config.getGlobalString(ReconfigurationConfig.RC.XDN_PB_INIT_SYNC_MODE));
    Capturer capturer = getCapturer(serviceName, placementEpoch);
    if (!recorderInitSync && capturer != null) {
      drainStateDiff(capturer.socket(), serviceName, placementEpoch);
      logger.log(
          Level.INFO,
          String.format(
              "%s:%s - cleared init stateDiff for service=%s epoch=%d",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch));
    }
    return true;
  }

  // Maximum plausible state diff for a single HTTP request (100 MB).
  // Values above this indicate protocol desynchronization (garbage size header).
  private static final long MAX_STATEDIFF_BYTES = 100L * 1024 * 1024;

  // A result size of 0 is a successful empty capture. UINT64_MAX means that capture may be
  // incomplete. Java reads UINT64_MAX as signed -1L.
  private static final long STATEDIFF_CAPTURE_FAILED = -1L;

  private static String toHexString(byte[] bytes) {
    StringBuilder sb = new StringBuilder();
    for (byte b : bytes) {
      sb.append(String.format("%02X ", b));
    }
    return sb.toString().trim();
  }

  /**
   * Sends 'g' to the capturer and reads and discards the response, effectively clearing the
   * accumulated statediff log. Used during init to discard writes from service start-up.
   *
   * <p>The capturer's socket protocol has no separate clear command; 'g' gets-and-clears atomically
   * (see capture_and_send in statediff_vfs.c). Sending any unknown command makes it log "Unknown
   * capture command" and drop the client, which is why this reuses 'g' exactly as Fuselog does.
   */
  private void drainStateDiff(SocketChannel socketChannel, String serviceName, int placementEpoch) {
    try {
      socketChannel.write(ByteBuffer.wrap("g".getBytes()));
    } catch (IOException e) {
      logger.log(
          Level.WARNING,
          String.format(
              "%s:%s - failed to send drain command for service=%s epoch=%d: %s",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch,
              e.getMessage()));
      return;
    }

    // Read 8-byte little-endian size header.
    ByteBuffer sizeBuffer = ByteBuffer.allocate(8);
    sizeBuffer.order(ByteOrder.LITTLE_ENDIAN);
    try {
      int numRead = 0;
      while (numRead < 8) {
        int n = socketChannel.read(sizeBuffer);
        if (n < 0) {
          logger.log(
              Level.WARNING,
              String.format(
                  "%s:%s - socket closed reading drain size header for service=%s epoch=%d",
                  this.nodeID,
                  EbpfStateDiffRecorder.class.getSimpleName(),
                  serviceName,
                  placementEpoch));
          return;
        }
        numRead += n;
      }
    } catch (IOException e) {
      logger.log(
          Level.WARNING,
          String.format(
              "%s:%s - failed to read drain size header for service=%s epoch=%d: %s",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch,
              e.getMessage()));
      return;
    }

    long size = sizeBuffer.getLong(0);
    if (size == STATEDIFF_CAPTURE_FAILED) {
      throw new RuntimeException(
          String.format(
              "the eBPF capturer reported an incomplete capture while draining service=%s epoch=%d",
              serviceName, placementEpoch));
    }
    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - draining %d bytes of init statediff for service=%s epoch=%d",
            this.nodeID,
            EbpfStateDiffRecorder.class.getSimpleName(),
            size,
            serviceName,
            placementEpoch));
    if (size <= 0) {
      return;
    }
    // Allow up to 1 GB — MySQL init can produce hundreds of MB.
    if (size > 1024L * 1024 * 1024) {
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - implausibly large drain size=%d for service=%s epoch=%d, aborting drain",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              size,
              serviceName,
              placementEpoch));
      return;
    }

    // Read and discard payload in 64 KB chunks.
    ByteBuffer chunk = ByteBuffer.allocate(65536);
    long remaining = size;
    try {
      while (remaining > 0) {
        chunk.clear();
        if (remaining < chunk.capacity()) {
          chunk.limit((int) remaining);
        }
        int n = socketChannel.read(chunk);
        if (n < 0) {
          logger.log(
              Level.WARNING,
              String.format(
                  "%s:%s - socket closed while draining statediff for service=%s epoch=%d"
                      + " (%d/%d bytes drained)",
                  this.nodeID,
                  EbpfStateDiffRecorder.class.getSimpleName(),
                  serviceName,
                  placementEpoch,
                  size - remaining,
                  size));
          return;
        }
        remaining -= n;
      }
    } catch (IOException e) {
      logger.log(
          Level.WARNING,
          String.format(
              "%s:%s - error draining statediff for service=%s epoch=%d: %s",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch,
              e.getMessage()));
    }
  }

  /**
   * Closes the current socket channel for the given service/epoch and reconnects to the capturer's
   * Unix domain socket. This restores protocol synchronization when the socket stream has become
   * desynchronized (e.g., after a read timeout that left the capturer stuck mid-send).
   *
   * <p>The capturer process remains running and accepts the replacement client connection.
   *
   * @return the new SocketChannel on success, or null on failure.
   */
  private SocketChannel reconnectSocket(String serviceName, int placementEpoch) {
    String socketFile = baseSocketDirPath + serviceName + "::" + placementEpoch + ".sock";
    Map<Integer, Capturer> epochToCapturerMap = serviceFsCapturer.get(serviceName);

    // Close the old channel — this sends EOF to the capturer, making it drop the client.
    Process process = null;
    if (epochToCapturerMap != null) {
      Capturer old = epochToCapturerMap.get(placementEpoch);
      if (old != null) {
        process = old.process();
        try {
          old.socket().close();
        } catch (IOException ignored) {
        }
        epochToCapturerMap.remove(placementEpoch);
      }
    }

    if (process == null || !process.isAlive()) {
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - cannot reconnect for service=%s epoch=%d: the capturer process is gone",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch));
      return null;
    }

    // The capturer's event loop polls accept() with a short timeout; give it time to cycle.
    try {
      Thread.sleep(300);
    } catch (InterruptedException ignored) {
      Thread.currentThread().interrupt();
    }

    // Retry connecting up to 10 times (2 seconds total).
    for (int attempt = 1; attempt <= 10; attempt++) {
      try {
        SocketChannel newChannel = SocketChannel.open(StandardProtocolFamily.UNIX);
        UnixDomainSocketAddress address = UnixDomainSocketAddress.of(Path.of(socketFile));
        boolean connected = newChannel.connect(address);
        if (connected) {
          if (epochToCapturerMap != null) {
            epochToCapturerMap.put(placementEpoch, new Capturer(process, newChannel));
          }
          logger.log(
              Level.INFO,
              String.format(
                  "%s:%s - reconnected to capturer socket for service=%s epoch=%d (attempt %d)",
                  this.nodeID,
                  EbpfStateDiffRecorder.class.getSimpleName(),
                  serviceName,
                  placementEpoch,
                  attempt));
          return newChannel;
        }
        newChannel.close();
      } catch (IOException e) {
        logger.log(
            Level.WARNING,
            String.format(
                "%s:%s - reconnect attempt %d failed for service=%s epoch=%d: %s",
                this.nodeID,
                EbpfStateDiffRecorder.class.getSimpleName(),
                attempt,
                serviceName,
                placementEpoch,
                e.getMessage()));
      }
      try {
        Thread.sleep(200);
      } catch (InterruptedException ignored) {
        Thread.currentThread().interrupt();
      }
    }

    logger.log(
        Level.SEVERE,
        String.format(
            "%s:%s - failed to reconnect to capturer socket for service=%s epoch=%d after 10"
                + " attempts",
            this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), serviceName, placementEpoch));
    return null;
  }

  @Override
  public byte[] captureStateDiff(String serviceName, int placementEpoch) {
    assert serviceName != null : "serviceName should not be null";
    assert placementEpoch >= 0 : "placementEpoch should be non-negative";

    Map<Integer, Capturer> epochToCapturerMap = serviceFsCapturer.get(serviceName);
    if (epochToCapturerMap == null) {
      logger.log(
          Level.WARNING,
          String.format(
              "%s:%s - no capturer map for service=%s, returning null",
              this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), serviceName));
      return null;
    }
    Capturer capturer = epochToCapturerMap.get(placementEpoch);
    if (capturer == null) {
      logger.log(
          Level.WARNING,
          String.format(
              "%s:%s - no capturer for service=%s epoch=%d, returning null",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch));
      return null;
    }
    SocketChannel socketChannel = capturer.socket();

    long startTime = System.nanoTime();

    // Send get command (g) to the capturer
    try {
      logger.log(
          Level.FINEST,
          String.format(
              "%s:%s - sending capturer command",
              this.nodeID, EbpfStateDiffRecorder.class.getSimpleName()));
      socketChannel.write(ByteBuffer.wrap("g".getBytes()));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    // Wait for response indicating the stateDiff size.
    ByteBuffer sizeBuffer = ByteBuffer.allocate(8);
    sizeBuffer.order(ByteOrder.LITTLE_ENDIAN);
    sizeBuffer.clear();
    logger.log(
        Level.FINEST,
        String.format(
            "%s:%s - reading capturer response",
            this.nodeID, EbpfStateDiffRecorder.class.getSimpleName()));
    int numRead = 0;
    try {
      int n;
      while (numRead < 8) {
        n = socketChannel.read(sizeBuffer);
        if (n < 0) {
          logger.log(
              Level.SEVERE,
              String.format(
                  "%s:%s - capturer socket closed while reading size header after %d bytes;"
                      + " reconnecting",
                  this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), numRead));
          reconnectSocket(serviceName, placementEpoch);
          return null;
        }
        numRead += n;
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    long stateDiffSize = sizeBuffer.getLong(0);
    logger.log(
        Level.FINE,
        String.format(
            "%s:%s - receiving stateDiff with size=%d bytes",
            this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), stateDiffSize));

    // Never treat an incomplete capture as empty. Fail closed to prevent backup divergence.
    if (stateDiffSize == STATEDIFF_CAPTURE_FAILED) {
      String errMessage =
          String.format(
              "the eBPF capturer reported an incomplete capture for service=%s epoch=%d;"
                  + " failing closed rather than replicating a partial state diff",
              serviceName, placementEpoch);
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }

    // Sanity-check the size. If it is negative or implausibly large, the socket is
    // desynchronized (leftover payload bytes from a previous incomplete read are being
    // misinterpreted as a size header).  Close and reconnect to restore the protocol.
    if (stateDiffSize < 0 || stateDiffSize > MAX_STATEDIFF_BYTES) {
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - garbage stateDiffSize=%d (raw LE bytes=[%s]); reconnecting socket",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              stateDiffSize,
              toHexString(sizeBuffer.array())));
      reconnectSocket(serviceName, placementEpoch);
      return null;
    }

    // Read all the stateDiff based on the obtained size.
    // For small diffs (common case), use fast blocking reads on the Unix domain socket
    // to avoid the overhead of Selector.open() + configureBlocking per call.
    // For large diffs (>1MB), use a Selector-based read with timeout to detect capturer stalls.
    final long LARGE_DIFF_THRESHOLD = 1024 * 1024; // 1 MB
    final long PAYLOAD_READ_TIMEOUT_MS = 5000;
    ByteBuffer stateDiffBuffer = ByteBuffer.allocate((int) stateDiffSize);
    numRead = 0;
    if (stateDiffSize <= LARGE_DIFF_THRESHOLD) {
      // Fast path: blocking reads — no Selector overhead.
      try {
        while (numRead < stateDiffSize) {
          int n = socketChannel.read(stateDiffBuffer);
          if (n < 0) {
            logger.log(
                Level.SEVERE,
                String.format(
                    "%s:%s - socket closed after reading %d/%d bytes",
                    this.nodeID,
                    EbpfStateDiffRecorder.class.getSimpleName(),
                    numRead,
                    stateDiffSize));
            return null;
          }
          numRead += n;
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    } else {
      // Large diff path: Selector with timeout to detect capturer stalls.
      try {
        socketChannel.configureBlocking(false);
        try (Selector selector = Selector.open()) {
          SelectionKey key = socketChannel.register(selector, SelectionKey.OP_READ);
          while (numRead < stateDiffSize) {
            int ready = selector.select(PAYLOAD_READ_TIMEOUT_MS);
            if (ready == 0) {
              logger.log(
                  Level.SEVERE,
                  String.format(
                      "%s:%s - timeout after %dms reading payload; received %d/%d bytes."
                          + " Reconnecting socket to restore protocol sync"
                          + " (the capturer may be stuck in send_batch).",
                      this.nodeID,
                      EbpfStateDiffRecorder.class.getSimpleName(),
                      PAYLOAD_READ_TIMEOUT_MS,
                      numRead,
                      stateDiffSize));
              key.cancel();
              reconnectSocket(serviceName, placementEpoch);
              return null;
            }
            selector.selectedKeys().clear();
            int n = socketChannel.read(stateDiffBuffer);
            if (n < 0) {
              logger.log(
                  Level.SEVERE,
                  String.format(
                      "%s:%s - socket closed after reading %d/%d bytes",
                      this.nodeID,
                      EbpfStateDiffRecorder.class.getSimpleName(),
                      numRead,
                      stateDiffSize));
              key.cancel();
              return null;
            }
            numRead += n;
          }
          key.cancel();
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      } finally {
        try {
          socketChannel.configureBlocking(true);
        } catch (IOException e) {
          logger.log(
              Level.WARNING,
              String.format(
                  "%s:%s - failed to restore blocking mode: %s",
                  this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), e.getMessage()));
        }
      }
    }

    byte[] stateDiff = stateDiffBuffer.array();

    long endTime = System.nanoTime();
    long elapsedTime = endTime - startTime;
    double elapsedTimeMs = (double) elapsedTime / 1_000_000.0;
    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - capturing stateDiff within %f ms, size=%d bytes",
            this.nodeID,
            EbpfStateDiffRecorder.class.getSimpleName(),
            elapsedTimeMs,
            stateDiff.length));

    return stateDiff;
  }

  @Override
  public boolean applyStateDiff(String serviceName, int placementEpoch, byte[] encodedState) {
    assert serviceName != null : "serviceName should not be null";
    assert placementEpoch >= 0 : "placementEpoch should be non-negative";
    assert encodedState != null : "encoded stateDiff should not be null";

    logger.log(
        Level.FINER,
        String.format(
            "%s:%s - applying stateDiff name=%s epoch=%d size=%d bytes",
            this.nodeID,
            EbpfStateDiffRecorder.class.getSimpleName(),
            serviceName,
            placementEpoch,
            encodedState.length));

    String diffFile = this.baseDiffDirPath + serviceName + "::" + placementEpoch + ".diff";
    String targetDir = this.getTargetDirectory(serviceName, placementEpoch);

    // Store stateDiff into an external .diff file.
    try {
      FileOutputStream outputStream;
      outputStream = new FileOutputStream(diffFile);
      outputStream.write(encodedState);
      outputStream.flush();
      outputStream.close();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    // statediff_apply_vfs consumes the capturer's native format and takes positional
    // <diff-file> <target-directory> arguments.
    int exitCode = Shell.runCommand(List.of(EBPF_APPLY_BIN_PATH, diffFile, targetDir), true);
    if (exitCode != 0) {
      String errMessage =
          String.format(
              "failed to apply stateDiff for service %s epoch %d with exit code %d",
              serviceName, placementEpoch, exitCode);
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }

    // Replay writes are also captured locally on the backup. Discard those events so a later
    // promotion does not publish already-applied changes as a new diff.
    Capturer capturer = getCapturer(serviceName, placementEpoch);
    if (capturer != null) {
      drainStateDiff(capturer.socket(), serviceName, placementEpoch);
    }

    return true;
  }

  @Override
  public boolean removeServiceRecorder(String serviceName, int placementEpoch) {
    assert serviceName != null : "serviceName should not be null";
    assert placementEpoch >= 0 : "placementEpoch should be non-negative";

    String targetDir = this.getTargetDirectory(serviceName, placementEpoch);

    // eBPF has no mount to unmount; stop the foreground capturer instead.
    Map<Integer, Capturer> epochToCapturerMap = serviceFsCapturer.get(serviceName);
    if (epochToCapturerMap != null) {
      Capturer removed = epochToCapturerMap.remove(placementEpoch);
      if (removed != null) {
        stopCapturer(removed);
      }
    }

    int rmRetCode = Shell.runCommand("rm -rf " + targetDir, false);
    if (rmRetCode != 0) {
      logger.log(
          Level.WARNING,
          String.format(
              "%s:%s - failed to remove target directory %s with exit code %d",
              this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), targetDir, rmRetCode));
      return false;
    }

    // prune this epoch's socket and stateDiff files, which otherwise outlive the service
    Shell.runCommand(
        String.format(
            "rm -f %s%s::%d.sock %s%s::%d.diff",
            baseSocketDirPath,
            serviceName,
            placementEpoch,
            baseDiffDirPath,
            serviceName,
            placementEpoch));

    return true;
  }

  /**
   * Closes the command socket, requests graceful process termination, and force-kills the capturer
   * if it does not exit within two seconds.
   */
  private static void stopCapturer(Capturer capturer) {
    try {
      capturer.socket().close();
    } catch (IOException ignored) {
    }

    Process process = capturer.process();
    if (!process.isAlive()) {
      return;
    }
    process.destroy();
    try {
      if (!process.waitFor(2, TimeUnit.SECONDS)) {
        process.destroyForcibly();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      process.destroyForcibly();
    }
  }

  /**********************************************************************************************
   *                        Non-Deterministic Initialization Methods                            *
   *********************************************************************************************/

  @Override
  public void initContainerSync(
      String myNodeId,
      String serviceName,
      Map<String, InetAddress> ipAddresses,
      int placementEpoch,
      String sshKey) {

    // Obtain the backup nodes' IDs and their corresponding IP addresses.
    // The backup nodes are all the nodes except the current node.
    Set<String> backupNodes =
        ipAddresses.keySet().stream()
            .filter(node -> !node.equals(myNodeId.toString()))
            .map(String::toLowerCase)
            .collect(Collectors.toSet());
    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - initializing container sync for service %s epoch %d with backup nodes %s (ip:"
                + " %s)",
            myNodeId,
            EbpfStateDiffRecorder.class.getSimpleName(),
            serviceName,
            placementEpoch,
            backupNodes,
            ipAddresses));

    // Prepare the backup replicas' target directory on each backup node, which is where we will
    // sync the data from current replica and also where statediff_apply_vfs will apply the
    // stateDiff. e.g., backup-node1 => <base>/backup-node1/mnt/<serviceName>/e<epoch>/
    String currentReplica = this.baseDirectoryPath;
    Map<String, String> backupIdToTargetPaths = new HashMap<>();
    backupNodes.forEach(
        node ->
            backupIdToTargetPaths.put(
                node, String.format("%s%s/", EbpfStateDiffRecorder.workingBasePath, node)));

    String mntDir = String.format("mnt/%s/", serviceName);
    String username = Shell.runCommandWithOutput("whoami").stdout.trim();

    // Copy data to other replicas
    Boolean allSyncSuccess = false;
    int count = 0;

    int numBackupReplicas = backupIdToTargetPaths.size();
    ExecutorService executor = Executors.newFixedThreadPool(numBackupReplicas);

    while (!allSyncSuccess) {
      if (++count > 10) {
        throw new RuntimeException("Failed running rsync after 10 iterations");
      }

      allSyncSuccess = true;
      List<Future<Boolean>> futures = new ArrayList<>();

      for (String key : backupIdToTargetPaths.keySet()) {
        final String replicaKey = key;
        final String targetReplica = backupIdToTargetPaths.get(replicaKey);
        futures.add(
            executor.submit(
                () ->
                    syncReplicaWithRsync(
                        currentReplica,
                        targetReplica,
                        ipAddresses.get(replicaKey).getHostAddress(),
                        mntDir,
                        username,
                        sshKey)));
      }

      for (Future<Boolean> future : futures) {
        try {
          if (!future.get()) {
            allSyncSuccess = false;
          }
        } catch (InterruptedException | ExecutionException e) {
          e.printStackTrace();
          allSyncSuccess = false;
        }
      }

      try {
        Thread.sleep(3000);
      } catch (InterruptedException e) {
        e.printStackTrace();
      }
    }

    executor.shutdown();

    Capturer capturer = getCapturer(serviceName, placementEpoch);
    if (capturer == null) {
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - no capturer for service=%s epoch=%d in initContainerSync",
              this.nodeID,
              EbpfStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch));
      return;
    }

    // RSYNC already transfers the bootstrap state. Discard changes buffered during that
    // synchronization so they are not sent again as the first incremental diff. The 'g' command
    // gets and clears atomically. There is no separate clear command.
    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - clearing stateDiff log after rsync for service=%s epoch=%d",
            this.nodeID, EbpfStateDiffRecorder.class.getSimpleName(), serviceName, placementEpoch));
    drainStateDiff(capturer.socket(), serviceName, placementEpoch);
  }

  private boolean syncReplicaWithRsync(
      String currentReplica,
      String targetReplica,
      String hostAddr,
      String mntDir,
      String username,
      String sshKey) {
    int exitCode;
    // Use List<String> to pass args directly to ProcessBuilder without shell interpretation.
    // This avoids quoting issues and lets us include multi-word SSH options correctly.
    if ("127.0.0.1".equals(hostAddr)) {
      exitCode =
          Shell.runCommand(
              List.of(
                  "rsync",
                  "-avz",
                  "--delete",
                  "--human-readable",
                  "--omit-dir-times",
                  "--omit-link-times",
                  "--include=mnt/",
                  "--include=" + mntDir,
                  "--include=" + mntDir + "***",
                  "--exclude=*",
                  currentReplica,
                  targetReplica),
              true);
    } else {
      // Build SSH rsh command. StrictHostKeyChecking=no is required because the JVM runs as root
      // and root may not have remote hosts in its known_hosts file.
      String sshCmd =
          sshKey != null && !sshKey.trim().isEmpty()
              ? "ssh -i " + sshKey + " -o StrictHostKeyChecking=no"
              : "ssh -o StrictHostKeyChecking=no";
      // rsync needs IPv6 literals bracketed in user@host:path, else it mis-parses the
      // colons as the host:path separator (an IPv6-only cluster otherwise fails to sync).
      String sshHost = hostAddr.contains(":") ? "[" + hostAddr + "]" : hostAddr;
      exitCode =
          Shell.runCommand(
              List.of(
                  "rsync",
                  "-avz",
                  "--delete",
                  "--human-readable",
                  "--omit-dir-times",
                  "--omit-link-times",
                  "-e",
                  sshCmd,
                  "--include=mnt/",
                  "--include=" + mntDir,
                  "--include=" + mntDir + "***",
                  "--exclude=*",
                  currentReplica,
                  username + "@" + sshHost + ":" + targetReplica),
              true);
    }

    if (exitCode != 0) {
      System.out.println(String.format("Failed to sync %s to %s", currentReplica, targetReplica));
      return false;
    }

    return true;
  }
}
