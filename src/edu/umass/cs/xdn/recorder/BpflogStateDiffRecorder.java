package edu.umass.cs.xdn.recorder;

import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.utils.Config;
import edu.umass.cs.xdn.utils.Shell;
import java.io.EOFException;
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
 * State-diff recorder backed by {@code bpflog}. This implementation intentionally mirrors {@link
 * FuselogStateDiffRecorder}. The native capturer does not daemonize. It remains a child of XDN, and
 * XDN retains its {@link Process} together with its command socket. This allows XDN to detect
 * startup failures. The native parent check also prevents orphaned BPF attachments if the JVM
 * exits. bpflog-specific behavior includes the explicit incomplete-capture marker and draining
 * replay writes after {@link #applyStateDiff(String, int, byte[])}.
 */
public class BpflogStateDiffRecorder extends AbstractStateDiffRecorder {

  // These binaries are a producer/consumer pair.
  // Their encoded state diffs are not interchangeable with fuselog-apply.
  private static final String BPFLOG_BIN_PATH = "/usr/local/bin/bpflog";
  private static final String BPFLOG_APPLY_BIN_PATH = "/usr/local/bin/bpflog-apply";

  private static final String defaultWorkingBasePath = "/tmp/xdn/state/bpflog/";

  // the default working base directory is /tmp/xdn/state/bpflog/
  private static final String workingBasePath =
      Config.getGlobalString(ReconfigurationConfig.RC.XDN_BPFLOG_BASE_DIR);

  private final String baseMountDirPath;
  private final String baseSocketDirPath;
  private final String baseDiffDirPath;

  // Few important state and working directories are defined as below.
  //  In the primary replica, there is the directory observed by bpflog.
  //  Because there can be multiple placement epochs for the same service, we put the epoch number
  //  in the path to differentiate them:
  //    /tmp/xdn/state/bpflog/<node-id>/
  //    /tmp/xdn/state/bpflog/<node-id>/mnt/
  //    /tmp/xdn/state/bpflog/<node-id>/mnt/<service-name>/e<epoch>/
  //
  //  Still in the primary replica, for each service and epoch, there is a socket file for the
  //  capturer to receive commands (e.g., capture stateDiff):
  //    /tmp/xdn/state/bpflog/<node-id>/sock/
  //    /tmp/xdn/state/bpflog/<node-id>/sock/<service-name>::e<epoch>.sock
  //
  //  In the backup replicas, there is a diff directory to store the latest stateDiff file received
  //  from the primary replica, which will be applied to the target directory by the
  //  bpflog-apply program:
  //    /tmp/xdn/state/bpflog/<node-id>/diff/
  //    /tmp/xdn/state/bpflog/<node-id>/diff/<service-name>::e<epoch>.diff
  //
  //  TODO: introduce blob directory to decouple statediff transfer and order agreement.
  //  Using blob directory, the primary replica can write the captured stateDiff into a blob file
  //  and only returns the blob's digest in the captureStateDiff() method. Then the backup replicas
  //  can fetch the stateDiff blob file from the primary replica based on the digest and apply it to
  //  the target directory. This can avoid the extra overhead of transferring large stateDiff via
  //  the coordination layer (e.g., paxos) can make the stateDiff transfer more robust by leveraging
  //  existing blob transfer protocols (i.e., rsync). The blob directory is defined as below:
  //   /tmp/xdn/state/bpflog/<node-id>/blobs/<service-name>::e<epoch>::<digest>.blob

  // The process and command socket share one lifecycle.
  private record Capturer(Process process, SocketChannel socket) {}

  // mapping service name and epoch into its bpflog process (mirrors Fuselog's serviceFsSocket)
  private final Map<String, Map<Integer, Capturer>> serviceFsCapturer;

  private final Logger logger = Logger.getLogger(BpflogStateDiffRecorder.class.getSimpleName());

  public BpflogStateDiffRecorder(String nodeID) {
    super(nodeID, workingBasePath + nodeID + "/");
    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - initializing bpflog stateDiff recorder (bin=%s, apply=%s)",
            nodeID,
            BpflogStateDiffRecorder.class.getSimpleName(),
            BPFLOG_BIN_PATH,
            BPFLOG_APPLY_BIN_PATH));

    // Ensure that the recorder and apply binaries exist.
    File bpflog = new File(BPFLOG_BIN_PATH);
    if (!bpflog.exists()) {
      String errMessage = "recorder binary does not exist at " + BPFLOG_BIN_PATH;
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", nodeID, BpflogStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }
    File bpflogApplicator = new File(BPFLOG_APPLY_BIN_PATH);
    if (!bpflogApplicator.exists()) {
      String errMessage = "apply binary does not exist at " + BPFLOG_APPLY_BIN_PATH;
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s", nodeID, BpflogStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }

    // Create working state dir, if not yet exist.
    // e.g., /tmp/xdn/state/bpflog/node1/mnt/
    this.baseMountDirPath = this.baseDirectoryPath + "mnt/";
    try {
      Files.createDirectories(Paths.get(this.baseMountDirPath));
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to create state directory: " + this.baseMountDirPath, e);
      throw new RuntimeException(e);
    }

    // Create socket dir, if not yet exist.
    // e.g., /tmp/xdn/state/bpflog/node1/sock/
    this.baseSocketDirPath = workingBasePath + nodeID + "/sock/";
    try {
      Files.createDirectories(Paths.get(this.baseSocketDirPath));
    } catch (IOException e) {
      logger.log(Level.SEVERE, "Failed to create socket directory: " + this.baseSocketDirPath, e);
      throw new RuntimeException(e);
    }

    // Create diff dir, if not yet exist.
    // e.g., /tmp/xdn/state/bpflog/node1/diff/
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
              BpflogStateDiffRecorder.class.getSimpleName(),
              serviceName,
              placementEpoch,
              snapCode));
    }

    // bpflog has no mount to unmount; stop the capturer before replacing its target directory.
    Capturer previous = getCapturer(serviceName, placementEpoch);
    if (previous != null) {
      stopCapturer(previous);
      serviceFsCapturer.get(serviceName).remove(placementEpoch);
    }

    // Create target state dir, if not yet exist.
    // e.g., /tmp/xdn/state/bpflog/node1/mnt/service1/
    Shell.runCommand("rm -rf " + targetDir);
    int code = Shell.runCommand("mkdir -p " + targetDir);
    if (code != 0) {
      String errMessage =
          String.format(
              "failed to create target state directory %s with exit code %d", targetDir, code);
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s",
              this.nodeID, BpflogStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }

    // Initialize the capturer over the state dir, preparing its socket file.
    assert targetDir.length() > 1 : "invalid target state directory";
    assert targetDir.endsWith("/") : "target state directory should end with '/'";
    // remove the trailing '/' at the end of targetDir
    String targetDirPath = targetDir.substring(0, targetDir.length() - 1);

    // Shell.runCommand() waits for the command to exit. Because bpflog runs for the
    // recorder's lifetime, start it directly and retain its Process for startup health checks and
    // shutdown.
    Process process;
    try {
      Files.deleteIfExists(Path.of(socketFile));
      ProcessBuilder processBuilder =
          new ProcessBuilder(
              BPFLOG_BIN_PATH,
              // Without this flag, stores through a shared writable mmap are not captured.
              "--mmap-snapshot",
              // State diffs often hold whole database pages, which compress well.
              "--compress",
              "--socket",
              socketFile,
              targetDirPath);
      // Discard stdout so an unread child pipe cannot fill. Inherit stderr for diagnostics.
      processBuilder.redirectOutput(ProcessBuilder.Redirect.DISCARD);
      processBuilder.redirectError(ProcessBuilder.Redirect.INHERIT);
      process = processBuilder.start();
    } catch (IOException e) {
      String errMessage =
          String.format("failed to start bpflog at %s: %s", targetDir, e.getMessage());
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s",
              this.nodeID, BpflogStateDiffRecorder.class.getSimpleName(), errMessage));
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
                "%s:%s - bpflog exited with code %d before opening %s; XDN must run as"
                    + " root to load BPF programs",
                this.nodeID,
                BpflogStateDiffRecorder.class.getSimpleName(),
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
              this.nodeID, BpflogStateDiffRecorder.class.getSimpleName(), socketFile, maxAttempts),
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
              BpflogStateDiffRecorder.class.getSimpleName(),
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
              BpflogStateDiffRecorder.class.getSimpleName(),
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

  /**
   * Discards what the capturer has accumulated, such as the writes of a service that is starting
   * up. The 'c' command also makes the capturer forget which bytes the backups already have.
   * Reading a batch with 'g' and ignoring it would not, and later batches only hold what changed
   * since the last one.
   *
   * @throws RuntimeException if the capturer does not confirm. Its log would then still hold the
   *     changes, or it is no longer capturing.
   */
  private void drainStateDiff(SocketChannel socketChannel, String serviceName, int placementEpoch) {
    long size;
    try {
      size = sendCommand(socketChannel, 'c');
    } catch (IOException e) {
      throw captureFailure("failed to clear the state diff", serviceName, placementEpoch, e);
    }
    if (size != 0) {
      throw captureFailure(
          "the capturer reported an incomplete capture", serviceName, placementEpoch, null);
    }
  }

  /** Sends a one-byte command and returns the length that the capturer answers with. */
  private static long sendCommand(SocketChannel socketChannel, char command) throws IOException {
    socketChannel.write(ByteBuffer.wrap(new byte[] {(byte) command}));
    ByteBuffer sizeBuffer = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
    while (sizeBuffer.hasRemaining()) {
      if (socketChannel.read(sizeBuffer) < 0) {
        throw new EOFException("the capturer closed its socket");
      }
    }
    return sizeBuffer.getLong(0);
  }

  /** Logs a failed capture and returns the exception to throw. */
  private RuntimeException captureFailure(
      String problem, String serviceName, int placementEpoch, Exception cause) {
    String message =
        String.format("%s for service=%s epoch=%d", problem, serviceName, placementEpoch);
    logger.log(
        Level.SEVERE,
        String.format(
            "%s:%s - %s", this.nodeID, BpflogStateDiffRecorder.class.getSimpleName(), message),
        cause);
    return new RuntimeException(message, cause);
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
              BpflogStateDiffRecorder.class.getSimpleName(),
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
                  BpflogStateDiffRecorder.class.getSimpleName(),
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
                BpflogStateDiffRecorder.class.getSimpleName(),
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
            this.nodeID,
            BpflogStateDiffRecorder.class.getSimpleName(),
            serviceName,
            placementEpoch));
    return null;
  }

  /**
   * Returns the changes since the last capture, which is an empty array if there are none.
   *
   * @throws RuntimeException if the changes could not be captured. A null result would be
   *     replicated as an empty state diff, and the clients would get replies for requests whose
   *     effects no backup has.
   */
  @Override
  public byte[] captureStateDiff(String serviceName, int placementEpoch) {
    assert serviceName != null : "serviceName should not be null";
    assert placementEpoch >= 0 : "placementEpoch should be non-negative";

    Capturer capturer = getCapturer(serviceName, placementEpoch);
    if (capturer == null) {
      throw captureFailure("no capturer is running", serviceName, placementEpoch, null);
    }

    long startTime = System.nanoTime();
    byte[] stateDiff;
    try {
      long size = sendCommand(capturer.socket(), 'g');
      if (size == STATEDIFF_CAPTURE_FAILED) {
        throw captureFailure(
            "the capturer reported an incomplete capture", serviceName, placementEpoch, null);
      }
      if (size < 0 || size > MAX_STATEDIFF_BYTES) {
        throw new IOException("the capturer announced a state diff of " + size + " bytes");
      }
      stateDiff = readStateDiff(capturer.socket(), (int) size);
    } catch (IOException e) {
      // The capturer keeps a batch that it could not send in full, so after reconnecting the next
      // capture returns these changes as well.
      reconnectSocket(serviceName, placementEpoch);
      throw captureFailure("failed to capture the state diff", serviceName, placementEpoch, e);
    }

    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - capturing stateDiff within %f ms, size=%d bytes",
            this.nodeID,
            BpflogStateDiffRecorder.class.getSimpleName(),
            (System.nanoTime() - startTime) / 1_000_000.0,
            stateDiff.length));
    return stateDiff;
  }

  /**
   * Reads a state diff of a known size. Small ones, the common case, use plain blocking reads to
   * avoid the overhead of a Selector. Large ones time out if the capturer stalls.
   */
  private static byte[] readStateDiff(SocketChannel socketChannel, int size) throws IOException {
    final int largeDiffThreshold = 1024 * 1024;
    final long readTimeoutMs = 5000;
    ByteBuffer stateDiff = ByteBuffer.allocate(size);

    if (size <= largeDiffThreshold) {
      while (stateDiff.hasRemaining()) {
        if (socketChannel.read(stateDiff) < 0) {
          throw new EOFException("the capturer closed its socket within a state diff");
        }
      }
      return stateDiff.array();
    }

    socketChannel.configureBlocking(false);
    try (Selector selector = Selector.open()) {
      SelectionKey key = socketChannel.register(selector, SelectionKey.OP_READ);
      while (stateDiff.hasRemaining()) {
        if (selector.select(readTimeoutMs) == 0) {
          throw new IOException(
              String.format(
                  "timeout after %d ms with %d of %d bytes received",
                  readTimeoutMs, stateDiff.position(), size));
        }
        selector.selectedKeys().clear();
        if (socketChannel.read(stateDiff) < 0) {
          throw new EOFException("the capturer closed its socket within a state diff");
        }
      }
      key.cancel();
    }
    socketChannel.configureBlocking(true);
    return stateDiff.array();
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
            BpflogStateDiffRecorder.class.getSimpleName(),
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

    // bpflog-apply consumes the capturer's native format and takes positional
    // <diff-file> <target-directory> arguments.
    int exitCode = Shell.runCommand(List.of(BPFLOG_APPLY_BIN_PATH, diffFile, targetDir), true);
    if (exitCode != 0) {
      String errMessage =
          String.format(
              "failed to apply stateDiff for service %s epoch %d with exit code %d",
              serviceName, placementEpoch, exitCode);
      logger.log(
          Level.SEVERE,
          String.format(
              "%s:%s - %s",
              this.nodeID, BpflogStateDiffRecorder.class.getSimpleName(), errMessage));
      throw new RuntimeException(errMessage);
    }

    // Replay writes are also captured locally on the backup. Discard those events so a later
    // promotion does not publish already-applied changes as a new diff.
    Capturer capturer = getCapturer(serviceName, placementEpoch);
    if (capturer != null) {
      try {
        drainStateDiff(capturer.socket(), serviceName, placementEpoch);
      } catch (RuntimeException e) {
        // The state diff itself is applied, and a promotion starts a new capturer.
        logger.log(
            Level.WARNING,
            String.format(
                "%s:%s - the capturer of a backup no longer works for service=%s epoch=%d",
                this.nodeID,
                BpflogStateDiffRecorder.class.getSimpleName(),
                serviceName,
                placementEpoch));
      }
    }

    return true;
  }

  @Override
  public boolean removeServiceRecorder(String serviceName, int placementEpoch) {
    assert serviceName != null : "serviceName should not be null";
    assert placementEpoch >= 0 : "placementEpoch should be non-negative";

    String targetDir = this.getTargetDirectory(serviceName, placementEpoch);

    // bpflog has no mount to unmount; stop the foreground capturer instead.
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
              this.nodeID, BpflogStateDiffRecorder.class.getSimpleName(), targetDir, rmRetCode));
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
            BpflogStateDiffRecorder.class.getSimpleName(),
            serviceName,
            placementEpoch,
            backupNodes,
            ipAddresses));

    // Prepare the backup replicas' target directory on each backup node, which is where we will
    // sync the data from current replica and also where bpflog-apply will apply the
    // stateDiff. e.g., backup-node1 => <base>/backup-node1/mnt/<serviceName>/e<epoch>/
    String currentReplica = this.baseDirectoryPath;
    Map<String, String> backupIdToTargetPaths = new HashMap<>();
    backupNodes.forEach(
        node ->
            backupIdToTargetPaths.put(
                node, String.format("%s%s/", BpflogStateDiffRecorder.workingBasePath, node)));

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
      throw captureFailure("no capturer is running", serviceName, placementEpoch, null);
    }

    // RSYNC already transfers the bootstrap state. Discard changes buffered during that
    // synchronization so they are not sent again as the first incremental diff.
    logger.log(
        Level.INFO,
        String.format(
            "%s:%s - clearing stateDiff log after rsync for service=%s epoch=%d",
            this.nodeID,
            BpflogStateDiffRecorder.class.getSimpleName(),
            serviceName,
            placementEpoch));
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
