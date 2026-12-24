package edu.umass.cs.xdn.eval;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * Backup-side agent of the NiLiCon-style CRIU baseline ({@code -Dcriu.mode=nilicon} in {@link
 * BaselineCriuReplica}, engine in {@link CriuNiliconEngine}). One long-lived process per backup,
 * run as root:
 *
 * <pre>
 *   sudo java -cp jars/gigapaxos-1.0.10.jar:jars/nio-1.2.1.jar \
 *       [-Dcriu.nilicon.dir=/dev/shm/criu-nl] [-Dcriu.nilicon.ctrl.port=2391] \
 *       edu.umass.cs.xdn.eval.CriuNiliconBackup
 * </pre>
 *
 * <p>It accepts ONE persistent TCP control connection from the primary (a new connection replaces
 * the old session) and serves three commands, all in binary big-endian framing:
 *
 * <ul>
 *   <li>{@code PREP k prev port}: pre-spawn {@code criu page-server --images-dir <dir>/k --port
 *       port [--prev-images-dir <dir>/prev] [--auto-dedup] --status-fd 1} and reply READY once it
 *       listens and the previously spawned page-server has exited. CRIU 3.x page-servers serve
 *       exactly one dump session and then exit, so there is one page-server per checkpoint; the
 *       primary sends PREP k+1 when dump k starts, so the next one is already listening when the
 *       next epoch ends. Page-server k is spawned right away on its own port (ports rotate), while
 *       k-1 may still be receiving; only READY waits for k-1 to exit, so the parent pagemap that
 *       dump k reads is complete.
 *   <li>{@code META k files...}: write the non-page image files of checkpoint k (inventory, stats,
 *       ...) into {@code <dir>/k}, wait for page-server k to exit (all pages received and its
 *       images closed) and reply ACK with the received page bytes. ACK k therefore means "pages and
 *       metadata of checkpoint k are on this backup".
 *   <li>{@code ABORT k}: kill page-server k (a failed dump) and drop its directory.
 * </ul>
 *
 * <p>All checkpoint directories are kept by default (a restore needs the whole pre-dump chain;
 * {@code --auto-dedup} punches the parent pages each new dump overwrites, so /dev/shm usage stays
 * near the working set). {@code -Dcriu.nilicon.keep.dirs=N} prunes to the last N (breaks restore).
 * Only memory is replicated: files the checkpointed container writes to disk (e.g. MySQL's datadir)
 * are NOT copied, which favors this baseline.
 */
public final class CriuNiliconBackup {

  private static final Logger LOG = Logger.getLogger(CriuNiliconBackup.class.getName());

  // Commands (primary -> backup) and replies (backup -> primary).
  static final int CMD_HELLO = 1;
  static final int CMD_PREP = 2;
  static final int CMD_META = 3;
  static final int CMD_ABORT = 4;
  static final int RSP_HELLO = 101;
  static final int RSP_READY = 102;
  static final int RSP_ACK = 103;

  static final int DEFAULT_CTRL_PORT = Integer.getInteger("criu.nilicon.ctrl.port", 2391);
  private static final String DIR = System.getProperty("criu.nilicon.dir", "/dev/shm/criu-nl");
  private static final boolean AUTO_DEDUP =
      Boolean.parseBoolean(System.getProperty("criu.nilicon.auto.dedup", "true"));
  private static final int KEEP_DIRS = Integer.getInteger("criu.nilicon.keep.dirs", 0);
  private static final String CRIU_BIN = System.getProperty("criu.bin", "criu");
  private static final long READY_TIMEOUT_MS = Long.getLong("criu.nilicon.ready.timeout.ms", 5000);
  private static final long PS_EXIT_TIMEOUT_MS =
      Long.getLong("criu.nilicon.ps.exit.timeout.ms", 30000);

  private static final ExecutorService STATUS_READERS =
      Executors.newCachedThreadPool(r -> daemon(r, "nilicon-status-reader"));

  private final int ctrlPort;
  private final Object lock = new Object();
  // checkpoint index -> page-server process (only while this session lives)
  private final TreeMap<Integer, Process> pageServers = new TreeMap<>();
  private final Set<Integer> aborted = new HashSet<>();
  private ExecutorService prepExecutor;
  private ExecutorService metaExecutor;

  private CriuNiliconBackup(int ctrlPort) {
    this.ctrlPort = ctrlPort;
  }

  public static void main(String[] args) throws Exception {
    int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_CTRL_PORT;
    if (!"root".equals(System.getProperty("user.name"))) {
      System.err.println("CriuNiliconBackup must run as root (criu page-server needs it)");
      System.exit(1);
    }
    CriuNiliconBackup agent = new CriuNiliconBackup(port);
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  synchronized (agent.lock) {
                    agent.pageServers.values().forEach(Process::destroyForcibly);
                  }
                }));
    agent.serve();
  }

  private void serve() throws IOException {
    resetState();
    try (ServerSocket ss = new ServerSocket(ctrlPort)) {
      ss.setReuseAddress(true);
      LOG.info("CriuNiliconBackup listening on :" + ctrlPort + " dir=" + DIR);
      while (true) {
        Socket s = ss.accept();
        LOG.info("control connection from " + s.getRemoteSocketAddress());
        try {
          handleSession(s);
        } catch (IOException e) {
          LOG.log(Level.WARNING, "control session ended", e);
        } finally {
          try {
            s.close();
          } catch (IOException ignored) {
            // ignore
          }
          shutdownExecutors();
        }
      }
    }
  }

  private void resetState() {
    synchronized (lock) {
      for (Process p : pageServers.values()) {
        p.destroyForcibly();
      }
      pageServers.clear();
      aborted.clear();
    }
    deleteRecursively(Paths.get(DIR));
    try {
      Files.createDirectories(Paths.get(DIR));
    } catch (IOException e) {
      throw new IllegalStateException("cannot create " + DIR, e);
    }
  }

  private void shutdownExecutors() {
    if (prepExecutor != null) {
      prepExecutor.shutdownNow();
    }
    if (metaExecutor != null) {
      metaExecutor.shutdownNow();
    }
  }

  private void handleSession(Socket s) throws IOException {
    s.setTcpNoDelay(true);
    DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream(), 1 << 16));
    DataOutputStream out =
        new DataOutputStream(new BufferedOutputStream(s.getOutputStream(), 1 << 16));
    shutdownExecutors();
    prepExecutor = Executors.newSingleThreadExecutor(r -> daemon(r, "nilicon-prep"));
    metaExecutor = Executors.newSingleThreadExecutor(r -> daemon(r, "nilicon-meta"));
    while (true) {
      int cmd;
      try {
        cmd = in.readInt();
      } catch (java.io.EOFException e) {
        LOG.info("primary closed the control connection");
        return;
      }
      switch (cmd) {
        case CMD_HELLO:
          {
            long session = in.readLong();
            resetState();
            LOG.info("new session " + session);
            synchronized (out) {
              out.writeInt(RSP_HELLO);
              out.writeUTF(criuVersion());
              out.flush();
            }
            break;
          }
        case CMD_PREP:
          {
            int k = in.readInt();
            int prev = in.readInt();
            int port = in.readInt();
            prepExecutor.submit(() -> doPrep(out, k, prev, port));
            break;
          }
        case CMD_META:
          {
            int k = in.readInt();
            int n = in.readInt();
            List<String> names = new ArrayList<>(n);
            List<byte[]> blobs = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
              names.add(in.readUTF());
              byte[] b = new byte[in.readInt()];
              in.readFully(b);
              blobs.add(b);
            }
            long recvNs = System.nanoTime();
            metaExecutor.submit(() -> doMeta(out, k, names, blobs, recvNs));
            break;
          }
        case CMD_ABORT:
          {
            int k = in.readInt();
            doAbort(k);
            break;
          }
        default:
          throw new IOException("unknown command " + cmd);
      }
    }
  }

  private static Thread daemon(Runnable r, String name) {
    Thread t = new Thread(r, name);
    t.setDaemon(true);
    return t;
  }

  static String ckptDir(String root, int k) {
    return root + "/" + k;
  }

  private void doPrep(DataOutputStream out, int k, int prev, int port) {
    long t0 = System.nanoTime();
    String err = "";
    boolean ok = false;
    try {
      // the previously spawned page-server (normally k-1, possibly still serving dump k-1)
      Process before;
      synchronized (lock) {
        Map.Entry<Integer, Process> e = pageServers.lowerEntry(k);
        before = e == null ? null : e.getValue();
      }
      String dir = ckptDir(DIR, k);
      Files.createDirectories(Paths.get(dir));
      List<String> cmd = new ArrayList<>();
      cmd.add(CRIU_BIN);
      cmd.add("page-server");
      cmd.add("--images-dir");
      cmd.add(dir);
      cmd.add("--port");
      cmd.add(String.valueOf(port));
      if (prev >= 0) {
        cmd.add("--prev-images-dir");
        cmd.add(ckptDir(DIR, prev));
      }
      if (AUTO_DEDUP) {
        cmd.add("--auto-dedup");
      }
      cmd.add("--status-fd");
      cmd.add("1");
      cmd.add("-o");
      cmd.add(DIR + "/page-server-" + k + ".log");
      ProcessBuilder pb = new ProcessBuilder(cmd);
      pb.redirectError(ProcessBuilder.Redirect.appendTo(new File(DIR + "/page-server.stderr")));
      Process p = pb.start();
      synchronized (lock) {
        if (aborted.contains(k)) {
          p.destroyForcibly();
          throw new IOException("aborted");
        }
        pageServers.put(k, p);
      }
      ok = waitReady(p, port);
      if (!ok) {
        err = "page-server " + k + " not ready: " + tail(DIR + "/page-server-" + k + ".log");
        p.destroyForcibly();
      }
      // Spawned (on another port) while k-1 may still be receiving; READY is only sent once k-1
      // exited, i.e. its pagemap (the parent k reads when dump k opens it) is complete.
      if (ok && before != null && !before.waitFor(PS_EXIT_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
        LOG.warning("page-server before " + k + " still alive after timeout; killing it");
        before.destroyForcibly();
      }
      // drop old page-server log files
      Files.deleteIfExists(Paths.get(DIR + "/page-server-" + (k - 8) + ".log"));
    } catch (Exception e) {
      err = String.valueOf(e);
      LOG.log(Level.WARNING, "PREP " + k + " failed", e);
    }
    long us = (System.nanoTime() - t0) / 1000;
    try {
      synchronized (out) {
        out.writeInt(RSP_READY);
        out.writeInt(k);
        out.writeBoolean(ok);
        out.writeLong(us);
        out.writeUTF(err);
        out.flush();
      }
    } catch (IOException e) {
      LOG.log(Level.WARNING, "cannot send READY " + k, e);
    }
  }

  /** Ready = criu wrote its status byte to fd 1, or (fallback) the port is in LISTEN state. */
  private static boolean waitReady(Process p, int port) throws InterruptedException {
    CompletableFuture<Integer> statusByte =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                InputStream is = p.getInputStream();
                return is.read();
              } catch (IOException e) {
                return -1;
              }
            },
            STATUS_READERS);
    long deadline = System.currentTimeMillis() + READY_TIMEOUT_MS;
    while (System.currentTimeMillis() < deadline) {
      if (statusByte.isDone()) {
        Integer b = statusByte.getNow(-1);
        if (b != null && b >= 0) {
          return true;
        }
        // EOF: either criu closed fd 1 after the byte (handled above) or it died
        return p.isAlive() && isListening(port);
      }
      if (!p.isAlive()) {
        return false;
      }
      if (isListening(port)) {
        return true;
      }
      Thread.sleep(1);
    }
    return false;
  }

  static boolean isListening(int port) {
    String hexPort = String.format(":%04X", port);
    for (String f : new String[] {"/proc/net/tcp", "/proc/net/tcp6"}) {
      try {
        for (String line : Files.readAllLines(Paths.get(f))) {
          String[] cols = line.trim().split("\\s+");
          if (cols.length > 3 && cols[1].endsWith(hexPort) && "0A".equals(cols[3])) {
            return true;
          }
        }
      } catch (IOException ignored) {
        // not Linux or no permission
      }
    }
    return false;
  }

  private void doMeta(
      DataOutputStream out, int k, List<String> names, List<byte[]> blobs, long recvNs) {
    long t0 = System.nanoTime();
    boolean ok = false;
    long pagesBytes = 0;
    long metaBytes = 0;
    String err = "";
    try {
      String dir = ckptDir(DIR, k);
      Files.createDirectories(Paths.get(dir));
      for (int i = 0; i < names.size(); i++) {
        String name = names.get(i);
        if (name.contains("/") || name.startsWith(".")) {
          throw new IOException("bad file name " + name);
        }
        Files.write(Paths.get(dir, name), blobs.get(i));
        metaBytes += blobs.get(i).length;
      }
      Process p;
      synchronized (lock) {
        p = pageServers.get(k);
      }
      if (p == null) {
        err = "no page-server for " + k;
      } else if (!p.waitFor(PS_EXIT_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
        err = "page-server " + k + " did not exit";
      } else if (p.exitValue() != 0) {
        err =
            "page-server "
                + k
                + " exit "
                + p.exitValue()
                + ": "
                + tail(DIR + "/page-server-" + k + ".log");
      } else {
        ok = true;
      }
      try (Stream<Path> files = Files.list(Paths.get(dir))) {
        for (Path f : (Iterable<Path>) files::iterator) {
          String n = f.getFileName().toString();
          if (n.startsWith("pages-") || n.startsWith("pagemap-")) {
            pagesBytes += Files.size(f);
          }
        }
      }
      synchronized (lock) {
        pageServers.remove(k);
      }
      if (KEEP_DIRS > 0) {
        deleteRecursively(Paths.get(ckptDir(DIR, k - KEEP_DIRS)));
      }
    } catch (Exception e) {
      err = String.valueOf(e);
      LOG.log(Level.WARNING, "META " + k + " failed", e);
    }
    long psWaitUs = (System.nanoTime() - t0) / 1000;
    try {
      synchronized (out) {
        out.writeInt(RSP_ACK);
        out.writeInt(k);
        out.writeBoolean(ok);
        out.writeLong(pagesBytes);
        out.writeLong(metaBytes);
        out.writeLong(psWaitUs);
        out.writeUTF(err);
        out.flush();
      }
    } catch (IOException e) {
      LOG.log(Level.WARNING, "cannot send ACK " + k, e);
    }
    if (!err.isEmpty()) {
      LOG.warning("checkpoint " + k + ": " + err);
    }
  }

  private void doAbort(int k) {
    Process p;
    synchronized (lock) {
      aborted.add(k);
      p = pageServers.remove(k);
    }
    if (p != null) {
      p.destroyForcibly();
    }
    deleteRecursively(Paths.get(ckptDir(DIR, k)));
    LOG.info("aborted checkpoint " + k);
  }

  private static String criuVersion() {
    try {
      Process p = new ProcessBuilder(CRIU_BIN, "--version").redirectErrorStream(true).start();
      String v = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
      p.waitFor(2, TimeUnit.SECONDS);
      return v.replace('\n', ' ');
    } catch (Exception e) {
      return "unknown (" + e + ")";
    }
  }

  static String tail(String file) {
    try {
      List<String> lines = Files.readAllLines(Paths.get(file), StandardCharsets.UTF_8);
      return String.join(" | ", lines.subList(Math.max(0, lines.size() - 5), lines.size()));
    } catch (IOException e) {
      return "(no log)";
    }
  }

  static void deleteRecursively(Path p) {
    if (!Files.exists(p, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
      return;
    }
    try (Stream<Path> walk = Files.walk(p)) {
      walk.sorted(Comparator.reverseOrder())
          .forEach(
              f -> {
                try {
                  Files.deleteIfExists(f);
                } catch (IOException ignored) {
                  // best effort
                }
              });
    } catch (IOException ignored) {
      // best effort
    }
  }
}
