package edu.umass.cs.xdn.eval;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.ReferenceCountUtil;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.BufferedWriter;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * Primary side of the NiLiCon-style (Zhou and Tamir) container replication mode of {@link
 * BaselineCriuReplica}, selected with {@code -Dcriu.mode=nilicon}. Remus-style epochs with output
 * commit:
 *
 * <ol>
 *   <li>Requests are forwarded to the service as soon as they arrive (no batching) and execute
 *       concurrently. A response produced during epoch e is held.
 *   <li>Every {@code criu.epoch.ms} (default 30) the epoch is closed, if any request arrived or any
 *       response was produced in it (otherwise it stays open and no checkpoint is taken), and an
 *       incremental {@code criu pre-dump --track-mem --prev-images-dir <prev>} of the process tree
 *       of {@code criu.checkpoint.container} is taken. CRIU freezes the tree only while it collects
 *       the dirty pages, then thaws it and streams them to the backups' page-servers ({@code
 *       --page-server}); by default through a local tee ({@code criu.nilicon.tee=true}) so every
 *       backup's page-server receives the same stream. The small non-page image files (inventory,
 *       stats, ...) are then sent over a persistent TCP control connection to {@link
 *       CriuNiliconBackup} on each backup. No ssh/rsync per checkpoint.
 *   <li>Checkpoint k commits when a majority of all replicas (the primary counts itself, i.e. 1 of
 *       2 backups) has ACKed both its pages and its metadata. The responses held in that epoch are
 *       then released. Commits and releases are strictly in epoch order.
 *   <li>Pipelining: the next epoch executes while the previous checkpoint's metadata/ACK are in
 *       flight; the next dump starts only after the previous criu process finished (its pages are
 *       the parent of the next dump). If a dump takes longer than the epoch, the next epoch ends as
 *       soon as that dump finishes.
 * </ol>
 *
 * <p>Scope (same as the batch mode): only the memory of the checkpoint container (MySQL for
 * WordPress) is replicated. Files it writes to disk (the MySQL datadir) are NOT replicated by this
 * baseline, which favors CRIU.
 *
 * <p>Instrumentation: per checkpoint and per request CSVs in {@code criu.nilicon.stats.dir}
 * (default /tmp/criu_nilicon), one pair per phase ({@code ckpt_<phase>.csv}, {@code
 * req_<phase>.csv}); {@code GET /_criu/phase?name=measure} on the proxy starts a new phase and
 * {@code GET /_criu/summary} returns the current phase's averages as JSON.
 */
final class CriuNiliconEngine implements AutoCloseable {

  private static final Logger LOG = Logger.getLogger(CriuNiliconEngine.class.getName());

  /** Blocking forward of one request to the service. */
  interface Forwarder {
    FullHttpResponse forward(FullHttpRequest request) throws Exception;
  }

  static final long EPOCH_MS = Long.getLong("criu.epoch.ms", 30L);
  private static final String LOCAL_DIR =
      System.getProperty("criu.nilicon.local.dir", "/dev/shm/criu-nl-primary");
  private static final String STATS_DIR =
      System.getProperty("criu.nilicon.stats.dir", "/tmp/criu_nilicon");
  private static final int CTRL_PORT = CriuNiliconBackup.DEFAULT_CTRL_PORT;
  private static final int PS_PORT_BASE = Integer.getInteger("criu.nilicon.ps.port", 2392);
  private static final int PS_PORT_COUNT = Integer.getInteger("criu.nilicon.ps.port.count", 4);
  private static final int TEE_PORT = Integer.getInteger("criu.nilicon.tee.port", 2399);
  private static final boolean TEE =
      Boolean.parseBoolean(System.getProperty("criu.nilicon.tee", "true"));
  private static final String CRIU_BIN = System.getProperty("criu.bin", "criu");
  private static final long READY_WAIT_MS = Long.getLong("criu.nilicon.ready.wait.ms", 10000);
  private static final long LINK_CONNECT_MS = Long.getLong("criu.nilicon.connect.ms", 30000);
  private static final String CSV_CKPT_HEADER =
      "phase,ckpt,parent,epoch_id,close_wall_ms,epoch_len_ms,n_arrivals,n_held,"
          + "prep_wait_ms,dump_ms,freezing_ms,frozen_ms,memdump_ms,memwrite_ms,"
          + "pages_scanned,pages_skipped_parent,pages_written,pages_bytes,stream_bytes,"
          + "meta_files,meta_bytes,meta_send_ms,backup_ps_bytes,backup_ps_wait_ms,"
          + "dump_end_to_commit_ms,commit_ms,ack_backup,pending_before,ok,err";
  private static final String CSV_REQ_HEADER =
      "phase,seq,arrive_wall_ms,arrive_epoch,resp_epoch,ckpt,exec_ms,epoch_wait_ms,"
          + "ckpt_wait_ms,total_ms,status,carried";

  private final Forwarder forwarder;
  private final String checkpointContainer;
  private final List<String> backupHosts;
  private final int neededAcks;
  private final List<BackupLink> links = new ArrayList<>();
  private final AtomicBoolean running = new AtomicBoolean(false);
  private final AtomicLong reqSeq = new AtomicLong();
  private final ExecutorService forwardPool =
      Executors.newCachedThreadPool(r -> daemon(r, "nilicon-forward"));
  private final ExecutorService teeExecutor =
      Executors.newSingleThreadExecutor(r -> daemon(r, "nilicon-tee"));
  private final ExecutorService teeCopiers =
      Executors.newCachedThreadPool(r -> daemon(r, "nilicon-tee-copy"));
  private final ExecutorService housekeeping =
      Executors.newSingleThreadExecutor(r -> daemon(r, "nilicon-housekeeping"));
  private final Stats stats = new Stats();
  private Thread ckptThread;
  private ServerSocket teeServer;
  private int containerPid = -1;

  // ---- epoch state (epochLock) ----
  private final Object epochLock = new Object();
  private Epoch current;
  private long epochSeq = 0;

  // ---- commit state (commitLock; order commitLock -> epochLock) ----
  private final Object commitLock = new Object();
  private final ArrayDeque<Commit> pending = new ArrayDeque<>();
  private final Map<Integer, Commit> byIdx = new HashMap<>();

  // ---- checkpoint chain (checkpoint thread only, except forceFull) ----
  private int nextIdx = 0;
  private int lastGood = -1;
  private int preparedIdx = -1; // PREP already sent for this index (parent = preparedParent)
  private int preparedParent = -1;
  private volatile boolean forceFull = false;
  private volatile int chainGen = 0; // bumped (under commitLock) when a chain is abandoned

  CriuNiliconEngine(
      Forwarder forwarder, String checkpointContainer, List<String> replicaAddresses) {
    this.forwarder = forwarder;
    this.checkpointContainer = checkpointContainer;
    // the first address is the primary itself
    this.backupHosts = List.copyOf(replicaAddresses.subList(1, replicaAddresses.size()));
    int majority = replicaAddresses.size() / 2 + 1;
    this.neededAcks = Math.max(0, majority - 1);
  }

  private static Thread daemon(Runnable r, String name) {
    Thread t = new Thread(r, name);
    t.setDaemon(true);
    return t;
  }

  // ======================================================================================
  // lifecycle
  // ======================================================================================

  void start() throws Exception {
    if (!running.compareAndSet(false, true)) {
      return;
    }
    if (!"root".equals(System.getProperty("user.name"))) {
      throw new IllegalStateException("criu.mode=nilicon requires running the proxy as root");
    }
    containerPid = resolvePid(checkpointContainer);
    CriuNiliconBackup.deleteRecursively(Paths.get(LOCAL_DIR));
    Files.createDirectories(Paths.get(LOCAL_DIR));
    Files.createDirectories(Paths.get(STATS_DIR));
    long session = System.currentTimeMillis();
    List<String> hosts = TEE ? backupHosts : backupHosts.subList(0, 1);
    for (String h : hosts) {
      BackupLink l = new BackupLink(h);
      l.connect(session);
      links.add(l);
    }
    if (TEE) {
      teeServer = new ServerSocket();
      teeServer.setReuseAddress(true);
      teeServer.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), TEE_PORT), 8);
      teeServer.setSoTimeout(100);
    }
    LOG.info(
        "NiLiCon mode: container="
            + checkpointContainer
            + " pid="
            + containerPid
            + " epochMs="
            + EPOCH_MS
            + " backups="
            + hosts
            + " neededAcks="
            + neededAcks
            + " tee="
            + TEE);
    synchronized (epochLock) {
      current = new Epoch(epochSeq++, System.nanoTime());
    }
    // initial full pre-dump (parent-less) so the first epoch only ships dirty pages
    Epoch init = new Epoch(-1, System.nanoTime());
    init.closeNs = System.nanoTime();
    if (!checkpoint(init)) {
      LOG.severe("initial NiLiCon checkpoint failed; later checkpoints will retry");
    }
    ckptThread = daemon(this::checkpointLoop, "nilicon-checkpoint");
    ckptThread.start();
  }

  @Override
  public void close() {
    if (!running.compareAndSet(true, false)) {
      return;
    }
    if (ckptThread != null) {
      ckptThread.interrupt();
    }
    for (BackupLink l : links) {
      l.close();
    }
    try {
      if (teeServer != null) {
        teeServer.close();
      }
    } catch (IOException ignored) {
      // ignore
    }
    forwardPool.shutdownNow();
    teeExecutor.shutdownNow();
    teeCopiers.shutdownNow();
    housekeeping.shutdownNow();
    stats.close();
  }

  private static int resolvePid(String container) throws IOException, InterruptedException {
    Process p =
        new ProcessBuilder("docker", "inspect", "--format", "{{.State.Pid}}", container)
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
    p.waitFor();
    return Integer.parseInt(out);
  }

  // ======================================================================================
  // requests
  // ======================================================================================

  void submit(ChannelHandlerContext ctx, FullHttpRequest request) {
    Req r = new Req(reqSeq.incrementAndGet(), ctx, HttpUtil.isKeepAlive(request));
    synchronized (epochLock) {
      r.arriveEpoch = current.id;
      current.arrivals++;
    }
    forwardPool.execute(
        () -> {
          try {
            FullHttpResponse response = forwarder.forward(request);
            HttpUtil.setKeepAlive(response, r.keepAlive);
            r.status = response.status().code();
            r.reply =
                () -> {
                  ChannelFuture f = r.ctx.writeAndFlush(response);
                  if (!r.keepAlive) {
                    f.addListener(ChannelFutureListener.CLOSE);
                  }
                };
          } catch (Exception e) {
            LOG.log(Level.WARNING, "Forwarding failed, sending 502 to client", e);
            r.status = 502;
            String msg = "Forwarding failed: " + e.getMessage();
            r.reply = () -> sendText(r.ctx, HttpResponseStatus.BAD_GATEWAY, msg, r.keepAlive);
          } finally {
            ReferenceCountUtil.release(request);
          }
          r.doneNs = System.nanoTime();
          synchronized (epochLock) {
            r.respEpoch = current.id;
            current.held.add(r);
          }
        });
  }

  static void sendText(
      ChannelHandlerContext ctx, HttpResponseStatus status, String msg, boolean keepAlive) {
    ByteBuf content = Unpooled.copiedBuffer(msg, StandardCharsets.UTF_8);
    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
    HttpUtil.setContentLength(response, content.readableBytes());
    response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
    HttpUtil.setKeepAlive(response, keepAlive);
    ChannelFuture f = ctx.writeAndFlush(response);
    if (!keepAlive) {
      f.addListener(ChannelFutureListener.CLOSE);
    }
  }

  /** Handles GET /_criu/phase?name=X and GET /_criu/summary. */
  String control(String uri) {
    if (uri.startsWith("/_criu/phase")) {
      String name = "default";
      int q = uri.indexOf("name=");
      if (q >= 0) {
        name = uri.substring(q + 5).replaceAll("[^A-Za-z0-9_-]", "");
      }
      stats.setPhase(name.isEmpty() ? "default" : name);
      return "{\"phase\":\"" + stats.phase + "\"}";
    }
    return stats.summaryJson();
  }

  // ======================================================================================
  // epochs and checkpoints
  // ======================================================================================

  private void checkpointLoop() {
    final long epochNs = TimeUnit.MILLISECONDS.toNanos(EPOCH_MS);
    long boundary = System.nanoTime() + epochNs;
    while (running.get()) {
      long wait;
      while ((wait = boundary - System.nanoTime()) > 0) {
        LockSupport.parkNanos(wait);
        if (!running.get()) {
          return;
        }
      }
      Epoch closing;
      synchronized (epochLock) {
        if (current.arrivals == 0 && current.held.isEmpty()) {
          boundary += epochNs; // nothing happened: keep the epoch open, no checkpoint
          continue;
        }
        closing = current;
        closing.closeNs = System.nanoTime();
        current = new Epoch(epochSeq++, closing.closeNs);
      }
      try {
        checkpoint(closing);
      } catch (Throwable t) {
        LOG.log(Level.SEVERE, "checkpoint crashed", t);
        carryOver(List.of(closing));
      }
      boundary = Math.max(closing.closeNs + epochNs, System.nanoTime());
    }
  }

  private static int psPort(int k) {
    return PS_PORT_BASE + Math.floorMod(k, PS_PORT_COUNT);
  }

  private static String localDir(int k) {
    return CriuNiliconBackup.ckptDir(LOCAL_DIR, k);
  }

  private void sendPrep(int k, int parent) {
    for (BackupLink l : links) {
      l.sendPrep(k, parent, psPort(k));
    }
    preparedIdx = k;
    preparedParent = parent;
  }

  private void abortPrepared() {
    if (preparedIdx >= 0) {
      for (BackupLink l : links) {
        l.sendAbort(preparedIdx);
      }
      nextIdx = Math.max(nextIdx, preparedIdx + 1);
    }
    preparedIdx = -1;
  }

  /**
   * Takes checkpoint of the closed epoch: incremental pre-dump streamed to the page-servers, then
   * metadata over the control links. Returns once the dump is done and the metadata is sent; the
   * commit (ACKs) completes asynchronously in {@link #onAck}.
   */
  private boolean checkpoint(Epoch closing) throws Exception {
    if (forceFull) {
      forceFull = false;
      abortPrepared();
      lastGood = -1;
    }
    int parent = lastGood;
    if (preparedIdx >= 0 && (preparedIdx != nextIdx || preparedParent != parent)) {
      abortPrepared(); // speculative PREP has the wrong index/parent (after a failure)
    }
    int k = nextIdx++;
    if (preparedIdx != k) {
      sendPrep(k, parent);
    }
    CkptRow row = new CkptRow(k, parent, closing);
    try {
      return dumpAndShip(closing, row, k, parent);
    } catch (Exception e) {
      return failCheckpoint(closing, row, k, "exception: " + e);
    }
  }

  private boolean dumpAndShip(Epoch closing, CkptRow row, int k, int parent) throws Exception {
    int gen = chainGen;
    // 1. the page-servers for k (pre-spawned while the previous dump ran) must be listening
    long tPrep = System.nanoTime();
    List<BackupLink> targets = new ArrayList<>();
    StringBuilder err = new StringBuilder();
    for (BackupLink l : links) {
      Ready rd = l.awaitReady(k, READY_WAIT_MS);
      if (rd != null && rd.ok) {
        targets.add(l);
      } else {
        err.append(l.host).append(": ").append(rd == null ? "no READY" : rd.err).append("; ");
      }
    }
    row.prepWaitMs = ms(System.nanoTime() - tPrep);
    int needed = Math.min(neededAcks, links.size());
    if (targets.isEmpty() || targets.size() < needed) {
      return failCheckpoint(closing, row, k, "page-servers not ready: " + err);
    }
    if (targets.size() < links.size()) {
      // a backup misses k, so its pre-dump chain is broken: resync everyone with a full dump next
      LOG.warning("checkpoint " + k + " without some backups (" + err + "); next one is full");
      row.err += "missing backups: " + err;
      forceFull = true;
    }
    // 2. pre-spawn the page-servers of the next checkpoint (spawned now, READY once page-server k
    // exited)
    sendPrep(k + 1, k);

    // 3. incremental pre-dump, pages streamed to the page-server(s)
    Path dir = Paths.get(localDir(k));
    Files.createDirectories(dir);
    AtomicBoolean teeAbort = new AtomicBoolean(false);
    Future<Long> tee = null;
    String address;
    int port;
    if (TEE) {
      List<BackupLink> teeTargets = targets;
      int ps = psPort(k);
      tee = teeExecutor.submit(() -> teeSession(ps, teeTargets, teeAbort));
      address = "127.0.0.1";
      port = TEE_PORT;
    } else {
      address = targets.get(0).host;
      port = psPort(k);
    }
    List<String> cmd = new ArrayList<>();
    cmd.add(CRIU_BIN);
    cmd.add("pre-dump");
    cmd.add("--tree");
    cmd.add(String.valueOf(containerPid));
    cmd.add("--images-dir");
    cmd.add(dir.toString());
    if (parent >= 0) {
      cmd.add("--prev-images-dir");
      cmd.add(localDir(parent));
    }
    cmd.add("--track-mem");
    cmd.add("--leave-running");
    cmd.add("--shell-job");
    cmd.add("--tcp-established");
    cmd.add("--page-server");
    cmd.add("--address");
    cmd.add(address);
    cmd.add("--port");
    cmd.add(String.valueOf(port));
    cmd.add("-o");
    cmd.add(LOCAL_DIR + "/predump-" + Math.floorMod(k, 4) + ".log");
    long tDump = System.nanoTime();
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
    int exit = p.waitFor();
    long dumpEndNs = System.nanoTime();
    row.dumpMs = ms(dumpEndNs - tDump);
    if (tee != null) {
      if (exit != 0) {
        teeAbort.set(true);
      }
      try {
        Long bytes = tee.get(60, TimeUnit.SECONDS);
        row.streamBytes = bytes == null ? -1 : bytes;
      } catch (Exception e) {
        teeAbort.set(true);
        LOG.log(Level.WARNING, "tee session " + k + " failed", e);
        if (exit == 0) {
          exit = -2;
          out = "tee failed: " + e;
        }
      }
    }
    if (exit != 0) {
      String log = CriuNiliconBackup.tail(LOCAL_DIR + "/predump-" + Math.floorMod(k, 4) + ".log");
      return failCheckpoint(closing, row, k, "criu pre-dump exit " + exit + ": " + out + " " + log);
    }
    long[] st = parseDumpStats(readOrNull(dir.resolve("stats-dump")));
    if (st != null) {
      row.freezingMs = st[0] / 1000.0;
      row.frozenMs = st[1] / 1000.0;
      row.memdumpMs = st[2] / 1000.0;
      row.memwriteMs = st[3] / 1000.0;
      row.pagesScanned = st[4];
      row.pagesSkippedParent = st[5];
      row.pagesWritten = st[6];
      row.pagesBytes = st[6] * 4096L;
    }

    // 4. metadata: every regular non-page file criu left in the local images dir
    List<String> names = new ArrayList<>();
    List<byte[]> blobs = new ArrayList<>();
    long metaBytes = 0;
    try (Stream<Path> files = Files.list(dir)) {
      for (Path f : (Iterable<Path>) files::iterator) {
        if (!Files.isRegularFile(f, LinkOption.NOFOLLOW_LINKS)) {
          continue; // the "parent" symlink
        }
        byte[] b = Files.readAllBytes(f);
        names.add(f.getFileName().toString());
        blobs.add(b);
        metaBytes += b.length;
      }
    }
    row.metaFiles = names.size();
    row.metaBytes = metaBytes;
    Commit c = new Commit(k, closing, row, needed, targets, dumpEndNs);
    synchronized (commitLock) {
      if (gen != chainGen) {
        // an earlier checkpoint of this chain turned out not durable while k was being dumped
        return failCheckpoint(closing, row, k, "chain broken during dump");
      }
      row.pendingBefore = pending.size();
      pending.addLast(c);
      byIdx.put(k, c);
    }
    long tMeta = System.nanoTime();
    for (BackupLink l : targets) {
      l.sendMeta(k, names, blobs);
    }
    row.metaSendMs = ms(System.nanoTime() - tMeta);
    if (needed == 0) {
      onAck(null, k, true, 0, 0, 0, "");
    }

    // 5. chain bookkeeping: k is the parent of the next dump; the old parent is no longer needed
    int old = lastGood;
    lastGood = k;
    if (old >= 0) {
      housekeeping.execute(() -> CriuNiliconBackup.deleteRecursively(Paths.get(localDir(old))));
    }
    return true;
  }

  private boolean failCheckpoint(Epoch closing, CkptRow row, int k, String err) {
    LOG.warning("checkpoint " + k + " failed: " + err);
    // abort k and the speculative k+1 on the backups; next checkpoint re-prepares
    for (BackupLink l : links) {
      l.sendAbort(k);
    }
    abortPrepared();
    nextIdx = Math.max(nextIdx, k + 2);
    housekeeping.execute(() -> CriuNiliconBackup.deleteRecursively(Paths.get(localDir(k))));
    row.ok = false;
    row.err = err;
    stats.ckpt(row);
    carryOver(List.of(closing));
    return false;
  }

  /** Moves held responses of failed epochs into the current epoch (released with a later one). */
  private void carryOver(List<Epoch> epochs) {
    synchronized (epochLock) {
      List<Req> moved = new ArrayList<>();
      int arrivals = 0;
      for (Epoch e : epochs) {
        for (Req r : e.held) {
          r.carried++;
        }
        moved.addAll(e.held);
        arrivals += e.arrivals;
      }
      current.held.addAll(0, moved);
      current.arrivals += Math.max(arrivals, moved.isEmpty() ? 0 : 1);
    }
  }

  // ======================================================================================
  // commit / release (in epoch order)
  // ======================================================================================

  void onAck(
      BackupLink from, int k, boolean ok, long psBytes, long metaBytes, long psWaitUs, String err) {
    synchronized (commitLock) {
      Commit c = byIdx.get(k);
      if (c == null) {
        return;
      }
      if (from != null) {
        if (!c.targets.contains(from) || !c.responded.add(from)) {
          return;
        }
        if (ok) {
          c.acks++;
          if (c.row.ackBackup.isEmpty()) {
            c.row.ackBackup = from.host;
            c.row.backupPsBytes = psBytes;
            c.row.backupPsWaitMs = psWaitUs / 1000.0;
          }
        } else {
          c.nacks++;
          c.row.err += from.host + ": " + err + "; ";
          forceFull = true; // that backup's chain is broken: next checkpoint is a full dump
        }
      }
      if (!c.committed && !c.failed) {
        if (c.acks >= c.needed) {
          c.committed = true;
          c.commitNs = System.nanoTime();
        } else if (c.acks + (c.targets.size() - c.responded.size()) < c.needed) {
          c.failed = true;
        }
      }
      drain();
    }
  }

  void onLinkDown(BackupLink link) {
    List<Integer> ks;
    synchronized (commitLock) {
      ks = new ArrayList<>(byIdx.keySet());
    }
    for (int k : ks) {
      onAck(link, k, false, 0, 0, 0, "control link down");
    }
  }

  private void drain() {
    while (!pending.isEmpty()) {
      Commit head = pending.peekFirst();
      if (head.committed) {
        pending.pollFirst();
        byIdx.remove(head.k);
        release(head);
      } else if (head.failed) {
        // pages/metadata of k are not on a majority: k and everything chained on it is not
        // durable. Hold their responses for a later checkpoint of a fresh (full) chain.
        List<Epoch> failed = new ArrayList<>();
        for (Commit c : pending) {
          c.row.ok = false;
          c.row.err += "not on a majority; ";
          stats.ckpt(c.row);
          failed.add(c.epoch);
        }
        LOG.warning("checkpoint " + head.k + " not durable on a majority; restarting chain");
        pending.clear();
        byIdx.clear();
        chainGen++;
        forceFull = true;
        carryOver(failed);
      } else {
        return;
      }
    }
  }

  private void release(Commit c) {
    long now = System.nanoTime();
    c.row.ok = true;
    c.row.dumpEndToCommitMs = ms(c.commitNs - c.dumpEndNs);
    c.row.commitMs = ms(c.commitNs - c.epoch.closeNs);
    stats.ckpt(c.row);
    for (Req r : c.epoch.held) {
      r.reply.run();
      r.releaseNs = now;
      stats.req(r, c.epoch, c.k);
    }
  }

  static double ms(long ns) {
    return ns / 1e6;
  }

  // ======================================================================================
  // page-server tee
  // ======================================================================================

  /**
   * Accepts CRIU's page-server connection on the local tee port and replicates the byte stream to
   * every target's page-server. Replies (the has-parent byte after each open, the close status) are
   * relayed from the first target only; the others' replies are drained. Returns once every
   * page-server closed its side (i.e. finished writing its images), with the bytes relayed.
   */
  private Long teeSession(int psPort, List<BackupLink> targets, AtomicBoolean abort)
      throws Exception {
    long deadline = System.currentTimeMillis() + 60000;
    Socket client = null;
    while (client == null) {
      if (abort.get() || System.currentTimeMillis() > deadline) {
        return null;
      }
      try {
        client = teeServer.accept();
      } catch (SocketTimeoutException e) {
        // poll abort flag
      }
    }
    List<Socket> servers = new ArrayList<>();
    try {
      client.setTcpNoDelay(true);
      for (int i = 0; i < targets.size(); i++) {
        Socket s = new Socket();
        try {
          s.setTcpNoDelay(true);
          s.connect(new InetSocketAddress(targets.get(i).host, psPort), 3000);
          servers.add(s);
        } catch (IOException e) {
          s.close();
          if (i == 0) {
            throw new IOException("cannot connect to leader page-server " + targets.get(0), e);
          }
          LOG.warning("tee: follower page-server " + targets.get(i).host + " unreachable: " + e);
        }
      }
      final Socket c = client;
      List<Future<?>> backs = new ArrayList<>();
      // leader replies -> criu
      Socket leader = servers.get(0);
      backs.add(
          teeCopiers.submit(
              () -> {
                copy(leader.getInputStream(), c.getOutputStream());
                return null;
              }));
      for (int i = 1; i < servers.size(); i++) {
        Socket f = servers.get(i);
        backs.add(
            teeCopiers.submit(
                () -> {
                  copy(f.getInputStream(), OutputStream.nullOutputStream());
                  return null;
                }));
      }
      InputStream in = client.getInputStream();
      List<OutputStream> outs = new ArrayList<>();
      for (Socket s : servers) {
        outs.add(s.getOutputStream());
      }
      byte[] buf = new byte[1 << 18];
      long total = 0;
      int n;
      while ((n = in.read(buf)) > 0) {
        for (int i = 0; i < outs.size(); i++) {
          OutputStream o = outs.get(i);
          if (o == null) {
            continue;
          }
          try {
            o.write(buf, 0, n);
          } catch (IOException e) {
            if (i == 0) {
              throw e;
            }
            LOG.warning("tee: follower " + i + " write failed: " + e);
            outs.set(i, null);
          }
        }
        total += n;
      }
      for (Socket s : servers) {
        try {
          s.shutdownOutput();
        } catch (IOException ignored) {
          // ignore
        }
      }
      for (Future<?> f : backs) {
        try {
          f.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
          LOG.fine("tee: reply stream ended with " + e);
        }
      }
      return total;
    } finally {
      for (Socket s : servers) {
        s.close();
      }
      client.close();
    }
  }

  private static void copy(InputStream in, OutputStream out) {
    byte[] buf = new byte[1 << 12];
    int n;
    try {
      while ((n = in.read(buf)) > 0) {
        out.write(buf, 0, n);
        out.flush();
      }
    } catch (IOException ignored) {
      // peer closed
    }
  }

  // ======================================================================================
  // CRIU stats-dump parsing (protobuf, no dependency)
  // ======================================================================================

  private static byte[] readOrNull(Path p) {
    try {
      return Files.readAllBytes(p);
    } catch (IOException e) {
      return null;
    }
  }

  /**
   * Parses CRIU's stats-dump image: [magic u32 (x2)] [u32 len] StatsEntry{1: DumpStatsEntry}.
   * DumpStatsEntry fields 1..7 = freezing_time, frozen_time, memdump_time, memwrite_time (usec),
   * pages_scanned, pages_skipped_parent, pages_written. Returns null if the layout is not
   * recognized.
   */
  static long[] parseDumpStats(byte[] b) {
    if (b == null) {
      return null;
    }
    for (int off : new int[] {8, 4, 0}) {
      if (b.length < off + 5) {
        continue;
      }
      long len = le32(b, off);
      int p = off + 4;
      if (len <= 0 || p + len > b.length || (b[p] & 0xff) != 0x0a) {
        continue;
      }
      try {
        int[] pos = {p + 1};
        long innerLen = varint(b, pos);
        int end = (int) (pos[0] + innerLen);
        if (end > b.length) {
          continue;
        }
        long[] r = new long[7];
        while (pos[0] < end) {
          long key = varint(b, pos);
          int field = (int) (key >>> 3);
          int wire = (int) (key & 7);
          if (wire == 0) {
            long v = varint(b, pos);
            if (field >= 1 && field <= 7) {
              r[field - 1] = v;
            }
          } else if (wire == 2) {
            pos[0] += (int) varint(b, pos);
          } else if (wire == 1) {
            pos[0] += 8;
          } else if (wire == 5) {
            pos[0] += 4;
          } else {
            break;
          }
        }
        return r;
      } catch (RuntimeException e) {
        // try next offset
      }
    }
    return null;
  }

  private static long le32(byte[] b, int off) {
    return (b[off] & 0xffL)
        | (b[off + 1] & 0xffL) << 8
        | (b[off + 2] & 0xffL) << 16
        | (b[off + 3] & 0xffL) << 24;
  }

  private static long varint(byte[] b, int[] pos) {
    long v = 0;
    for (int shift = 0; shift < 64; shift += 7) {
      byte x = b[pos[0]++];
      v |= (long) (x & 0x7f) << shift;
      if ((x & 0x80) == 0) {
        return v;
      }
    }
    throw new IllegalArgumentException("bad varint");
  }

  // ======================================================================================
  // data types
  // ======================================================================================

  private static final class Epoch {
    final long id;
    final long openNs;
    long closeNs;
    int arrivals;
    final List<Req> held = new ArrayList<>();

    Epoch(long id, long openNs) {
      this.id = id;
      this.openNs = openNs;
    }
  }

  private static final class Req {
    final long seq;
    final ChannelHandlerContext ctx;
    final boolean keepAlive;
    final long arriveNs = System.nanoTime();
    final long arriveWallMs = System.currentTimeMillis();
    long arriveEpoch;
    long respEpoch;
    long doneNs;
    long releaseNs;
    int status;
    int carried;
    Runnable reply;

    Req(long seq, ChannelHandlerContext ctx, boolean keepAlive) {
      this.seq = seq;
      this.ctx = ctx;
      this.keepAlive = keepAlive;
    }
  }

  private static final class Commit {
    final int k;
    final Epoch epoch;
    final CkptRow row;
    final int needed;
    final List<BackupLink> targets;
    final long dumpEndNs;
    final Set<BackupLink> responded = new HashSet<>();
    int acks;
    int nacks;
    boolean committed;
    boolean failed;
    long commitNs;

    Commit(int k, Epoch epoch, CkptRow row, int needed, List<BackupLink> targets, long dumpEndNs) {
      this.k = k;
      this.epoch = epoch;
      this.row = row;
      this.needed = needed;
      this.targets = targets;
      this.dumpEndNs = dumpEndNs;
    }
  }

  private static final class CkptRow {
    int ckpt;
    final int parent;
    final long epochId;
    final long closeWallMs;
    final double epochLenMs;
    final int arrivals;
    final int held;
    double prepWaitMs;
    double dumpMs;
    double freezingMs = -1;
    double frozenMs = -1;
    double memdumpMs = -1;
    double memwriteMs = -1;
    long pagesScanned = -1;
    long pagesSkippedParent = -1;
    long pagesWritten = -1;
    long pagesBytes = -1;
    long streamBytes = -1;
    int metaFiles;
    long metaBytes;
    double metaSendMs;
    long backupPsBytes = -1;
    double backupPsWaitMs = -1;
    double dumpEndToCommitMs = -1;
    double commitMs = -1;
    String ackBackup = "";
    int pendingBefore;
    boolean ok;
    String err = "";

    CkptRow(int ckpt, int parent, Epoch e) {
      this.ckpt = ckpt;
      this.parent = parent;
      this.epochId = e.id;
      this.closeWallMs =
          System.currentTimeMillis() - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - e.closeNs);
      this.epochLenMs = ms(e.closeNs - e.openNs);
      this.arrivals = e.arrivals;
      this.held = e.held.size();
    }
  }

  private static final class Ready {
    final boolean ok;
    final String err;

    Ready(boolean ok, String err) {
      this.ok = ok;
      this.err = err;
    }
  }

  // ======================================================================================
  // persistent control link to one backup
  // ======================================================================================

  final class BackupLink {
    final String host;
    private Socket socket;
    private DataOutputStream out;
    private volatile boolean alive;
    private final ConcurrentHashMap<Integer, CompletableFuture<Ready>> ready =
        new ConcurrentHashMap<>();

    BackupLink(String host) {
      this.host = host;
    }

    @Override
    public String toString() {
      return host;
    }

    void connect(long session) throws IOException, InterruptedException {
      long deadline = System.currentTimeMillis() + LINK_CONNECT_MS;
      while (true) {
        try {
          Socket s = new Socket();
          s.setTcpNoDelay(true);
          s.connect(new InetSocketAddress(host, CTRL_PORT), 3000);
          socket = s;
          break;
        } catch (IOException e) {
          if (System.currentTimeMillis() > deadline) {
            throw new IOException("cannot reach CriuNiliconBackup on " + host + ":" + CTRL_PORT, e);
          }
          Thread.sleep(500);
        }
      }
      out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 1 << 16));
      DataInputStream in =
          new DataInputStream(new BufferedInputStream(socket.getInputStream(), 1 << 16));
      out.writeInt(CriuNiliconBackup.CMD_HELLO);
      out.writeLong(session);
      out.flush();
      if (in.readInt() != CriuNiliconBackup.RSP_HELLO) {
        throw new IOException("bad HELLO reply from " + host);
      }
      LOG.info("backup " + host + " connected, criu: " + in.readUTF());
      alive = true;
      daemon(() -> readLoop(in), "nilicon-link-" + host).start();
    }

    private void readLoop(DataInputStream in) {
      try {
        while (true) {
          int rsp = in.readInt();
          if (rsp == CriuNiliconBackup.RSP_READY) {
            int k = in.readInt();
            boolean ok = in.readBoolean();
            in.readLong(); // spawn time (us)
            String err = in.readUTF();
            future(k).complete(new Ready(ok, err));
          } else if (rsp == CriuNiliconBackup.RSP_ACK) {
            int k = in.readInt();
            boolean ok = in.readBoolean();
            long psBytes = in.readLong();
            long metaBytes = in.readLong();
            long psWaitUs = in.readLong();
            String err = in.readUTF();
            onAck(this, k, ok, psBytes, metaBytes, psWaitUs, err);
          } else {
            throw new IOException("unknown reply " + rsp);
          }
        }
      } catch (IOException e) {
        if (running.get()) {
          LOG.log(Level.SEVERE, "control link to " + host + " lost", e);
        }
      } finally {
        alive = false;
        for (CompletableFuture<Ready> f : ready.values()) {
          f.complete(new Ready(false, "link down"));
        }
        if (running.get()) {
          onLinkDown(this);
        }
      }
    }

    private CompletableFuture<Ready> future(int k) {
      return ready.computeIfAbsent(k, x -> new CompletableFuture<>());
    }

    Ready awaitReady(int k, long timeoutMs) {
      if (!alive) {
        return new Ready(false, "link down");
      }
      try {
        return future(k).get(timeoutMs, TimeUnit.MILLISECONDS);
      } catch (Exception e) {
        return null;
      } finally {
        ready.remove(k);
      }
    }

    void sendPrep(int k, int prev, int port) {
      send(
          o -> {
            o.writeInt(CriuNiliconBackup.CMD_PREP);
            o.writeInt(k);
            o.writeInt(prev);
            o.writeInt(port);
          });
    }

    void sendAbort(int k) {
      ready.remove(k);
      send(
          o -> {
            o.writeInt(CriuNiliconBackup.CMD_ABORT);
            o.writeInt(k);
          });
    }

    void sendMeta(int k, List<String> names, List<byte[]> blobs) {
      send(
          o -> {
            o.writeInt(CriuNiliconBackup.CMD_META);
            o.writeInt(k);
            o.writeInt(names.size());
            for (int i = 0; i < names.size(); i++) {
              o.writeUTF(names.get(i));
              o.writeInt(blobs.get(i).length);
              o.write(blobs.get(i));
            }
          });
    }

    private void send(IoConsumer<DataOutputStream> body) {
      if (!alive) {
        return;
      }
      synchronized (this) {
        try {
          body.accept(out);
          out.flush();
        } catch (IOException e) {
          LOG.log(Level.SEVERE, "send to " + host + " failed", e);
          try {
            socket.close(); // the reader loop then marks the link down
          } catch (IOException ignored) {
            // ignore
          }
        }
      }
    }

    void close() {
      try {
        if (socket != null) {
          socket.close();
        }
      } catch (IOException ignored) {
        // ignore
      }
    }
  }

  private interface IoConsumer<T> {
    void accept(T t) throws IOException;
  }

  // ======================================================================================
  // instrumentation
  // ======================================================================================

  private static final class Stats {
    volatile String phase = "init";
    private final ExecutorService writer =
        Executors.newSingleThreadExecutor(r -> daemon(r, "nilicon-stats"));
    private final Map<String, BufferedWriter> files = new HashMap<>();
    // phase -> accumulators (guarded by this)
    private final Map<String, Map<String, double[]>> acc = new LinkedHashMap<>();

    synchronized void setPhase(String p) {
      phase = p;
      acc.remove(p);
    }

    void ckpt(CkptRow r) {
      String ph = phase;
      String line =
          String.join(
              ",",
              ph,
              str(r.ckpt),
              str(r.parent),
              str(r.epochId),
              str(r.closeWallMs),
              f(r.epochLenMs),
              str(r.arrivals),
              str(r.held),
              f(r.prepWaitMs),
              f(r.dumpMs),
              f(r.freezingMs),
              f(r.frozenMs),
              f(r.memdumpMs),
              f(r.memwriteMs),
              str(r.pagesScanned),
              str(r.pagesSkippedParent),
              str(r.pagesWritten),
              str(r.pagesBytes),
              str(r.streamBytes),
              str(r.metaFiles),
              str(r.metaBytes),
              f(r.metaSendMs),
              str(r.backupPsBytes),
              f(r.backupPsWaitMs),
              f(r.dumpEndToCommitMs),
              f(r.commitMs),
              r.ackBackup,
              str(r.pendingBefore),
              r.ok ? "1" : "0",
              "\"" + r.err.replace('"', '\'').replace('\n', ' ') + "\"");
      synchronized (this) {
        Map<String, double[]> a = acc.computeIfAbsent(ph, x -> new LinkedHashMap<>());
        add(a, "ckpt_ok", r.ok ? 1 : 0);
        add(a, "ckpt_failed", r.ok ? 0 : 1);
        if (r.ok) {
          add(a, "ckpt_epoch_len_ms", r.epochLenMs);
          add(a, "ckpt_dump_ms", r.dumpMs);
          add(a, "ckpt_frozen_ms", r.frozenMs);
          add(a, "ckpt_memdump_ms", r.memdumpMs);
          add(a, "ckpt_memwrite_ms", r.memwriteMs);
          add(a, "ckpt_pages_bytes", r.pagesBytes);
          add(a, "ckpt_stream_bytes", r.streamBytes);
          add(a, "ckpt_meta_bytes", r.metaBytes);
          add(a, "ckpt_prep_wait_ms", r.prepWaitMs);
          add(a, "ckpt_dump_end_to_commit_ms", r.dumpEndToCommitMs);
          add(a, "ckpt_commit_ms", r.commitMs);
          add(a, "ckpt_held", r.held);
        }
      }
      write("ckpt_" + ph + ".csv", CSV_CKPT_HEADER, line);
    }

    void req(Req r, Epoch e, int k) {
      String ph = phase;
      double exec = ms(r.doneNs - r.arriveNs);
      double epochWait = ms(e.closeNs - r.doneNs);
      double ckptWait = ms(r.releaseNs - e.closeNs);
      double total = ms(r.releaseNs - r.arriveNs);
      String line =
          String.join(
              ",",
              ph,
              str(r.seq),
              str(r.arriveWallMs),
              str(r.arriveEpoch),
              str(r.respEpoch),
              str(k),
              f(exec),
              f(epochWait),
              f(ckptWait),
              f(total),
              str(r.status),
              str(r.carried));
      synchronized (this) {
        Map<String, double[]> a = acc.computeIfAbsent(ph, x -> new LinkedHashMap<>());
        add(a, "req_exec_ms", exec);
        add(a, "req_epoch_wait_ms", epochWait);
        add(a, "req_ckpt_wait_ms", ckptWait);
        add(a, "req_total_ms", total);
      }
      write("req_" + ph + ".csv", CSV_REQ_HEADER, line);
    }

    private static void add(Map<String, double[]> a, String key, double v) {
      double[] s = a.computeIfAbsent(key, x -> new double[3]);
      s[0] += v;
      s[1] += 1;
      s[2] = Math.max(s[2], v);
    }

    synchronized String summaryJson() {
      StringBuilder sb = new StringBuilder("{\"phase\":\"").append(phase).append('"');
      sb.append(",\"epoch_ms\":").append(EPOCH_MS);
      Map<String, double[]> a = acc.getOrDefault(phase, Map.of());
      for (Map.Entry<String, double[]> e : a.entrySet()) {
        double[] s = e.getValue();
        String k = e.getKey();
        if (k.equals("ckpt_ok") || k.equals("ckpt_failed")) {
          sb.append(",\"").append(k).append("\":").append((long) s[0]);
        } else {
          sb.append(",\"")
              .append(k)
              .append("_avg\":")
              .append(f(s[1] == 0 ? 0 : s[0] / s[1]))
              .append(",\"")
              .append(k)
              .append("_max\":")
              .append(f(s[2]));
        }
      }
      if (a.containsKey("req_total_ms")) {
        sb.append(",\"n_requests\":").append((long) a.get("req_total_ms")[1]);
      }
      return sb.append('}').toString();
    }

    private void write(String file, String header, String line) {
      writer.execute(
          () -> {
            try {
              BufferedWriter w = files.get(file);
              if (w == null) {
                Path p = Paths.get(STATS_DIR, file);
                Files.createDirectories(p.getParent());
                w = Files.newBufferedWriter(p, StandardCharsets.UTF_8);
                w.write(header);
                w.newLine();
                files.put(file, w);
              }
              w.write(line);
              w.newLine();
              w.flush();
            } catch (IOException e) {
              LOG.log(Level.WARNING, "cannot write stats " + file, e);
            }
          });
    }

    void close() {
      writer.execute(
          () -> {
            for (BufferedWriter w : files.values()) {
              try {
                w.close();
              } catch (IOException ignored) {
                // ignore
              }
            }
          });
      writer.shutdown();
      try {
        writer.awaitTermination(2, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    private static String str(long v) {
      return Long.toString(v);
    }

    private static String f(double v) {
      return String.format(Locale.ROOT, "%.3f", v);
    }
  }
}
