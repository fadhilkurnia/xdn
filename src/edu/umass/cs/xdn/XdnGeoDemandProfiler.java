package edu.umass.cs.xdn;

import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.nio.interfaces.Geolocation;
import edu.umass.cs.reconfiguration.ReconfigurationConfig.RC;
import edu.umass.cs.reconfiguration.interfaces.ReconfigurableAppInfo;
import edu.umass.cs.reconfiguration.reconfigurationutils.AbstractDemandProfile;
import edu.umass.cs.reconfiguration.reconfigurationutils.NodeIdsMetadataPair;
import edu.umass.cs.utils.Config;
import edu.umass.cs.xdn.interfaces.behavior.RequestBehaviorType;
import edu.umass.cs.xdn.request.XdnHttpRequest;
import edu.umass.cs.xdn.request.XdnHttpRequestBatch;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Demand profiler that splits Earth into a {@code NUM_GRID_ROWS x NUM_GRID_COLUMNS} latitude /
 * longitude grid and accumulates per-cell request counts from clients that supply their geolocation
 * via the {@code X-Client-Location} HTTP header (parsed into {@link
 * XdnHttpRequest#getClientGeolocation()}), or via the client IP resolved with GeoIP.
 *
 * <p>Demand is split by request kind: each cell tracks separate READ and WRITE counts, where WRITE
 * folds in {@code READ_MODIFY_WRITE} (it mutates state). The split is surfaced for observability
 * (the {@code /demand} heatmap exposes {@code read}/{@code write}/{@code count} per cell).
 *
 * <p>Aggregation runs on a background worker per profiler instance: {@code shouldReportDemandStats}
 * only captures the client location + write flag and enqueues it, keeping the request hot path
 * cheap. {@code getDemandStats} snapshots the sparse counts, serializes them, then resets the local
 * map so each report covers demand since the previous report (the reconfigurator's {@link #combine}
 * accumulates across reports).
 *
 * <p>On the reconfigurator side the accumulation is governed by {@link
 * RC#XDN_DEMAND_WINDOW_MINUTES}: {@code -1} keeps cumulative all-time demand, while a positive
 * {@code N} keeps only the last {@code N} minutes (a rolling window via {@link
 * #expireWindowLocked}), so the heatmap and placement reflect current load. {@link
 * #getNewActivesPlacement} then computes the demand-weighted centroid and picks the {@code
 * curActives.size()} closest nodes, surfacing the closest as {@code PREFERRED_COORDINATOR}.
 *
 * <p>Prototype limitations (future work): threading the service's configured {@code --num-replicas}
 * through {@link edu.umass.cs.xdn.service.ServiceProperty} (today the replica count is the current
 * group size); top-K serialization truncation can discard tail demand under the demand-profile cap.
 */
public class XdnGeoDemandProfiler extends AbstractDemandProfile {

  private static final int NUM_GRID_ROWS = 1000;
  private static final int NUM_GRID_COLUMNS = 1000;

  // At most one demand report every 10 seconds per profiler instance.
  private static final long MIN_DEMAND_REPORT_PERIOD_MS = 10_000;

  // ReconfigurationConfig.MAX_DEMAND_PROFILE_SIZE defaults to 4096 bytes. Each serialized cell is
  // now
  // 12 bytes (int32 index, int32 read, int32 write) plus a 4-byte header; base64 inflates the
  // string
  // 4:3. 200 entries (~2.4 KB raw, ~3.2 KB base64) is a safe conservative budget under the 4 KB
  // cap.
  private static final int MAX_GRID_ENTRIES_PER_REPORT = 200;

  // Bounded queue for the hot path; drops on overflow rather than back-pressuring request handling.
  private static final int EVENT_QUEUE_CAPACITY = 16_384;

  // Per-cell demand vector slots: index 0 = READ, index 1 = WRITE (READ_MODIFY_WRITE folds in
  // here).
  private static final int READ = 0;
  private static final int WRITE = 1;

  private static final String KEY_NAME = "name";
  private static final String KEY_NUM_REQS = "num_reqs"; // back-compat: reads + writes
  private static final String KEY_NUM_READS = "num_reads";
  private static final String KEY_NUM_WRITES = "num_writes";
  private static final String KEY_GRID_RW_B64 = "grid_rw_b64"; // [idx, read, write] triples
  private static final String KEY_GRID_SPARSE_B64 = "grid_sparse_b64"; // legacy [idx, count] pairs

  private static final Logger LOGGER = Logger.getLogger(XdnGeoDemandProfiler.class.getName());

  // The hot path only captures the client location reference + write flag; lat/lon -> (row, col)
  // conversion is deferred to the worker so shouldReportDemandStats stays minimal.
  // Sparse per-cell demand, key = row * NUM_GRID_COLUMNS + col, value = {readCount, writeCount}.
  // Written only by the worker thread, combine(), or the constructor; read under mapLock.
  private final HashMap<Integer, long[]> sparseGrid = new HashMap<>();
  private long totalReads = 0;
  private long totalWrites = 0;
  private final ReentrantLock mapLock = new ReentrantLock();

  private final AtomicLong lastDemandReportTimestamp = new AtomicLong(0);

  // Reconfigurator-side aggregation window. < 0 => CUMULATIVE (never decays). Otherwise a rolling
  // window of windowMillis: combine() records each report's delta with a timestamp, and
  // expireWindowLocked() subtracts deltas older than the window from the running grid so the view
  // reflects only recent demand. Inert on the ActiveReplica side (which accumulates via the worker
  // and resets each report, so combine()/windowDeltas are never exercised there).
  private final long windowMillis;
  private final Deque<TimedDelta> windowDeltas = new ArrayDeque<>();

  // Periodic forecast (RC#XDN_DEMAND_PERIOD_MS > 0, reconfigurator side). Every report delta is
  // kept for one period plus one window, in arrival order. The running grid is then not folded
  // incrementally: periodViewLocked() rebuilds it, at most once a second, as the demand observed
  // from (now - period) to (now - period + window), or as all demand so far (cumulative) while
  // less than one period has been observed.
  private final long periodMillis;
  private final ArrayList<TimedDelta> history = new ArrayList<>();
  private int historyHead = 0; // deltas before this index are older than period + window
  private long firstDeltaAtMs = -1;
  private final HashMap<Integer, long[]> cumulativeGrid = new HashMap<>();
  private long cumulativeReads = 0;
  private long cumulativeWrites = 0;
  private long periodViewAtMs = -1;
  private boolean forecasting = false;
  private static final long PERIOD_VIEW_REFRESH_MS = 1_000L;

  // Lazily started worker: one daemon thread per profiler instance.
  private final LinkedBlockingQueue<Sample> eventQueue =
      new LinkedBlockingQueue<>(EVENT_QUEUE_CAPACITY);
  private volatile ExecutorService worker;

  // Shared GeoIP resolver for the IP-based demand fallback; null when no GeoLite2 db is configured
  // (then only the X-Client-Location header contributes demand). Volatile + injectable so a test
  // can
  // supply a resolver bound to a known .mmdb without depending on the JVM-wide lazy singleton.
  private volatile GeoIpResolver geoIpResolver = GeoIpResolver.getDefaultOrNull();

  // A queued demand sample: the client location (a Geolocation from the header, or an InetAddress
  // resolved via GeoIP off the hot path) plus whether the originating request was a write.
  private record Sample(Object loc, boolean write) {}

  // One reconfigurator-side report delta retained for windowed aggregation (so it can be expired).
  private static final class TimedDelta {
    final long ts;
    final Map<Integer, long[]> grid;
    final long reads;
    final long writes;

    TimedDelta(long ts, Map<Integer, long[]> grid, long reads, long writes) {
      this.ts = ts;
      this.grid = grid;
      this.reads = reads;
      this.writes = writes;
    }
  }

  // Test-only override so unit tests can exercise windowing without depending on the global config
  // (which is in whole minutes); null means "use the configured value".
  private static volatile Long windowMillisOverrideForTesting = null;

  static void setWindowMillisForTesting(Long ms) {
    windowMillisOverrideForTesting = ms;
  }

  // Test-only: keep the async worker from starting so samples stay queued, letting a test verify
  // that a report synchronously drains pending samples instead of dropping them.
  private volatile boolean workerDisabledForTesting = false;

  void setWorkerDisabledForTesting(boolean disabled) {
    this.workerDisabledForTesting = disabled;
  }

  // Test-only override of RC#XDN_DEMAND_PERIOD_MS; null means "use the configured value".
  private static volatile Long periodMillisOverrideForTesting = null;

  static void setPeriodMillisForTesting(Long ms) {
    periodMillisOverrideForTesting = ms;
  }

  private static long computePeriodMillis(long windowMillis) {
    Long override = periodMillisOverrideForTesting;
    long period = override != null ? override : Config.getGlobalLong(RC.XDN_DEMAND_PERIOD_MS);
    return period > 0 && windowMillis > 0 && windowMillis < period ? period : 0L;
  }

  private static long computeWindowMillis() {
    Long override = windowMillisOverrideForTesting;
    if (override != null) {
      return override;
    }
    int minutes = Config.getGlobalInt(RC.XDN_DEMAND_WINDOW_MINUTES);
    return minutes < 0 ? -1L : (long) minutes * 60_000L;
  }

  // Test-only: override the GeoIP resolver before the first request is enqueued.
  void setGeoIpResolverForTesting(GeoIpResolver resolver) {
    this.geoIpResolver = resolver;
  }

  public XdnGeoDemandProfiler(String name) {
    super(name);
    this.windowMillis = computeWindowMillis();
    this.periodMillis = computePeriodMillis(this.windowMillis);
  }

  public XdnGeoDemandProfiler(JSONObject stats) throws JSONException {
    super(stats.getString(KEY_NAME));
    this.windowMillis = computeWindowMillis();
    this.periodMillis = computePeriodMillis(this.windowMillis);
    // Only the reconfigurator builds profiles from reported stats (via combine); that is the
    // instance that decides placement, so the warm-up applies here and not to the per-AR
    // profiles (or unit tests) created by name.
    this.firstDecisionEligibleAtMs =
        System.currentTimeMillis() + Config.getGlobalLong(RC.XDN_PLACEMENT_WARMUP_MS);

    if (stats.has(KEY_NUM_READS) || stats.has(KEY_NUM_WRITES)) {
      this.totalReads = stats.optLong(KEY_NUM_READS, 0);
      this.totalWrites = stats.optLong(KEY_NUM_WRITES, 0);
    } else if (stats.has(KEY_NUM_REQS)) {
      // Legacy report (no read/write split): attribute the unknown total to reads.
      this.totalReads = stats.getLong(KEY_NUM_REQS);
    }

    String rw = stats.optString(KEY_GRID_RW_B64, null);
    if (rw != null && !rw.isEmpty()) {
      ByteBuffer buf = ByteBuffer.wrap(Base64.getDecoder().decode(rw));
      int n = buf.getInt();
      for (int i = 0; i < n; i++) {
        int idx = buf.getInt();
        int r = buf.getInt();
        int w = buf.getInt();
        sparseGrid.put(idx, new long[] {r, w});
      }
    } else {
      // Legacy grid [idx, count]: attribute the count to reads.
      String legacy = stats.optString(KEY_GRID_SPARSE_B64, null);
      if (legacy != null && !legacy.isEmpty()) {
        ByteBuffer buf = ByteBuffer.wrap(Base64.getDecoder().decode(legacy));
        int n = buf.getInt();
        for (int i = 0; i < n; i++) {
          int idx = buf.getInt();
          int count = buf.getInt();
          sparseGrid.put(idx, new long[] {count, 0});
        }
      }
    }

    // CRITICAL for windowing: the reconfigurator uses the FIRST report's profile -- built via
    // this constructor -- DIRECTLY as the stored aggregate (AggregateDemandProfiler.combine's
    // "else existing = update" branch), and reloads DB-persisted stats the same way. The loaded
    // grid must be backed by a window delta or it can never expire: that initial demand would sit
    // in the running grid with nothing to subtract it, leaving a permanent residual. Harmless when
    // this object is only a transient combine() argument, since combine() reads the argument's
    // sparseGrid, not its windowDeltas.
    if (windowMillis >= 0 && !sparseGrid.isEmpty()) {
      Map<Integer, long[]> copy = new HashMap<>(sparseGrid.size());
      for (Map.Entry<Integer, long[]> e : sparseGrid.entrySet()) {
        copy.put(e.getKey(), new long[] {e.getValue()[READ], e.getValue()[WRITE]});
      }
      TimedDelta first = new TimedDelta(System.currentTimeMillis(), copy, totalReads, totalWrites);
      if (periodMillis > 0) {
        recordPeriodDeltaLocked(first); // single-threaded here: the object is not shared yet
      } else {
        windowDeltas.addLast(first);
      }
    }
  }

  // Test-only: drive window expiry at a caller-supplied wall-clock so tests need not sleep.
  void expireForTesting(long now) {
    mapLock.lock();
    try {
      expireWindowLocked(now);
    } finally {
      mapLock.unlock();
    }
  }

  @Override
  public boolean shouldReportDemandStats(
      Request request, InetAddress sender, ReconfigurableAppInfo nodeConfig) {
    if (request == null || !request.getServiceName().equals(this.name)) {
      return false;
    }
    // A client contributes demand via its X-Client-Location header, or (when absent) via its
    // source IP geolocated off the hot path. When HTTP batching is enabled requests arrive as
    // XdnHttpRequestBatch; iterate its entries so per-request client locations still flow through.
    boolean enqueuedAny = false;
    if (request instanceof XdnHttpRequest xdnReq) {
      enqueuedAny = enqueueLocation(xdnReq, sender);
    } else if (request instanceof XdnHttpRequestBatch batch) {
      for (XdnHttpRequest sub : batch.getRequests()) {
        enqueuedAny |= enqueueLocation(sub, null);
      }
    } else {
      return false;
    }
    if (!enqueuedAny) {
      return false;
    }
    ensureWorkerStarted();

    long now = System.currentTimeMillis();
    long last = lastDemandReportTimestamp.get();
    if (last == 0) {
      // Treat the first observation as the start of the reporting window.
      lastDemandReportTimestamp.compareAndSet(0, now);
      return false;
    }
    if (now - last >= MIN_DEMAND_REPORT_PERIOD_MS
        && lastDemandReportTimestamp.compareAndSet(last, now)) {
      return true;
    }
    return false;
  }

  // Enqueue a demand sample for one request: the X-Client-Location header geolocation if present,
  // else the client IP (resolved to a geolocation in the worker via GeoIP). 'sender' is null for
  // batch sub-requests, which therefore only contribute via their header. The request's READ/WRITE
  // classification (cached on the request) rides along so the worker can bump the right counter.
  private boolean enqueueLocation(XdnHttpRequest req, InetAddress sender) {
    Object item = req.getClientGeolocation();
    if (item == null
        && geoIpResolver != null
        && sender != null
        && !GeoIpResolver.isNonGeolocatable(sender)) {
      item = sender; // resolved off the hot path in the worker
    }
    if (item == null) {
      return false;
    }
    if (!eventQueue.offer(new Sample(item, isWrite(req)))) {
      LOGGER.log(
          Level.FINE,
          "XdnGeoDemandProfiler event queue full, dropping demand sample for {0}",
          this.name);
      return false;
    }
    return true;
  }

  // A request counts as a WRITE iff it carries a WRITE_ONLY or READ_MODIFY_WRITE behavior (RMW
  // folds
  // into write since it mutates state). Everything else -- including the default when no matcher
  // was
  // applied, which is READ_MODIFY_WRITE -> write -- is conservative for placement. getBehaviors()
  // is
  // memoized on the request, so this is a cached lookup on the hot path.
  private static boolean isWrite(XdnHttpRequest req) {
    // Classify with the service's declared matchers: on the HTTP path the sample can be taken
    // from a request that still carries the default matchers (POST = read-modify-write), which
    // turned etcd's POSTed range reads into writes at the reconfigurator (2026-11-09).
    java.util.List<edu.umass.cs.xdn.service.RequestMatcher> declared =
        XdnReplicaCoordinator.declaredMatchers(req.getServiceName());
    if (declared != null && declared != req.getRequestMatchers()) {
      req.setRequestMatchers(declared);
    }
    Set<RequestBehaviorType> b = req.getBehaviors();
    return b != null
        && (b.contains(RequestBehaviorType.WRITE_ONLY)
            || b.contains(RequestBehaviorType.READ_MODIFY_WRITE));
  }

  private void ensureWorkerStarted() {
    if (worker != null || workerDisabledForTesting) {
      return;
    }
    synchronized (this) {
      if (worker != null) {
        return;
      }
      ThreadFactory tf =
          r -> {
            Thread t = new Thread(r, "xdn-geoprofiler-" + this.name);
            t.setDaemon(true);
            return t;
          };
      ExecutorService es = Executors.newSingleThreadExecutor(tf);
      es.submit(this::workerLoop);
      worker = es;
    }
  }

  // Stop the async worker (interrupting its blocking take()) so it isn't leaked when this profile
  // is
  // discarded after a report. Coordinated with ensureWorkerStarted() via 'this' so they don't race
  // on the worker field; the shutdown itself runs outside that monitor.
  private void stopWorker() {
    ExecutorService es;
    synchronized (this) {
      es = worker;
      worker = null;
    }
    if (es != null) {
      es.shutdownNow();
    }
  }

  // Test-only: whether the async worker is currently running.
  boolean isWorkerActiveForTesting() {
    return worker != null;
  }

  private void workerLoop() {
    try {
      while (!Thread.currentThread().isInterrupted()) {
        recordSample(eventQueue.take());
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // Resolve a sample's geolocation (GeoIP mmdb lookup for IP-based samples happens here, off the
  // request hot path) and increment its read/write cell. Shared by the async worker and by
  // drainPendingSamples().
  private void recordSample(Sample s) {
    Object item = s.loc();
    Geolocation geo;
    if (item instanceof Geolocation g) {
      geo = g;
    } else if (item instanceof InetAddress ip) {
      geo = geoIpResolver != null ? geoIpResolver.resolve(ip) : null;
    } else {
      return;
    }
    if (geo == null) {
      return; // GeoIP miss -> no demand cell
    }
    int idx = latToRow(geo.latitude()) * NUM_GRID_COLUMNS + lonToCol(geo.longitude());
    mapLock.lock();
    try {
      long[] cell = sparseGrid.computeIfAbsent(idx, k -> new long[2]);
      if (s.write()) {
        cell[WRITE]++;
        totalWrites++;
      } else {
        cell[READ]++;
        totalReads++;
      }
    } finally {
      mapLock.unlock();
    }
  }

  // Synchronously process samples the async worker hasn't drained yet. Called by getDemandStats so
  // a
  // report does not drop in-flight samples: on the ActiveReplica a report plucks-and-REPLACES this
  // profile (AggregateDemandProfiler.pluckDemandProfile), orphaning the worker and its queued
  // samples -- which under-counts demand, most visibly for writes whose completion callbacks
  // enqueue
  // in a delayed burst. The worker may drain concurrently; each queued sample goes to exactly one
  // of
  // us, so at most the worker's single in-hand sample can still slip to the next report.
  private void drainPendingSamples() {
    Sample s;
    while ((s = eventQueue.poll()) != null) {
      recordSample(s);
    }
  }

  @Override
  public JSONObject getDemandStats() {
    // Drain any samples still queued for the async worker so this report (which snapshots + resets,
    // and on the AR replaces this whole profile) doesn't lose them -- the cause of under-counted
    // (esp. write) demand.
    drainPendingSamples();
    // Snapshot + reset under the lock so each report covers demand since the previous report.
    List<long[]> entries; // {idx, read, write}
    long numReads;
    long numWrites;
    mapLock.lock();
    try {
      entries = new ArrayList<>(sparseGrid.size());
      for (Map.Entry<Integer, long[]> e : sparseGrid.entrySet()) {
        entries.add(new long[] {e.getKey(), e.getValue()[READ], e.getValue()[WRITE]});
      }
      numReads = totalReads;
      numWrites = totalWrites;
      sparseGrid.clear();
      totalReads = 0;
      totalWrites = 0;
    } finally {
      mapLock.unlock();
    }

    // A report means the reconfigurator is about to discard this profile and swap in a fresh one
    // (AggregateDemandProfiler.pluckDemandProfile), which would otherwise orphan the worker -- a
    // leaked daemon thread blocked on take() per report. Stop it here; ensureWorkerStarted()
    // re-creates it on the next sample if this profile is reused instead.
    stopWorker();

    // Top-K trim (by total demand per cell) to stay under MAX_DEMAND_PROFILE_SIZE.
    if (entries.size() > MAX_GRID_ENTRIES_PER_REPORT) {
      entries.sort((a, b) -> Long.compare(b[1] + b[2], a[1] + a[2]));
      entries = entries.subList(0, MAX_GRID_ENTRIES_PER_REPORT);
    }

    ByteBuffer buf = ByteBuffer.allocate(4 + entries.size() * 12);
    buf.putInt(entries.size());
    for (long[] e : entries) {
      buf.putInt((int) e[0]); // idx
      buf.putInt((int) e[1]); // read
      buf.putInt((int) e[2]); // write
    }
    String b64 = Base64.getEncoder().encodeToString(buf.array());

    JSONObject stats = new JSONObject();
    try {
      stats.put(KEY_NAME, this.name);
      stats.put(KEY_NUM_READS, numReads);
      stats.put(KEY_NUM_WRITES, numWrites);
      stats.put(KEY_NUM_REQS, numReads + numWrites); // back-compat
      stats.put(KEY_GRID_RW_B64, b64);
    } catch (JSONException e) {
      throw new RuntimeException(e);
    }
    return stats;
  }

  /**
   * Read-only snapshot of the demand grid as {@code {lat, lon, read, write, count}} cells (where
   * {@code count = read + write}), WITHOUT resetting (unlike {@link #getDemandStats()}). Applies
   * the rolling window first so the dashboard sees current demand. Used by the geo-demand heatmap;
   * each populated grid cell becomes one point at its center.
   */
  @Override
  public org.json.JSONArray getDemandGeoCells() {
    org.json.JSONArray cells = new org.json.JSONArray();
    mapLock.lock();
    try {
      expireWindowLocked(System.currentTimeMillis());
      for (Map.Entry<Integer, long[]> e : sparseGrid.entrySet()) {
        int idx = e.getKey();
        long r = e.getValue()[READ];
        long w = e.getValue()[WRITE];
        JSONObject cell = new JSONObject();
        cell.put("lat", rowCenterToLat(idx / NUM_GRID_COLUMNS));
        cell.put("lon", colCenterToLon(idx % NUM_GRID_COLUMNS));
        cell.put("read", r);
        cell.put("write", w);
        cell.put("count", r + w);
        cells.put(cell);
      }
    } catch (JSONException ex) {
      throw new RuntimeException(ex);
    } finally {
      mapLock.unlock();
    }
    return cells;
  }

  @Override
  public void combine(AbstractDemandProfile update) {
    combineAt(update, System.currentTimeMillis());
  }

  // Test-only: a report that arrives at a caller-supplied wall-clock.
  void combineAtForTesting(AbstractDemandProfile update, long now) {
    combineAt(update, now);
  }

  // Test-only: {reads, writes, populated cells} of the demand that placement prices at `now`.
  long[] demandViewForTesting(long now) {
    mapLock.lock();
    try {
      expireWindowLocked(now);
      return new long[] {totalReads, totalWrites, sparseGrid.size()};
    } finally {
      mapLock.unlock();
    }
  }

  private void combineAt(AbstractDemandProfile update, long now) {
    assert update instanceof XdnGeoDemandProfiler : "Invalid profiler type";
    XdnGeoDemandProfiler incoming = (XdnGeoDemandProfiler) update;
    assert incoming.name.equals(this.name) : "Expecting profiler for the same service";

    mapLock.lock();
    try {

      if (periodMillis > 0) {
        // Periodic forecast: keep the delta; the running grid is rebuilt on read.
        Map<Integer, long[]> copy = new HashMap<>(incoming.sparseGrid.size());
        for (Map.Entry<Integer, long[]> e : incoming.sparseGrid.entrySet()) {
          copy.put(e.getKey(), new long[] {e.getValue()[READ], e.getValue()[WRITE]});
        }
        recordPeriodDeltaLocked(
            new TimedDelta(now, copy, incoming.totalReads, incoming.totalWrites));
        periodViewLocked(now);
        return;
      }

      // Fold the incoming report into the running grid (per kind).
      for (Map.Entry<Integer, long[]> e : incoming.sparseGrid.entrySet()) {
        long[] cell = sparseGrid.computeIfAbsent(e.getKey(), k -> new long[2]);
        cell[READ] += e.getValue()[READ];
        cell[WRITE] += e.getValue()[WRITE];
      }
      totalReads += incoming.totalReads;
      totalWrites += incoming.totalWrites;

      // Windowed aggregation: remember this delta (with its timestamp) so it can be expired later,
      // then drop anything that has now aged out. Cumulative (windowMillis < 0) keeps everything.
      if (windowMillis >= 0) {
        Map<Integer, long[]> copy = new HashMap<>(incoming.sparseGrid.size());
        for (Map.Entry<Integer, long[]> e : incoming.sparseGrid.entrySet()) {
          copy.put(e.getKey(), new long[] {e.getValue()[READ], e.getValue()[WRITE]});
        }
        windowDeltas.addLast(new TimedDelta(now, copy, incoming.totalReads, incoming.totalWrites));
        expireWindowLocked(now);
      }
    } finally {
      mapLock.unlock();
    }
  }

  // Subtract demand deltas older than the rolling window from the running grid. Caller holds
  // mapLock.
  // No-op when windowMillis < 0 (cumulative).
  private void expireWindowLocked(long now) {
    if (periodMillis > 0) {
      periodViewLocked(now);
      return;
    }
    if (windowMillis < 0) {
      return;
    }
    long cutoff = now - windowMillis;
    while (!windowDeltas.isEmpty() && windowDeltas.peekFirst().ts <= cutoff) {
      TimedDelta d = windowDeltas.removeFirst();
      for (Map.Entry<Integer, long[]> e : d.grid.entrySet()) {
        long[] cell = sparseGrid.get(e.getKey());
        if (cell == null) {
          continue;
        }
        cell[READ] -= e.getValue()[READ];
        cell[WRITE] -= e.getValue()[WRITE];
        if (cell[READ] <= 0 && cell[WRITE] <= 0) {
          sparseGrid.remove(e.getKey());
        }
      }
      totalReads = Math.max(0, totalReads - d.reads);
      totalWrites = Math.max(0, totalWrites - d.writes);
    }
  }

  // Periodic forecast: remember one report delta. Caller holds mapLock (or owns the object).
  private void recordPeriodDeltaLocked(TimedDelta d) {
    if (firstDeltaAtMs < 0) firstDeltaAtMs = d.ts;
    history.add(d);
    for (Map.Entry<Integer, long[]> e : d.grid.entrySet()) {
      long[] cell = cumulativeGrid.computeIfAbsent(e.getKey(), k -> new long[2]);
      cell[READ] += e.getValue()[READ];
      cell[WRITE] += e.getValue()[WRITE];
    }
    cumulativeReads += d.reads;
    cumulativeWrites += d.writes;
    long cutoff = d.ts - periodMillis - windowMillis - 60_000L;
    while (historyHead < history.size() && history.get(historyHead).ts < cutoff) historyHead++;
    if (historyHead > 4096 && historyHead > history.size() / 2) {
      history.subList(0, historyHead).clear();
      historyHead = 0;
    }
    periodViewAtMs = -1; // the view is stale
  }

  // Periodic forecast: rebuild the running grid for {@code now}. Once a full period has been
  // observed, it is the demand seen from (now - period) to (now - period + window): what the
  // next window brought one period ago. Before that it is all demand so far. Caller holds mapLock.
  private void periodViewLocked(long now) {
    if (periodViewAtMs >= 0
        && now >= periodViewAtMs
        && now - periodViewAtMs < PERIOD_VIEW_REFRESH_MS) {
      return;
    }
    periodViewAtMs = now;
    sparseGrid.clear();
    totalReads = 0;
    totalWrites = 0;
    boolean havePeriod = firstDeltaAtMs >= 0 && firstDeltaAtMs <= now - periodMillis;
    if (!havePeriod) {
      for (Map.Entry<Integer, long[]> e : cumulativeGrid.entrySet()) {
        sparseGrid.put(e.getKey(), new long[] {e.getValue()[READ], e.getValue()[WRITE]});
      }
      totalReads = cumulativeReads;
      totalWrites = cumulativeWrites;
      return;
    }
    if (!forecasting) {
      forecasting = true;
      LOGGER.log(
          Level.INFO,
          "XdnGeoDemandProfiler {0}: one period of {1} ms observed; placing for the demand seen"
              + " one period ago over the next {2} ms",
          new Object[] {this.name, periodMillis, windowMillis});
    }
    long from = now - periodMillis;
    long to = from + windowMillis;
    int lo = historyHead; // first delta with ts > from
    int hi = history.size();
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (history.get(mid).ts > from) hi = mid;
      else lo = mid + 1;
    }
    for (int i = lo; i < history.size(); i++) {
      TimedDelta d = history.get(i);
      if (d.ts > to) break;
      for (Map.Entry<Integer, long[]> e : d.grid.entrySet()) {
        long[] cell = sparseGrid.computeIfAbsent(e.getKey(), k -> new long[2]);
        cell[READ] += e.getValue()[READ];
        cell[WRITE] += e.getValue()[WRITE];
      }
      totalReads += d.reads;
      totalWrites += d.writes;
    }
  }

  @Override
  public Set<String> reconfigure(Set<String> curActives, ReconfigurableAppInfo appInfo) {
    NodeIdsMetadataPair<String> result = this.getNewActivesPlacement(curActives, appInfo);
    return result == null ? null : result.nodeIds();
  }

  @Override
  public NodeIdsMetadataPair<String> getNewActivesPlacement(
      Set<String> curActives, ReconfigurableAppInfo appInfo) {
    // Apply the rolling window before reading demand so placement tracks current load.
    mapLock.lock();
    try {
      expireWindowLocked(System.currentTimeMillis());
    } finally {
      mapLock.unlock();
    }

    if (this.totalReads + this.totalWrites == 0 || this.sparseGrid.isEmpty()) {
      return null;
    }
    if (curActives == null || curActives.isEmpty()) {
      return null;
    }

    Map<String, Geolocation> nodeGeo = appInfo.getActiveReplicaGeolocations();
    // TODO: thread ServiceProperty.numReplicas through a future ReconfigurableAppInfo method so
    // replica-count changes (scale up / down) are honored. For now we target the current group
    // size, which equals the configured --num-replicas in steady state.
    int targetReplicas = Math.min(curActives.size(), nodeGeo.size());
    if (targetReplicas == 0 || nodeGeo.size() < curActives.size()) {
      // Not enough geolocated nodes to place a full replica group; skip reconfiguration.
      return null;
    }

    // Rolling relocation: never move more than XDN_PLACEMENT_MAX_CHANGES_PER_EPOCH members per
    // epoch, and respect a cooldown after the previous change, so a self-clustering service keeps
    // its majority while its replica set migrates toward the demand one member at a time.
    // The reconfigurator consults the profile twice per demand report (metadata-aware and
    // legacy path) and expects both answers to agree, so a decision is cached briefly; the
    // cooldown clock starts only when a decision actually changes the replica set.
    long now = System.currentTimeMillis();
    synchronized (this) {
      if (now < firstDecisionEligibleAtMs) {
        return null; // warm-up: give every region's ARs a chance to report first
      }
      if (cachedDecision != null
          && now - cachedDecisionAtMs < DECISION_CACHE_MS
          && curActives.equals(cachedDecisionFor)) {
        return cachedDecision;
      }
      long cooldownMs = Config.getGlobalLong(RC.XDN_PLACEMENT_COOLDOWN_MS);
      if (lastChangeAtMs > 0 && now - lastChangeAtMs < cooldownMs) {
        return null;
      }
    }
    double[] centroid = calculateCentroidLatLon(true, true);
    Set<String> idealActives = null;
    GatherSpreadStep gatherSpread = null;
    if (Config.getGlobalBoolean(RC.XDN_PLACEMENT_COORDINATION_AWARE)) {
      boolean gatherFirst =
          Config.getGlobalBoolean(RC.XDN_PLACEMENT_GATHER_THEN_SPREAD)
              && Config.getGlobalBoolean(RC.XDN_INFERENCE_GATHER_FIRST);
      GatherSpreadStep forProbe = null;
      boolean refusedWhileGathered;
      synchronized (this) {
        refusedWhileGathered = this.gatheredProbeRefused;
      }
      if (gatherFirst && !refusedWhileGathered && inferenceDue(curActives)) {
        forProbe =
            gatherForProbe(
                targetReplicas,
                nodeGeo,
                curActives,
                inferCoordinatorByTraffic(curActives, appInfo));
      }
      boolean gathered = forProbe != null && forProbe.phase().equals("gathered");
      if (forProbe != null && !gathered) {
        gatherSpread = forProbe;
        idealActives = forProbe.next();
      } else {
        if (gathered && unsettledMember(curActives, appInfo) != null) {
          return null; // the last member to gather is still starting: do not probe yet
        }
        int criticalSetSize = resolveCriticalSetSize(curActives, appInfo, now, gathered);
        XdnCoordinationInference.Summary assumed = null;
        if (criticalSetSize == HOLD_PLACEMENT && gathered && inferenceGaveUp()) {
          synchronized (this) {
            this.gatheredProbeRefused = true; // do not gather this service for a probe again
          }
          refusedWhileGathered = true;
        }
        if (criticalSetSize == HOLD_PLACEMENT
            && refusedWhileGathered
            && sharesASite(curActives, nodeGeo)) {
          // The probe refused this service while it was gathered. Do not leave it on one site:
          // spread it as if it were a majority-quorum service with a leader.
          criticalSetSize = curActives.size() / 2 + 1;
          assumed = assumedSummary(curActives.size());
        }
        if (criticalSetSize == HOLD_PLACEMENT) {
          // An inference is running or about to be retried. Do not move members under a probe,
          // and do not migrate by the centroid rule only to migrate again once the answer is in.
          return null;
        }
        if (criticalSetSize > 0) {
          XdnCoordinationInference.Summary sm;
          synchronized (this) {
            sm = assumed != null ? assumed : this.lastConfidentSummary;
          }
          if (Config.getGlobalBoolean(RC.XDN_PLACEMENT_GATHER_THEN_SPREAD)
              && sm != null
              && (!sm.leaderless() || sm.clientBound())) {
            String leader = inferCoordinatorByTraffic(curActives, appInfo);
            if (leader == null && (assumed != null || sm.clientBound())) {
              // No member's replication fans out (a chain, or a chained replica set), but one
              // member takes the client writes (the chain head, the primary): pin that one.
              leader = inferWriterByTraffic(curActives, appInfo);
            }
            gatherSpread =
                gatherThenSpread(criticalSetSize, targetReplicas, nodeGeo, sm, curActives, leader);
          }
          if (gatherSpread != null) {
            idealActives = gatherSpread.next();
          } else {
            idealActives =
                demandOptimalPlacement(
                    criticalSetSize,
                    targetReplicas,
                    onePerSite(nodeGeo, curActives, sm),
                    sm,
                    curActives);
          }
          if (idealActives == null) {
            idealActives =
                coordinationAwarePlacement(
                    calculateCentroidLatLon(false, true),
                    calculateCentroidLatLon(true, false),
                    criticalSetSize,
                    targetReplicas,
                    onePerSite(nodeGeo, curActives, sm));
          }
        }
      }
    }
    if (idealActives == null) {
      idealActives = findClosestServers(centroid[0], centroid[1], targetReplicas, nodeGeo);
    }
    // Leader-aware ordering: the member whose coordination traffic fans out to all peers (the
    // Raft/Paxos leader, inferred from the bandwidth profiler, never asked of the blackbox) is
    // retired last, so a multi-hop migration triggers a single election at the end.
    // A gather-then-spread step is already a single swap with its own order (the anchor moves
    // only as the last step of a gather, and never during a spread).
    String protectedNode =
        gatherSpread == null && Config.getGlobalBoolean(RC.XDN_PLACEMENT_COORDINATOR_LAST)
            ? inferCoordinatorByTraffic(curActives, appInfo)
            : null;
    Set<String> newActives =
        gatherSpread != null
            ? gatherSpread.next()
            : limitPlacementChanges(
                curActives,
                idealActives,
                centroid,
                nodeGeo,
                Config.getGlobalInt(RC.XDN_PLACEMENT_MAX_CHANGES_PER_EPOCH),
                protectedNode);
    if (!newActives.equals(curActives)) {
      // One member per step presumes the previous step has landed. The reconfigurator declares
      // an epoch ready on the survivors' majority, before the joiner has pulled its state, so
      // the next step must wait for every member to report itself serving at the same epoch;
      // stepping earlier retires the joiner's epoch while its member is still starting.
      String unsettled = unsettledMember(curActives, appInfo);
      if (unsettled != null) {
        synchronized (this) {
          if (now - lastHoldLogMs >= 30_000) {
            lastHoldLogMs = now;
            LOGGER.log(
                Level.INFO,
                "XdnGeoDemandProfiler {0}: holding step {1} -> {2}: {3}",
                new Object[] {this.name, curActives, newActives, unsettled});
          }
        }
        newActives = curActives; // no change this round; cached below like any decision
      }
    }
    String preferredCoordinator =
        findClosestServers(centroid[0], centroid[1], 1, nodeGeo).iterator().next();

    JSONObject metadataJson = new JSONObject();
    try {
      metadataJson.put(Keys.PREFERRED_COORDINATOR.toString(), preferredCoordinator);
    } catch (JSONException e) {
      throw new RuntimeException(e);
    }
    LOGGER.log(
        Level.FINE,
        "XdnGeoDemandProfiler placement for {0}: centroid=({1},{2}) actives={3} coord={4}",
        new Object[] {this.name, centroid[0], centroid[1], newActives, preferredCoordinator});

    NodeIdsMetadataPair<String> decision =
        new NodeIdsMetadataPair<>(newActives, metadataJson.toString());
    // Stamp the decision when it is done, not when it started: the reconfigurator may consult
    // the profile again right after this returns, and the replica-info round trips above can
    // take seconds, so a start-time stamp let the second consultation miss the cache and hit
    // the cooldown, dropping a decision that had already been logged.
    long done = System.currentTimeMillis();
    synchronized (this) {
      if (!newActives.equals(curActives)) {
        lastChangeAtMs = done;
        LOGGER.log(
            Level.INFO,
            "XdnGeoDemandProfiler {0}: demand centroid ({1},{2}) -> step {3} -> {4} (ideal {5}){6}",
            new Object[] {
              this.name,
              centroid[0],
              centroid[1],
              curActives,
              newActives,
              idealActives,
              gatherSpread != null
                  ? " [gather-then-spread "
                      + gatherSpread.phase()
                      + ": "
                      + gatherSpread.note()
                      + "]"
                  : ""
            });
      }
      cachedDecision = decision;
      cachedDecisionAtMs = done;
      cachedDecisionFor = new HashSet<>(curActives);
    }
    return decision;
  }

  private long lastHoldLogMs;
  private long lastAnchorHoldLogMs;

  /**
   * Why the current replica set is not ready for another placement step, or null when it is: every
   * member answered replica-info, reports its cluster member serving locally for at least {@link
   * RC#XDN_PLACEMENT_SETTLE_MS}, and all members are at the same epoch. Non-cluster services (no
   * {@code clusterServingForMs} in replica-info) are not held.
   */
  private String unsettledMember(Set<String> curActives, ReconfigurableAppInfo appInfo) {
    long settleMs = Config.getGlobalLong(RC.XDN_PLACEMENT_SETTLE_MS);
    Map<String, JSONObject> infos = fetchReplicaInfos(curActives, appInfo);
    Set<Integer> epochs = new HashSet<>();
    for (String id : new java.util.TreeSet<>(curActives)) {
      JSONObject info = infos.get(id);
      if (info == null) return "no replica-info from " + id;
      if (!info.has("clusterReplica")) continue; // not a cluster-mode member
      if (!info.has("clusterServingForMs")) return id + " is not serving yet";
      long servingFor = info.optLong("clusterServingForMs", -1);
      if (servingFor < settleMs) return id + " serving for only " + servingFor + " ms";
      if (info.has("epoch")) epochs.add(info.optInt("epoch"));
    }
    if (epochs.size() > 1) return "members at different epochs " + epochs;
    return null;
  }

  private static final long REPLICA_INFO_TIMEOUT_MS = 4_000;
  private static final java.util.concurrent.ExecutorService INFO_FETCHERS =
      java.util.concurrent.Executors.newCachedThreadPool(
          r -> {
            Thread t = new Thread(r, "xdn-replica-info-fetch");
            t.setDaemon(true);
            return t;
          });

  /**
   * The replica-info of every current member, fetched in parallel from each member's HTTP frontend;
   * a member maps to null when it did not answer 200 within {@link #REPLICA_INFO_TIMEOUT_MS}.
   * Replica-info takes about 1.5 s on a member with two containers (docker inspect per container),
   * so a serial fetch with a short timeout both lost members and took longer than the decision
   * cache.
   */
  private Map<String, JSONObject> fetchReplicaInfos(
      Set<String> curActives, ReconfigurableAppInfo appInfo) {
    Map<String, java.net.InetSocketAddress> addrs = appInfo.getAllActiveReplicas();
    Map<String, java.util.concurrent.Future<JSONObject>> pending = new HashMap<>();
    for (String id : curActives) {
      java.net.InetSocketAddress a = addrs != null ? addrs.get(id) : null;
      if (a == null) continue;
      String host = a.getAddress().getHostAddress();
      int port =
          a.getPort() + edu.umass.cs.reconfiguration.ReconfigurationConfig.getHTTPPortClearOffset();
      String url =
          String.format(
              "http://%s:%d/api/v2/services/%s/replica/info",
              host.contains(":") ? "[" + host + "]" : host, port, this.name);
      pending.put(
          id,
          INFO_FETCHERS.submit(
              () -> {
                java.net.http.HttpRequest req =
                    java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                        .header("XDN", this.name)
                        .timeout(java.time.Duration.ofMillis(REPLICA_INFO_TIMEOUT_MS))
                        .GET()
                        .build();
                java.net.http.HttpResponse<String> resp =
                    HTTP.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
                return resp.statusCode() == 200 ? new JSONObject(resp.body()) : null;
              }));
    }
    Map<String, JSONObject> infos = new HashMap<>();
    for (Map.Entry<String, java.util.concurrent.Future<JSONObject>> e : pending.entrySet()) {
      JSONObject info = null;
      try {
        info =
            e.getValue()
                .get(REPLICA_INFO_TIMEOUT_MS + 500, java.util.concurrent.TimeUnit.MILLISECONDS);
      } catch (Exception ex) {
        LOGGER.log(
            Level.FINE, "replica-info of {0} unavailable: {1}", new Object[] {e.getKey(), ex});
      }
      infos.put(e.getKey(), info);
    }
    return infos;
  }

  private static final int HOLD_PLACEMENT = -1;
  private static final int MAX_INFERENCE_ATTEMPTS = 3;
  private static final long INFERENCE_RETRY_MS = 60_000;
  private static final long INFERENCE_REARM_MS = 600_000;
  private int inferenceAttempts;
  private long lastInferenceStartMs;
  private XdnCoordinationInference.Summary lastConfidentSummary;

  /**
   * How many members a write of this service waits for, for coordination-aware placement: the
   * latest confident inference if it matches the current size; {@link #HOLD_PLACEMENT} while one is
   * running or due to be (re)started here, and also after {@value #MAX_INFERENCE_ATTEMPTS}
   * inconclusive runs (the platform keeps the current placement on a refusal); 0 only when the
   * question does not apply (not a cluster-mode service), which falls back to the centroid rule.
   * Inconclusive runs are retried every minute, and the whole budget re-arms after ten.
   */
  private synchronized int resolveCriticalSetSize(
      Set<String> curActives, ReconfigurableAppInfo appInfo, long now, boolean gathered) {
    XdnCoordinationInference.Summary summary = XdnCoordinationInference.summary(this.name);
    switch (summary.outcome()) {
      case RUNNING:
        return HOLD_PLACEMENT;
      case NOT_APPLICABLE:
        return 0;
      case QUORUM:
        if (summary.members() == curActives.size()) {
          inferenceAttempts = 0;
          this.lastConfidentSummary = summary;
          return summary.quorum();
        }
        break; // measured at another size: measure again
      default:
        break;
    }
    if (inferenceAttempts >= MAX_INFERENCE_ATTEMPTS) {
      // Refused MAX_INFERENCE_ATTEMPTS times (e.g. MongoDB, whose chained replication makes the
      // peers non-interchangeable): keep the current placement instead of moving by the centroid
      // rule. A centroid migration can retire the anchor and leave the service worse than the
      // blind placement it started from (2026-11-09 m510 run: MongoDB write median 131 ms after
      // the fallback moves vs 95 ms pinned at the centroid). The budget re-arms after ten minutes.
      if (now - lastInferenceStartMs < INFERENCE_REARM_MS) return HOLD_PLACEMENT;
      inferenceAttempts = 0;
    }
    if (now - lastInferenceStartMs < INFERENCE_RETRY_MS) {
      return HOLD_PLACEMENT;
    }
    Map<String, java.net.InetSocketAddress> addrs = appInfo.getAllActiveReplicas();
    Map<String, String> frontends = new HashMap<>();
    for (String id : curActives) {
      java.net.InetSocketAddress a = addrs != null ? addrs.get(id) : null;
      if (a == null) return 0;
      String host = a.getAddress().getHostAddress();
      frontends.put(
          id,
          (host.contains(":") ? "[" + host + "]" : host)
              + ":"
              + (a.getPort()
                  + edu.umass.cs.reconfiguration.ReconfigurationConfig.getHTTPPortClearOffset()));
    }
    lastInferenceStartMs = now;
    inferenceAttempts++;
    try {
      // This profile changes no placement while the run is in flight (see HOLD_PLACEMENT), so
      // the run needs no epoch to watch.
      org.json.JSONObject params = new org.json.JSONObject();
      try {
        params.put(
            "deltaMs",
            Config.getGlobalInt(
                gathered ? RC.XDN_INFERENCE_GATHERED_DELTA_MS : RC.XDN_INFERENCE_DELTA_MS));
        // node sites, so the probe can delay the anchor's peers slowest first (Algorithm 1)
        // and judge its validation rounds against the shift the peer round trips predict
        Map<String, Geolocation> geo = appInfo.getActiveReplicaGeolocations();
        org.json.JSONObject nodeGeo = new org.json.JSONObject();
        for (String id : curActives) {
          Geolocation g = geo != null ? geo.get(id) : null;
          if (g != null)
            nodeGeo.put(id, new org.json.JSONArray(new double[] {g.latitude(), g.longitude()}));
        }
        params.put("nodeGeo", nodeGeo);
      } catch (org.json.JSONException ignored) {
        params = null;
      }
      XdnCoordinationInference.start(this.name, frontends, () -> 0, params);
      LOGGER.log(
          Level.INFO,
          "XdnGeoDemandProfiler {0}: started coordination inference (attempt {1})",
          new Object[] {this.name, inferenceAttempts});
    } catch (RuntimeException e) {
      LOGGER.log(
          Level.INFO,
          "XdnGeoDemandProfiler {0}: could not start coordination inference: {1}",
          new Object[] {this.name, e.getMessage()});
      // not an attempt at this service (another service's run holds the slot): retry soon
      inferenceAttempts--;
      lastInferenceStartMs = now - INFERENCE_RETRY_MS + 5_000;
    }
    return HOLD_PLACEMENT;
  }

  /**
   * Coordination-aware target set: the {@code criticalSetSize} nodes closest to the write centroid
   * (a write waits for that many members, so they should sit together near the clients that write),
   * then the nodes closest to the read centroid for the remaining members. With {@code
   * criticalSetSize >= numReplicas} every member follows the writes.
   */
  static Set<String> coordinationAwarePlacement(
      double[] writeCentroid,
      double[] readCentroid,
      int criticalSetSize,
      int numReplicas,
      Map<String, Geolocation> nodeGeo) {
    Set<String> placement =
        new HashSet<>(
            findClosestServers(
                writeCentroid[0],
                writeCentroid[1],
                Math.min(Math.max(criticalSetSize, 0), numReplicas),
                nodeGeo));
    Map<String, Geolocation> remaining = new HashMap<>(nodeGeo);
    remaining.keySet().removeAll(placement);
    placement.addAll(
        findClosestServers(
            readCentroid[0], readCentroid[1], numReplicas - placement.size(), remaining));
    return placement;
  }

  // ---- demand-weighted placement search -----------------------------------------------------
  // Latency model shared with the paper's optimizer: great-circle distance at 3.1x the speed
  // of light, round trip = 2x one way, a client at a replica's site pays 0.
  private static final double SOL_INFLATION = 3.1;
  private static final double SOL_KM_PER_S = 299_792.458;
  private static final long MAX_PLACEMENT_COMBINATIONS = 50_000;

  static double rttMs(double lat1, double lon1, double lat2, double lon2) {
    double p1 = Math.toRadians(lat1), p2 = Math.toRadians(lat2);
    double dp = p2 - p1, dl = Math.toRadians(lon2 - lon1);
    double h =
        Math.sin(dp / 2) * Math.sin(dp / 2)
            + Math.cos(p1) * Math.cos(p2) * Math.sin(dl / 2) * Math.sin(dl / 2);
    double km = 2 * 6371.0 * Math.asin(Math.sqrt(Math.min(1.0, h)));
    return 2 * km / (SOL_KM_PER_S / SOL_INFLATION) * 1000.0;
  }

  private static long binomial(int n, int k) {
    long r = 1;
    for (int i = 1; i <= k; i++) {
      r = r * (n - k + i) / i;
      if (r > MAX_PLACEMENT_COMBINATIONS) return r;
    }
    return r;
  }

  /**
   * The demand, the candidate sites and the inferred critical set, ready to price a placement. A
   * read costs the round trip to the nearest member. A write enters at the nearest member and then,
   * by the inferred binding: client-bound (a primary or chain head takes every write) costs the
   * round trip to the anchor plus the anchor's wait for {@code k - 1} peers; anchored (a leader
   * every member forwards to) costs entry plus entry-to-anchor plus that wait; leaderless (every
   * member coordinates its own writes) costs entry plus the entry's wait. The anchor site is the
   * best one for the set: the service elects its own, and the rolling move keeps the current one in
   * place while its site stays.
   */
  private record PlacementModel(
      List<double[]> cells, // lat, lon, reads, writes
      List<String> ids,
      double[][] c2n,
      double[][] n2n,
      int k,
      boolean clientBound,
      boolean anchored,
      int anchorIdx) { // index in ids of the inferred anchor's node, or -1

    /**
     * Mean latency per request of {@code combo} (indexes into ids) with its best anchor; [cost,
     * anchorIndex].
     */
    double[] eval(int[] combo) {
      int m = combo.length;
      double[] q = new double[m];
      double[] peerRtts = new double[Math.max(1, m - 1)];
      for (int x = 0; x < m; x++) {
        if (k <= 1 || m < 2) {
          q[x] = 0;
          continue;
        }
        int p = 0;
        for (int y = 0; y < m; y++) if (y != x) peerRtts[p++] = n2n[combo[x]][combo[y]];
        Arrays.sort(peerRtts, 0, m - 1);
        q[x] = peerRtts[Math.min(k - 2, m - 2)];
      }
      double total = 0;
      for (double[] c : cells) total += c[2] + c[3];
      // The anchor (leader, primary, chain head) sits where the service put it. While its site
      // stays in the set the model prices it there; only a set that drops that site is priced
      // with the best anchor site, since the service then elects a new one (optimistically).
      int fixedAnchor = -1;
      if (clientBound || anchored) {
        for (int x = 0; x < m; x++) if (combo[x] == anchorIdx) fixedAnchor = x;
      }
      // A set that drops the anchor's site is priced at the MEAN over its sites, the expected
      // cost of the election the service then runs (rqlite re-elected at SFO, the worst site,
      // after the search had priced the set with the best one, 2026-11-09).
      int anchorChoices = (clientBound || anchored) ? m : 1;
      double bestCost = Double.MAX_VALUE;
      double sumCost = 0;
      int priced = 0;
      int bestAnchor = -1;
      for (int a = 0; a < anchorChoices; a++) {
        if (fixedAnchor >= 0 && a != fixedAnchor) continue;
        double cost = 0;
        for (double[] c : cells) {
          int nearest = 0;
          for (int x = 1; x < m; x++) if (c2n(c, combo[x]) < c2n(c, combo[nearest])) nearest = x;
          double read = c2n(c, combo[nearest]);
          double write;
          if (clientBound) write = c2n(c, combo[a]) + q[a];
          else if (anchored) write = read + n2n[combo[nearest]][combo[a]] + q[a];
          else write = read + q[nearest];
          cost += c[2] * read + c[3] * write;
        }
        sumCost += cost;
        priced++;
        if (cost < bestCost) {
          bestCost = cost;
          bestAnchor = a;
        }
      }
      double priceCost =
          (fixedAnchor < 0 && anchorChoices > 1 && priced > 0) ? sumCost / priced : bestCost;
      return new double[] {total > 0 ? priceCost / total : 0, bestAnchor};
    }

    /** The wait of each member of {@code combo} for its {@code k - 1} fastest peers. */
    private double[] quorumWaits(int[] combo) {
      int m = combo.length;
      double[] q = new double[m];
      double[] peerRtts = new double[Math.max(1, m - 1)];
      for (int x = 0; x < m; x++) {
        if (k <= 1 || m < 2) continue;
        int p = 0;
        for (int y = 0; y < m; y++) if (y != x) peerRtts[p++] = n2n[combo[x]][combo[y]];
        Arrays.sort(peerRtts, 0, m - 1);
        q[x] = peerRtts[Math.min(k - 2, m - 2)];
      }
      return q;
    }

    /**
     * Mean latency per request of {@code combo} with the anchor at position {@code a} of it
     * (ignored by a leaderless service). Members may share a site (round trip 0).
     */
    double evalAnchorAt(int[] combo, int a) {
      int m = combo.length;
      double[] q = quorumWaits(combo);
      double total = 0;
      double cost = 0;
      for (double[] c : cells) {
        total += c[2] + c[3];
        int nearest = 0;
        for (int x = 1; x < m; x++) if (c2n(c, combo[x]) < c2n(c, combo[nearest])) nearest = x;
        double read = c2n(c, combo[nearest]);
        double write;
        if (clientBound) write = c2n(c, combo[a]) + q[a];
        else if (anchored) write = read + n2n[combo[nearest]][combo[a]] + q[a];
        else write = read + q[nearest];
        cost += c[2] * read + c[3] * write;
      }
      return total > 0 ? cost / total : 0;
    }

    /**
     * Demand-weighted median of the modeled write latency of {@code combo} with the anchor at
     * position {@code a} of it (ignored by a leaderless service); 0 when there are no writes.
     */
    double writeMedianAnchorAt(int[] combo, int a) {
      int m = combo.length;
      double[] q = quorumWaits(combo);
      List<double[]> lat = new ArrayList<>(); // write latency, write count
      double writes = 0;
      for (double[] c : cells) {
        if (c[3] <= 0) continue;
        int nearest = 0;
        for (int x = 1; x < m; x++) if (c2n(c, combo[x]) < c2n(c, combo[nearest])) nearest = x;
        double read = c2n(c, combo[nearest]);
        double write;
        if (clientBound) write = c2n(c, combo[a]) + q[a];
        else if (anchored) write = read + n2n[combo[nearest]][combo[a]] + q[a];
        else write = read + q[nearest];
        lat.add(new double[] {write, c[3]});
        writes += c[3];
      }
      if (lat.isEmpty()) return 0;
      lat.sort(Comparator.comparingDouble(x -> x[0]));
      double seen = 0;
      for (double[] x : lat) {
        seen += x[1];
        if (seen >= writes / 2) return x[0];
      }
      return lat.get(lat.size() - 1)[0];
    }

    /**
     * Mean latency per request of {@code combo} with the anchor at its best position; [cost,
     * anchorPosition]. For a platform that can put the anchor where it wants (gather-then-spread),
     * unlike {@link #eval}, which prices the anchor where it is.
     */
    double[] evalFreeAnchor(int[] combo) {
      int choices = (clientBound || anchored) ? combo.length : 1;
      double best = Double.MAX_VALUE;
      int bestAnchor = -1;
      for (int a = 0; a < choices; a++) {
        double c = evalAnchorAt(combo, a);
        if (c < best) {
          best = c;
          bestAnchor = a;
        }
      }
      return new double[] {best, bestAnchor};
    }

    private double c2n(double[] cell, int node) {
      return c2n[(int) cell[4]][node];
    }

    double cost(Set<String> placement) {
      int[] combo = new int[placement.size()];
      int i = 0;
      for (String id : placement) {
        int idx = ids.indexOf(id);
        if (idx < 0) return Double.NaN;
        combo[i++] = idx;
      }
      return eval(combo)[0];
    }
  }

  private PlacementModel buildPlacementModel(
      int k,
      int numReplicas,
      Map<String, Geolocation> nodeGeo,
      XdnCoordinationInference.Summary sm) {
    List<double[]> cells = new ArrayList<>();
    mapLock.lock();
    try {
      for (Map.Entry<Integer, long[]> e : sparseGrid.entrySet()) {
        int idx = e.getKey();
        cells.add(
            new double[] {
              rowCenterToLat(idx / NUM_GRID_COLUMNS),
              colCenterToLon(idx % NUM_GRID_COLUMNS),
              e.getValue()[READ],
              e.getValue()[WRITE],
              cells.size()
            });
      }
    } finally {
      mapLock.unlock();
    }
    List<String> ids = new ArrayList<>(nodeGeo.keySet());
    Collections.sort(ids);
    int n = ids.size();
    if (cells.isEmpty()
        || numReplicas < 1
        || numReplicas > n
        || binomial(n, numReplicas) > MAX_PLACEMENT_COMBINATIONS) {
      return null;
    }
    double[][] c2n = new double[cells.size()][n];
    double[][] n2n = new double[n][n];
    for (int i = 0; i < n; i++) {
      Geolocation gi = nodeGeo.get(ids.get(i));
      for (int c = 0; c < cells.size(); c++) {
        c2n[c][i] = rttMs(cells.get(c)[0], cells.get(c)[1], gi.latitude(), gi.longitude());
      }
      for (int j = 0; j < n; j++) {
        Geolocation gj = nodeGeo.get(ids.get(j));
        n2n[i][j] =
            i == j ? 0 : rttMs(gi.latitude(), gi.longitude(), gj.latitude(), gj.longitude());
      }
    }
    boolean clientBound = sm != null && sm.clientBound();
    boolean anchored = sm != null && !sm.leaderless() && !clientBound;
    int anchorIdx = sm != null && sm.anchorNode() != null ? ids.indexOf(sm.anchorNode()) : -1;
    return new PlacementModel(
        cells,
        ids,
        c2n,
        n2n,
        Math.max(1, Math.min(k, numReplicas)),
        clientBound,
        anchored,
        anchorIdx);
  }

  /**
   * The {@code numReplicas}-subset of {@code nodeGeo} that minimizes the demand-weighted mean
   * latency under {@link PlacementModel}, by exhaustive search (the paper's placement problem), or
   * null when the search does not apply (no demand, too many combinations) so the caller can fall
   * back to the centroid rule. {@code curActives} is returned instead when the best set saves less
   * than {@code RC#XDN_PLACEMENT_MIN_GAIN} of the current cost: a move costs the departing
   * replica's clients a restart, and near-ties would otherwise flip-flop.
   */
  Set<String> demandOptimalPlacement(
      int k,
      int numReplicas,
      Map<String, Geolocation> nodeGeo,
      XdnCoordinationInference.Summary sm,
      Set<String> curActives) {
    PlacementModel model = buildPlacementModel(k, numReplicas, nodeGeo, sm);
    if (model == null) return null;
    int n = model.ids().size();
    int[] combo = new int[numReplicas];
    for (int i = 0; i < numReplicas; i++) combo[i] = i;
    double bestCost = Double.MAX_VALUE;
    int[] best = null;
    int bestAnchor = -1;
    while (true) {
      double[] r = model.eval(combo);
      if (r[0] < bestCost) {
        bestCost = r[0];
        best = combo.clone();
        bestAnchor = (int) r[1];
      }
      int i = numReplicas - 1;
      while (i >= 0 && combo[i] == n - numReplicas + i) i--;
      if (i < 0) break;
      combo[i]++;
      for (int j = i + 1; j < numReplicas; j++) combo[j] = combo[j - 1] + 1;
    }
    if (best == null) return null;
    Set<String> result = new HashSet<>();
    for (int x : best) result.add(model.ids().get(x));
    double curCost = curActives != null ? model.cost(curActives) : Double.NaN;
    double minGain = Config.getGlobalDouble(RC.XDN_PLACEMENT_MIN_GAIN);
    boolean worthIt = Double.isNaN(curCost) || bestCost <= curCost * (1.0 - minGain);
    LOGGER.log(
        Level.INFO,
        "XdnGeoDemandProfiler {0}: demand-optimal placement {1} at {2} ms/request (k={3}, {4},"
            + " anchor site {5}); current {6} at {7} ms -> {8}",
        new Object[] {
          this.name,
          result,
          String.format("%.2f", bestCost),
          model.k(),
          model.clientBound() ? "client-bound" : model.anchored() ? "anchored" : "leaderless",
          bestAnchor >= 0 && (model.clientBound() || model.anchored())
              ? model.ids().get(best[bestAnchor])
              : "-",
          curActives,
          String.format("%.2f", curCost),
          worthIt ? "move" : "stay (gain below threshold)"
        });
    return worthIt ? result : new HashSet<>(curActives);
  }

  // ---- gather-then-spread -------------------------------------------------------------------

  /**
   * One step of a gather-then-spread plan: the replica set to move to next (equal to the current
   * one when there is nothing to do), the phase it belongs to and a note for the log.
   */
  record GatherSpreadStep(Set<String> next, String phase, String note) {}

  /** Nodes with the same geolocation are one site. */
  static String siteKey(Geolocation g) {
    return String.format(java.util.Locale.ROOT, "%.4f,%.4f", g.latitude(), g.longitude());
  }

  /**
   * The next single-member move that takes {@code current}, whose anchor is {@code leader}, to one
   * member on each of {@code targetSites} with the anchor on {@code anchorSite}, without ever
   * asking the service to transfer its leadership.
   *
   * <p>While the leader is away from the anchor site the plan gathers: every other member moves to
   * a free node of the anchor site, one per step, and the leader moves there last. Retiring the
   * leader forces an election, and every candidate is then at the anchor site. Once the leader is
   * at the anchor site the plan spreads: each member that is not needed where it is moves to a
   * target site that has no member yet, one per step, in the order of {@code targetSites}; the
   * leader stays.
   *
   * @param siteOf site of every node the platform may use, current members included
   * @return the step, or null when the anchor site has fewer than {@code current.size() - 1} nodes,
   *     so the members cannot gather there
   */
  static GatherSpreadStep gatherThenSpreadStep(
      Set<String> current,
      String leader,
      List<String> targetSites,
      String anchorSite,
      Map<String, String> siteOf) {
    java.util.TreeSet<String> cur = new java.util.TreeSet<>(current);
    Map<String, java.util.TreeSet<String>> freeAt = new HashMap<>();
    int anchorSiteNodes = 0;
    for (Map.Entry<String, String> e : siteOf.entrySet()) {
      if (anchorSite.equals(e.getValue())) anchorSiteNodes++;
      if (!cur.contains(e.getKey())) {
        freeAt.computeIfAbsent(e.getValue(), x -> new java.util.TreeSet<>()).add(e.getKey());
      }
    }
    // spread: which members already sit where the target wants one
    Set<String> keep = new HashSet<>();
    List<String> missing = new ArrayList<>();
    for (String site : targetSites) {
      String kept = null;
      if (site.equals(anchorSite) && anchorSite.equals(siteOf.get(leader))) {
        kept = leader;
      } else {
        for (String n : cur) {
          if (!n.equals(leader) && !keep.contains(n) && site.equals(siteOf.get(n))) {
            kept = n;
            break;
          }
        }
      }
      if (kept != null) keep.add(kept);
      else if (freeAt.containsKey(site)) missing.add(site);
    }
    if (anchorSite.equals(siteOf.get(leader))) {
      List<String> leaving = new ArrayList<>(cur);
      leaving.removeAll(keep);
      if (leaving.isEmpty() || missing.isEmpty()) {
        return new GatherSpreadStep(new HashSet<>(current), "done", "anchor " + leader);
      }
      String out = leaving.get(0);
      String in = freeAt.get(missing.get(0)).first();
      Set<String> next = new HashSet<>(current);
      next.remove(out);
      next.add(in);
      return new GatherSpreadStep(
          next, "spread", out + " -> " + in + ", " + (leaving.size() - 1) + " more to spread");
    }
    if (anchorSiteNodes < cur.size() - 1) return null;
    List<String> away = new ArrayList<>();
    for (String n : cur) {
      if (!n.equals(leader) && !anchorSite.equals(siteOf.get(n))) away.add(n);
    }
    java.util.TreeSet<String> freeAtAnchor = freeAt.get(anchorSite);
    Set<String> next = new HashSet<>(current);
    if (!away.isEmpty()) {
      if (freeAtAnchor == null) return null;
      String out = away.get(0);
      String in = freeAtAnchor.first();
      next.remove(out);
      next.add(in);
      return new GatherSpreadStep(
          next, "gather", out + " -> " + in + ", " + (away.size() - 1) + " more, then the anchor");
    }
    // every other member is at the anchor site: retire the leader, the election stays there
    String in;
    if (freeAtAnchor != null) in = freeAtAnchor.first();
    else if (!missing.isEmpty()) in = freeAt.get(missing.get(0)).first();
    else return null;
    next.remove(leader);
    next.add(in);
    return new GatherSpreadStep(next, "gather", "anchor " + leader + " -> " + in);
  }

  /** Sites of a fleet: the site of every node, and one representative node per site. */
  private record Sites(Map<String, String> siteOf, Map<String, String> repOfSite) {
    static Sites of(Map<String, Geolocation> nodeGeo) {
      Map<String, String> siteOf = new HashMap<>();
      Map<String, String> repOfSite = new java.util.TreeMap<>();
      for (String id : new java.util.TreeSet<>(nodeGeo.keySet())) {
        String site = siteKey(nodeGeo.get(id));
        siteOf.put(id, site);
        repOfSite.putIfAbsent(site, id);
      }
      return new Sites(siteOf, repOfSite);
    }

    Map<String, Geolocation> repGeo(Map<String, Geolocation> nodeGeo) {
      Map<String, Geolocation> g = new HashMap<>();
      for (String rep : repOfSite.values()) g.put(rep, nodeGeo.get(rep));
      return g;
    }

    int nodesAt(String site) {
      int n = 0;
      for (String s : siteOf.values()) if (s.equals(site)) n++;
      return n;
    }
  }

  /**
   * A set of sites (indexes into the model's ids), its anchor (an index too), its mean latency per
   * request and its write median.
   */
  private record SiteChoice(int[] combo, int anchorIdx, double cost, double writeMs) {}

  /**
   * Whether a placement of mean latency {@code cost} and write median {@code writeMs} should
   * replace one of {@code refCost} and {@code refWriteMs}: it saves at least {@code minGain} of the
   * mean, or the two means are within {@code minGain} of each other (a tie as far as the mean can
   * tell) and it saves at least {@code tieGain} of the write median. See {@code
   * RC#XDN_PLACEMENT_TIE_WRITE_GAIN}.
   */
  static boolean prefers(
      double cost,
      double writeMs,
      double refCost,
      double refWriteMs,
      double minGain,
      double tieGain) {
    if (cost <= refCost * (1.0 - minGain)) return true;
    return tieGain > 0
        && cost <= refCost * (1.0 + minGain)
        && refWriteMs > 0
        && writeMs <= refWriteMs * (1.0 - tieGain);
  }

  private static boolean prefers(SiteChoice c, SiteChoice ref) {
    return prefers(
        c.cost(),
        c.writeMs(),
        ref.cost(),
        ref.writeMs(),
        Config.getGlobalDouble(RC.XDN_PLACEMENT_MIN_GAIN),
        Config.getGlobalDouble(RC.XDN_PLACEMENT_TIE_WRITE_GAIN));
  }

  /**
   * The best set of {@code numReplicas} sites of {@code model} and its anchor: any site of the set,
   * or, with {@code forcedAnchorIdx >= 0}, that site, among the sets that contain it. Best is the
   * lowest mean latency per request, except that a candidate whose mean is within {@code
   * RC#XDN_PLACEMENT_MIN_GAIN} of that lowest mean and whose write median is lower by {@code
   * RC#XDN_PLACEMENT_TIE_WRITE_GAIN} replaces it (the lowest such write median wins). Null when no
   * set qualifies.
   */
  private static SiteChoice bestSites(PlacementModel model, int numReplicas, int forcedAnchorIdx) {
    int n = model.ids().size();
    if (numReplicas > n) return null;
    boolean anchorMatters = model.clientBound() || model.anchored();
    List<SiteChoice> all = new ArrayList<>();
    int[] combo = new int[numReplicas];
    for (int i = 0; i < numReplicas; i++) combo[i] = i;
    SiteChoice best = null;
    while (true) {
      for (int x = 0; x < numReplicas; x++) {
        if (forcedAnchorIdx >= 0 ? combo[x] != forcedAnchorIdx : (!anchorMatters && x > 0))
          continue;
        double cost = model.evalAnchorAt(combo, x);
        if (Double.isNaN(cost)) continue;
        SiteChoice c =
            new SiteChoice(combo.clone(), combo[x], cost, model.writeMedianAnchorAt(combo, x));
        all.add(c);
        if (best == null || cost < best.cost()) best = c;
      }
      int i = numReplicas - 1;
      while (i >= 0 && combo[i] == n - numReplicas + i) i--;
      if (i < 0) break;
      combo[i]++;
      for (int j = i + 1; j < numReplicas; j++) combo[j] = combo[j - 1] + 1;
    }
    if (best == null) return null;
    SiteChoice pick = best;
    for (SiteChoice c : all) {
      if (prefers(c, best) && (pick == best || c.writeMs() < pick.writeMs())) pick = c;
    }
    return pick;
  }

  /** What placement assumes of a service the probe has not characterized: a leader, a majority. */
  private static XdnCoordinationInference.Summary assumedSummary(int members) {
    return new XdnCoordinationInference.Summary(
        XdnCoordinationInference.Outcome.QUORUM, members / 2 + 1, members, null, false, false);
  }

  /** Whether this service has no confident inference at its current size and none is running. */
  private boolean inferenceDue(Set<String> curActives) {
    XdnCoordinationInference.Summary summary = XdnCoordinationInference.summary(this.name);
    return switch (summary.outcome()) {
      case NONE, INCONCLUSIVE -> true;
      case QUORUM -> summary.members() != curActives.size();
      default -> false;
    };
  }

  private boolean gatheredProbeRefused;
  private String probeGatherSite;

  /** Whether two members of {@code curActives} are on one site. */
  private static boolean sharesASite(Set<String> curActives, Map<String, Geolocation> nodeGeo) {
    Set<String> seen = new HashSet<>();
    for (String id : curActives) {
      Geolocation g = nodeGeo.get(id);
      if (g != null && !seen.add(siteKey(g))) return true;
    }
    return false;
  }

  /** Whether the inference budget is spent (see {@link #resolveCriticalSetSize}). */
  private synchronized boolean inferenceGaveUp() {
    return inferenceAttempts >= MAX_INFERENCE_ATTEMPTS
        && XdnCoordinationInference.summary(this.name).outcome()
            != XdnCoordinationInference.Outcome.RUNNING;
  }

  /**
   * Gathers the group on one site so the coordination probe can run there (see {@code
   * RC#XDN_INFERENCE_GATHER_FIRST}): phase "gathered" when every member already shares a site, else
   * the next single move toward the gather site, the leader (if one is known) last. The gather site
   * is the best anchor site for a majority-quorum service with a leader, among the sites with
   * enough nodes for the whole group; a gather in flight keeps its site unless the current demand
   * estimate {@link #prefers} another one. Null when no site has that many nodes or there is no
   * demand to choose by: the probe then runs in place.
   */
  private GatherSpreadStep gatherForProbe(
      int numReplicas, Map<String, Geolocation> nodeGeo, Set<String> curActives, String leader) {
    Sites sites = Sites.of(nodeGeo);
    Map<String, Integer> membersAt = new java.util.TreeMap<>();
    for (String id : curActives) {
      String site = sites.siteOf().get(id);
      if (site == null) return null;
      membersAt.merge(site, 1, Integer::sum);
    }
    if (membersAt.size() == 1) {
      synchronized (this) {
        this.probeGatherSite = null;
      }
      return new GatherSpreadStep(
          new HashSet<>(curActives), "gathered", membersAt.keySet().iterator().next());
    }
    String gatherSite;
    synchronized (this) {
      gatherSite = this.probeGatherSite; // a gather in flight keeps its site
    }
    if (gatherSite != null && sites.nodesAt(gatherSite) < curActives.size()) gatherSite = null;
    {
      PlacementModel model =
          buildPlacementModel(
              curActives.size() / 2 + 1,
              numReplicas,
              sites.repGeo(nodeGeo),
              assumedSummary(curActives.size()));
      if (model == null && gatherSite == null) return null;
      // lowest mean first, then the write-median tie-break against that one (not against the
      // running pick, so the result does not depend on the order of the sites)
      List<SiteChoice> perSite = new ArrayList<>();
      SiteChoice lowest = null;
      SiteChoice inFlight = null;
      for (int x = 0; model != null && x < model.ids().size(); x++) {
        String site = sites.siteOf().get(model.ids().get(x));
        if (sites.nodesAt(site) < curActives.size()) continue;
        SiteChoice c = bestSites(model, numReplicas, x);
        if (c == null) continue;
        perSite.add(c);
        if (site.equals(gatherSite)) inFlight = c;
        if (lowest == null || c.cost() < lowest.cost()) lowest = c;
      }
      SiteChoice pick = lowest;
      for (SiteChoice c : perSite) {
        if (prefers(c, lowest) && (pick == lowest || c.writeMs() < pick.writeMs())) pick = c;
      }
      // The first choice is made from the first seconds of demand, which is an incomplete sample
      // (frontends report at different times). A gather in flight is therefore redirected when the
      // current estimate prefers another site by the same margins that justify any move: a
      // redirect wastes at most the moves made so far, a wrong gather site costs a second gather.
      String picked = pick == null ? null : sites.siteOf().get(model.ids().get(pick.anchorIdx()));
      if (gatherSite == null || (picked != null && inFlight != null && prefers(pick, inFlight))) {
        if (gatherSite != null && !gatherSite.equals(picked)) {
          LOGGER.log(
              Level.INFO,
              "XdnGeoDemandProfiler {0}: redirecting the gather from the site of {1} to the site of"
                  + " {2} ({3} -> {4} ms/request, write median {5} -> {6} ms)",
              new Object[] {
                this.name,
                sites.repOfSite().get(gatherSite),
                sites.repOfSite().get(picked),
                String.format("%.2f", inFlight.cost()),
                String.format("%.2f", pick.cost()),
                String.format("%.1f", inFlight.writeMs()),
                String.format("%.1f", pick.writeMs())
              });
        }
        gatherSite = picked;
      }
      if (gatherSite == null) return null;
      synchronized (this) {
        this.probeGatherSite = gatherSite;
      }
    }
    java.util.TreeSet<String> free = new java.util.TreeSet<>();
    for (Map.Entry<String, String> e : sites.siteOf().entrySet()) {
      if (e.getValue().equals(gatherSite) && !curActives.contains(e.getKey())) free.add(e.getKey());
    }
    List<String> away = new ArrayList<>();
    for (String id : new java.util.TreeSet<>(curActives)) {
      if (!gatherSite.equals(sites.siteOf().get(id)) && !id.equals(leader)) away.add(id);
    }
    if (leader != null
        && curActives.contains(leader)
        && !gatherSite.equals(sites.siteOf().get(leader))) {
      away.add(leader); // one election, among members that are all at the gather site
    }
    if (away.isEmpty() || free.isEmpty()) return null;
    Set<String> next = new HashSet<>(curActives);
    next.remove(away.get(0));
    next.add(free.first());
    GatherSpreadStep step =
        new GatherSpreadStep(
            next,
            "gather-for-probe",
            away.get(0) + " -> " + free.first() + ", " + (away.size() - 1) + " more");
    LOGGER.log(
        Level.INFO,
        "XdnGeoDemandProfiler {0}: gathering {1} at the site of {2} before the probe (anchor {3}):"
            + " {4}",
        new Object[] {
          this.name, curActives, sites.repOfSite().get(gatherSite), leader, step.note()
        });
    return step;
  }

  /**
   * Gather-then-spread decision: search every set of {@code numReplicas} distinct sites with the
   * anchor at the set's best site, and return the next step toward the best one (see {@link
   * #gatherThenSpreadStep}). The anchor stays on its current site when the best set with the anchor
   * there costs within {@code RC#XDN_PLACEMENT_MIN_GAIN} of the best overall: moving the anchor
   * means gathering the whole group again. The step keeps the current set when no member clearly
   * coordinates yet, or when the target saves less than that gain over the current cost, priced
   * with the anchor where it is. A current set with two members on one site is always moved on: it
   * is a plan in flight (or a launch that landed so), not a placement to keep. Null when the search
   * does not apply, so the caller falls back to the rolling move.
   */
  private GatherSpreadStep gatherThenSpread(
      int k,
      int numReplicas,
      Map<String, Geolocation> nodeGeo,
      XdnCoordinationInference.Summary sm,
      Set<String> curActives,
      String leader) {
    Sites sites = Sites.of(nodeGeo);
    Map<String, String> siteOf = sites.siteOf();
    for (String id : curActives) if (!siteOf.containsKey(id)) return null;
    PlacementModel model = buildPlacementModel(k, numReplicas, sites.repGeo(nodeGeo), sm);
    if (model == null) return null;
    SiteChoice choice = bestSites(model, numReplicas, -1);
    if (choice == null || choice.anchorIdx() < 0) return null;
    boolean leaderKnown = leader != null && curActives.contains(leader);
    if (leaderKnown) {
      int leaderSiteIdx = model.ids().indexOf(sites.repOfSite().get(siteOf.get(leader)));
      if (leaderSiteIdx >= 0 && leaderSiteIdx != choice.anchorIdx()) {
        SiteChoice keepAnchor = bestSites(model, numReplicas, leaderSiteIdx);
        if (keepAnchor != null && !prefers(choice, keepAnchor)) choice = keepAnchor;
      }
    }
    final int anchorIdx = choice.anchorIdx();
    final double bestCost = choice.cost();
    String anchorSite = siteOf.get(model.ids().get(anchorIdx));
    // target sites: the anchor's first, then by round trip from the anchor
    List<Integer> order = new ArrayList<>();
    for (int x : choice.combo()) order.add(x);
    order.sort(
        Comparator.comparingDouble((Integer x) -> model.n2n()[anchorIdx][x])
            .thenComparing(Comparator.naturalOrder()));
    List<String> targetSites = new ArrayList<>();
    List<String> targetReps = new ArrayList<>();
    for (int x : order) {
      targetSites.add(siteOf.get(model.ids().get(x)));
      targetReps.add(model.ids().get(x));
    }
    if (sites.nodesAt(anchorSite) < curActives.size() - 1
        && !(leaderKnown && anchorSite.equals(siteOf.get(leader)))) {
      // The group cannot gather at the anchor site (a fleet with one node per site): leave
      // the decision to the rolling move. With the anchor already there, the spread below
      // still applies, since it needs no spare node.
      return null;
    }
    if (!leaderKnown) {
      long now = System.currentTimeMillis();
      synchronized (this) {
        if (now - lastAnchorHoldLogMs >= 30_000) {
          lastAnchorHoldLogMs = now;
          LOGGER.log(
              Level.INFO,
              "XdnGeoDemandProfiler {0}: gather-then-spread holds {1}: no member clearly"
                  + " coordinates yet",
              new Object[] {this.name, curActives});
        }
      }
      return new GatherSpreadStep(new HashSet<>(curActives), "hold", "no clear anchor");
    }
    // the current set, priced with the anchor where it is
    Set<String> curSites = new HashSet<>();
    for (String id : curActives) curSites.add(siteOf.get(id));
    boolean shared = curSites.size() < curActives.size();
    double curCost = Double.NaN;
    double curWriteMs = Double.NaN;
    if (!shared) {
      int[] cc = new int[curActives.size()];
      int a = 0;
      int i = 0;
      for (String id : new java.util.TreeSet<>(curActives)) {
        cc[i] = model.ids().indexOf(sites.repOfSite().get(siteOf.get(id)));
        if (id.equals(leader)) a = i;
        i++;
      }
      curCost = model.evalAnchorAt(cc, a);
      curWriteMs = model.writeMedianAnchorAt(cc, a);
    }
    boolean worthIt =
        shared
            || prefers(
                bestCost,
                choice.writeMs(),
                curCost,
                curWriteMs,
                Config.getGlobalDouble(RC.XDN_PLACEMENT_MIN_GAIN),
                Config.getGlobalDouble(RC.XDN_PLACEMENT_TIE_WRITE_GAIN));
    GatherSpreadStep step =
        worthIt
            ? gatherThenSpreadStep(curActives, leader, targetSites, anchorSite, siteOf)
            : new GatherSpreadStep(new HashSet<>(curActives), "stay", "gain below threshold");
    LOGGER.log(
        Level.INFO,
        "XdnGeoDemandProfiler {0}: gather-then-spread target sites {1} at {2} ms/request (k={3},"
            + " {4}, anchor site {5}); current {6} at {7} ms, anchor {8} -> {9}; write median"
            + " {10} ms at the target, {11} ms now",
        new Object[] {
          this.name,
          targetReps,
          String.format("%.2f", bestCost),
          model.k(),
          model.clientBound() ? "client-bound" : "anchored",
          model.ids().get(anchorIdx),
          curActives,
          shared ? "(members share a site)" : String.format("%.2f", curCost),
          leader,
          step == null
              ? "cannot gather (too few nodes at the anchor site), rolling move instead"
              : step.phase() + " " + step.note(),
          String.format("%.2f", choice.writeMs()),
          shared ? "-" : String.format("%.2f", curWriteMs)
        });
    return step;
  }

  // Demand-weighted centroid over the chosen demand per cell (reads, writes, or both). A class
  // with no demand at all falls back to the centroid of all demand.
  private double[] calculateCentroidLatLon(boolean reads, boolean writes) {
    double totalWeight = 0;
    double weightedLatSum = 0;
    double weightedLonSum = 0;
    mapLock.lock();
    try {
      for (Map.Entry<Integer, long[]> e : sparseGrid.entrySet()) {
        int idx = e.getKey();
        long count = (reads ? e.getValue()[READ] : 0) + (writes ? e.getValue()[WRITE] : 0);
        double lat = rowCenterToLat(idx / NUM_GRID_COLUMNS);
        double lon = colCenterToLon(idx % NUM_GRID_COLUMNS);
        totalWeight += count;
        weightedLatSum += lat * count;
        weightedLonSum += lon * count;
      }
    } finally {
      mapLock.unlock();
    }
    if (totalWeight == 0) {
      return reads && writes ? new double[] {0.0, 0.0} : calculateCentroidLatLon(true, true);
    }
    return new double[] {weightedLatSum / totalWeight, weightedLonSum / totalWeight};
  }

  private static Set<String> findClosestServers(
      double lat, double lon, int numClosest, Map<String, Geolocation> nodeGeo) {
    record ServerDistance(String id, double distance) {}
    List<ServerDistance> servers = new ArrayList<>(nodeGeo.size());
    for (Map.Entry<String, Geolocation> e : nodeGeo.entrySet()) {
      Geolocation g = e.getValue();
      double dLat = g.latitude() - lat;
      double dLon = g.longitude() - lon;
      servers.add(new ServerDistance(e.getKey(), dLat * dLat + dLon * dLon));
    }
    // ties resolve by id, so every call (and every reconfigurator) picks the same nodes
    servers.sort(
        Comparator.comparingDouble(ServerDistance::distance).thenComparing(ServerDistance::id));
    Set<String> result = new HashSet<>();
    for (int i = 0; i < numClosest && i < servers.size(); i++) {
      result.add(servers.get(i).id());
    }
    return result;
  }

  @Override
  public void justReconfigured() {
    // no-op: the cooldown is keyed on decisions that change the set (see getNewActivesPlacement)
  }

  private static final long DECISION_CACHE_MS = 5_000;
  private NodeIdsMetadataPair<String> cachedDecision;
  private long cachedDecisionAtMs;
  private Set<String> cachedDecisionFor;
  private long lastChangeAtMs;
  private long firstDecisionEligibleAtMs;

  private String cachedCoordinator;
  private long cachedCoordinatorAtMs;
  private static final long COORDINATOR_CACHE_MS = 10_000;
  private static final java.net.http.HttpClient HTTP =
      java.net.http.HttpClient.newBuilder()
          .connectTimeout(java.time.Duration.ofMillis(1500))
          .build();

  /**
   * Infers which current member coordinates the cluster from XDN's bandwidth profiler: for each
   * active, fetch its replica-info and score its recent fan-out to the {@code replica-*} peers (see
   * {@link #recentFanOut}). In a leader-based protocol one member's fan-out dwarfs the others' (it
   * replicates every write to every peer); return it when it is at least 2x the runner-up, else
   * null (no clear leader, or profiling unavailable). Blocking HTTP with short timeouts; called at
   * most once per 10 s.
   */
  /**
   * One node per site: a current member where the site hosts one (the anchor first), else the
   * site's first node. The node-level searches place at most one replica per site this way, on a
   * fleet that has several nodes per site as on one that has a single node per site.
   */
  private static Map<String, Geolocation> onePerSite(
      Map<String, Geolocation> nodeGeo,
      Set<String> curActives,
      XdnCoordinationInference.Summary sm) {
    Map<String, String> pick = new java.util.TreeMap<>();
    List<String> order = new ArrayList<>();
    if (sm != null && sm.anchorNode() != null && curActives.contains(sm.anchorNode())) {
      order.add(sm.anchorNode());
    }
    order.addAll(new java.util.TreeSet<>(curActives));
    order.addAll(new java.util.TreeSet<>(nodeGeo.keySet()));
    for (String id : order) {
      Geolocation g = nodeGeo.get(id);
      if (g != null) pick.putIfAbsent(siteKey(g), id);
    }
    Map<String, Geolocation> out = new HashMap<>();
    for (String id : pick.values()) out.put(id, nodeGeo.get(id));
    return out;
  }

  /** The member whose frontend takes at least 90% of the recent client writes, or null. */
  private String inferWriterByTraffic(Set<String> curActives, ReconfigurableAppInfo appInfo) {
    long total = 0;
    long most = 0;
    String writer = null;
    for (Map.Entry<String, JSONObject> e : fetchReplicaInfos(curActives, appInfo).entrySet()) {
      if (e.getValue() == null) continue;
      long w = XdnCoordinationInference.writeStats(e.getValue())[0];
      total += w;
      if (w > most) {
        most = w;
        writer = e.getKey();
      }
    }
    LOGGER.log(
        Level.INFO,
        "XdnGeoDemandProfiler {0}: client writes enter at {1} ({2} of {3})",
        new Object[] {this.name, writer, most, total});
    return total > 0 && most >= 0.9 * total ? writer : null;
  }

  private String inferCoordinatorByTraffic(Set<String> curActives, ReconfigurableAppInfo appInfo) {
    long now = System.currentTimeMillis();
    synchronized (this) {
      if (now - cachedCoordinatorAtMs < COORDINATOR_CACHE_MS) return cachedCoordinator;
    }
    Map<String, Long> fanOut = new HashMap<>();
    Map<String, JSONObject> infos = fetchReplicaInfos(curActives, appInfo);
    for (Map.Entry<String, JSONObject> e : infos.entrySet()) {
      JSONObject info = e.getValue();
      fanOut.put(
          e.getKey(),
          info == null
              ? -1L
              : recentFanOut(info.optJSONObject("bandwidth"), curActives.size() - 1));
    }
    String inferred = dominantSender(fanOut);
    LOGGER.log(
        Level.INFO,
        "XdnGeoDemandProfiler {0}: inferred coordinator {1} (recent fan-out {2})",
        new Object[] {this.name, inferred, fanOut});
    synchronized (this) {
      cachedCoordinator = inferred;
      cachedCoordinatorAtMs = now;
    }
    return inferred;
  }

  /**
   * Bytes a member recently sent to the peer it addressed least, from the {@code bandwidth} section
   * of its replica-info; zero unless it sent to all {@code expectedPeers} other members. A
   * coordinator replicates to every peer, so its weakest link is still heavy. Summing the links
   * instead would also rank a relay highly: a member that forwards client requests to the leader
   * (an application pinned to a former leader does this) sends as many bytes as the leader does,
   * but all of them to one peer.
   *
   * <p>Uses the profiler's trailing window ({@code txWindowBytes}), because the lifetime totals
   * remember history: a member that led earlier, or whose container outlived its relocated peers
   * (their counters restart at zero), keeps a large total long after it stopped coordinating. Falls
   * back to the lifetime {@code txBytes} for replicas that predate the window.
   */
  static long recentFanOut(JSONObject bandwidth, int expectedPeers) {
    org.json.JSONArray edges = bandwidth != null ? bandwidth.optJSONArray("edges") : null;
    long weakest = Long.MAX_VALUE;
    int peers = 0;
    for (int i = 0; edges != null && i < edges.length(); i++) {
      JSONObject e = edges.optJSONObject(i);
      if (e == null || !e.optString("peer", "").startsWith("replica-")) continue;
      long sent = e.has("txWindowBytes") ? e.optLong("txWindowBytes", 0) : e.optLong("txBytes", 0);
      weakest = Math.min(weakest, sent);
      peers++;
    }
    return peers > 0 && peers >= expectedPeers ? weakest : 0;
  }

  /**
   * The member whose fan-out is at least twice every other member's, or null when no member
   * dominates (leaderless or idle cluster, or too few members answered).
   */
  static String dominantSender(Map<String, Long> fanOut) {
    String best = null;
    long bestScore = -1;
    long secondScore = -1;
    // sorted keys: a tie between equal scores resolves the same way on every call
    for (String id : new java.util.TreeSet<>(fanOut.keySet())) {
      long score = fanOut.get(id);
      if (score > bestScore) {
        secondScore = bestScore;
        bestScore = score;
        best = id;
      } else if (score > secondScore) {
        secondScore = score;
      }
    }
    return (bestScore > 0 && bestScore >= 2 * Math.max(secondScore, 0)) ? best : null;
  }

  /**
   * Steps {@code current} toward {@code ideal} by at most {@code maxChanges} swaps: each swap
   * retires the current member farthest from the demand centroid (among those not in the ideal set)
   * and admits the ideal member closest to it. Deterministic given the inputs.
   */
  static Set<String> limitPlacementChanges(
      Set<String> current,
      Set<String> ideal,
      double[] centroid,
      Map<String, Geolocation> nodeGeo,
      int maxChanges) {
    return limitPlacementChanges(current, ideal, centroid, nodeGeo, maxChanges, null);
  }

  /**
   * As above, but {@code protectedNode} (the inferred cluster coordinator, may be null) is retired
   * only after every other departing member has moved.
   */
  static Set<String> limitPlacementChanges(
      Set<String> current,
      Set<String> ideal,
      double[] centroid,
      Map<String, Geolocation> nodeGeo,
      int maxChanges,
      String protectedNode) {
    Set<String> leaving = new HashSet<>(current);
    leaving.removeAll(ideal);
    if (maxChanges <= 0 || leaving.size() <= maxChanges) {
      return ideal;
    }
    Comparator<String> byDistance =
        Comparator.comparingDouble(
            id -> {
              Geolocation g = nodeGeo.get(id);
              if (g == null) return Double.MAX_VALUE;
              double dLat = g.latitude() - centroid[0];
              double dLon = g.longitude() - centroid[1];
              return dLat * dLat + dLon * dLon;
            });
    List<String> retire = new ArrayList<>(leaving);
    retire.sort(byDistance.reversed().thenComparing(Comparator.naturalOrder()));
    if (protectedNode != null && retire.remove(protectedNode)) {
      retire.add(protectedNode); // coordinator moves last
    }
    List<String> admit = new ArrayList<>(ideal);
    admit.removeAll(current);
    admit.sort(byDistance.thenComparing(Comparator.naturalOrder()));
    Set<String> stepped = new HashSet<>(current);
    for (int i = 0; i < maxChanges && i < retire.size() && i < admit.size(); i++) {
      stepped.remove(retire.get(i));
      stepped.add(admit.get(i));
    }
    return stepped;
  }

  // Cell math: latitude ∈ [-90, 90] maps north-to-south to row ∈ [0, NUM_GRID_ROWS), longitude ∈
  // [-180, 180] maps west-to-east to col ∈ [0, NUM_GRID_COLUMNS).
  private static int latToRow(double latitude) {
    int row = (int) Math.floor((90.0 - latitude) * NUM_GRID_ROWS / 180.0);
    return Math.max(0, Math.min(NUM_GRID_ROWS - 1, row));
  }

  private static int lonToCol(double longitude) {
    int col = (int) Math.floor((longitude + 180.0) * NUM_GRID_COLUMNS / 360.0);
    return Math.max(0, Math.min(NUM_GRID_COLUMNS - 1, col));
  }

  private static double rowCenterToLat(int row) {
    return 90.0 - (row + 0.5) * 180.0 / NUM_GRID_ROWS;
  }

  private static double colCenterToLon(int col) {
    return -180.0 + (col + 0.5) * 360.0 / NUM_GRID_COLUMNS;
  }
}
