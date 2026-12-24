package edu.umass.cs.xdn;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Reconfigurator-side coordination inference for a cluster-mode service: finds how many members a
 * write waits for, without asking the service.
 *
 * <p>The passive traffic graph proposes an <em>anchor</em>, the member that drives the wait (the
 * dominant sender of {@link XdnGeoDemandProfiler#dominantSender}, else the member whose frontend
 * takes the most writes). The active probe then decides the threshold: delay the anchor's packets
 * toward {@code m} of its {@code N-1} peers ({@link XdnLatencyPerturber}, driven through the
 * anchor's ActiveReplica) and watch the write latency of requests entering at the anchor's own
 * frontend ({@link XdnLatencyWindow}). If the anchor waits for the fastest {@code q-1} peers,
 * latency shifts iff {@code m > N-q}; that predicate is monotone in {@code m}, so bisection finds
 * the flip point {@code m*} and {@code q = N - m* + 1} in {@code 2 + ceil(log2(N-1))} rounds, plus
 * up to two rounds that repeat both sides of the flip with different subsets, to check that peers
 * are interchangeable.
 *
 * <p>Only requests entering at the anchor's frontend are used. A request entering elsewhere also
 * crosses the anchor's outbound link on its way back, so its latency shifts whenever its own member
 * is among the delayed peers, whether or not the anchor waits for that peer. When the anchor's
 * frontend sees too few writes the run fails rather than guess.
 *
 * <p>One inference runs at a time. Every perturbation is installed with a time-to-live and removed
 * in a finally block, so neither a failure here nor the death of this node leaves a member slowed.
 */
public final class XdnCoordinationInference {

  private static final Logger LOGGER = Logger.getLogger(XdnCoordinationInference.class.getName());

  private static final int DEFAULT_DELTA_MS = 50;
  private static final int DEFAULT_MIN_SAMPLES = 20;
  private static final long DEFAULT_ROUND_TIMEOUT_MS = 15_000;
  private static final long DEFAULT_SETTLE_MS = 1_500; // lets requests already in flight drain
  private static final long POLL_MS = 500;
  private static final long TTL_MARGIN_MS = 5_000;
  private static final long PASSIVE_WINDOW_MS = 10_000;

  private static final HttpClient HTTP =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

  /** The latest run per service; kept after it finishes so its result can be read back. */
  private static final Map<String, XdnCoordinationInference> RUNS = new ConcurrentHashMap<>();

  private static final AtomicReference<XdnCoordinationInference> RUNNING = new AtomicReference<>();

  /** A member of the service as this run sees it. */
  private record Member(String nodeId, String frontend, String replica, long fanOut, int writes) {}

  private final String serviceName;
  private final Map<String, String> frontends; // nodeId -> "host:port" of its AR HTTP frontend
  private final IntSupplier epoch;
  private final String requestedAnchor;
  private final JSONObject params;
  private final int deltaMs;
  private final int minSamples;
  private final long roundTimeoutMs;
  private final long settleMs;

  // result, guarded by this
  private String state = "running";
  private String error;
  private final long startedAtMs = System.currentTimeMillis();
  private long finishedAtMs;
  private Member anchor;
  private Member measuredAt; // frontend whose write latency the rounds read (see infer)
  private String anchorSource;
  private double anchorWriteShare; // share of the members' client writes that enter at the anchor
  private final Map<String, Long> fanOut = new TreeMap<>();
  private final List<JSONObject> rounds = new ArrayList<>();
  private Integer memberCount;
  private Integer flipPoint;
  private Integer quorum;
  private Boolean confident;
  private boolean notApplicable;
  private String note;

  private XdnCoordinationInference(
      String serviceName, Map<String, String> frontends, IntSupplier epoch, JSONObject params) {
    this.serviceName = serviceName;
    this.frontends = new TreeMap<>(frontends);
    this.epoch = epoch;
    this.params = params;
    this.requestedAnchor = params.optString("anchor", null);
    this.deltaMs = params.optInt("deltaMs", DEFAULT_DELTA_MS);
    this.minSamples = params.optInt("minSamples", DEFAULT_MIN_SAMPLES);
    this.roundTimeoutMs = params.optLong("roundTimeoutMs", DEFAULT_ROUND_TIMEOUT_MS);
    this.settleMs = params.optLong("settleMs", DEFAULT_SETTLE_MS);
  }

  /**
   * Starts an inference of {@code serviceName} in the background and returns its initial status.
   *
   * @param frontends the service's current members: node id to the {@code host:port} of that node's
   *     ActiveReplica HTTP frontend
   * @param epoch supplies the service's current placement epoch; a run that spans an epoch change
   *     reports its answer as not confident
   * @param params optional {@code anchor} (node id), {@code deltaMs}, {@code minSamples}, {@code
   *     roundTimeoutMs}, {@code settleMs}
   * @throws IllegalArgumentException for a bad parameter
   * @throws IllegalStateException when an inference (of any service) is already running
   */
  public static JSONObject start(
      String serviceName, Map<String, String> frontends, IntSupplier epoch, JSONObject params) {
    XdnCoordinationInference run =
        new XdnCoordinationInference(
            serviceName, frontends, epoch, params != null ? params : new JSONObject());
    if (frontends.size() < 2) {
      throw new IllegalArgumentException("a service with fewer than 2 members has no peers");
    }
    if (run.requestedAnchor != null && !frontends.containsKey(run.requestedAnchor)) {
      throw new IllegalArgumentException(
          "anchor " + run.requestedAnchor + " is not a member; members are " + frontends.keySet());
    }
    if (run.deltaMs <= 0 || run.minSamples <= 0 || run.roundTimeoutMs <= 0 || run.settleMs < 0) {
      throw new IllegalArgumentException("deltaMs, minSamples and roundTimeoutMs must be positive");
    }
    if (!RUNNING.compareAndSet(null, run)) {
      XdnCoordinationInference other = RUNNING.get();
      throw new IllegalStateException(
          "an inference is already running" + (other != null ? " for " + other.serviceName : ""));
    }
    RUNS.put(serviceName, run);
    Thread thread = new Thread(run::run, "xdn-inference-" + serviceName);
    thread.setDaemon(true);
    thread.start();
    return run.toJson();
  }

  /** What the latest inference of a service says, as far as placement is concerned. */
  public enum Outcome {
    /** No inference was run. */
    NONE,
    RUNNING,
    /** A confident answer: {@link Summary#quorum} of {@link Summary#members} members. */
    QUORUM,
    /** The run failed, or its answer was not confident. */
    INCONCLUSIVE,
    /** The service is not a cluster-mode service; inference does not apply to it. */
    NOT_APPLICABLE
  }

  /**
   * @param quorum members on a write's critical path, the anchor included (only for {@link
   *     Outcome#QUORUM})
   * @param members the service's size when that was measured
   */
  public record Summary(
      Outcome outcome,
      int quorum,
      int members,
      String anchorNode,
      boolean leaderless,
      boolean clientBound) {
    public Summary(Outcome outcome, int quorum, int members) {
      this(outcome, quorum, members, null, false, false);
    }
  }

  /** The latest inference of {@code serviceName}, reduced to what placement needs. */
  public static Summary summary(String serviceName) {
    XdnCoordinationInference run = RUNS.get(serviceName);
    if (run == null) {
      return new Summary(Outcome.NONE, 0, 0);
    }
    synchronized (run) {
      if (run.state.equals("running")) return new Summary(Outcome.RUNNING, 0, 0);
      if (run.notApplicable) return new Summary(Outcome.NOT_APPLICABLE, 0, 0);
      if (run.state.equals("done") && Boolean.TRUE.equals(run.confident) && run.quorum != null) {
        // leaderless: no member's coordination traffic fans out to every peer (a mesh, or a
        // chain), so the probe ran at the busiest write frontend; client-bound: that frontend
        // takes (nearly) every client write (a primary or a chain head that refuses elsewhere)
        return new Summary(
            Outcome.QUORUM,
            run.quorum,
            run.memberCount,
            run.anchor != null ? run.anchor.nodeId() : null,
            !"fan-out".equals(run.anchorSource),
            run.anchorWriteShare >= 0.9);
      }
      return new Summary(Outcome.INCONCLUSIVE, 0, 0);
    }
  }

  /**
   * The member that took (nearly) every client write in the latest inference of {@code
   * serviceName}, whether or not that inference was confident: a primary or a chain head that
   * refuses writes elsewhere. Null when no single member did.
   */
  public static String clientBoundAnchor(String serviceName) {
    XdnCoordinationInference run = RUNS.get(serviceName);
    if (run == null) return null;
    synchronized (run) {
      return run.anchor != null && run.anchorWriteShare >= 0.9 ? run.anchor.nodeId() : null;
    }
  }

  /** Status or result of the latest inference of {@code serviceName}; null if none was run. */
  public static JSONObject status(String serviceName) {
    XdnCoordinationInference run = RUNS.get(serviceName);
    return run != null ? run.toJson() : null;
  }

  private void run() {
    int startEpoch = this.epoch.getAsInt();
    try {
      infer();
      synchronized (this) {
        if (this.epoch.getAsInt() != startEpoch) {
          this.confident = false;
          this.note = "the placement changed during the run; " + (note != null ? note : "rerun");
        }
        this.state = "done";
      }
    } catch (Exception e) {
      if (e instanceof InterruptedException) Thread.currentThread().interrupt();
      LOGGER.log(Level.WARNING, "inference of {0} failed: {1}", new Object[] {serviceName, e});
      synchronized (this) {
        this.state = "failed";
        this.error = e.getMessage() != null ? e.getMessage() : e.toString();
      }
    } finally {
      synchronized (this) {
        this.finishedAtMs = System.currentTimeMillis();
      }
      RUNNING.compareAndSet(this, null);
    }
  }

  private void infer() throws Exception {
    // Passive step: who are the members, who fans out, whose frontend takes the writes.
    List<Member> members = new ArrayList<>();
    Map<String, Long> scores = new HashMap<>();
    for (Map.Entry<String, String> e : this.frontends.entrySet()) {
      JSONObject info = replicaInfo(e.getValue(), PASSIVE_WINDOW_MS);
      String replica = info.optString("clusterReplica", null);
      if (replica == null) {
        synchronized (this) {
          this.notApplicable = true;
        }
        throw new IllegalStateException(
            "node " + e.getKey() + " does not report a cluster replica name for " + serviceName);
      }
      long score =
          XdnGeoDemandProfiler.recentFanOut(
              info.optJSONObject("bandwidth"), this.frontends.size() - 1);
      members.add(new Member(e.getKey(), e.getValue(), replica, score, writeStats(info)[0]));
      scores.put(e.getKey(), score);
    }

    String anchorId = this.requestedAnchor;
    String source = "requested";
    if (anchorId == null) {
      anchorId = XdnGeoDemandProfiler.dominantSender(scores);
      source = "fan-out";
    }
    Member busiest = null;
    int anchorWrites = 0;
    for (Member m : members) {
      if (m.writes() > 0 && (busiest == null || m.writes() > busiest.writes())) busiest = m;
      if (m.nodeId().equals(anchorId)) anchorWrites = m.writes();
    }
    if (this.requestedAnchor == null && anchorWrites == 0) {
      // Either no member dominates the traffic graph (leaderless), or the one that does takes
      // no client writes, so nothing could be measured there (clients enter elsewhere, or the
      // graph misleads: the middle of a relay chain is the only member that talks to every
      // peer). Probe from the member that receives the most client writes instead.
      if (busiest == null) {
        throw new IllegalStateException("no member's frontend is taking writes");
      }
      anchorId = busiest.nodeId();
      source = "write-traffic";
    }
    Member chosen = null;
    List<String> peers = new ArrayList<>();
    for (Member m : members) {
      if (m.nodeId().equals(anchorId)) chosen = m;
      else peers.add(m.replica());
    }
    // Algorithm 1: the anchor's peer links sorted slowest first, by the round trip the node
    // sites predict (great circle at 3.1x the speed of light, the placement model's metric), so
    // a delayed link is slower than every undelayed one for any delta and the bisection is
    // independent of how far apart the peers are. Without sites, name order (legacy).
    Map<String, Double> peerRtt = new HashMap<>();
    JSONObject nodeGeo = this.params != null ? this.params.optJSONObject("nodeGeo") : null;
    if (nodeGeo != null && chosen != null && nodeGeo.has(chosen.nodeId())) {
      try {
        org.json.JSONArray a = nodeGeo.getJSONArray(chosen.nodeId());
        for (Member m : members) {
          if (m.nodeId().equals(chosen.nodeId()) || !nodeGeo.has(m.nodeId())) continue;
          org.json.JSONArray b = nodeGeo.getJSONArray(m.nodeId());
          peerRtt.put(
              m.replica(),
              XdnGeoDemandProfiler.rttMs(
                  a.getDouble(0), a.getDouble(1), b.getDouble(0), b.getDouble(1)));
        }
      } catch (JSONException e) {
        peerRtt.clear();
      }
    }
    if (peerRtt.size() == peers.size() && !peers.isEmpty()) {
      peers.sort((x, y) -> Double.compare(peerRtt.get(y), peerRtt.get(x)));
    } else {
      peerRtt.clear();
      peers.sort(null);
    }
    final Map<String, Double> rttOf = peerRtt;
    long allWrites = 0;
    for (Member m : members) allWrites += m.writes();
    // Where to read the write latency: every write of an anchored service (a leader every
    // member forwards to) waits for the anchor's peers, so the shift shows at any frontend.
    // Measure at the busiest one when the anchor's own frontend takes too few writes to fill a
    // round (an etcd leader elected at a quiet site, 2026-11-09). The delay is still injected at
    // the anchor. Client-bound and leaderless anchors are the busiest frontend already.
    Member measureAt =
        (busiest != null && chosen != null && busiest.writes() > chosen.writes())
            ? busiest
            : chosen;
    synchronized (this) {
      this.anchor = chosen;
      this.measuredAt = measureAt;
      this.anchorSource = source;
      this.anchorWriteShare =
          allWrites > 0 && chosen != null ? chosen.writes() / (double) allWrites : 0;
      this.fanOut.putAll(scores);
      this.memberCount = members.size();
    }

    // Active step: baseline, then does it wait for anyone, then bisect for the flip point.
    double baseline = measure(chosen, measureAt, List.of(), "baseline", Double.NaN);
    double allPeers = measure(chosen, measureAt, peers, "all-peers", baseline);
    // A delay cannot make writes faster. When it appears to, the baseline was taken while the
    // service was still settling (an rqlite group with 11 GB of state, right after its last
    // gather move, 2026-12-23: baseline 124 ms, all peers delayed 22 ms, and the probe reported
    // quorum 1). Fail the attempt so the caller retries on a settled service.
    if (baseline - allPeers >= this.deltaMs / 2.0) {
      throw new IllegalStateException(
          String.format(
              "unstable baseline: write median %.1f ms undelayed, %.1f ms with every peer delayed",
              baseline, allPeers));
    }
    if (!shifted(allPeers, baseline)) {
      // "Writes do not wait for peers" rests on the baseline alone, so measure it once more.
      double again = measure(chosen, measureAt, List.of(), "baseline-recheck", Double.NaN);
      if (Math.abs(again - baseline) >= this.deltaMs / 2.0) {
        throw new IllegalStateException(
            String.format(
                "unstable baseline: write median %.1f ms, then %.1f ms, both undelayed",
                baseline, again));
      }
      synchronized (this) {
        this.quorum = 1;
        this.confident = true;
        this.note = "no shift with every peer delayed: writes do not wait for peers";
      }
      return;
    }
    int lo = 1; // invariant: delaying lo-1 peers does not shift, delaying hi peers does
    int hi = peers.size();
    while (lo < hi) {
      int mid = (lo + hi) / 2;
      if (shifted(
          measure(chosen, measureAt, peers.subList(0, mid), "bisect", baseline), baseline)) {
        hi = mid;
      } else {
        lo = mid + 1;
      }
    }
    // The bisection saw one subset of each size. Peers are interchangeable only if subsets
    // taken from the other end of the list (the fastest links) behave as the flip point
    // predicts. With peer round trips known, "as predicted" means within delta/2 of the shift
    // the model computes for that subset when a write waits for v - lo + 1 peers (k - 1, the
    // flip point says delaying the lo slowest links is the first to catch one of them):
    // delaying a near peer hands the wait to the next one, a real and predictable shift, not
    // a sign of per-key quorums. Without round trips the legacy flat test (shift >= delta/2)
    // applies and needs delta above twice the spread of the peer round trips.
    boolean interchangeable = true;
    int waitPeers = peers.size() - lo + 1; // peers a write waits for (k - 1)
    if (lo < peers.size()) {
      List<String> other = peers.subList(peers.size() - lo, peers.size());
      double m = measure(chosen, measureAt, other, "verify-shift", baseline);
      interchangeable =
          rttOf.isEmpty()
              ? shifted(m, baseline)
              : asPredicted(m - baseline, other, waitPeers, peers, rttOf);
    }
    if (interchangeable && lo > 1) {
      List<String> other = peers.subList(peers.size() - (lo - 1), peers.size());
      double m = measure(chosen, measureAt, other, "verify-no-shift", baseline);
      interchangeable =
          rttOf.isEmpty()
              ? !shifted(m, baseline)
              : asPredicted(m - baseline, other, waitPeers, peers, rttOf);
    }
    synchronized (this) {
      this.flipPoint = lo;
      // without interchangeable peers the flip point is a property of the subsets tried,
      // not a quorum size, so no number is reported
      this.quorum = interchangeable ? members.size() - lo + 1 : null;
      this.confident = interchangeable;
      this.note =
          interchangeable
              ? null
              : "a different subset of the same size behaved differently: peers are not"
                  + " interchangeable (the anchor may not be the coordinator)";
    }
  }

  private boolean shifted(double p50Ms, double baselineMs) {
    return p50Ms - baselineMs >= this.deltaMs / 2.0;
  }

  /**
   * Whether a validation round's measured shift is within delta/2 of the shift predicted for
   * delaying {@code delayed} when a write waits for the {@code waitPeers} fastest of {@code peers}:
   * the wait is the waitPeers-th smallest round trip, with delta added on the delayed links, minus
   * the same statistic undelayed. The prediction is recorded on the round.
   */
  private boolean asPredicted(
      double measuredShiftMs,
      List<String> delayed,
      int waitPeers,
      List<String> peers,
      Map<String, Double> rttOf) {
    if (waitPeers < 1 || waitPeers > peers.size()) return false;
    double[] plain = new double[peers.size()];
    double[] withDelay = new double[peers.size()];
    for (int i = 0; i < peers.size(); i++) {
      plain[i] = rttOf.get(peers.get(i));
      withDelay[i] = plain[i] + (delayed.contains(peers.get(i)) ? this.deltaMs : 0);
    }
    java.util.Arrays.sort(plain);
    java.util.Arrays.sort(withDelay);
    double predicted = withDelay[waitPeers - 1] - plain[waitPeers - 1];
    synchronized (this) {
      if (!rounds.isEmpty()) {
        try {
          rounds.get(rounds.size() - 1).put("predictedShiftMs", predicted);
        } catch (JSONException ignored) {
        }
      }
    }
    return Math.abs(measuredShiftMs - predicted) <= this.deltaMs / 2.0;
  }

  /**
   * One round: delay anchor to {@code delayed} (nothing when empty), wait for {@code minSamples}
   * writes at the anchor's frontend, return their median latency. The delay is always removed.
   */
  private double measure(
      Member at, Member measureAt, List<String> delayed, String label, double baselineMs)
      throws Exception {
    String perturbUrl =
        "http://" + at.frontend() + "/api/v2/services/" + serviceName + "/replica/perturb";
    try {
      if (!delayed.isEmpty()) {
        JSONObject spec = new JSONObject();
        spec.put("peers", new JSONArray(delayed));
        spec.put("delayMs", this.deltaMs);
        spec.put("ttlMs", this.settleMs + this.roundTimeoutMs + TTL_MARGIN_MS);
        HttpResponse<String> resp =
            send(
                HttpRequest.newBuilder(URI.create(perturbUrl))
                    .POST(HttpRequest.BodyPublishers.ofString(spec.toString())));
        if (resp.statusCode() != 200) {
          throw new IllegalStateException(
              "node " + at.nodeId() + " refused the perturbation: " + resp.body());
        }
      }
      Thread.sleep(this.settleMs);
      long measuringSinceMs = System.currentTimeMillis();
      while (true) {
        Thread.sleep(POLL_MS);
        long elapsedMs = System.currentTimeMillis() - measuringSinceMs;
        JSONObject info = replicaInfo(measureAt.frontend(), elapsedMs);
        int[] writes = writeStats(info);
        if (writes[0] >= this.minSamples) {
          JSONObject latency = info.getJSONObject("latency");
          double p50 = latency.getJSONObject("write").getDouble("p50Ms");
          double rawP50 = p50;
          // Measured away from the anchor: a write entering at measureAt is answered over the
          // anchor's link back to it, so when that link is among the delayed ones the reply
          // itself arrives delta later, on top of any quorum effect. Take that leg out.
          if (!measureAt.nodeId().equals(at.nodeId()) && delayed.contains(measureAt.replica())) {
            p50 -= this.deltaMs;
          }
          JSONObject round = new JSONObject();
          round.put("label", label);
          round.put("delayed", new JSONArray(delayed));
          round.put("samples", writes[0]);
          round.put("writeP50Ms", p50);
          if (rawP50 != p50) round.put("rawWriteP50Ms", rawP50);
          round.put("readP50Ms", latency.getJSONObject("read").opt("p50Ms"));
          if (!Double.isNaN(baselineMs)) round.put("shifted", shifted(p50, baselineMs));
          synchronized (this) {
            this.rounds.add(round);
          }
          return p50;
        }
        if (elapsedMs > this.roundTimeoutMs) {
          throw new IllegalStateException(
              "only "
                  + writes[0]
                  + " writes entered at node "
                  + measureAt.nodeId()
                  + " in "
                  + elapsedMs
                  + " ms (need "
                  + this.minSamples
                  + "): not enough traffic at the anchor's frontend to measure");
        }
      }
    } finally {
      if (!delayed.isEmpty()) {
        try {
          send(HttpRequest.newBuilder(URI.create(perturbUrl)).DELETE());
        } catch (Exception e) {
          // the ActiveReplica removes it by itself when the time-to-live lapses
          LOGGER.log(
              Level.WARNING,
              "could not clear perturbation at {0}: {1}",
              new Object[] {at.nodeId(), e});
        }
      }
    }
  }

  private JSONObject replicaInfo(String frontend, long latencyWindowMs) throws Exception {
    String url =
        "http://"
            + frontend
            + "/api/v2/services/"
            + serviceName
            + "/replica/info?latencyWindowMs="
            + Math.max(1, latencyWindowMs);
    HttpResponse<String> resp = send(HttpRequest.newBuilder(URI.create(url)).GET());
    if (resp.statusCode() != 200) {
      throw new IllegalStateException(frontend + " replica-info answered " + resp.statusCode());
    }
    return new JSONObject(resp.body());
  }

  private HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
    return HTTP.send(
        request.header("XDN", serviceName).timeout(Duration.ofSeconds(5)).build(),
        HttpResponse.BodyHandlers.ofString());
  }

  /** {@code {count}} of the writes in a replica-info's latency section (0 when absent). */
  static int[] writeStats(JSONObject info) {
    JSONObject latency = info.optJSONObject("latency");
    JSONObject write = latency != null ? latency.optJSONObject("write") : null;
    return new int[] {write != null ? write.optInt("count", 0) : 0};
  }

  private synchronized JSONObject toJson() {
    try {
      JSONObject o = new JSONObject();
      o.put("service", serviceName);
      o.put("state", state);
      o.put("startedAtMs", startedAtMs);
      if (finishedAtMs > 0) o.put("finishedAtMs", finishedAtMs);
      if (error != null) o.put("error", error);
      o.put("deltaMs", deltaMs);
      if (memberCount != null) o.put("members", memberCount);
      if (anchor != null) {
        JSONObject a = new JSONObject();
        a.put("node", anchor.nodeId());
        a.put("replica", anchor.replica());
        a.put("chosenBy", anchorSource);
        if (measuredAt != null) a.put("measuredAt", measuredAt.nodeId());
        o.put("anchor", a);
        o.put("recentFanOut", new JSONObject(fanOut));
      }
      o.put("rounds", new JSONArray(rounds));
      if (flipPoint != null) o.put("flipPoint", flipPoint);
      if (quorum != null) {
        o.put("quorum", quorum); // members on a write's critical path, the anchor included
        o.put("waitsForPeers", quorum - 1);
      }
      if (confident != null) o.put("confident", confident);
      if (note != null) o.put("note", note);
      return o;
    } catch (JSONException e) {
      throw new IllegalStateException(e);
    }
  }
}
