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
  private String anchorSource;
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
  public record Summary(Outcome outcome, int quorum, int members) {}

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
        return new Summary(Outcome.QUORUM, run.quorum, run.memberCount);
      }
      return new Summary(Outcome.INCONCLUSIVE, 0, 0);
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
    peers.sort(null);
    synchronized (this) {
      this.anchor = chosen;
      this.anchorSource = source;
      this.fanOut.putAll(scores);
      this.memberCount = members.size();
    }

    // Active step: baseline, then does it wait for anyone, then bisect for the flip point.
    double baseline = measure(chosen, List.of(), "baseline", Double.NaN);
    if (!shifted(measure(chosen, peers, "all-peers", baseline), baseline)) {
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
      if (shifted(measure(chosen, peers.subList(0, mid), "bisect", baseline), baseline)) {
        hi = mid;
      } else {
        lo = mid + 1;
      }
    }
    // The bisection saw one subset of each size. Peers are interchangeable only if subsets
    // taken from the other end of the list behave the same on both sides of the flip.
    boolean interchangeable = true;
    if (lo < peers.size()) {
      List<String> other = peers.subList(peers.size() - lo, peers.size());
      interchangeable = shifted(measure(chosen, other, "verify-shift", baseline), baseline);
    }
    if (interchangeable && lo > 1) {
      List<String> other = peers.subList(peers.size() - (lo - 1), peers.size());
      interchangeable = !shifted(measure(chosen, other, "verify-no-shift", baseline), baseline);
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
   * One round: delay anchor to {@code delayed} (nothing when empty), wait for {@code minSamples}
   * writes at the anchor's frontend, return their median latency. The delay is always removed.
   */
  private double measure(Member at, List<String> delayed, String label, double baselineMs)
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
        JSONObject info = replicaInfo(at.frontend(), elapsedMs);
        int[] writes = writeStats(info);
        if (writes[0] >= this.minSamples) {
          JSONObject latency = info.getJSONObject("latency");
          double p50 = latency.getJSONObject("write").getDouble("p50Ms");
          JSONObject round = new JSONObject();
          round.put("label", label);
          round.put("delayed", new JSONArray(delayed));
          round.put("samples", writes[0]);
          round.put("writeP50Ms", p50);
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
                  + at.nodeId()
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
  private static int[] writeStats(JSONObject info) {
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
