package edu.umass.cs.xdn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Docker-free tests of the reconfigurator's inference loop against fake ActiveReplica frontends
 * that model a service whose anchor waits for the fastest {@code quorum - 1} of its peers.
 */
public class XdnCoordinationInferenceTest {

  private static final String SERVICE = "fakesvc";
  private static final double BASELINE_MS = 5.0;

  private final List<HttpServer> servers = new ArrayList<>();
  private final Map<String, String> frontends = new TreeMap<>();
  private final AtomicInteger epoch = new AtomicInteger(0);

  /** State of the fake cluster, shared by its frontends. */
  private int quorum;

  private int anchorOrdinal;
  private int writesPerWindow = 50;
  private int fanOutOrdinal; // the member the traffic graph shows as dominant; -1 for none
  private Set<String> slowPeer =
      Set.of(); // peers the anchor always waits for (not interchangeable)
  private final Map<Integer, Set<String>> delayedBy = new TreeMap<>();
  private final List<String> perturbations = new ArrayList<>();

  @AfterEach
  public void stopServers() {
    for (HttpServer server : servers) server.stop(0);
  }

  private void startCluster(int size, int quorum, int anchorOrdinal) throws Exception {
    this.quorum = quorum;
    this.anchorOrdinal = anchorOrdinal;
    this.fanOutOrdinal = anchorOrdinal;
    for (int ordinal = 0; ordinal < size; ordinal++) {
      final int me = ordinal;
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/api/v2/services/" + SERVICE + "/replica/info", ex -> answerInfo(ex, me, size));
      server.createContext(
          "/api/v2/services/" + SERVICE + "/replica/perturb", ex -> answerPerturb(ex, me));
      server.start();
      servers.add(server);
      frontends.put("n" + ordinal, "127.0.0.1:" + server.getAddress().getPort());
    }
  }

  private synchronized void answerInfo(HttpExchange ex, int me, int size) {
    try {
      JSONArray edges = new JSONArray();
      for (int peer = 0; peer < size; peer++) {
        if (peer == me) continue;
        long sent = me == fanOutOrdinal ? 100_000 : (peer == fanOutOrdinal ? 20_000 : 0);
        edges.put(new JSONObject().put("peer", "replica-" + peer).put("txWindowBytes", sent));
      }
      // The anchor waits for its fastest quorum-1 peers: a write is slow when fewer than that
      // many peers are undelayed, or when a peer it always waits for is delayed.
      Set<String> delayed = delayedBy.getOrDefault(anchorOrdinal, Set.of());
      boolean slow =
          (size - 1 - delayed.size()) < quorum - 1 || delayed.stream().anyMatch(slowPeer::contains);
      JSONObject write = new JSONObject().put("count", me == anchorOrdinal ? writesPerWindow : 0);
      if (me == anchorOrdinal && writesPerWindow > 0) {
        write.put("p50Ms", BASELINE_MS + (slow ? 50 : 0)).put("p90Ms", BASELINE_MS + 51);
      }
      JSONObject latency =
          new JSONObject().put("write", write).put("read", new JSONObject().put("count", 0));
      JSONObject info =
          new JSONObject()
              .put("clusterReplica", "replica-" + me)
              .put("bandwidth", new JSONObject().put("edges", edges))
              .put("latency", latency);
      respond(ex, 200, info.toString());
    } catch (Exception e) {
      respond(ex, 500, e.toString());
    }
  }

  private synchronized void answerPerturb(HttpExchange ex, int me) {
    try {
      if (ex.getRequestMethod().equals("POST")) {
        JSONObject spec =
            new JSONObject(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        Set<String> peers = new HashSet<>();
        for (int i = 0; i < spec.getJSONArray("peers").length(); i++) {
          peers.add(spec.getJSONArray("peers").getString(i));
        }
        assertTrue(spec.getLong("ttlMs") > 0, "every perturbation must carry a time-to-live");
        delayedBy.put(me, peers);
        perturbations.add("n" + me + "->" + new java.util.TreeSet<>(peers));
      } else if (ex.getRequestMethod().equals("DELETE")) {
        delayedBy.remove(me);
      }
      respond(ex, 200, "{\"active\":" + delayedBy.containsKey(me) + "}");
    } catch (Exception e) {
      respond(ex, 500, e.toString());
    }
  }

  private static void respond(HttpExchange ex, int code, String body) {
    try {
      byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      ex.sendResponseHeaders(code, bytes.length);
      ex.getResponseBody().write(bytes);
      ex.close();
    } catch (Exception ignored) {
      // the client went away
    }
  }

  private JSONObject infer(JSONObject params) throws Exception {
    params.put("settleMs", 50).put("roundTimeoutMs", params.optLong("roundTimeoutMs", 3_000));
    XdnCoordinationInference.start(SERVICE, frontends, epoch::get, params);
    for (int i = 0; i < 600; i++) {
      JSONObject status = XdnCoordinationInference.status(SERVICE);
      if (!status.getString("state").equals("running")) {
        synchronized (this) {
          assertTrue(
              delayedBy.isEmpty(), "a finished run must leave no perturbation: " + delayedBy);
        }
        return status;
      }
      Thread.sleep(50);
    }
    throw new AssertionError("inference did not finish");
  }

  @Test
  public void majorityOfThree() throws Exception {
    startCluster(3, 2, 1);
    JSONObject result = infer(new JSONObject());
    assertEquals("done", result.getString("state"), result.toString());
    assertEquals("n1", result.getJSONObject("anchor").getString("node"));
    assertEquals("fan-out", result.getJSONObject("anchor").getString("chosenBy"));
    assertEquals(2, result.getInt("quorum"));
    assertEquals(1, result.getInt("waitsForPeers"));
    assertTrue(result.getBoolean("confident"));
    // baseline, all-peers, one bisect, and the other single peer must not shift either
    assertEquals(4, result.getJSONArray("rounds").length());
  }

  @Test
  public void majorityOfFiveTakesLogarithmicRounds() throws Exception {
    startCluster(5, 3, 0);
    JSONObject result = infer(new JSONObject());
    assertEquals(3, result.getInt("quorum"), result.toString());
    assertEquals(3, result.getInt("flipPoint"));
    XdnCoordinationInference.Summary summary = XdnCoordinationInference.summary(SERVICE);
    assertEquals(XdnCoordinationInference.Outcome.QUORUM, summary.outcome());
    assertEquals(3, summary.quorum());
    assertEquals(5, summary.members()); // delaying 3 of the 4 peers is the first to shift
    assertTrue(result.getBoolean("confident"));
    // baseline + all-peers + ceil(log2 4) bisections + both verifications with other peers
    assertEquals(6, result.getJSONArray("rounds").length());
    synchronized (this) {
      assertTrue(
          perturbations.stream().allMatch(p -> p.startsWith("n0->")), perturbations.toString());
    }
  }

  @Test
  public void waitForAllAndWaitForNone() throws Exception {
    startCluster(4, 4, 2);
    assertEquals(4, infer(new JSONObject()).getInt("quorum"));
    this.quorum = 1; // asynchronous replication: nothing waits
    JSONObject async = infer(new JSONObject());
    assertEquals(1, async.getInt("quorum"), async.toString());
    assertEquals(3, async.getJSONArray("rounds").length()); // baseline, all-peers, recheck
    assertFalse(async.has("flipPoint"));
  }

  @Test
  public void nonInterchangeablePeersAreNotConfident() throws Exception {
    startCluster(3, 2, 0);
    this.slowPeer = Set.of("replica-2"); // the anchor always needs replica-2, e.g. a relay hop
    JSONObject result = infer(new JSONObject());
    assertEquals("done", result.getString("state"), result.toString());
    assertFalse(result.getBoolean("confident"));
    assertTrue(result.getString("note").contains("not interchangeable"));
    assertFalse(result.has("quorum"), "no quorum size may be claimed for such a service");
    assertEquals(
        XdnCoordinationInference.Outcome.INCONCLUSIVE,
        XdnCoordinationInference.summary(SERVICE).outcome());
    assertEquals(
        XdnCoordinationInference.Outcome.NONE,
        XdnCoordinationInference.summary("never-run").outcome());
  }

  @Test
  public void fallsBackToTheWriteFrontendWithoutADominantSender() throws Exception {
    startCluster(3, 2, 1);
    this.fanOutOrdinal = -1; // leaderless-looking traffic graph
    JSONObject result = infer(new JSONObject());
    assertEquals("n1", result.getJSONObject("anchor").getString("node"), result.toString());
    assertEquals("write-traffic", result.getJSONObject("anchor").getString("chosenBy"));
    assertEquals(2, result.getInt("quorum"));
  }

  @Test
  public void probesWhereTheWritesEnterWhenTheDominantSenderTakesNone() throws Exception {
    startCluster(3, 1, 0); // writes enter at n0 and wait for nobody (an asynchronous chain head)
    this.fanOutOrdinal = 1; // but the traffic graph singles out n1, the middle of the chain
    JSONObject result = infer(new JSONObject());
    assertEquals("done", result.getString("state"), result.toString());
    assertEquals("n0", result.getJSONObject("anchor").getString("node"));
    assertEquals("write-traffic", result.getJSONObject("anchor").getString("chosenBy"));
    assertEquals(1, result.getInt("quorum"));
  }

  @Test
  public void tooFewWritesFailsInsteadOfGuessing() throws Exception {
    startCluster(3, 2, 0);
    this.writesPerWindow = 3;
    JSONObject result = infer(new JSONObject().put("roundTimeoutMs", 600));
    assertEquals("failed", result.getString("state"), result.toString());
    assertTrue(result.getString("error").contains("not enough traffic"));
    assertFalse(result.has("quorum"));
  }

  @Test
  public void epochChangeDuringTheRunIsNotConfident() throws Exception {
    startCluster(3, 2, 0);
    Thread bump =
        new Thread(
            () -> {
              try {
                Thread.sleep(300);
              } catch (InterruptedException ignored) {
                // test teardown
              }
              epoch.incrementAndGet();
            });
    bump.start();
    JSONObject result = infer(new JSONObject());
    bump.join();
    assertEquals(2, result.getInt("quorum"), result.toString());
    assertFalse(result.getBoolean("confident"));
  }

  @Test
  public void rejectsBadRequests() throws Exception {
    startCluster(3, 2, 0);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            XdnCoordinationInference.start(
                SERVICE, frontends, epoch::get, new JSONObject().put("anchor", "nope")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            XdnCoordinationInference.start(SERVICE, Map.of("n0", "127.0.0.1:1"), epoch::get, null));
    // a requested anchor is honoured, and a second run cannot start while one is in flight
    XdnCoordinationInference.start(
        SERVICE, frontends, epoch::get, new JSONObject().put("anchor", "n0").put("settleMs", 400));
    assertThrows(
        IllegalStateException.class,
        () -> XdnCoordinationInference.start("other", frontends, epoch::get, null));
    for (int i = 0;
        i < 400 && XdnCoordinationInference.status(SERVICE).getString("state").equals("running");
        i++) {
      Thread.sleep(50);
    }
    JSONObject result = XdnCoordinationInference.status(SERVICE);
    assertEquals(
        "requested", result.getJSONObject("anchor").getString("chosenBy"), result.toString());
  }
}
