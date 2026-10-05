package edu.umass.cs.xdn;

import static org.junit.jupiter.api.Assertions.*;

import edu.umass.cs.xdn.util.XdnTestCluster;
import edu.umass.cs.xdn.utils.Shell;
import edu.umass.cs.xdn.utils.ShellOutput;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

/**
 * End-to-end test for relocating a member of a cluster-mode (self-clustering) service, run against
 * three different protocols to show the mechanism is protocol-agnostic:
 *
 * <ul>
 *   <li>{@link Profile#RQLITE} — Raft, members identified by name (rqlite node id);
 *   <li>{@link Profile#ETCD} — Raft, members identified by name + 64-bit member id;
 *   <li>{@link Profile#CASSANDRA} — leaderless gossip ring, members identified by <em>IP
 *       address</em> and host id (exercises overlay-IP pinning).
 * </ul>
 *
 * <p>For each: launch 3 members on a 4-AR XDN, write a value, move one member to the spare AR with
 * the placement API (what {@code xdn service move} sends), then prove the identity-preserving
 * handoff (docs/cluster-relocation-exploration.md): the departing AR's containers are gone, the
 * joiner runs an epoch-1 member, the cluster reports all members healthy again, the joiner reports
 * the SAME protocol identity as the departed member, the pre-move value is readable at the joiner,
 * a client still hitting the departing AR is proxied rather than failed, and writes commit after
 * the move.
 *
 * <p>Requires Docker with swarm (ensured here) and builds the images from {@code services/}. Run
 * each method in its own JVM ({@code bin/run_xdn_tests.sh} does; CI does): a second {@code
 * XdnTestCluster} inside one JVM cannot re-create the embedded Derby tables.
 */
public class XdnClusterRelocationTest {

  private static final Duration RELOCATION_BUDGET = Duration.ofSeconds(240);

  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

  /** Per-protocol knobs and probes. */
  enum Profile {
    RQLITE("rq-move", 120) {
      @Override
      boolean buildImages() {
        return XdnTestCluster.buildImage("xdn-rqlite-cluster:test", "services/rqlite-cluster/");
      }

      @Override
      JSONObject spec() throws JSONException {
        return singleImage("xdn-rqlite-cluster:test", 4001, 4002, "/rqlite-data/");
      }

      @Override
      boolean allHealthy(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx)
          throws Exception {
        HttpResponse<String> r = c.sendGetRequest(svc, viaIdx, "/nodes?timeout=3s", SHORT);
        if (r.statusCode() != 200) return false;
        JSONObject nodes = new JSONObject(r.body());
        if (nodes.length() != 3) return false;
        for (Iterator<?> it = nodes.keys(); it.hasNext(); ) {
          if (!nodes.getJSONObject(String.valueOf(it.next())).optBoolean("reachable", false)) {
            return false;
          }
        }
        return true;
      }

      @Override
      int write(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k, String v)
          throws Exception {
        return t.postJson(
                c,
                viaIdx,
                svc,
                "/db/execute",
                "[[\"CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)\"],"
                    + "[\"INSERT OR REPLACE INTO kv(k,v) VALUES('"
                    + k
                    + "','"
                    + v
                    + "')\"]]")
            .statusCode();
      }

      @Override
      String read(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k)
          throws Exception {
        HttpResponse<String> r =
            c.sendGetRequest(
                svc,
                viaIdx,
                "/db/query?level=none&q=SELECT%20v%20FROM%20kv%20WHERE%20k%3D'" + k + "'",
                SHORT);
        if (r.statusCode() != 200) return null;
        JSONArray values =
            new JSONObject(r.body())
                .getJSONArray("results")
                .getJSONObject(0)
                .optJSONArray("values");
        return values == null || values.length() == 0 ? null : values.getJSONArray(0).getString(0);
      }

      @Override
      String identity(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String activeId)
          throws Exception {
        HttpResponse<String> r = c.sendGetRequest(svc, viaIdx, "/status", SHORT);
        if (r.statusCode() != 200) return null;
        return new JSONObject(r.body()).getJSONObject("store").optString("node_id", null);
      }
    },

    ETCD("etcd-move", 120) {
      @Override
      boolean buildImages() {
        return XdnTestCluster.buildEtcdClusterImage();
      }

      @Override
      JSONObject spec() throws JSONException {
        // etcd is crash-consistent (WAL): a short grace keeps the relocation window small
        return singleImage("xdn-etcd-cluster:test", 2379, 2380, "/etcd-data/")
            .put("stop_grace_seconds", 3);
      }

      @Override
      boolean allHealthy(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx)
          throws Exception {
        HttpResponse<String> h = c.sendGetRequest(svc, viaIdx, "/health", SHORT);
        if (h.statusCode() != 200 || !h.body().contains("\"true\"")) return false;
        HttpResponse<String> m = t.postJson(c, viaIdx, svc, "/v3/cluster/member/list", "{}");
        if (m.statusCode() != 200) return false;
        JSONArray members = new JSONObject(m.body()).optJSONArray("members");
        if (members == null || members.length() != 3) return false;
        for (int i = 0; i < members.length(); i++) {
          JSONArray urls = members.getJSONObject(i).optJSONArray("clientURLs");
          if (urls == null || urls.length() == 0) return false; // member not (re)started yet
        }
        return true;
      }

      @Override
      int write(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k, String v)
          throws Exception {
        JSONObject body = new JSONObject().put("key", b64(k)).put("value", b64(v));
        return t.postJson(c, viaIdx, svc, "/v3/kv/put", body.toString()).statusCode();
      }

      @Override
      String read(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k)
          throws Exception {
        // serializable = served from the local member's own store, not via the leader
        JSONObject body = new JSONObject().put("key", b64(k)).put("serializable", true);
        HttpResponse<String> r = t.postJson(c, viaIdx, svc, "/v3/kv/range", body.toString());
        if (r.statusCode() != 200) return null;
        JSONArray kvs = new JSONObject(r.body()).optJSONArray("kvs");
        if (kvs == null || kvs.length() == 0) return null;
        return new String(Base64.getDecoder().decode(kvs.getJSONObject(0).getString("value")));
      }

      @Override
      String identity(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String activeId)
          throws Exception {
        HttpResponse<String> r = t.postJson(c, viaIdx, svc, "/v3/maintenance/status", "{}");
        if (r.statusCode() != 200) return null;
        return new JSONObject(r.body()).getJSONObject("header").optString("member_id", null);
      }
    },

    CASSANDRA("cass-move", 600) {
      @Override
      boolean buildImages() {
        return XdnTestCluster.buildImage(
                "xdn-cassandra-cluster:test", "services/cassandra-cluster/")
            && XdnTestCluster.buildImage("xdn-cassandra-http:test", "services/cassandra-http/");
      }

      @Override
      JSONObject spec() throws JSONException {
        // Small heaps so three members fit next to five XDN JVMs on a laptop / CI runner.
        JSONObject cassandra =
            new JSONObject()
                .put("image", "xdn-cassandra-cluster:test")
                .put("stateful", true)
                .put("expose", 9042)
                .put(
                    "environments",
                    new JSONArray()
                        .put(new JSONObject().put("MAX_HEAP_SIZE", "512M"))
                        .put(new JSONObject().put("HEAP_NEWSIZE", "100M")));
        JSONObject frontend =
            new JSONObject()
                .put("image", "xdn-cassandra-http:test")
                .put("port", 8080)
                .put("entry", true);
        return new JSONObject()
            .put("mode", "cluster")
            .put("peer_port", 7000)
            .put("num_replicas", 3)
            .put("state", "cassandra:/var/lib/cassandra/")
            .put("stop_grace_seconds", 5)
            .put(
                "components",
                new JSONArray()
                    .put(new JSONObject().put("cassandra", cassandra))
                    .put(new JSONObject().put("frontend", frontend)));
      }

      @Override
      boolean allHealthy(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx)
          throws Exception {
        HttpResponse<String> h = c.sendGetRequest(svc, viaIdx, "/", SHORT);
        if (h.statusCode() != 200) return false;
        String status = nodetoolStatus(memberContainer(svc, "AR" + viaIdx));
        return status != null && countUp(status) == 3;
      }

      @Override
      int write(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k, String v)
          throws Exception {
        return t.send(c, viaIdx, svc, "PUT", "/kv/" + k, v, "text/plain").statusCode();
      }

      @Override
      String read(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k)
          throws Exception {
        HttpResponse<String> r = c.sendGetRequest(svc, viaIdx, "/kv/" + k, SHORT);
        return r.statusCode() == 200 ? r.body().trim() : null;
      }

      /** Cassandra identity = the member's overlay IP + host id, as gossip sees it. */
      @Override
      String identity(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String activeId)
          throws Exception {
        String container = memberContainer(svc, activeId);
        if (container == null) return null;
        String ip = overlayIp(container, svc);
        String status = nodetoolStatus(container);
        if (ip == null || status == null) return null;
        for (String line : status.split("\n")) {
          if (line.startsWith("UN") && line.contains(" " + ip + " ")) {
            Matcher m = HOST_ID.matcher(line);
            if (m.find()) return ip + "/" + m.group();
          }
        }
        return null;
      }
    };

    static final Duration SHORT = Duration.ofSeconds(8);
    static final Pattern HOST_ID =
        Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    final String svc;
    final Duration formationBudget;

    Profile(String svc, int formationSeconds) {
      this.svc = svc;
      this.formationBudget = Duration.ofSeconds(formationSeconds);
    }

    abstract boolean buildImages();

    abstract JSONObject spec() throws JSONException;

    abstract boolean allHealthy(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx)
        throws Exception;

    abstract int write(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k, String v)
        throws Exception;

    abstract String read(XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String k)
        throws Exception;

    /**
     * A protocol-level identity of the member behind this AR, stable across a correct relocation.
     */
    abstract String identity(
        XdnClusterRelocationTest t, XdnTestCluster c, int viaIdx, String activeId) throws Exception;

    static JSONObject singleImage(String image, int port, int peerPort, String state)
        throws JSONException {
      return new JSONObject()
          .put("image", image)
          .put("port", port)
          .put("state", state)
          .put("mode", "cluster")
          .put("peer_port", peerPort)
          .put("num_replicas", 3);
    }

    static String b64(String s) {
      return Base64.getEncoder().encodeToString(s.getBytes());
    }
  }

  @Test
  public void testRelocateRqliteMember() throws Exception {
    relocateOneMember(Profile.RQLITE);
  }

  @Test
  public void testRelocateEtcdMember() throws Exception {
    relocateOneMember(Profile.ETCD);
  }

  @Test
  public void testRelocateCassandraMember() throws Exception {
    relocateOneMember(Profile.CASSANDRA);
  }

  private void relocateOneMember(Profile p) throws Exception {
    assertTrue(XdnTestCluster.isDockerAvailable(), "docker is required for this test");
    assertTrue(
        XdnTestCluster.ensureDockerSwarm(), "cluster services need Swarm overlay networking");
    assertTrue(p.buildImages(), "could not build the images for " + p);
    final String svc = p.svc;

    try (XdnTestCluster cluster = new XdnTestCluster(4)) {
      cluster.start();
      cluster.launchClusterService(svc, p.spec());

      List<String> members = placementNodeIds(cluster, svc);
      assertEquals(3, members.size(), "expected a 3-member placement, got " + members);
      List<String> spare = new ArrayList<>(cluster.getActiveReplicaIds());
      spare.removeAll(members);
      assertEquals(1, spare.size(), "expected exactly one spare AR, got " + spare);
      String joiner = spare.get(0);
      String departing = members.get(members.size() - 1);
      List<String> survivors = new ArrayList<>(members);
      survivors.remove(departing);
      int survivorIdx = idx(survivors.get(0));
      System.out.printf(
          ">> [%s] placement=%s departing=%s joiner=%s survivors=%s%n",
          p, members, departing, joiner, survivors);

      // 1. cluster formed
      waitUntil(
          () -> p.allHealthy(this, cluster, survivorIdx),
          p.formationBudget,
          "[" + p + "] cluster never became healthy");
      String departingIdentity =
          waitFor(
              () -> p.identity(this, cluster, idx(departing), departing),
              Duration.ofSeconds(60),
              "[" + p + "] could not read the departing member's identity");
      System.out.printf(">> [%s] departing identity: %s%n", p, departingIdentity);

      // 2. write before the move
      assertTrue(
          p.write(this, cluster, survivorIdx, "before", "1") / 100 == 2,
          "[" + p + "] write before move failed");

      // 3. relocate `departing` -> `joiner`
      List<String> target = new ArrayList<>(survivors);
      target.add(joiner);
      HttpResponse<String> mv = setPlacement(cluster, svc, target);
      assertTrue(mv.statusCode() / 100 == 2, "placement change rejected: " + mv.body());

      // 4. epoch advanced; departing containers gone; joiner runs an epoch-1 member. In this
      //    order so the health check below cannot be satisfied by the OLD member still running.
      long deadline = System.nanoTime() + RELOCATION_BUDGET.toNanos();
      waitUntil(
          () -> placement(cluster, svc).optInt("EPOCH", -1) >= 1,
          remaining(deadline),
          "no epoch 1");
      waitUntil(
          () -> containers(svc, departing, false).isEmpty(),
          remaining(deadline),
          "[" + p + "] departing " + departing + " still has containers");
      waitUntil(
          () -> !containers(svc, joiner, true).isEmpty(),
          remaining(deadline),
          "[" + p + "] joiner " + joiner + " never ran a member container");

      // 5. cluster healthy again and the joiner serves locally under the SAME identity
      waitUntil(
          () -> p.allHealthy(this, cluster, survivorIdx),
          remaining(deadline),
          "[" + p + "] cluster not healthy after the move");
      waitUntil(
          () -> servingLocally(cluster, svc, idx(joiner)),
          remaining(deadline),
          "[" + p + "] joiner never registered the relocated member");
      String joinerIdentity =
          waitFor(
              () -> {
                String id = p.identity(this, cluster, idx(joiner), joiner);
                return departingIdentity.equals(id) ? id : null; // proxied answers differ
              },
              remaining(deadline),
              "["
                  + p
                  + "] joiner does not report the departed member's identity "
                  + departingIdentity);
      assertEquals(departingIdentity, joinerIdentity);

      // 6. the pre-move value is readable at the joiner
      assertEquals(
          "1",
          waitFor(
              () -> p.read(this, cluster, idx(joiner), "before"),
              remaining(deadline),
              "[" + p + "] joiner cannot read the pre-move value"));

      // 7. client transparency: a client still pinned to the departing AR is proxied
      assertEquals(
          "1",
          p.read(this, cluster, idx(departing), "before"),
          "[" + p + "] departing frontend did not proxy");

      // 8. writes still commit after the move (through the joiner's frontend)
      assertTrue(
          p.write(this, cluster, idx(joiner), "after", "2") / 100 == 2,
          "[" + p + "] write after move failed");
    }
  }

  // ── generic helpers ─────────────────────────────────────────────────────

  interface Check {
    boolean ok() throws Exception;
  }

  interface Probe<T> {
    T get() throws Exception;
  }

  private static void waitUntil(Check check, Duration budget, String failure) throws Exception {
    long deadline = System.nanoTime() + budget.toNanos();
    Exception last = null;
    while (System.nanoTime() < deadline) {
      try {
        if (check.ok()) return;
      } catch (Exception e) {
        last = e;
      }
      Thread.sleep(1000);
    }
    throw new AssertionError(failure + (last != null ? " (last error: " + last + ")" : ""));
  }

  private static <T> T waitFor(Probe<T> probe, Duration budget, String failure) throws Exception {
    long deadline = System.nanoTime() + budget.toNanos();
    Exception last = null;
    while (System.nanoTime() < deadline) {
      try {
        T v = probe.get();
        if (v != null) return v;
      } catch (Exception e) {
        last = e;
      }
      Thread.sleep(1000);
    }
    throw new AssertionError(failure + (last != null ? " (last error: " + last + ")" : ""));
  }

  private static int idx(String activeId) {
    return Integer.parseInt(activeId.substring(2));
  }

  private static Duration remaining(long deadlineNs) {
    return Duration.ofNanos(Math.max(1_000_000_000L, deadlineNs - System.nanoTime()));
  }

  private JSONObject placement(XdnTestCluster cluster, String svc) throws Exception {
    HttpRequest req =
        HttpRequest.newBuilder()
            .uri(
                URI.create(
                    "http://127.0.0.1:%d/api/v2/services/%s/placement"
                        .formatted(cluster.getReconfiguratorHttpPort(), svc)))
            .timeout(Duration.ofSeconds(10))
            .GET()
            .build();
    HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
    assertEquals(200, resp.statusCode(), "placement query failed: " + resp.body());
    return new JSONObject(resp.body());
  }

  private List<String> placementNodeIds(XdnTestCluster cluster, String svc) throws Exception {
    JSONArray nodes = placement(cluster, svc).getJSONObject("DATA").getJSONArray("NODES");
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < nodes.length(); i++) ids.add(nodes.getJSONObject(i).getString("ID"));
    return ids;
  }

  private HttpResponse<String> setPlacement(
      XdnTestCluster cluster, String svc, List<String> nodeIds) throws Exception {
    JSONObject body = new JSONObject().put("NODES", new JSONArray(nodeIds));
    HttpRequest req =
        HttpRequest.newBuilder()
            .uri(
                URI.create(
                    "http://127.0.0.1:%d/api/v2/services/%s/placement"
                        .formatted(cluster.getReconfiguratorHttpPort(), svc)))
            .timeout(Duration.ofSeconds(60))
            .header("Content-Type", "application/json")
            .PUT(HttpRequest.BodyPublishers.ofString(body.toString()))
            .build();
    return http.send(req, HttpResponse.BodyHandlers.ofString());
  }

  /** replica-info says the cluster coordinator is registered on this AR. */
  private boolean servingLocally(XdnTestCluster cluster, String svc, int viaIdx) throws Exception {
    HttpResponse<String> r =
        cluster.sendGetRequest(
            svc, viaIdx, "/api/v2/services/" + svc + "/replica/info", Profile.SHORT);
    return r.statusCode() == 200
        && "StatefulClusterReplicaCoordinator"
            .equals(new JSONObject(r.body()).optString("protocol"));
  }

  /** Container names embed the app's node id, which XdnGigapaxosApp lowercases ("AR0" -> "ar0"). */
  private static List<String> containers(String svc, String activeId, boolean runningOnly) {
    ShellOutput out =
        Shell.runCommandWithOutput(
            "docker ps "
                + (runningOnly ? "--filter status=running " : "-a ")
                + "--format {{.Names}} --filter name=."
                + svc
                + "."
                + activeId.toLowerCase()
                + ".xdn.io",
            true);
    List<String> names = new ArrayList<>();
    if (out != null && out.exitCode == 0 && out.stdout != null) {
      for (String n : out.stdout.trim().split("\n")) if (!n.isBlank()) names.add(n.trim());
    }
    return names;
  }

  /** The stateful (component 0) container of this AR's member, running, or null. */
  private static String memberContainer(String svc, String activeId) {
    for (String n : containers(svc, activeId, true)) {
      if (n.startsWith("c0.")) return n;
    }
    return null;
  }

  private static String nodetoolStatus(String container) {
    if (container == null) return null;
    ShellOutput out =
        Shell.runCommandWithOutput("docker exec " + container + " nodetool status", true);
    return out != null && out.exitCode == 0 ? out.stdout : null;
  }

  private static int countUp(String nodetoolStatus) {
    int n = 0;
    for (String line : nodetoolStatus.split("\n")) if (line.startsWith("UN")) n++;
    return n;
  }

  private static String overlayIp(String container, String svc) {
    ShellOutput out = Shell.runCommandWithOutput("docker inspect " + container, true);
    if (out == null || out.exitCode != 0) return null;
    try {
      JSONObject nets =
          new JSONArray(out.stdout)
              .getJSONObject(0)
              .getJSONObject("NetworkSettings")
              .getJSONObject("Networks");
      JSONObject ov = nets.optJSONObject("xdn-cluster-" + svc);
      String ip = ov != null ? ov.optString("IPAddress", "") : "";
      return ip.isEmpty() ? null : ip;
    } catch (JSONException e) {
      return null;
    }
  }

  HttpResponse<String> postJson(
      XdnTestCluster cluster, int replicaIdx, String svc, String path, String body)
      throws Exception {
    return send(cluster, replicaIdx, svc, "POST", path, body, "application/json");
  }

  HttpResponse<String> send(
      XdnTestCluster cluster,
      int replicaIdx,
      String svc,
      String method,
      String path,
      String body,
      String contentType)
      throws Exception {
    int port = cluster.getActiveHttpPort("AR" + replicaIdx);
    HttpRequest req =
        HttpRequest.newBuilder()
            .uri(URI.create("http://127.0.0.1:" + port + path))
            .timeout(Duration.ofSeconds(20))
            .header("XDN", svc)
            .header("Content-Type", contentType)
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build();
    return http.send(req, HttpResponse.BodyHandlers.ofString());
  }
}
