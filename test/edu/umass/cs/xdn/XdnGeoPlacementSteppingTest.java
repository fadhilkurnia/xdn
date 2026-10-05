package edu.umass.cs.xdn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import edu.umass.cs.nio.interfaces.Geolocation;
import java.util.Map;
import java.util.Set;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

/** Rolling-relocation stepping used by XdnGeoDemandProfiler for demand-driven placement. */
public class XdnGeoPlacementSteppingTest {

  private static final Map<String, Geolocation> GEO =
      Map.of(
          "1", new Geolocation(38.13, -78.45),
          "2", new Geolocation(38.95, -77.45),
          "3", new Geolocation(39.04, -77.04),
          "4", new Geolocation(37.78, -122.42),
          "5", new Geolocation(37.36, -121.92),
          "6", new Geolocation(37.44, -122.16));

  private static final double[] WEST = {37.5, -122.2};

  @Test
  public void oneSwapPerStepTowardIdeal() {
    Set<String> step1 =
        XdnGeoDemandProfiler.limitPlacementChanges(
            Set.of("1", "2", "3"), Set.of("4", "5", "6"), WEST, GEO, 1);
    // retire the farthest-from-west current member (node 3), admit the closest ideal (node 6)
    assertEquals(Set.of("1", "2", "6"), step1);
    Set<String> step2 =
        XdnGeoDemandProfiler.limitPlacementChanges(step1, Set.of("4", "5", "6"), WEST, GEO, 1);
    assertEquals(Set.of("1", "6", "5"), step2);
    Set<String> step3 =
        XdnGeoDemandProfiler.limitPlacementChanges(step2, Set.of("4", "5", "6"), WEST, GEO, 1);
    assertEquals(Set.of("4", "5", "6"), step3);
  }

  @Test
  public void protectedCoordinatorIsRetiredLast() {
    // node 3 is farthest from west and would normally go first; as the coordinator it goes last
    Set<String> step1 =
        XdnGeoDemandProfiler.limitPlacementChanges(
            Set.of("1", "2", "3"), Set.of("4", "5", "6"), WEST, GEO, 1, "3");
    assertEquals(Set.of("1", "3", "6"), step1);
    Set<String> step2 =
        XdnGeoDemandProfiler.limitPlacementChanges(step1, Set.of("4", "5", "6"), WEST, GEO, 1, "3");
    assertEquals(Set.of("3", "5", "6"), step2);
    Set<String> step3 =
        XdnGeoDemandProfiler.limitPlacementChanges(step2, Set.of("4", "5", "6"), WEST, GEO, 1, "3");
    assertEquals(Set.of("4", "5", "6"), step3);
  }

  @Test
  public void withinBudgetReturnsIdeal() {
    assertEquals(
        Set.of("2", "3", "6"),
        XdnGeoDemandProfiler.limitPlacementChanges(
            Set.of("1", "2", "3"), Set.of("2", "3", "6"), WEST, GEO, 1));
  }

  @Test
  public void zeroBudgetMeansUnlimited() {
    assertEquals(
        Set.of("4", "5", "6"),
        XdnGeoDemandProfiler.limitPlacementChanges(
            Set.of("1", "2", "3"), Set.of("4", "5", "6"), WEST, GEO, 0));
  }

  /** A replica-info bandwidth section: {peer, lifetime tx, window tx (-1 = not reported)}... */
  private static JSONObject bandwidth(Object... edges) throws Exception {
    JSONArray array = new JSONArray();
    for (int i = 0; i < edges.length; i += 3) {
      JSONObject edge = new JSONObject().put("peer", edges[i]).put("txBytes", edges[i + 1]);
      if ((int) edges[i + 2] >= 0) edge.put("txWindowBytes", edges[i + 2]);
      array.put(edge);
    }
    return new JSONObject().put("edges", array);
  }

  @Test
  public void recentFanOutPrefersTheWindowOverLifetimeTotals() throws Exception {
    // client bytes never count; the window wins over the lifetime total when reported
    assertEquals(
        500,
        XdnGeoDemandProfiler.recentFanOut(
            bandwidth("replica-1", 8_000_000, 500, "client", 9_000_000, 9_000_000), 1));
    assertEquals(0, XdnGeoDemandProfiler.recentFanOut(bandwidth("replica-1", 8_000_000, 0), 1));
    // a replica that predates the window still reports only lifetime totals
    assertEquals(
        8_000_000, XdnGeoDemandProfiler.recentFanOut(bandwidth("replica-1", 8_000_000, -1), 1));
    assertEquals(0, XdnGeoDemandProfiler.recentFanOut(null, 2));
  }

  @Test
  public void recentFanOutIsTheWeakestPeerLink() throws Exception {
    // measured on the Utah pod, rqlite under write load: the leader replicates to both peers,
    // while a follower relaying an application's requests sends even more, all to the leader
    long leader =
        XdnGeoDemandProfiler.recentFanOut(
            bandwidth("replica-0", 0, 261_025, "replica-1", 0, 138_746, "client", 0, 63_196), 2);
    long relay =
        XdnGeoDemandProfiler.recentFanOut(bandwidth("replica-2", 0, 296_845, "replica-1", 0, 0), 2);
    long follower = XdnGeoDemandProfiler.recentFanOut(bandwidth("replica-2", 0, 53_486), 2);
    assertEquals(138_746, leader);
    assertEquals(0, relay);
    assertEquals(0, follower); // never addressed its other peer at all
    assertEquals(
        "5", XdnGeoDemandProfiler.dominantSender(Map.of("3", relay, "4", follower, "5", leader)));
  }

  @Test
  public void dominantSenderNeedsTwiceTheRunnerUp() {
    // measured on the Utah pod after a relocation: lifetime totals hid the leader (8.2 MB vs
    // 4.5 MB is under 2x), a 12 s window showed it plainly (1.31 MB vs 0.44 MB)
    assertNull(
        XdnGeoDemandProfiler.dominantSender(
            Map.of("1", 2_164_456L, "2", 8_195_394L, "3", 4_452_114L)));
    assertEquals(
        "2",
        XdnGeoDemandProfiler.dominantSender(Map.of("1", 131_976L, "2", 1_312_299L, "3", 442_780L)));
    assertNull(XdnGeoDemandProfiler.dominantSender(Map.of("1", 0L, "2", 0L, "3", 0L)));
    assertNull(XdnGeoDemandProfiler.dominantSender(Map.of("1", -1L, "2", -1L)));
    assertNull(XdnGeoDemandProfiler.dominantSender(Map.of()));
  }

  private static final double[] EAST = {38.9, -77.2};

  @Test
  public void coordinationAwarePlacementClustersTheCriticalSetNearWrites() {
    // 3 east nodes (1,2,3), 3 west nodes (4,5,6); writers in the west, readers in the east
    assertEquals(
        Set.of("5", "6", "3"), // the 2 nodes nearest the writers, then the nearest to the readers
        XdnGeoDemandProfiler.coordinationAwarePlacement(WEST, EAST, 2, 3, GEO));
    // nothing waits beyond the member taking the write: one member near writers, rest near readers
    assertEquals(
        Set.of("6", "3", "2"),
        XdnGeoDemandProfiler.coordinationAwarePlacement(WEST, EAST, 1, 3, GEO));
    // a write waits for every member: all of them follow the writers
    assertEquals(
        Set.of("4", "5", "6"),
        XdnGeoDemandProfiler.coordinationAwarePlacement(WEST, EAST, 3, 3, GEO));
    assertEquals(
        Set.of("4", "5", "6"),
        XdnGeoDemandProfiler.coordinationAwarePlacement(WEST, EAST, 7, 3, GEO));
    // readers and writers in the same place: the plain closest-N answer
    assertEquals(
        Set.of("1", "2", "3"),
        XdnGeoDemandProfiler.coordinationAwarePlacement(EAST, EAST, 2, 3, GEO));
  }
}
