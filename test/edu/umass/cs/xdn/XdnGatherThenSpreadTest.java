package edu.umass.cs.xdn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import edu.umass.cs.xdn.XdnGeoDemandProfiler.GatherSpreadStep;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Gather-then-spread stepping of XdnGeoDemandProfiler: the plan that puts an elected anchor on a
 * chosen site without asking the service to transfer leadership.
 */
public class XdnGatherThenSpreadTest {

  /** Sites A..E with {@code perSite} nodes each: node "a1" is the first node of site A. */
  private static Map<String, String> sites(int perSite) {
    Map<String, String> siteOf = new HashMap<>();
    for (String s : List.of("A", "B", "C", "D", "E")) {
      for (int i = 1; i <= perSite; i++) siteOf.put(s.toLowerCase() + i, s);
    }
    return siteOf;
  }

  private static String moved(Set<String> from, Set<String> to, boolean out) {
    Set<String> d = new HashSet<>(out ? from : to);
    d.removeAll(out ? to : from);
    assertEquals(1, d.size(), "one member per step: " + from + " -> " + to);
    return d.iterator().next();
  }

  @Test
  public void gathersFollowersThenTheLeaderThenSpreads() {
    Map<String, String> siteOf = sites(3);
    List<String> target = List.of("A", "B", "C");
    Set<String> cur = Set.of("b1", "c1", "d1");
    String leader = "d1"; // the anchor sits on D, the plan wants it on A

    // gather: both followers go to A before the leader does
    for (int i = 0; i < 2; i++) {
      GatherSpreadStep s =
          XdnGeoDemandProfiler.gatherThenSpreadStep(cur, leader, target, "A", siteOf);
      assertEquals("gather", s.phase());
      assertTrue(s.next().contains(leader), "the leader stays until every follower gathered");
      assertEquals("A", siteOf.get(moved(cur, s.next(), false)));
      cur = s.next();
    }
    GatherSpreadStep last =
        XdnGeoDemandProfiler.gatherThenSpreadStep(cur, leader, target, "A", siteOf);
    assertEquals("gather", last.phase());
    assertEquals(leader, moved(cur, last.next(), true));
    cur = last.next();
    for (String n : cur) assertEquals("A", siteOf.get(n)); // every candidate is at A

    // whichever member won the election is at A: spread the other two, never the leader
    leader = "a2";
    for (int i = 0; i < 2; i++) {
      GatherSpreadStep s =
          XdnGeoDemandProfiler.gatherThenSpreadStep(cur, leader, target, "A", siteOf);
      assertEquals("spread", s.phase());
      assertTrue(s.next().contains(leader));
      cur = s.next();
    }
    Set<String> finalSites = new HashSet<>();
    for (String n : cur) finalSites.add(siteOf.get(n));
    assertEquals(Set.of("A", "B", "C"), finalSites);
    assertEquals(
        "done",
        XdnGeoDemandProfiler.gatherThenSpreadStep(cur, leader, target, "A", siteOf).phase());
  }

  @Test
  public void leaderAlreadyAtTheAnchorSiteOnlySpreads() {
    Map<String, String> siteOf = sites(3);
    // leader on A already; c1 is where the target wants a member, d1 is not
    GatherSpreadStep s =
        XdnGeoDemandProfiler.gatherThenSpreadStep(
            Set.of("a1", "c1", "d1"), "a1", List.of("A", "B", "C"), "A", siteOf);
    assertEquals("spread", s.phase());
    assertEquals(Set.of("a1", "c1", "b1"), s.next());
  }

  @Test
  public void rightSetWrongLeaderStillGathers() {
    // the placement of the rqlite run: the set is the target, the leader sits on the wrong site
    Map<String, String> siteOf = sites(3);
    GatherSpreadStep s =
        XdnGeoDemandProfiler.gatherThenSpreadStep(
            Set.of("a1", "b1", "c1"), "b1", List.of("A", "B", "C"), "A", siteOf);
    assertEquals("gather", s.phase());
    assertEquals("c1", moved(Set.of("a1", "b1", "c1"), s.next(), true));
  }

  @Test
  public void anchorSiteWithOneNodeFewerSendsTheLeaderToATargetSite() {
    // A has two nodes for a group of three: both followers gather, the leader goes straight
    // to a target site that has no member
    Map<String, String> siteOf = sites(2);
    GatherSpreadStep s =
        XdnGeoDemandProfiler.gatherThenSpreadStep(
            Set.of("a1", "a2", "d1"), "d1", List.of("A", "B", "C"), "A", siteOf);
    assertNotNull(s);
    assertEquals("gather", s.phase());
    assertEquals(Set.of("a1", "a2", "b1"), s.next());
  }

  @Test
  public void tooFewNodesAtTheAnchorSiteIsRefused() {
    assertNull(
        XdnGeoDemandProfiler.gatherThenSpreadStep(
            Set.of("b1", "c1", "d1"), "d1", List.of("A", "B", "C"), "A", sites(1)));
  }

  @Test
  public void fiveMembersTakeAtMostNineMoves() {
    Map<String, String> siteOf = sites(5);
    List<String> target = List.of("A", "B", "C", "D", "E");
    Set<String> cur = Set.of("a1", "b1", "c1", "d1", "e1");
    String leader = "e1";
    int moves = 0;
    while (true) {
      GatherSpreadStep s =
          XdnGeoDemandProfiler.gatherThenSpreadStep(cur, leader, target, "A", siteOf);
      if (s.phase().equals("done")) break;
      if (!s.next().contains(leader)) leader = "a1"; // the election picks a member at A
      cur = s.next();
      assertTrue(++moves <= 9, "more than 2N-1 moves");
    }
    assertEquals(8, moves); // a1 was already at A: 3 followers, the leader, 4 spreads
    assertEquals("A", siteOf.get(leader));
  }

  /**
   * The write-median tie-break of RC#XDN_PLACEMENT_TIE_WRITE_GAIN (mean gain 2%, write gain 10%).
   */
  @Test
  public void nearTieOnTheMeanIsBrokenByTheWriteMedian() {
    // a clear saving on the mean wins whatever the writes do
    assertTrue(XdnGeoDemandProfiler.prefers(13.0, 60.0, 14.0, 40.0, 0.02, 0.10));
    // the rqlite case: the means tie (14.05 vs 14.00), the write median is 17% lower
    assertTrue(XdnGeoDemandProfiler.prefers(14.05, 39.8, 14.00, 47.8, 0.02, 0.10));
    // a tie on the mean with a small write difference is not worth a move
    assertTrue(!XdnGeoDemandProfiler.prefers(14.05, 45.0, 14.00, 47.8, 0.02, 0.10));
    // faster writes never buy a clearly worse mean
    assertTrue(!XdnGeoDemandProfiler.prefers(14.50, 30.0, 14.00, 47.8, 0.02, 0.10));
    // disabled: only the mean decides
    assertTrue(!XdnGeoDemandProfiler.prefers(14.05, 39.8, 14.00, 47.8, 0.02, 0.0));
    // and the reverse direction does not flip back: no oscillation between the two
    assertTrue(!XdnGeoDemandProfiler.prefers(14.00, 47.8, 14.05, 39.8, 0.02, 0.10));
  }
}
