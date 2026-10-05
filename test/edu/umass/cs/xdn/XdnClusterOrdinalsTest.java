package edu.umass.cs.xdn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import edu.umass.cs.xdn.cluster.ClusterOrdinals;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Pure unit tests for the deterministic ordinal assignment used by cluster-mode relocation. */
public class XdnClusterOrdinalsTest {

  @Test
  public void epochZeroFollowsSortedNodeIds() {
    ClusterOrdinals.Assignment a = ClusterOrdinals.assign(null, Set.of("6", "1", "3"));
    assertEquals(Map.of("1", 0, "3", 1, "6", 2), a.ordinalMap());
    assertTrue(a.joinerToDepartingSource().isEmpty());
  }

  @Test
  public void relocationPreservesSurvivorsAndInheritsDepartingOrdinal() {
    Map<String, Integer> prev = Map.of("1", 0, "3", 1, "6", 2);
    // node 6 leaves, node 4 joins: 4 must become replica-2 and pull from 6
    ClusterOrdinals.Assignment a = ClusterOrdinals.assign(prev, Set.of("1", "3", "4"));
    assertEquals(Map.of("1", 0, "3", 1, "4", 2), a.ordinalMap());
    assertEquals(Map.of("4", "6"), a.joinerToDepartingSource());
  }

  @Test
  public void fullSetMoveKeepsOrdinalOrderStable() {
    Map<String, Integer> prev = Map.of("1", 0, "3", 1, "6", 2);
    // everyone leaves; joiners sorted by id inherit departing sorted by ordinal
    ClusterOrdinals.Assignment a = ClusterOrdinals.assign(prev, Set.of("2", "4", "5"));
    assertEquals(Map.of("2", 0, "4", 1, "5", 2), a.ordinalMap());
    assertEquals(Map.of("2", "1", "4", "3", "5", "6"), a.joinerToDepartingSource());
  }

  @Test
  public void growthGivesFreshJoinerLowestFreeOrdinal() {
    Map<String, Integer> prev = Map.of("1", 0, "3", 1, "6", 2);
    ClusterOrdinals.Assignment a = ClusterOrdinals.assign(prev, Set.of("1", "3", "6", "2"));
    assertEquals(Map.of("1", 0, "3", 1, "6", 2, "2", 3), a.ordinalMap());
    assertTrue(a.joinerToDepartingSource().isEmpty());
  }

  @Test
  public void shrinkIsRejected() {
    Map<String, Integer> prev = Map.of("1", 0, "3", 1, "6", 2);
    assertThrows(
        UnsupportedOperationException.class, () -> ClusterOrdinals.assign(prev, Set.of("1", "3")));
  }

  @Test
  public void resultIsIndependentOfInputIterationOrder() {
    Map<String, Integer> prev = Map.of("1", 0, "3", 1, "6", 2);
    ClusterOrdinals.Assignment a = ClusterOrdinals.assign(prev, Set.of("4", "1", "3"));
    ClusterOrdinals.Assignment b = ClusterOrdinals.assign(prev, Set.of("3", "4", "1"));
    assertEquals(a.ordinalMap(), b.ordinalMap());
    assertEquals(a.joinerToDepartingSource(), b.joinerToDepartingSource());
  }
}
