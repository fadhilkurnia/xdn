package edu.umass.cs.xdn;

import static org.junit.jupiter.api.Assertions.assertEquals;

import edu.umass.cs.nio.interfaces.Geolocation;
import java.util.Map;
import java.util.Set;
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
}
