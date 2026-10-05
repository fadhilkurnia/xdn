package edu.umass.cs.xdn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;

/** Docker-free unit tests for the per-service latency window used by coordination inference. */
public class XdnLatencyWindowTest {

  private static final long T0 = 1_000_000;

  @Test
  public void emptyWindowReportsZeroCounts() throws Exception {
    JSONObject snap = new XdnLatencyWindow(T0).snapshot(10_000, T0 + 5_000);
    assertEquals(0, snap.getJSONObject("write").getInt("count"));
    assertEquals(0, snap.getJSONObject("read").getInt("count"));
    assertFalse(snap.getJSONObject("write").has("p50Ms"));
  }

  @Test
  public void readsAndWritesAreSummarizedSeparately() throws Exception {
    XdnLatencyWindow window = new XdnLatencyWindow(T0);
    for (int i = 1; i <= 10; i++) {
      window.record(true, i * 1_000_000L, T0 + i); // writes of 1..10 ms
    }
    window.record(false, 250_000L, T0); // a read in the creation millisecond still counts
    JSONObject snap = window.snapshot(10_000, T0 + 100);
    assertEquals(10, snap.getJSONObject("write").getInt("count"));
    assertEquals(5.0, snap.getJSONObject("write").getDouble("p50Ms"));
    assertEquals(9.0, snap.getJSONObject("write").getDouble("p90Ms"));
    assertEquals(1, snap.getJSONObject("read").getInt("count"));
    assertEquals(0.25, snap.getJSONObject("read").getDouble("p50Ms"));
  }

  @Test
  public void onlySamplesInsideTheWindowCount() throws Exception {
    XdnLatencyWindow window = new XdnLatencyWindow(T0);
    // the shape of a probe round: 5 ms writes, then 55 ms writes once a delay is injected
    for (int i = 0; i < 20; i++) window.record(true, 5_000_000L, T0 + 1_000 + i);
    for (int i = 0; i < 20; i++) window.record(true, 55_000_000L, T0 + 9_000 + i);
    long now = T0 + 10_000;
    assertEquals(55.0, window.snapshot(2_000, now).getJSONObject("write").getDouble("p50Ms"));
    assertEquals(20, window.snapshot(2_000, now).getJSONObject("write").getInt("count"));
    assertEquals(40, window.snapshot(60_000, now).getJSONObject("write").getInt("count"));
    assertEquals(0, window.snapshot(500, now).getJSONObject("write").getInt("count"));
  }

  @Test
  public void ringKeepsTheNewestSamplesAndClampsOutliers() throws Exception {
    XdnLatencyWindow window = new XdnLatencyWindow(T0);
    for (int i = 0; i < XdnLatencyWindow.CAPACITY; i++) window.record(true, 1_000_000L, T0 + 1);
    for (int i = 0; i < XdnLatencyWindow.CAPACITY; i++) window.record(true, 2_000_000L, T0 + 2);
    JSONObject write = window.snapshot(10_000, T0 + 3).getJSONObject("write");
    assertEquals(XdnLatencyWindow.CAPACITY, write.getInt("count"));
    assertEquals(2.0, write.getDouble("p50Ms")); // the 1 ms generation was overwritten

    XdnLatencyWindow slow = new XdnLatencyWindow(T0);
    slow.record(false, 600_000_000_000L, T0 + 1); // ten minutes: clamped, not wrapped
    assertEquals(67108.863, slow.snapshot(10_000, T0 + 2).getJSONObject("read").getDouble("p50Ms"));
  }
}
