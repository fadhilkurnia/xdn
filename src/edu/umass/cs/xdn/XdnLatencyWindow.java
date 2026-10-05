package edu.umass.cs.xdn;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Recent request latencies of one service at one replica, split into reads and writes: the
 * observation side of coordination inference. A latency perturbation ({@link XdnLatencyPerturber})
 * only shows in how long requests take, so the reconfigurator compares this window before and
 * during a perturbation.
 *
 * <p>Each class keeps its last {@value #CAPACITY} samples in a ring. Recording is one atomic
 * increment and one array store, with no lock, because it runs on every request's completion path.
 * A sample packs its completion time and its latency into a single long, so a reader racing a
 * writer sees either the old sample or the new one, never a mix.
 */
public class XdnLatencyWindow {

  static final int CAPACITY = 4096; // power of two

  // sample = (completion ms since creation) << LATENCY_BITS | latency in microseconds
  private static final int LATENCY_BITS = 26; // caps a sample at ~67 s
  private static final long LATENCY_MASK = (1L << LATENCY_BITS) - 1;

  private final long createdAtMs;
  private final Ring reads = new Ring();
  private final Ring writes = new Ring();

  private static final class Ring {
    final AtomicLongArray samples = new AtomicLongArray(CAPACITY);
    final AtomicInteger next = new AtomicInteger();
  }

  public XdnLatencyWindow() {
    this(System.currentTimeMillis());
  }

  XdnLatencyWindow(long createdAtMs) {
    this.createdAtMs = createdAtMs;
  }

  /** Records a request that completed now and took {@code latencyNs}. */
  public void record(boolean isWrite, long latencyNs) {
    record(isWrite, latencyNs, System.currentTimeMillis());
  }

  void record(boolean isWrite, long latencyNs, long completedAtMs) {
    long micros = Math.min(Math.max(latencyNs / 1_000, 0), LATENCY_MASK);
    // +1 keeps a sample recorded in the creation millisecond distinct from an empty slot (0)
    long age = Math.max(completedAtMs - createdAtMs, 0) + 1;
    Ring ring = isWrite ? writes : reads;
    ring.samples.set(ring.next.getAndIncrement() & (CAPACITY - 1), (age << LATENCY_BITS) | micros);
  }

  /**
   * Summarizes the requests completed within the last {@code windowMs}: {@code {"windowMs":..,
   * "write":{"count":..,"p50Ms":..,"p90Ms":..}, "read":{...}}}. A class with no sample in the
   * window reports only {@code count:0}. Counts saturate at the ring capacity.
   */
  public JSONObject snapshot(long windowMs) {
    return snapshot(windowMs, System.currentTimeMillis());
  }

  JSONObject snapshot(long windowMs, long nowMs) {
    try {
      JSONObject o = new JSONObject();
      o.put("windowMs", windowMs);
      o.put("write", summarize(writes, windowMs, nowMs));
      o.put("read", summarize(reads, windowMs, nowMs));
      return o;
    } catch (JSONException e) {
      throw new IllegalStateException(e);
    }
  }

  private JSONObject summarize(Ring ring, long windowMs, long nowMs) throws JSONException {
    long oldestAge = nowMs - windowMs - createdAtMs + 1;
    long[] micros = new long[CAPACITY];
    int count = 0;
    for (int i = 0; i < CAPACITY; i++) {
      long sample = ring.samples.get(i);
      if (sample != 0 && (sample >>> LATENCY_BITS) > oldestAge) {
        micros[count++] = sample & LATENCY_MASK;
      }
    }
    JSONObject o = new JSONObject();
    o.put("count", count);
    if (count > 0) {
      Arrays.sort(micros, 0, count);
      o.put("p50Ms", micros[(count - 1) / 2] / 1000.0);
      o.put("p90Ms", micros[(int) Math.ceil(count * 0.9) - 1] / 1000.0);
    }
    return o;
  }
}
