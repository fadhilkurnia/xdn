package edu.umass.cs.xdn;

import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.utils.Config;
import edu.umass.cs.xdn.utils.Shell;
import edu.umass.cs.xdn.utils.ShellOutput;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Per-node latency perturbation for cluster-mode services: the active half of coordination
 * inference, next to the passive {@link XdnBandwidthProfiler}.
 *
 * <p>Delays this replica's <em>outbound</em> packets toward chosen peers by running {@code tc}
 * inside the member's network namespace through its probe sidecar ({@code docker exec --privileged
 * <probe> tc ...}; coordination traffic is VXLAN-encapsulated on the host NIC, so host-level tc
 * cannot match peer addresses). A {@code prio} qdisc on the overlay interface steers packets whose
 * destination is a perturbed peer's overlay IP into a {@code netem} delay band; every other packet,
 * including all client traffic, stays in the undelayed default band. The delay is one-way: replies
 * from the peer are not touched.
 *
 * <p>Every perturbation carries a time-to-live and removes itself when it lapses, so a caller that
 * dies mid-probe (or a partition between it and this node) cannot leave a replica slowed down. It
 * is also removed when the service is deregistered and when the JVM shuts down, and a member
 * adopted with a leftover netem qdisc (this node crashed mid-probe) is cleaned on registration.
 * Delay and time-to-live are capped by {@code XDN_CLUSTER_PERTURB_MAX_DELAY_MS} and {@code
 * XDN_CLUSTER_PERTURB_MAX_TTL_MS}.
 */
public class XdnLatencyPerturber {

  private static final int NETEM_BAND = 4;

  private final Logger logger = Logger.getLogger(XdnLatencyPerturber.class.getName());
  private final String myNodeId;
  private final XdnBandwidthProfiler profiler;
  private final Map<String, Perturbation> active = new ConcurrentHashMap<>();
  private ScheduledExecutorService scheduler; // created lazily on first perturbation

  /** One installed perturbation; immutable once published. */
  private record Perturbation(
      String probeContainerName,
      String device,
      List<String> peers,
      int delayMs,
      long expiresAtMs,
      ScheduledFuture<?> expiry) {}

  public XdnLatencyPerturber(String myNodeId, XdnBandwidthProfiler profiler) {
    this.myNodeId = myNodeId;
    this.profiler = profiler;
  }

  /**
   * Delays this replica's packets toward {@code peers} (replica names, e.g. {@code replica-1}) by
   * {@code delayMs} for at most {@code ttlMs}, replacing any perturbation already installed for the
   * service. Returns the resulting {@link #status}.
   *
   * @throws IllegalArgumentException for an out-of-range delay or ttl, or a peer that is not
   *     another member of the cluster
   * @throws IllegalStateException when the service is not profiled here or tc fails
   */
  public synchronized JSONObject perturb(
      String serviceName, Collection<String> peers, int delayMs, long ttlMs) {
    long maxDelayMs =
        Config.getGlobalLong(ReconfigurationConfig.RC.XDN_CLUSTER_PERTURB_MAX_DELAY_MS);
    long maxTtlMs = Config.getGlobalLong(ReconfigurationConfig.RC.XDN_CLUSTER_PERTURB_MAX_TTL_MS);
    if (delayMs <= 0 || delayMs > maxDelayMs) {
      throw new IllegalArgumentException("delayMs must be in [1, " + maxDelayMs + "]");
    }
    if (ttlMs <= 0 || ttlMs > maxTtlMs) {
      throw new IllegalArgumentException("ttlMs must be in [1, " + maxTtlMs + "]");
    }
    if (peers == null || peers.isEmpty()) {
      throw new IllegalArgumentException("no peers given");
    }
    String probe = this.profiler.probeContainerOf(serviceName);
    if (probe == null) {
      throw new IllegalStateException(
          "no bandwidth probe for "
              + serviceName
              + " on this node (not a profiled cluster member)");
    }

    Map<String, String> replicaToIp = this.profiler.replicaAddresses(serviceName);
    List<String> sortedPeers = new ArrayList<>(new TreeSet<>(peers));
    List<String> peerIps = new ArrayList<>();
    String device = null;
    for (String peer : sortedPeers) {
      String ip = replicaToIp.get(peer);
      if (ip == null) {
        throw new IllegalArgumentException(
            "unknown peer " + peer + "; members are " + new TreeSet<>(replicaToIp.keySet()));
      }
      String peerDevice = routeDevice(probe, ip);
      if (peerDevice == null || peerDevice.equals("lo")) {
        throw new IllegalArgumentException(peer + " is this replica itself, or is unroutable");
      }
      if (device != null && !device.equals(peerDevice)) {
        throw new IllegalStateException(
            "peers route through different devices: " + device + ", " + peerDevice);
      }
      device = peerDevice;
      peerIps.add(ip);
    }

    clear(serviceName);
    String tc = "docker exec --privileged " + probe + " tc ";
    List<String> commands = new ArrayList<>();
    // all-zero priomap: nothing lands in the netem band unless a filter below sends it there
    commands.add(
        tc
            + "qdisc add dev "
            + device
            + " root handle 1: prio bands "
            + NETEM_BAND
            + " priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0");
    commands.add(
        tc
            + "qdisc add dev "
            + device
            + " parent 1:"
            + NETEM_BAND
            + " handle 40: netem delay "
            + delayMs
            + "ms");
    for (String ip : peerIps) {
      commands.add(
          tc
              + "filter add dev "
              + device
              + " parent 1: protocol ip prio 1 u32 match ip dst "
              + ip
              + "/32 flowid 1:"
              + NETEM_BAND);
    }
    for (String command : commands) {
      ShellOutput out = Shell.runCommandWithOutput(command, true);
      if (out.exitCode != 0) {
        removeQdisc(probe, device); // never leave a half-built qdisc behind
        throw new IllegalStateException("tc failed (" + command + "): " + out.stderr.trim());
      }
    }

    if (this.scheduler == null) {
      this.scheduler =
          Executors.newSingleThreadScheduledExecutor(
              r -> {
                Thread t = new Thread(r, "xdn-perturber-" + myNodeId);
                t.setDaemon(true);
                return t;
              });
      Runtime.getRuntime()
          .addShutdownHook(new Thread(this::clearAll, "xdn-perturber-shutdown-" + myNodeId));
    }
    ScheduledFuture<?> expiry =
        this.scheduler.schedule(() -> expire(serviceName), ttlMs, TimeUnit.MILLISECONDS);
    this.active.put(
        serviceName,
        new Perturbation(
            probe, device, sortedPeers, delayMs, System.currentTimeMillis() + ttlMs, expiry));
    logger.log(
        Level.INFO,
        "{0}:{1} delaying {2} -> {3} by {4} ms for up to {5} ms",
        new Object[] {
          myNodeId.toUpperCase(),
          this.getClass().getSimpleName(),
          serviceName,
          sortedPeers,
          delayMs,
          ttlMs
        });
    return status(serviceName);
  }

  /** Removes the service's perturbation, if any. Returns true if one was installed. */
  public synchronized boolean clear(String serviceName) {
    Perturbation p = this.active.remove(serviceName);
    if (p == null) {
      return false;
    }
    p.expiry().cancel(false);
    removeQdisc(p.probeContainerName(), p.device());
    logger.log(
        Level.INFO,
        "{0}:{1} cleared perturbation of {2}",
        new Object[] {myNodeId.toUpperCase(), this.getClass().getSimpleName(), serviceName});
    return true;
  }

  /** The service's current perturbation as JSON ({@code active:false} when there is none). */
  public JSONObject status(String serviceName) {
    Perturbation p = this.active.get(serviceName);
    try {
      JSONObject o = new JSONObject();
      o.put("active", p != null);
      if (p != null) {
        o.put("peers", new JSONArray(p.peers()));
        o.put("delayMs", p.delayMs());
        o.put("device", p.device());
        o.put("expiresInMs", Math.max(0, p.expiresAtMs() - System.currentTimeMillis()));
      }
      return o;
    } catch (JSONException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * Removes a netem qdisc left in the probe's namespace by an earlier run of this node that died
   * mid-perturbation (the member container, and hence its namespace, outlives the JVM). Called when
   * a member is registered for profiling.
   */
  public void clearStale(String probeContainerName) {
    ShellOutput devices =
        Shell.runCommandWithOutput(
            "docker exec " + probeContainerName + " ls /sys/class/net", true);
    if (devices.exitCode != 0) {
      return;
    }
    for (String device : devices.stdout.trim().split("\\s+")) {
      if (device.isEmpty() || device.equals("lo")) {
        continue;
      }
      ShellOutput qdisc =
          Shell.runCommandWithOutput(
              "docker exec " + probeContainerName + " tc qdisc show dev " + device, true);
      if (qdisc.exitCode == 0 && qdisc.stdout.contains("netem")) {
        removeQdisc(probeContainerName, device);
        logger.log(
            Level.WARNING,
            "{0}:{1} removed a stale netem qdisc from {2} dev {3}",
            new Object[] {
              myNodeId.toUpperCase(), this.getClass().getSimpleName(), probeContainerName, device
            });
      }
    }
  }

  private synchronized void expire(String serviceName) {
    Perturbation p = this.active.get(serviceName);
    if (p != null && System.currentTimeMillis() >= p.expiresAtMs()) {
      clear(serviceName);
    }
  }

  private synchronized void clearAll() {
    for (String serviceName : new ArrayList<>(this.active.keySet())) {
      clear(serviceName);
    }
  }

  private static void removeQdisc(String probeContainerName, String device) {
    Shell.runCommand(
        "docker exec --privileged " + probeContainerName + " tc qdisc del dev " + device + " root",
        true);
  }

  /** The interface the probe's namespace routes {@code ip} through, or null if it cannot. */
  private static String routeDevice(String probeContainerName, String ip) {
    ShellOutput out =
        Shell.runCommandWithOutput(
            "docker exec " + probeContainerName + " ip -o route get " + ip, true);
    return out.exitCode == 0 ? parseRouteDevice(out.stdout) : null;
  }

  /** Extracts the {@code dev} token of {@code ip route get} output; "lo" for a local address. */
  static String parseRouteDevice(String routeOutput) {
    String[] tokens = routeOutput.trim().split("\\s+");
    for (int i = 0; i + 1 < tokens.length; i++) {
      if (tokens[i].equals("dev")) {
        return tokens[i + 1];
      }
    }
    return null;
  }
}
