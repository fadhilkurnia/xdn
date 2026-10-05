package edu.umass.cs.xdn.cluster;

import java.util.Collections;
import java.util.Map;

/**
 * Per-replica identity that {@link StatefulClusterReplicaCoordinator} pushes to {@code
 * XdnGigapaxosApp} before starting the cluster's container.
 *
 * <p>Carries what is derived from the replica set itself — ordinal, total size, the launch phase,
 * the full node-to-ordinal map for this epoch, and (on relocation) which departing node this
 * replica inherits its identity and state from. Spec-level fields (peer port, state dir) stay in
 * {@code ServiceProperty}, which the app already has at container-start time.
 *
 * @param myOrdinal this replica's ordinal in {@code 0 .. clusterSize - 1}; stable across
 *     reconfiguration so {@code replica-0} stays {@code replica-0}.
 * @param clusterSize total number of replicas in the cluster.
 * @param phase {@link Phase#BOOTSTRAP} on epoch-0 cluster formation (and for a relocated replica
 *     that restarts on inherited state), {@link Phase#JOIN} when a brand-new replica is added to an
 *     already-running cluster.
 * @param ordinalMap nodeId -> ordinal for every node of this epoch's replica set. Persisted in
 *     {@code ServiceProperty.ordinalMap} so the next epoch can preserve ordinals.
 * @param handoffSourceNodeId the departing node whose ordinal AND on-disk member state this replica
 *     takes over (identity-preserving relocation), or {@code null} when this replica is a survivor
 *     or a fresh joiner.
 * @param handoffSourceAddress host address of {@code handoffSourceNodeId} for the state pull, or
 *     {@code null}.
 */
public record ClusterTopology(
    int myOrdinal,
    int clusterSize,
    Phase phase,
    Map<String, Integer> ordinalMap,
    String handoffSourceNodeId,
    String handoffSourceAddress) {

  public ClusterTopology(int myOrdinal, int clusterSize, Phase phase) {
    this(myOrdinal, clusterSize, phase, Collections.emptyMap(), null, null);
  }

  /** True when this replica takes over a departing member's identity and state. */
  public boolean isHandoff() {
    return this.handoffSourceNodeId != null;
  }

  public enum Phase {
    /** First-time cluster formation — all replicas come up together. */
    BOOTSTRAP,
    /** This replica is being added to an already-running cluster. */
    JOIN
  }
}
