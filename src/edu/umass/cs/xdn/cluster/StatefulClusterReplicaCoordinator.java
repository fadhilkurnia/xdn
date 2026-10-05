package edu.umass.cs.xdn.cluster;

import edu.umass.cs.gigapaxos.interfaces.ClientRequest;
import edu.umass.cs.gigapaxos.interfaces.ExecutedCallback;
import edu.umass.cs.gigapaxos.interfaces.Replicable;
import edu.umass.cs.gigapaxos.interfaces.Request;
import edu.umass.cs.nio.interfaces.IntegerPacketType;
import edu.umass.cs.nio.interfaces.Messenger;
import edu.umass.cs.nio.interfaces.Stringifiable;
import edu.umass.cs.reconfiguration.AbstractReplicaCoordinator;
import edu.umass.cs.reconfiguration.ReconfigurationConfig;
import edu.umass.cs.reconfiguration.interfaces.ReconfigurableRequest;
import edu.umass.cs.reconfiguration.reconfigurationpackets.ReplicableClientRequest;
import edu.umass.cs.reconfiguration.reconfigurationutils.RequestParseException;
import edu.umass.cs.xdn.service.ServiceProperty;
import java.io.IOException;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Pass-through coordinator for self-clustering services (the {@code xdn cluster launch} command).
 *
 * <p>Unlike every other coordinator in XDN, this one does <strong>not</strong> replicate requests
 * across replicas. The containerized service handles its own coordination (e.g. etcd, CockroachDB,
 * a Postgres replication cluster, an etcd ensemble). XDN's job here is only:
 *
 * <ul>
 *   <li>place {@code N} replica containers on {@code N} nodes,
 *   <li>assign each a stable ordinal identity ({@code 0..N-1}, deterministic from the sorted node
 *       set),
 *   <li>publish a {@link ClusterTopology} to the application layer so the container is started on
 *       the right overlay network with the right {@code XDN_CLUSTER_*} environment variables,
 *   <li>execute incoming requests on the local replica's container — no consensus, no broadcast.
 * </ul>
 */
public class StatefulClusterReplicaCoordinator<NodeIDType>
    extends AbstractReplicaCoordinator<NodeIDType> {

  private final NodeIDType myNodeId;
  private final Replicable app;
  private final Stringifiable<NodeIDType> nodeIdDeserializer;
  private final Messenger<NodeIDType, JSONObject> messenger;
  private final Set<IntegerPacketType> packetTypes;

  private record ClusterReplicaInstance<NodeIDType>(
      String serviceName,
      int currEpoch,
      String initStateSnapshot,
      List<NodeIDType> orderedNodes,
      int myOrdinal) {}

  private final ConcurrentMap<String, ClusterReplicaInstance<NodeIDType>> currentInstances;

  private final Logger logger =
      Logger.getLogger(StatefulClusterReplicaCoordinator.class.getSimpleName());

  public StatefulClusterReplicaCoordinator(
      Replicable app,
      NodeIDType myId,
      Stringifiable<NodeIDType> nodeIdDeserializer,
      Messenger<NodeIDType, JSONObject> messenger) {
    super(app, messenger);
    this.myNodeId = myId;
    this.app = app;
    this.nodeIdDeserializer = nodeIdDeserializer;
    this.messenger = messenger;

    assert messenger.getMyID().equals(myId) : "Invalid node ID given in the messenger";
    assert nodeIdDeserializer.valueOf(this.myNodeId.toString()).equals(this.myNodeId)
        : "Invalid node ID deserializer given";

    // Pass-through: this coordinator has no protocol packets of its own. The XDN service/HTTP
    // request types are registered by XdnReplicaCoordinator itself, so the empty set is correct.
    this.packetTypes = new HashSet<>();
    this.currentInstances = new ConcurrentHashMap<>();
  }

  @Override
  public Set<IntegerPacketType> getRequestTypes() {
    return this.packetTypes;
  }

  @Override
  public boolean coordinateRequest(Request request, ExecutedCallback callback)
      throws IOException, RequestParseException {
    if (logger.isLoggable(Level.FINE)) {
      logger.log(
          Level.FINE,
          ">> {0} StatefulClusterReplicaCoordinator -- receiving request {1}",
          new Object[] {myNodeId, request.getClass().getSimpleName()});
    }

    String serviceName = request.getServiceName();
    Request unwrapped = request;
    if (unwrapped instanceof ReplicableClientRequest rcr) {
      unwrapped = rcr.getRequest();
    }
    if (!this.currentInstances.containsKey(serviceName)) {
      // Do not swallow it: a request whose callback never fires hangs the client (HTTP) or wedges
      // the reconfigurator (epoch messages). XdnReplicaCoordinator proxies client traffic for a
      // member that left this node before it gets here; anything else is acked as a no-op.
      logger.log(Level.WARNING, "No local instance of cluster service={0}; acking", serviceName);
      callback.executed(unwrapped, true);
      return true;
    }

    // stop-epoch: tear down the local replica via app.restore(name, null)
    if (unwrapped instanceof ReconfigurableRequest rc && rc.isStop()) {
      boolean isSuccess = this.app.restore(serviceName, null);
      callback.executed(rc, isSuccess);
      return true;
    }

    // any other client request: execute locally and return — the cluster handles its own
    // replication, so there is no inter-replica coordination to perform here.
    if (unwrapped instanceof ClientRequest clientRequest) {
      boolean isExecSuccess = this.app.execute(clientRequest);
      callback.executed(clientRequest, isExecSuccess);
      return true;
    }

    throw new IllegalStateException(
        "Unexpected request type for cluster service: " + request.getRequestType());
  }

  @Override
  public boolean createReplicaGroup(
      String serviceName,
      int epoch,
      String state,
      Set<NodeIDType> nodes,
      String placementMetadata) {
    if (logger.isLoggable(Level.INFO)) {
      logger.log(
          Level.INFO,
          ">> {0}:StatefulClusterReplicaCoordinator -- createReplicaGroup name={1} nodes={2} "
              + "epoch={3}",
          new Object[] {myNodeId, serviceName, nodes, epoch});
    }

    // Deterministic ordinal assignment: every node evaluates ClusterOrdinals.assign on the same
    // inputs -- the previous epoch's ordinal map (persisted in ServiceProperty and carried inside
    // the xdn:final: payload) and the new replica set -- so every node derives the same
    // nodeId -> ordinal map without any handshake. Survivors keep their ordinal; a joiner
    // inherits the ordinal (and the on-disk member state) of the departing node it replaces.
    Map<String, Integer> previousOrdinals = parsePreviousOrdinalMap(state);
    Set<String> nodeIds = new HashSet<>();
    for (NodeIDType n : nodes) nodeIds.add(n.toString());
    ClusterOrdinals.Assignment assignment = ClusterOrdinals.assign(previousOrdinals, nodeIds);
    Integer myOrdinal = assignment.ordinalMap().get(myNodeId.toString());
    if (myOrdinal == null) {
      throw new IllegalStateException(
          "createReplicaGroup called on node " + myNodeId + " not in the replica set " + nodes);
    }
    List<NodeIDType> orderedNodes = new ArrayList<>(nodes);
    orderedNodes.sort(Comparator.comparing(n -> assignment.ordinalMap().get(n.toString())));

    String handoffSource = assignment.joinerToDepartingSource().get(myNodeId.toString());
    String handoffSourceAddress = null;
    if (handoffSource != null) {
      NodeIDType sourceId = this.nodeIdDeserializer.valueOf(handoffSource);
      InetAddress addr = this.messenger.getNodeConfig().getNodeAddress(sourceId);
      if (addr == null) {
        throw new IllegalStateException(
            "cannot resolve address of departing node " + handoffSource + " for handoff");
      }
      // host:port of the departing AR's HTTP frontend, where the handoff control request goes
      int httpPort =
          this.messenger.getNodeConfig().getNodePort(sourceId)
              + ReconfigurationConfig.getHTTPPortClearOffset();
      String host = addr.getHostAddress();
      handoffSourceAddress = (host.contains(":") ? "[" + host + "]" : host) + ":" + httpPort;
    }
    // A node that is new to the cluster and has no departing partner is a fresh member (JOIN);
    // everyone else -- epoch-0 members, survivors, and relocated members restarting on inherited
    // state -- runs the bootstrap branch of the image entrypoint.
    boolean freshJoiner =
        previousOrdinals != null
            && !previousOrdinals.isEmpty()
            && !previousOrdinals.containsKey(myNodeId.toString())
            && handoffSource == null;
    ClusterTopology.Phase phase =
        freshJoiner ? ClusterTopology.Phase.JOIN : ClusterTopology.Phase.BOOTSTRAP;

    ClusterReplicaInstance<NodeIDType> instance =
        new ClusterReplicaInstance<>(
            serviceName, epoch, state, Collections.unmodifiableList(orderedNodes), myOrdinal);
    this.currentInstances.put(serviceName, instance);

    if (logger.isLoggable(Level.INFO)) {
      logger.log(
          Level.INFO,
          ">> {0}:StatefulClusterReplicaCoordinator -- {1} epoch={2} ordinals={3} me={4} "
              + "phase={5} handoffFrom={6}",
          new Object[] {
            myNodeId, serviceName, epoch, assignment.ordinalMap(), myOrdinal, phase, handoffSource
          });
    }

    // Push the topology to the app BEFORE restore(): the app's cluster branches read it to build
    // the XDN_CLUSTER_* env, pick the right --network-alias, persist the ordinal map, and (on
    // relocation) pull the departing member's state.
    if (this.app instanceof ClusterTopologyAware aware) {
      aware.setClusterTopology(
          serviceName,
          new ClusterTopology(
              myOrdinal,
              assignment.ordinalMap().size(),
              phase,
              assignment.ordinalMap(),
              handoffSource,
              handoffSourceAddress));
    }

    return this.app.restore(serviceName, state);
  }

  /**
   * Extracts the previous epoch's persisted ordinal map from the state handed to
   * createReplicaGroup: null for an {@code xdn:init:} state (epoch 0), the {@code ordinal_map} of
   * the embedded ServiceProperty for an {@code xdn:final:<epoch>::<property>::<state>} payload.
   */
  private static Map<String, Integer> parsePreviousOrdinalMap(String state) {
    if (state == null || !state.startsWith(ServiceProperty.XDN_EPOCH_FINAL_STATE_PREFIX)) {
      return null;
    }
    String[] raw = state.split("::");
    if (raw.length < 2) {
      return null;
    }
    try {
      ServiceProperty previous = ServiceProperty.createFromJsonString(raw[1]);
      return previous.getOrdinalMap();
    } catch (JSONException e) {
      throw new RuntimeException("invalid service property in epoch final state: " + raw[1], e);
    }
  }

  @Override
  public boolean deleteReplicaGroup(String serviceName, int epoch) {
    if (!this.currentInstances.containsKey(serviceName)) {
      return true;
    }
    ClusterReplicaInstance<NodeIDType> instance = this.currentInstances.get(serviceName);
    if (instance.currEpoch != epoch) {
      return true;
    }
    this.currentInstances.remove(serviceName);
    if (this.app instanceof ClusterTopologyAware aware) {
      aware.clearClusterTopology(serviceName);
    }
    return this.app.restore(serviceName, null);
  }

  @Override
  public Set<NodeIDType> getReplicaGroup(String serviceName) {
    ClusterReplicaInstance<NodeIDType> instance = this.currentInstances.get(serviceName);
    return instance != null ? new HashSet<>(instance.orderedNodes()) : null;
  }
}
