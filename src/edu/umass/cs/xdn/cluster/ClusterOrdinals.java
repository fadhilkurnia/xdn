package edu.umass.cs.xdn.cluster;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Deterministic ordinal assignment for cluster-mode replica sets across placement epochs.
 *
 * <p>Every node of the new epoch evaluates {@link #assign} on the same inputs (the previous epoch's
 * persisted ordinal map and the new node set) and therefore derives the same answer without any
 * handshake. The rules implement <em>identity-preserving relocation</em>:
 *
 * <ul>
 *   <li>a node present in both epochs (survivor) keeps its ordinal;
 *   <li>departing nodes (previous epoch only) and joining nodes (new epoch only) are each sorted
 *       deterministically and paired up: joiner {@code i} inherits the ordinal of departing node
 *       {@code i} and is told to pull that node's member state, so the cluster sees the same member
 *       come back at a new address rather than a membership change;
 *   <li>a joiner without a departing partner (cluster grows) gets the lowest free ordinal and
 *       starts fresh in {@link ClusterTopology.Phase#JOIN};
 *   <li>a shrink (more departing than joining nodes) is rejected: removing a member needs a
 *       protocol-level membership change that the blackbox cannot be asked to perform.
 * </ul>
 */
public final class ClusterOrdinals {

  private ClusterOrdinals() {}

  /** Result of {@link #assign}: the new ordinal map and, per joiner, its handoff source. */
  public record Assignment(
      Map<String, Integer> ordinalMap, Map<String, String> joinerToDepartingSource) {}

  /**
   * @param previous the previous epoch's nodeId -> ordinal map, or null/empty at epoch 0.
   * @param nodes the new epoch's replica set.
   */
  public static Assignment assign(Map<String, Integer> previous, Set<String> nodes) {
    if (nodes == null || nodes.isEmpty()) {
      throw new IllegalArgumentException("cluster replica set must not be empty");
    }
    // Epoch 0 (or a legacy epoch without a persisted map): ordinals follow the sorted node ids.
    if (previous == null || previous.isEmpty()) {
      List<String> sorted = new ArrayList<>(new TreeSet<>(nodes));
      Map<String, Integer> map = new LinkedHashMap<>();
      for (int i = 0; i < sorted.size(); i++) {
        map.put(sorted.get(i), i);
      }
      return new Assignment(Collections.unmodifiableMap(map), Collections.emptyMap());
    }

    Map<String, Integer> map = new LinkedHashMap<>();
    List<String> departing = new ArrayList<>();
    for (Map.Entry<String, Integer> e : previous.entrySet()) {
      if (nodes.contains(e.getKey())) {
        map.put(e.getKey(), e.getValue()); // survivor keeps ordinal
      } else {
        departing.add(e.getKey());
      }
    }
    List<String> joining = new ArrayList<>();
    for (String n : new TreeSet<>(nodes)) {
      if (!previous.containsKey(n)) {
        joining.add(n);
      }
    }
    if (departing.size() > joining.size()) {
      throw new UnsupportedOperationException(
          "cluster shrink is not supported: departing="
              + departing
              + " joining="
              + joining
              + " (removing a member needs a protocol-level membership change)");
    }
    // Pair departing (by ordinal) with joining (by node id): joiner i inherits departing i.
    departing.sort(Comparator.comparing(previous::get));
    Map<String, String> handoff = new HashMap<>();
    for (int i = 0; i < departing.size(); i++) {
      String d = departing.get(i);
      String j = joining.get(i);
      map.put(j, previous.get(d));
      handoff.put(j, d);
    }
    // Extra joiners (growth): lowest free ordinals, fresh members.
    Set<Integer> used = new TreeSet<>(map.values());
    int next = 0;
    for (int i = departing.size(); i < joining.size(); i++) {
      while (used.contains(next)) next++;
      map.put(joining.get(i), next);
      used.add(next);
    }
    return new Assignment(Collections.unmodifiableMap(map), Collections.unmodifiableMap(handoff));
  }
}
