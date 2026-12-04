package rice.pastry.secure;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.leafset.LeafSet;

/**
 * The node's estimate of the mean id spacing of the whole ring, for the density test of the routing failure test
 * (design 2b). Minimal for now: the mean spacing of the node's own leaf set (part 5 of the design refines it with
 * more samples and anomaly flags). Selector thread only, as the leaf set.
 */
public final class IdSpaceMonitor {

  private final LeafSet leafSet;

  public IdSpaceMonitor(LeafSet leafSet) {
    this.leafSet = leafSet;
  }

  /** @return the mean id spacing of the node's own leaf set as a fraction of the ring, or NaN if it is too small to say */
  public double meanSpacing() {
    return DensityTest.meanSpacing(ringOrder(leafSet, leafSet.get(0).getNodeId()));
  }

  /**
   * @return the estimated number of nodes in the ring (one over the mean spacing), or NaN if the leaf set is too small
   *     to say
   */
  public double estimatedNodeCount() {
    return 1.0 / meanSpacing();
  }

  /**
   * The ids of a leaf set, in ring order from the counter-clockwise end to the clockwise end, the owner included.
   *
   * <p>If the leaf set overlaps (a ring smaller than the leaf set) every node of the ring is named once, starting
   * at the node just counter-clockwise of {@code key}, so that the key lies within the arc from the first to the
   * last id and no id repeats.
   *
   * @param key the key a receipt is for; only used when the leaf set overlaps
   */
  public static List<Id> ringOrder(LeafSet leafSet, Id key) {
    List<Id> ids = new ArrayList<>();
    for (NodeHandle handle : ringOrderHandles(leafSet, key)) ids.add(handle.getNodeId());
    return ids;
  }

  /** As {@link #ringOrder}, the handles instead of their ids. */
  public static List<NodeHandle> ringOrderHandles(LeafSet leafSet, Id key) {
    List<NodeHandle> handles = new ArrayList<>();
    if (!leafSet.overlaps()) {
      for (int index = -leafSet.counterClockwiseSize(); index <= leafSet.clockwiseSize(); index++) {
        handles.add(leafSet.get(index));
      }
      return handles;
    }
    Map<Id, NodeHandle> distinct = new HashMap<>();
    NodeHandle self = leafSet.get(0);
    distinct.put(self.getNodeId(), self);
    for (NodeHandle handle : leafSet.getUniqueSet()) distinct.putIfAbsent(handle.getNodeId(), handle);
    handles.addAll(distinct.values());
    handles.sort(Comparator.comparing((NodeHandle handle) -> DensityTest.clockwiseDistance(key, handle.getNodeId())));
    // the last id in clockwise order from the key is the one counter-clockwise of it: it starts the arc
    handles.add(0, handles.remove(handles.size() - 1));
    return handles;
  }
}
