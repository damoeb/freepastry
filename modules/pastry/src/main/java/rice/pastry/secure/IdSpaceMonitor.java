package rice.pastry.secure;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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
    if (!leafSet.overlaps()) {
      for (int index = -leafSet.counterClockwiseSize(); index <= leafSet.clockwiseSize(); index++) {
        ids.add(leafSet.get(index).getNodeId());
      }
      return ids;
    }
    Set<Id> distinct = new HashSet<>();
    distinct.add(leafSet.get(0).getNodeId());
    for (NodeHandle handle : leafSet.getUniqueSet()) distinct.add(handle.getNodeId());
    ids.addAll(distinct);
    ids.sort(Comparator.comparing((Id id) -> DensityTest.clockwiseDistance(key, id)));
    // the last id in clockwise order from the key is the one counter-clockwise of it: it starts the arc
    ids.add(0, ids.remove(ids.size() - 1));
    return ids;
  }
}
