package rice.pastry.secure;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.jspecify.annotations.Nullable;
import rice.pastry.Id;
import rice.pastry.IdDistance;
import rice.pastry.NodeHandle;

/**
 * The constrained routing table of a node (design 2c, Castro et al.): the same shape as the proximity table, one
 * handle per slot, but the entry of slot {@code (row, column)} is the live node whose id is numerically closest to
 * the point {@code p(row, column)}: the local id with digit {@code row} replaced by {@code column}. An entry is thus
 * checkable by anybody who can compute {@code p}, and it does not depend on measured proximity, which a colluder
 * can fake. The table says nothing about who is entitled to an entry: {@link ConstrainedTableMaintenance} only
 * offers handles that a secure lookup or a verified neighbour statement named.
 *
 * <p>Rows are digit indices as in {@code RoutingTable}: row 0 is the least significant digit. Selector thread only.
 */
public final class ConstrainedRoutingTable {

  private final Id localId;
  private final int bitsPerDigit;
  private final int rowCount;
  private final int columnCount;
  private final @Nullable NodeHandle[][] entries;

  /**
   * @param localId the id of the node that owns the table
   * @param bitsPerDigit the routing base as a power of two (4 for base 16)
   */
  public ConstrainedRoutingTable(Id localId, int bitsPerDigit) {
    if (bitsPerDigit < 1 || bitsPerDigit > Byte.SIZE) throw new IllegalArgumentException("bitsPerDigit: " + bitsPerDigit);
    this.localId = localId;
    this.bitsPerDigit = bitsPerDigit;
    this.rowCount = Id.IdBitLength / bitsPerDigit;
    this.columnCount = 1 << bitsPerDigit;
    this.entries = new NodeHandle[rowCount][columnCount];
  }

  public int rowCount() {
    return rowCount;
  }

  public int columnCount() {
    return columnCount;
  }

  /** @return the local id with digit {@code row} replaced by {@code column}: the point whose closest node fills the slot */
  public Id pointOf(int row, int column) {
    checkSlot(row, column);
    return localId.withDigit(row, column, bitsPerDigit);
  }

  /** @return the entry of the slot, or null if it is empty */
  public @Nullable NodeHandle get(int row, int column) {
    checkSlot(row, column);
    return entries[row][column];
  }

  /**
   * @return the row of the slot an id belongs to (its most significant digit that differs from the local id); negative
   *     for the local id itself
   */
  public int rowOf(Id id) {
    return localId.indexOfMostSignificantDifferingDigit(id, bitsPerDigit);
  }

  /**
   * @return whether {@code handle} would take the entry of its own slot: it is not the local node, the slot is empty
   *     or its entry is dead, or {@code handle} is strictly closer to the slot's point than the entry
   */
  public boolean wouldImprove(NodeHandle handle) {
    Id id = handle.getNodeId();
    int row = rowOf(id);
    if (row < 0) return false;
    return wouldImprove(row, id.getDigit(row, bitsPerDigit), handle);
  }

  /** As {@link #wouldImprove(NodeHandle)} for a given slot, which {@code handle} need not belong to. */
  public boolean wouldImprove(int row, int column, NodeHandle handle) {
    checkSlot(row, column);
    if (handle.getNodeId().equals(localId) || handle.getLiveness() >= NodeHandle.LIVENESS_DEAD) return false;
    NodeHandle current = entries[row][column];
    if (current == null) return true;
    if (current.equals(handle)) return false;
    if (current.getLiveness() >= NodeHandle.LIVENESS_DEAD) return true;
    Id point = pointOf(row, column);
    return handle.getNodeId().distance(point).compareTo(current.getNodeId().distance(point)) < 0;
  }

  /**
   * Puts {@code handle}, which the caller has verified, in the slot it belongs to if it {@link #wouldImprove
   * improves} it.
   *
   * @return whether the table changed
   */
  public boolean offer(NodeHandle handle) {
    Id id = handle.getNodeId();
    int row = rowOf(id);
    if (row < 0) return false;
    return offer(row, id.getDigit(row, bitsPerDigit), handle);
  }

  /**
   * Puts {@code handle}, which the caller has verified to be the node closest to the point of the slot, in slot
   * {@code (row, column)} if it improves it. The handle need not share the slot's prefix: if no node does, the closest
   * node has another prefix, and it is still the entry.
   *
   * @return whether the table changed
   */
  public boolean offer(int row, int column, NodeHandle handle) {
    if (!wouldImprove(row, column, handle)) return false;
    entries[row][column] = handle;
    return true;
  }

  /** Empties every slot that {@code handle} fills. */
  public void remove(NodeHandle handle) {
    for (int row = 0; row < rowCount; row++) {
      for (int column = 0; column < columnCount; column++) {
        if (handle.equals(entries[row][column])) entries[row][column] = null;
      }
    }
  }

  /** Empties a slot, for instance one whose entry is dead. */
  public void clear(int row, int column) {
    checkSlot(row, column);
    entries[row][column] = null;
  }

  /** @return the number of filled slots */
  public int size() {
    return asList().size();
  }

  /** @return the filled slots' entries, row by row, a handle once per slot it fills */
  public List<NodeHandle> asList() {
    List<NodeHandle> result = new ArrayList<>();
    for (NodeHandle[] row : entries) {
      for (NodeHandle entry : row) {
        if (entry != null) result.add(entry);
      }
    }
    return result;
  }

  /**
   * The entries a redundant copy of a lookup for {@code key} may be forwarded to, best first: the slot {@code (r, c)}
   * of the key (as Pastry routes, {@code r} the first digit that the key and the local id differ in, {@code c} the
   * key's digit there), then every other entry that shares at least as many digits with the key as the local node and
   * is closer to it, closest first. Every candidate makes progress, so the route ends.
   *
   * @param key the key being routed
   * @return the usable (not dead) candidates; empty if the table knows no node nearer the key
   */
  public List<NodeHandle> candidatesFor(Id key) {
    int keyRow = rowOf(key);
    if (keyRow < 0) return List.of();
    IdDistance ownDistance = localId.distance(key);
    int ownSharedDigits = rowCount - 1 - keyRow;
    List<NodeHandle> result = new ArrayList<>();
    NodeHandle exact = entries[keyRow][key.getDigit(keyRow, bitsPerDigit)];
    if (exact != null && isUsable(exact) && exact.getNodeId().distance(key).compareTo(ownDistance) < 0) {
      result.add(exact);
    }
    List<NodeHandle> others = new ArrayList<>();
    for (NodeHandle[] row : entries) {
      for (NodeHandle entry : row) {
        if (entry == null || entry.equals(exact) || !isUsable(entry)) continue;
        Id id = entry.getNodeId();
        int entryShared = id.equals(key) ? rowCount : rowCount - 1 - key.indexOfMostSignificantDifferingDigit(id, bitsPerDigit);
        if (entryShared >= ownSharedDigits && id.distance(key).compareTo(ownDistance) < 0) others.add(entry);
      }
    }
    others.sort(Comparator.comparing((NodeHandle handle) -> handle.getNodeId().distance(key)));
    result.addAll(others);
    return result;
  }

  private static boolean isUsable(NodeHandle handle) {
    return handle.getLiveness() < NodeHandle.LIVENESS_DEAD;
  }

  private void checkSlot(int row, int column) {
    if (row < 0 || row >= rowCount || column < 0 || column >= columnCount) {
      throw new IllegalArgumentException("no slot (" + row + ", " + column + ")");
    }
  }
}
