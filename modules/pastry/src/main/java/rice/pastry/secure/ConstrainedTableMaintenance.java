package rice.pastry.secure;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import rice.environment.params.Parameters;
import rice.environment.random.RandomSource;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.client.PastryAppl;
import rice.pastry.messaging.Message;
import rice.selector.TimerTask;

/**
 * Fills and keeps the {@link ConstrainedRoutingTable} of a node (design 2c). It sends no messages of its own; it
 * drives {@link SecureRouting}'s lookups and neighbour requests.
 *
 * <ul>
 *   <li><b>Fill:</b> a while after the node is ready, every slot of the rows that the ring populates (the estimated
 *       node count says how many) is looked up as a secure lookup of its point {@code p(r, c)}; the root whose receipt
 *       passes the failure test takes the slot. A lookup that fails its test is repeated by redundant routing.
 *   <li><b>Verified replacement:</b> a handle that the proximity table or the leaf set learns of replaces an entry
 *       only if it is strictly closer to the slot's point <em>and</em> answers a {@link RequestNeighbours} with a
 *       signed leaf set that passes the failure test for that point. Handles are never taken on the word of the node
 *       that supplied them.
 *   <li><b>Refresh:</b> a random fraction of the slots is looked up again every refresh period, and a sweep queues the
 *       empty slots and those whose entry died.
 * </ul>
 *
 * <p>All work is paced by {@code pastry_secure_crt_fill_rate_per_second}: one lookup or verification per tick, so the
 * fill after a join is spread over time and a flood of candidates costs this node little. Selector thread only.
 */
public final class ConstrainedTableMaintenance extends PastryAppl {

  /** The parameters of the maintenance, {@code pastry_secure_crt_*}. */
  public record Config(double fillRatePerSecond, long refreshMillis, double refreshFraction, long startDelayMillis,
      long sweepMillis) {

    public Config {
      if (!(fillRatePerSecond > 0)) throw new IllegalArgumentException("pastry_secure_crt_fill_rate_per_second must be positive");
      if (refreshMillis <= 0) throw new IllegalArgumentException("pastry_secure_crt_refresh_millis must be positive");
      if (refreshFraction < 0 || refreshFraction > 1) {
        throw new IllegalArgumentException("pastry_secure_crt_refresh_fraction must be in [0, 1]: " + refreshFraction);
      }
      if (startDelayMillis < 0) throw new IllegalArgumentException("pastry_secure_crt_start_delay_millis must not be negative");
      if (sweepMillis <= 0) throw new IllegalArgumentException("pastry_secure_crt_sweep_millis must be positive");
    }

    public static Config fromParameters(Parameters parameters) {
      return new Config(parameters.getDouble("pastry_secure_crt_fill_rate_per_second"),
          parameters.getLong("pastry_secure_crt_refresh_millis"),
          parameters.getDouble("pastry_secure_crt_refresh_fraction"),
          parameters.getLong("pastry_secure_crt_start_delay_millis"),
          parameters.getLong("pastry_secure_crt_sweep_millis"));
    }
  }

  /** the address of the maintenance at a node; it receives no messages */
  private static final int ADDRESS = 0x5EC0C47B;
  /** candidates waiting for their verification, the oldest is forgotten beyond */
  private static final int MAX_QUEUED_CANDIDATES = 256;
  /** handles whose verification failed, not asked again for {@link #REJECTION_MILLIS} */
  private static final int MAX_REMEMBERED_REJECTIONS = 512;
  private static final long REJECTION_MILLIS = 600_000;
  /** slots passed over per tick while looking for one that still needs work */
  private static final int MAX_SKIPPED_PER_TICK = 32;
  private static final int DIGITS_BEYOND_RING_SIZE = 1;

  private final ConstrainedRoutingTable table;
  private final SecureRouting secureRouting;
  private final RandomSource random;
  private final Config config;
  private final int columnCount;

  private final Set<Integer> queuedSlots = new LinkedHashSet<>();
  /** slots whose entry is looked up again although it is filled (the refresh) */
  private final Set<Integer> refreshedSlots = new LinkedHashSet<>();
  private final Set<Integer> slotsInFlight = new LinkedHashSet<>();
  private final Map<Id, NodeHandle> queuedCandidates = new LinkedHashMap<>();
  private final Set<Id> candidatesInFlight = new LinkedHashSet<>();
  private final Map<Id, Long> rejectedMillis = new LinkedHashMap<>(16, 0.75f, true) {
    @Override
    protected boolean removeEldestEntry(Map.Entry<Id, Long> eldest) {
      return size() > MAX_REMEMBERED_REJECTIONS;
    }
  };

  private boolean isStarted;
  private boolean isVerificationNext = true;
  private final List<TimerTask> tasks = new ArrayList<>();
  private int slotsFilledByLookup;
  private int slotsFilledByRedundantLookup;
  private int slotsFilledByVerification;
  private int verificationsRejected;

  public ConstrainedTableMaintenance(PastryNode node, ConstrainedRoutingTable table, SecureRouting secureRouting,
      RandomSource random, Config config) {
    // no deserializer: the maintenance receives no messages
    super(node, null, ADDRESS, null);
    this.table = table;
    this.secureRouting = secureRouting;
    this.random = random;
    this.config = config;
    this.columnCount = table.columnCount();
  }

  /** @return the table this maintenance keeps */
  public ConstrainedRoutingTable table() {
    return table;
  }

  /** @return the slots that were filled by a secure lookup that passed its test */
  public int slotsFilledByLookup() {
    return slotsFilledByLookup;
  }

  /** @return the slots that were filled by a redundant lookup after the plain one failed its test */
  public int slotsFilledByRedundantLookup() {
    return slotsFilledByRedundantLookup;
  }

  /** @return the slots that a verified candidate took */
  public int slotsFilledByVerification() {
    return slotsFilledByVerification;
  }

  /** @return the candidates whose neighbour statement did not pass the failure test */
  public int verificationsRejected() {
    return verificationsRejected;
  }

  /** @return the slots waiting for a lookup */
  public int queuedSlotCount() {
    return queuedSlots.size();
  }

  @Override
  public boolean deliverWhenNotReady() {
    return true;
  }

  @Override
  public void messageForApplication(Message msg) {
    throw new IllegalStateException("the constrained table maintenance receives no messages: " + msg);
  }

  // ----- lifecycle -----

  @Override
  public void notifyReady() {
    if (isStarted) return;
    isStarted = true;
    schedule(new TimerTask() {
      @Override
      public void run() {
        begin();
      }
    }, config.startDelayMillis(), 0);
  }

  private void schedule(TimerTask task, long delayMillis, long periodMillis) {
    tasks.add(task);
    if (periodMillis > 0) {
      thePastryNode.getEnvironment().getSelectorManager().schedule(task, delayMillis, periodMillis);
    } else {
      thePastryNode.getEnvironment().getSelectorManager().schedule(task, delayMillis);
    }
  }

  private void begin() {
    sweep();
    long tickMillis = Math.max(1, Math.round(1000.0 / config.fillRatePerSecond()));
    schedule(new TimerTask() {
      @Override
      public void run() {
        tick();
      }
    }, tickMillis, tickMillis);
    schedule(new TimerTask() {
      @Override
      public void run() {
        sweep();
      }
    }, config.sweepMillis(), config.sweepMillis());
    schedule(new TimerTask() {
      @Override
      public void run() {
        refresh();
      }
    }, config.refreshMillis(), config.refreshMillis());
  }

  @Override
  public void destroy() {
    for (TimerTask task : tasks) task.cancel();
    tasks.clear();
    super.destroy();
  }

  // ----- what to work on -----

  /** The rows that the ring populates, as digit indices counted from the least significant digit. */
  private List<Integer> populatedRows() {
    double nodeCount = secureRouting.idSpaceMonitor().estimatedNodeCount();
    int significantRows = Double.isNaN(nodeCount) || nodeCount < 2 ? 1
        : (int) Math.ceil(Math.log(nodeCount) / Math.log(columnCount)) + DIGITS_BEYOND_RING_SIZE;
    significantRows = Math.min(significantRows, table.rowCount());
    List<Integer> rows = new ArrayList<>();
    for (int significance = 0; significance < significantRows; significance++) {
      rows.add(table.rowCount() - 1 - significance);
    }
    return rows;
  }

  private int slotKey(int row, int column) {
    return row * columnCount + column;
  }

  private boolean isOwnColumn(int row, int column) {
    return table.pointOf(row, column).equals(thePastryNode.getNodeId());
  }

  /** Queues the empty slots and those whose entry is dead, of the populated rows. */
  private void sweep() {
    for (int row : populatedRows()) {
      for (int column = 0; column < columnCount; column++) {
        if (isOwnColumn(row, column)) continue;
        NodeHandle entry = table.get(row, column);
        if (entry != null && entry.getLiveness() >= NodeHandle.LIVENESS_DEAD) {
          table.clear(row, column);
          entry = null;
        }
        if (entry == null) queuedSlots.add(slotKey(row, column));
      }
    }
  }

  /** Queues a random fraction of the filled slots for a new lookup. */
  private void refresh() {
    for (int row : populatedRows()) {
      for (int column = 0; column < columnCount; column++) {
        if (isOwnColumn(row, column) || table.get(row, column) == null) continue;
        if (random.nextDouble() < config.refreshFraction()) {
          int key = slotKey(row, column);
          queuedSlots.add(key);
          refreshedSlots.add(key);
        }
      }
    }
  }

  // ----- candidates learned elsewhere -----

  @Override
  public void routeSetChange(NodeHandle handle, boolean wasAdded) {
    if (wasAdded) consider(handle);
  }

  @Override
  public void leafSetChange(NodeHandle handle, boolean wasAdded) {
    if (wasAdded) consider(handle);
  }

  private void consider(NodeHandle handle) {
    if (!isStarted || !table.wouldImprove(handle)) return;
    Id id = handle.getNodeId();
    Long rejectedAt = rejectedMillis.get(id);
    long nowMillis = thePastryNode.getEnvironment().getTimeSource().currentTimeMillis();
    if (rejectedAt != null && nowMillis - rejectedAt < REJECTION_MILLIS) return;
    if (candidatesInFlight.contains(id) || queuedCandidates.containsKey(id)) return;
    if (queuedCandidates.size() >= MAX_QUEUED_CANDIDATES) {
      Iterator<Id> oldest = queuedCandidates.keySet().iterator();
      oldest.next();
      oldest.remove();
    }
    queuedCandidates.put(id, handle);
  }

  // ----- the paced work -----

  private void tick() {
    boolean wasVerificationTurn = isVerificationNext;
    isVerificationNext = !isVerificationNext;
    if (wasVerificationTurn) {
      if (!verifyNextCandidate()) fillNextSlot();
    } else {
      if (!fillNextSlot()) verifyNextCandidate();
    }
  }

  private boolean fillNextSlot() {
    for (int skipped = 0; skipped < MAX_SKIPPED_PER_TICK && !queuedSlots.isEmpty(); skipped++) {
      Iterator<Integer> next = queuedSlots.iterator();
      int key = next.next();
      next.remove();
      int row = key / columnCount;
      int column = key % columnCount;
      boolean isRefresh = refreshedSlots.remove(key);
      if (slotsInFlight.contains(key) || (!isRefresh && table.get(row, column) != null)) continue;
      fillSlot(row, column, key);
      return true;
    }
    return false;
  }

  @SuppressWarnings("FutureReturnValueIgnored") // the callbacks record the outcome
  private void fillSlot(int row, int column, int key) {
    Id point = table.pointOf(row, column);
    slotsInFlight.add(key);
    secureRouting.lookupRoot(point, null, false).whenComplete((verdict, failure) -> {
      if (failure == null && verdict.isPassed() && verdict.root() != null) {
        slotsInFlight.remove(key);
        if (accept(row, column, verdict.root())) slotsFilledByLookup++;
        return;
      }
      // the plain lookup failed its test: ask again through redundant copies, which avoid the proximity table
      secureRouting.redundantRouting().root(point).whenComplete((root, redundantFailure) -> {
        slotsInFlight.remove(key);
        if (redundantFailure == null && root instanceof NodeHandle handle && accept(row, column, handle)) {
          slotsFilledByRedundantLookup++;
        }
      });
    });
  }

  /** @return whether the verified root of the slot's point took the slot */
  private boolean accept(int row, int column, NodeHandle root) {
    if (root.getNodeId().equals(thePastryNode.getNodeId()) || !thePastryNode.acceptsIdentity(root)) return false;
    return table.offer(row, column, root);
  }

  private boolean verifyNextCandidate() {
    while (!queuedCandidates.isEmpty()) {
      Iterator<NodeHandle> next = queuedCandidates.values().iterator();
      NodeHandle candidate = next.next();
      next.remove();
      if (!table.wouldImprove(candidate)) continue;
      verify(candidate);
      return true;
    }
    return false;
  }

  @SuppressWarnings("FutureReturnValueIgnored") // the callback records the outcome
  private void verify(NodeHandle candidate) {
    Id id = candidate.getNodeId();
    int row = table.rowOf(id);
    int column = id.getDigit(row, bitsPerDigit());
    Id point = table.pointOf(row, column);
    candidatesInFlight.add(id);
    secureRouting.requestNeighbours(candidate, point).whenComplete((statement, failure) -> {
      candidatesInFlight.remove(id);
      boolean isVerified = failure == null && statement.isPassed() && statement.root().getNodeId().equals(id);
      if (isVerified && accept(row, column, candidate)) {
        slotsFilledByVerification++;
        return;
      }
      if (!isVerified) {
        verificationsRejected++;
        rejectedMillis.put(id, thePastryNode.getEnvironment().getTimeSource().currentTimeMillis());
      }
    });
  }

  private int bitsPerDigit() {
    return Integer.numberOfTrailingZeros(columnCount);
  }
}
