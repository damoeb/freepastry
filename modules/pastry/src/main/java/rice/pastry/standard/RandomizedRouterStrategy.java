package rice.pastry.standard;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.ToIntFunction;

import org.jspecify.annotations.Nullable;
import rice.environment.random.RandomSource;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.routing.RouteMessage;
import rice.pastry.routing.RouteSet;
import rice.pastry.routing.RouterStrategy;

/**
 * Random near-best next hop (design 2a): when a message goes through the routing table, the next hop is drawn
 * uniformly among the live entries of the best slot whose proximity is within {@code rttFactor} of the slot's median
 * live entry (the upper median: of three entries, the second closest). Leaf-set routing and the fall-backs (alternate
 * slots, suspected entries) stay as in {@link StandardRouter.AliveRouterStrategy}: the root of a key is defined by ids.
 *
 * <p>The reference is the median rather than the closest entry so that one entry that appears very close (a colluder
 * next to the node, or one that forges its pongs) cannot exclude the others: at least half the live entries of a slot
 * are always eligible, so PNS keeps most of its latency benefit and no single entry wins every message.
 *
 * <p>Draws from {@code random}: in production a {@code SecureRandom}-backed source, which an observer cannot predict;
 * in the simulator the environment's seeded source, so that runs stay deterministic. Selector thread only, as the
 * router.
 */
public class RandomizedRouterStrategy implements RouterStrategy {

  private final PastryNode localNode;
  private final RandomSource random;
  private final double rttFactor;
  private final RouterStrategy fallback = new StandardRouter.AliveRouterStrategy();

  /**
   * @param rttFactor {@code pastry_route_random_rtt_factor}: how much farther than the median an eligible entry may be,
   *     at least 1
   */
  public RandomizedRouterStrategy(PastryNode localNode, RandomSource random, double rttFactor) {
    if (!(rttFactor >= 1)) throw new IllegalArgumentException("pastry_route_random_rtt_factor must be at least 1: " + rttFactor);
    this.localNode = localNode;
    this.random = random;
    this.rttFactor = rttFactor;
  }

  @Override
  public @Nullable NodeHandle pickNextHop(RouteMessage msg, Iterator<NodeHandle> candidates) {
    NodeHandle first = candidates.next();
    Id target = msg.getTarget();
    RouteSet best = target == null ? null : localNode.getRoutingTable().getBestEntry(target);
    // the router hands out the best slot's entries first exactly when it routes through the routing table
    // a redundant copy is routed through the constrained table: no draw among the proximity table's entries
    if (!msg.getOptions().isRedundantCopy() && best != null && best.getIndex(first) >= 0) {
      NodeHandle choice = nearBest(best);
      if (choice != null) return choice;
    }
    return fallback.pickNextHop(msg, new Prepended(first, candidates));
  }

  /** A random eligible live entry of {@code slot}, or null if it has no live entry. */
  private @Nullable NodeHandle nearBest(RouteSet slot) {
    List<NodeHandle> live = new ArrayList<>(slot.size());
    for (int i = 0; i < slot.size(); i++) {
      NodeHandle handle = slot.get(i);
      if (handle.getLiveness() < NodeHandle.LIVENESS_SUSPECTED) live.add(handle);
    }
    if (live.isEmpty()) return null;
    return choose(live, localNode::proximity, random, rttFactor);
  }

  /**
   * Draws uniformly among the handles of {@code live} (not empty) whose proximity is at most {@code rttFactor} times the
   * upper median proximity.
   */
  static NodeHandle choose(List<NodeHandle> live, ToIntFunction<NodeHandle> proximity, RandomSource random,
      double rttFactor) {
    if (live.size() == 1) return live.get(0);
    int[] proximities = new int[live.size()];
    for (int i = 0; i < proximities.length; i++) proximities[i] = proximity.applyAsInt(live.get(i));
    int[] sorted = proximities.clone();
    Arrays.sort(sorted);
    double limit = rttFactor * sorted[sorted.length / 2];
    List<NodeHandle> eligible = new ArrayList<>(live.size());
    for (int i = 0; i < proximities.length; i++) {
      if (proximities[i] <= limit) eligible.add(live.get(i));
    }
    return eligible.get(random.nextInt(eligible.size()));
  }

  /** {@code first}, then the rest of {@code rest}. */
  private static final class Prepended implements Iterator<NodeHandle> {
    private @Nullable NodeHandle first;
    private final Iterator<NodeHandle> rest;

    Prepended(NodeHandle first, Iterator<NodeHandle> rest) {
      this.first = first;
      this.rest = rest;
    }

    @Override
    public boolean hasNext() {
      return first != null || rest.hasNext();
    }

    @Override
    public NodeHandle next() {
      NodeHandle head = first;
      if (head != null) {
        first = null;
        return head;
      }
      if (!rest.hasNext()) throw new NoSuchElementException();
      return rest.next();
    }
  }
}
