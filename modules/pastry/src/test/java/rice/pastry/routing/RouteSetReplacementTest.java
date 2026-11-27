package rice.pastry.routing;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.environment.time.simulated.DirectTimeSource;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.testing.LeafSetTest.TestNodeHandle;

/** When a full {@link RouteSet} replaces an entry by a newcomer. */
class RouteSetReplacementTest {

  private static final int CAPACITY = 3;

  private final Environment env = Environment.directEnvironment(1);
  private final DirectTimeSource clock = (DirectTimeSource) env.getTimeSource();
  private final FixedProximityNode local = new FixedProximityNode(env);

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private TestNodeHandle handle(String id, int proximity) {
    TestNodeHandle handle = new MortalHandle(Id.build(id), env);
    local.proximities.put(handle.getNodeId(), proximity);
    return handle;
  }

  private static final RouteSetPolicy HYSTERESIS = new RouteSetPolicy(0.2, 600_000);

  private RouteSet fullSet(RouteSetPolicy policy) {
    RouteSet set = new RouteSet(CAPACITY, 0, 0, local, policy);
    set.put(handle("1000", 10));
    set.put(handle("2000", 20));
    set.put(handle("3000", 30));
    return set;
  }

  @Test
  @DisplayName("with hysteresis, a full set keeps an entry younger than the tenure against a much closer handle")
  void hysteresisKeepsYoungEntries() {
    RouteSet set = fullSet(HYSTERESIS);
    clock.incrementTime(599_999);

    assertFalse(set.put(handle("4000", 1)));
    assertTrue(set.contains(Id.build("3000")));
  }

  @Test
  @DisplayName("with hysteresis, a tenured entry gives way only to a handle closer by the margin")
  void hysteresisNeedsTheMargin() {
    RouteSet set = fullSet(HYSTERESIS);
    clock.incrementTime(600_000);

    assertFalse(set.put(handle("4000", 24)), "24 is not below 0.8 x 30");
    assertTrue(set.put(handle("5000", 23)));
    assertFalse(set.contains(Id.build("3000")));
  }

  @Test
  @DisplayName("with hysteresis, the replaced slot starts a new tenure")
  void replacementStartsNewTenure() {
    RouteSet set = fullSet(HYSTERESIS);
    clock.incrementTime(600_000);
    assertTrue(set.put(handle("4000", 23)));

    // the newcomer is now the farthest of the young set, the others are tenured
    assertTrue(set.put(handle("5000", 15)), "replaces the tenured 20");
    assertFalse(set.contains(Id.build("2000")));
    assertTrue(set.contains(Id.build("4000")), "the young 23 stays although it is the farthest");
  }

  @Test
  @DisplayName("with hysteresis, a dead entry is replaced at once")
  void deadEntryIsReplacedAtOnce() {
    RouteSet set = new RouteSet(CAPACITY, 0, 0, local, HYSTERESIS);
    set.put(handle("1000", 10));
    set.put(handle("2000", 20));
    MortalHandle dying = (MortalHandle) handle("3000", 30);
    set.put(dying);
    dying.isDead = true;

    assertTrue(set.put(handle("4000", 99)));
    assertFalse(set.contains(Id.build("3000")));
  }


  /** A handle with a logger (a set listens to its handles), which the test may declare dead. */
  static final class MortalHandle extends TestNodeHandle {
    boolean isDead;

    MortalHandle(Id id, Environment env) {
      super(id);
      logger = env.getLogManager().getLogger(MortalHandle.class, null);
    }

    @Override
    public int getLiveness() {
      return isDead ? LIVENESS_DEAD : LIVENESS_ALIVE;
    }
  }

  private RouteSet fullSet() {
    RouteSet set = new RouteSet(CAPACITY, 0, 0, local);
    set.put(handle("1000", 10));
    set.put(handle("2000", 20));
    set.put(handle("3000", 30));
    return set;
  }

  @Test
  @DisplayName("without hysteresis (plain mode), a full route set replaces its farthest entry at once by any closer handle")
  void fullSetReplacesFarthestAtOnce() {
    RouteSet set = fullSet();
    TestNodeHandle slightlyCloser = handle("4000", 29);

    assertTrue(set.put(slightlyCloser));
    assertTrue(set.getIndex(slightlyCloser) >= 0);
    assertFalse(set.contains(Id.build("3000")));
  }

  @Test
  @DisplayName("a full route set keeps its entries against a farther handle")
  void fullSetKeepsEntriesAgainstFartherHandle() {
    RouteSet set = fullSet();

    assertFalse(set.put(handle("4000", 31)));
    assertTrue(set.contains(Id.build("3000")));
  }

  /** A node whose proximity to every handle is fixed by the test, on the environment's simulated clock. */
  static final class FixedProximityNode extends PastryNode {
    final Map<Id, Integer> proximities = new HashMap<>();

    FixedProximityNode(Environment env) {
      super(Id.build("0000"), env);
    }

    @Override
    public int proximity(NodeHandle nodeHandle) {
      return proximities.getOrDefault(nodeHandle.getNodeId(), Integer.MAX_VALUE);
    }

    @Override
    public int proximity(NodeHandle nodeHandle, Map<String, Object> options) {
      return proximity(nodeHandle);
    }
  }
}
