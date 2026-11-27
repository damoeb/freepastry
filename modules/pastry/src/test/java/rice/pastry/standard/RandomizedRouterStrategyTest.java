package rice.pastry.standard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.random.simple.SimpleRandomSource;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.testing.LeafSetTest.TestNodeHandle;

/** Which entries of the best slot the randomized next hop draws from (design 2a). */
class RandomizedRouterStrategyTest {

  private static final double RTT_FACTOR = 2.0;
  private static final int DRAWS = 3000;

  private final SimpleRandomSource random = new SimpleRandomSource(1, null);

  /** How often each handle is drawn from slot entries at the given proximities. */
  private Map<Integer, Integer> drawCounts(int... proximities) {
    Map<NodeHandle, Integer> proximityOf = new HashMap<>();
    List<NodeHandle> live = new ArrayList<>();
    for (int i = 0; i < proximities.length; i++) {
      NodeHandle handle = new TestNodeHandle(Id.build(Integer.toHexString(i + 1)));
      proximityOf.put(handle, proximities[i]);
      live.add(handle);
    }
    Map<Integer, Integer> counts = new HashMap<>();
    for (int n = 0; n < DRAWS; n++) {
      NodeHandle choice = RandomizedRouterStrategy.choose(live, proximityOf::get, random, RTT_FACTOR);
      counts.merge(proximityOf.get(choice), 1, Integer::sum);
    }
    return counts;
  }

  @Test
  @DisplayName("one entry that appears ten times closer does not win every message: the others are drawn as often")
  void fastEntryDoesNotWinEveryMessage() {
    Map<Integer, Integer> counts = drawCounts(10, 100, 120);

    assertEquals(3, counts.size(), counts.toString());
    for (int count : counts.values()) assertEquals(DRAWS / 3.0, count, DRAWS * 0.05, counts.toString());
  }

  @Test
  @DisplayName("an entry farther than the factor times the median entry is not drawn")
  void farEntryIsNotDrawn() {
    Map<Integer, Integer> counts = drawCounts(10, 100, 250);

    assertEquals(Map.of(10, counts.get(10), 100, counts.get(100)), counts);
  }

  @Test
  @DisplayName("of two entries both are drawn, so a single forged RTT never decides the slot")
  void twoEntriesAreBothDrawn() {
    assertEquals(2, drawCounts(1, 1000).size());
  }

  @Test
  @DisplayName("a factor below 1 is refused")
  void factorBelowOneIsRefused() {
    assertThrows(IllegalArgumentException.class, () -> new RandomizedRouterStrategy(null, random, 0.5));
  }
}
