package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.pastry.Id;
import rice.pastry.secure.ReplayWindow.Verdict;

/** The replay window of the signed envelope (design 6). */
class ReplayWindowTest {

  private static final long WINDOW = 120_000;
  private static final long NOW = 10_000_000;
  private static final Id ALICE = Id.build("1000000000000000000000000000000000000000");
  private static final Id BOB = Id.build("2000000000000000000000000000000000000000");

  private final ReplayWindow window = new ReplayWindow(WINDOW, 10_000, 1024);

  @Test
  @DisplayName("a fresh nonce is accepted once, the same nonce again is a duplicate")
  void duplicate() {
    assertEquals(Verdict.ACCEPTED, window.check(ALICE, 7, NOW, NOW));
    assertEquals(Verdict.DUPLICATE, window.check(ALICE, 7, NOW, NOW + 1));
    assertEquals(Verdict.ACCEPTED, window.check(ALICE, 8, NOW, NOW));
  }

  @Test
  @DisplayName("the same nonce of another origin is a different operation")
  void nonceBelongsToOrigin() {
    assertEquals(Verdict.ACCEPTED, window.check(ALICE, 7, NOW, NOW));
    assertEquals(Verdict.ACCEPTED, window.check(BOB, 7, NOW, NOW));
  }

  @Test
  @DisplayName("a timestamp up to the window away is accepted, beyond it is stale, in both directions")
  void staleBeyondWindow() {
    assertEquals(Verdict.ACCEPTED, window.check(ALICE, 1, NOW - WINDOW, NOW));
    assertEquals(Verdict.ACCEPTED, window.check(ALICE, 2, NOW + WINDOW, NOW));
    assertEquals(Verdict.STALE, window.check(ALICE, 3, NOW - WINDOW - 1, NOW));
    assertEquals(Verdict.STALE, window.check(ALICE, 4, NOW + WINDOW + 1, NOW));
    assertEquals(Verdict.STALE, window.check(ALICE, 5, Long.MIN_VALUE, Long.MAX_VALUE));
    assertEquals(Verdict.STALE, window.check(ALICE, 6, Long.MAX_VALUE, Long.MIN_VALUE));
  }

  @Test
  @DisplayName("a replay after the window has passed is stale, not accepted again")
  void replayAfterWindowIsStale() {
    assertEquals(Verdict.ACCEPTED, window.check(ALICE, 7, NOW, NOW));
    assertEquals(Verdict.DUPLICATE, window.check(ALICE, 7, NOW, NOW + WINDOW));
    assertEquals(Verdict.STALE, window.check(ALICE, 7, NOW, NOW + WINDOW + 1));
  }

  @Test
  @DisplayName("over the nonce cap the oldest nonces go, and timestamps older than the dropped one are refused")
  void nonceCapDropsOldest() {
    ReplayWindow small = new ReplayWindow(WINDOW, 10, 3);
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 1, NOW + 1, NOW + 5));
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 2, NOW + 2, NOW + 5));
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 3, NOW + 3, NOW + 5));
    assertEquals(3, small.nonceCount(ALICE));

    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 4, NOW + 4, NOW + 5)); // drops nonce 1

    assertEquals(3, small.nonceCount(ALICE));
    // nonce 1 is forgotten, but its replay carries a timestamp at the floor
    assertEquals(Verdict.STALE, small.check(ALICE, 1, NOW + 1, NOW + 5));
    assertEquals(Verdict.DUPLICATE, small.check(ALICE, 4, NOW + 4, NOW + 5));
    // a newer timestamp is still welcome
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 5, NOW + 5, NOW + 5));
  }

  @Test
  @DisplayName("nonces outside the window are dropped first, and set no floor")
  void expiredNoncesMakeRoom() {
    ReplayWindow small = new ReplayWindow(WINDOW, 10, 2);
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 1, NOW, NOW));
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 2, NOW + 10, NOW));
    long later = NOW + WINDOW + 5; // nonce 1 is outside the window, nonce 2 is not
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 3, later - 1, later));
    assertEquals(2, small.nonceCount(ALICE));
    assertEquals(Verdict.DUPLICATE, small.check(ALICE, 2, NOW + 10, later));
    // nothing inside the window was forgotten, so no timestamp inside the window is refused for that
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 4, later - 2, later));
  }

  @Test
  @DisplayName("the least recently used origin is forgotten beyond the origin cap")
  void originCapIsLeastRecentlyUsed() {
    ReplayWindow small = new ReplayWindow(WINDOW, 2, 8);
    Id carol = Id.build("3000000000000000000000000000000000000000");
    assertEquals(Verdict.ACCEPTED, small.check(ALICE, 1, NOW, NOW));
    assertEquals(Verdict.ACCEPTED, small.check(BOB, 1, NOW, NOW));
    assertEquals(Verdict.DUPLICATE, small.check(ALICE, 1, NOW, NOW)); // alice is now the most recently used
    assertEquals(Verdict.ACCEPTED, small.check(carol, 1, NOW, NOW)); // forgets bob

    assertEquals(2, small.originCount());
    assertEquals(Verdict.DUPLICATE, small.check(ALICE, 1, NOW, NOW));
    assertEquals(0, small.nonceCount(BOB));
  }

  @Test
  @DisplayName("the parameter defaults give a window of 120 s, and a non-positive bound is refused")
  void parameters() {
    Environment environment = new Environment();
    try {
      assertEquals(120_000, ReplayWindow.fromParameters(environment.getParameters()).windowMillis());
    } finally {
      environment.destroy();
    }
    assertThrows(IllegalArgumentException.class, () -> new ReplayWindow(0, 1, 1));
    assertThrows(IllegalArgumentException.class, () -> new ReplayWindow(1, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> new ReplayWindow(1, 1, 0));
  }
}
