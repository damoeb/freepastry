package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.pastry.Id;

class ReceiptBudgetTest {

  private static final long NOW_MILLIS = 1_000_000L;
  private static final int NODE_WIDE_BURST = 10;
  private static final int PER_HOP_BURST = 2;
  private static final Id FLOODING_HOP = Id.build("1000000000000000000000000000000000000000");
  private static final Id HONEST_HOP = Id.build("2000000000000000000000000000000000000000");

  private static ReceiptBudget budget() {
    // refill so slow that nothing comes back within the test
    return new ReceiptBudget(new SecureRouting.Config(1000, 2.0, 0.001, NODE_WIDE_BURST, 0.001, PER_HOP_BURST, 10, 10));
  }

  @Test
  @DisplayName("a hop over its own budget takes no node-wide token, so an honest hop still gets its receipts")
  void floodingHopDoesNotDrainNodeWideBudget() {
    ReceiptBudget budget = budget();
    int granted = 0;
    for (int i = 0; i < 100; i++) {
      if (budget.tryTake(FLOODING_HOP, NOW_MILLIS)) granted++;
    }
    assertEquals(PER_HOP_BURST, granted, "granted to the flooding hop");

    // the node-wide bucket lost only the tokens of the granted receipts, so the honest hop gets its own burst
    for (int i = 0; i < PER_HOP_BURST; i++) {
      assertTrue(budget.tryTake(HONEST_HOP, NOW_MILLIS), "honest receipt " + i);
    }
    assertFalse(budget.tryTake(HONEST_HOP, NOW_MILLIS));
  }
}
