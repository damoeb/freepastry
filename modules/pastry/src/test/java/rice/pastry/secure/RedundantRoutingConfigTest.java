package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.environment.params.Parameters;

class RedundantRoutingConfigTest {

  private Environment env;
  private Parameters parameters;

  @BeforeEach
  void setUp() {
    env = Environment.directEnvironment(1);
    parameters = env.getParameters();
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  @Test
  @DisplayName("the default timeouts are consistent: the lookup timeout covers the wait for a receipt and the wait for a statement")
  void defaultsAreConsistent() {
    assertDoesNotThrow(() -> RedundantRouting.Config.fromParameters(parameters));
  }

  @Test
  @DisplayName("a lookup timeout that expires before a receipt can time out is refused, as a copy that gets none would fail the whole lookup")
  void lookupTimeoutBelowReceiptTimeoutIsRefused() {
    parameters.setLong("pastry_secure_receipt_timeout_millis", 60_000);
    parameters.setLong("pastry_secure_lookup_timeout_millis", 15_000);

    assertThrows(IllegalArgumentException.class, () -> RedundantRouting.Config.fromParameters(parameters));
  }

  @Test
  @DisplayName("a lookup timeout that covers the receipt wait but not the statement wait after it is refused")
  void lookupTimeoutBelowTwoWaitsIsRefused() {
    parameters.setLong("pastry_secure_receipt_timeout_millis", 10_000);
    parameters.setLong("pastry_secure_lookup_timeout_millis", 15_000);

    assertThrows(IllegalArgumentException.class, () -> RedundantRouting.Config.fromParameters(parameters));
  }

  @Test
  @DisplayName("a lookup timeout of exactly two receipt waits is accepted")
  void lookupTimeoutOfTwoWaitsIsAccepted() {
    parameters.setLong("pastry_secure_receipt_timeout_millis", 10_000);
    parameters.setLong("pastry_secure_lookup_timeout_millis", 20_000);

    assertDoesNotThrow(() -> RedundantRouting.Config.fromParameters(parameters));
  }
}
