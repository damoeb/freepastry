package rice.pastry.secure;

import java.util.List;
import org.jspecify.annotations.Nullable;
import rice.pastry.Id;
import rice.pastry.NodeHandle;

/**
 * The result of the routing failure test of one secure lookup.
 *
 * @param key the key that was looked up
 * @param nonce the nonce of the lookup
 * @param outcome the outcome; {@link RoutingFailureTest.Outcome#PASSED} means the lookup reached the key's root
 * @param root the node whose receipt was checked, or null if none arrived
 * @param receiptSpacing the mean id spacing of the receipt's leaf set as a fraction of the ring, NaN if there was no receipt
 * @param ownSpacing the originator's own estimate, NaN if it could not say
 * @param leafSetIds the ids of the receipt's leaf set in ring order, empty if no receipt was checked
 */
public record LookupVerdict(Id key, long nonce, RoutingFailureTest.Outcome outcome, @Nullable NodeHandle root,
    double receiptSpacing, double ownSpacing, List<Id> leafSetIds) {

  public LookupVerdict {
    leafSetIds = List.copyOf(leafSetIds);
  }

  /** @return true if the lookup reached the root of its key, as far as the failure test can tell */
  public boolean isPassed() {
    return outcome == RoutingFailureTest.Outcome.PASSED;
  }
}
