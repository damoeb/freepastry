package rice.pastry.secure;

import java.util.List;
import rice.pastry.NodeHandle;

/**
 * A node's statement of its leaf set, after {@link RoutingFailureTest} has checked it (design 2c).
 *
 * @param outcome {@link RoutingFailureTest.Outcome#PASSED} if the node is the closest of its leaf set to the key and
 *     the leaf set is dense enough; {@link RoutingFailureTest.Outcome#TIMEOUT} if no valid answer came in time
 * @param root the node that was asked
 * @param leafSet its leaf set in ring order, root included; empty unless an answer arrived
 */
public record VerifiedNeighbours(RoutingFailureTest.Outcome outcome, NodeHandle root, List<NodeHandle> leafSet) {

  public VerifiedNeighbours {
    leafSet = List.copyOf(leafSet);
  }

  /** @return whether the statement passed the failure test */
  public boolean isPassed() {
    return outcome == RoutingFailureTest.Outcome.PASSED;
  }
}
