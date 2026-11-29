package rice.pastry.secure;

import java.math.BigInteger;
import java.util.List;
import rice.pastry.Id;

/**
 * The checks an originator makes on a {@link RootReceipt} (design 2b), in this order: the receipt answers this lookup
 * (key, nonce, originator); the root's signature and credentials are valid for the root's id; the leaf set is in ring
 * order and contains the root; the key lies within the leaf set's range; the root is the closest id of the leaf set to
 * the key; and the leaf set's mean id spacing passes the {@link DensityTest} against the originator's own estimate.
 *
 * <p>A missing receipt within {@code pastry_secure_receipt_timeout_millis} fails the test as well, see
 * {@link Outcome#TIMEOUT}; the caller makes that verdict.
 */
public final class RoutingFailureTest {

  /** The result of the failure test of one secure lookup. */
  public enum Outcome {
    /** the receipt is valid, the root is the closest node of its leaf set to the key, and the leaf set is dense enough */
    PASSED,
    /** no valid receipt arrived in time: the lookup was dropped, or the root is dishonest or overloaded */
    TIMEOUT,
    /** the signature or the credentials do not bind the receipt to the root's id; such a receipt is ignored, not a verdict */
    BAD_SIGNATURE,
    /** the receipt does not answer this lookup */
    MISMATCH,
    /** the leaf set is not in ring order, repeats an id, or does not contain the root */
    MALFORMED,
    /** the key is not within the arc of the receipt's leaf set */
    KEY_OUTSIDE_LEAF_SET,
    /** some id of the receipt's leaf set is closer to the key than the root: the root is not the root */
    ROOT_NOT_CLOSEST,
    /** the leaf set is sparser than the ring ({@link DensityTest.Verdict#TOO_SPARSE}) */
    TOO_SPARSE,
    /** the leaf set is denser than the ring ({@link DensityTest.Verdict#TOO_DENSE}) */
    TOO_DENSE
  }

  private RoutingFailureTest() {}

  /**
   * @param receipt the receipt that arrived
   * @param key the key of the lookup
   * @param nonce the nonce of the lookup
   * @param originatorId the id of the node that made the lookup (this node)
   * @param verifier checks the root's signature
   * @param ownSpacing the originator's estimate of the ring's mean spacing, see {@link IdSpaceMonitor}
   * @param gamma the density factor, {@code pastry_secure_density_gamma}
   * @param nowMillis the time, for the validity of the root's certificate
   * @return the outcome; never {@link Outcome#TIMEOUT}
   */
  public static Outcome check(RootReceipt receipt, Id key, long nonce, Id originatorId, NodeSigner verifier,
      double ownSpacing, double gamma, long nowMillis) {
    if (!receipt.key().equals(key) || receipt.nonce() != nonce || !receipt.originatorId().equals(originatorId)) {
      return Outcome.MISMATCH;
    }
    Id rootId = receipt.root().getNodeId();
    if (!verifier.verify(rootId, receipt.credentials(), receipt.signedBytes(), receipt.signature(), nowMillis)) {
      return Outcome.BAD_SIGNATURE;
    }
    List<Id> ids = receipt.leafSetIds();
    if (!isRingOrdered(ids) || !ids.contains(rootId)) return Outcome.MALFORMED;
    BigInteger arc = DensityTest.clockwiseDistance(ids.get(0), ids.get(ids.size() - 1));
    if (DensityTest.clockwiseDistance(ids.get(0), key).compareTo(arc) > 0) return Outcome.KEY_OUTSIDE_LEAF_SET;
    BigInteger rootDistance = distance(key, rootId);
    for (Id id : ids) {
      if (distance(key, id).compareTo(rootDistance) < 0) return Outcome.ROOT_NOT_CLOSEST;
    }
    return switch (DensityTest.check(DensityTest.meanSpacing(ids), ownSpacing, gamma)) {
      case PASSED -> Outcome.PASSED;
      case TOO_SPARSE -> Outcome.TOO_SPARSE;
      case TOO_DENSE -> Outcome.TOO_DENSE;
    };
  }

  /** The ids run clockwise from the first, each further than the one before, and not all the way round. */
  private static boolean isRingOrdered(List<Id> ids) {
    if (ids.isEmpty()) return false;
    BigInteger previous = BigInteger.ZERO;
    for (int i = 1; i < ids.size(); i++) {
      BigInteger distance = DensityTest.clockwiseDistance(ids.get(0), ids.get(i));
      if (distance.compareTo(previous) <= 0) return false;
      previous = distance;
    }
    return true;
  }

  /** The shorter distance on the ring between two ids. */
  private static BigInteger distance(Id a, Id b) {
    BigInteger clockwise = DensityTest.clockwiseDistance(a, b);
    return clockwise.min(DensityTest.RING_SIZE.subtract(clockwise).mod(DensityTest.RING_SIZE));
  }
}
