package rice.pastry.secure;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import rice.pastry.Id;

/**
 * The density test of the routing failure test (design 2b, Castro et al.): the mean id spacing of the root's leaf set
 * must be close to the originator's own estimate of the spacing of the whole ring. A colluding root that answers with
 * a leaf set of colluders only has a leaf set that is too sparse (honest nodes were left out); one that concentrates
 * ids has one that is too dense.
 */
public final class DensityTest {

  /** the number of ids of a 160-bit ring: {@code 2^160} */
  static final BigInteger RING_SIZE = BigInteger.ONE.shiftLeft(Id.IdBitLength);

  /** fewer ids than this give no meaningful mean spacing */
  public static final int MINIMUM_IDS = 2;

  /** How a receipt's spacing compares with the originator's estimate. */
  public enum Verdict {
    /** the spacings are within the factor gamma of each other, or one of them cannot be measured (a tiny ring) */
    PASSED,
    /** the receipt's leaf set is sparser than the ring: honest nodes were left out */
    TOO_SPARSE,
    /** the receipt's leaf set is denser than the ring: ids were concentrated */
    TOO_DENSE
  }

  private DensityTest() {}

  /**
   * The mean spacing of ids, as a fraction of the ring.
   *
   * @param idsInRingOrder ids in clockwise order, the first being the counter-clockwise end of the arc and the last
   *     the clockwise end; if an id repeats, the set covers the whole ring (a ring smaller than the leaf set) and the
   *     spacing is one over the number of distinct ids
   * @return the spacing as a fraction of the ring in (0, 1], or {@link Double#NaN} if there are fewer than
   *     {@link #MINIMUM_IDS} distinct ids
   */
  public static double meanSpacing(List<Id> idsInRingOrder) {
    Set<Id> distinct = new LinkedHashSet<>(idsInRingOrder);
    if (distinct.size() < MINIMUM_IDS) return Double.NaN;
    if (distinct.size() < idsInRingOrder.size()) return 1.0 / distinct.size();
    List<Id> ids = new ArrayList<>(distinct);
    BigInteger arc = value(ids.get(ids.size() - 1)).subtract(value(ids.get(0))).mod(RING_SIZE);
    return arc.doubleValue() / RING_SIZE.doubleValue() / (ids.size() - 1);
  }

  /**
   * @param receiptSpacing the mean spacing of the receipt's leaf set
   * @param ownSpacing the originator's estimate of the ring's mean spacing
   * @param gamma the tolerated factor, above 1
   * @return the verdict; {@link Verdict#PASSED} if either spacing is not a number
   */
  public static Verdict check(double receiptSpacing, double ownSpacing, double gamma) {
    if (!(gamma > 1)) throw new IllegalArgumentException("gamma must be above 1: " + gamma);
    if (Double.isNaN(receiptSpacing) || Double.isNaN(ownSpacing)) return Verdict.PASSED;
    if (receiptSpacing > gamma * ownSpacing) return Verdict.TOO_SPARSE;
    if (receiptSpacing < ownSpacing / gamma) return Verdict.TOO_DENSE;
    return Verdict.PASSED;
  }

  /** The clockwise distance from one id to another, as a number in [0, 2^160). */
  static BigInteger clockwiseDistance(Id from, Id to) {
    return value(to).subtract(value(from)).mod(RING_SIZE);
  }

  /** The id as a non-negative number. {@link Id#toByteArray()} writes the least significant byte first. */
  static BigInteger value(Id id) {
    byte[] leastSignificantFirst = id.toByteArray();
    byte[] mostSignificantFirst = new byte[leastSignificantFirst.length];
    for (int i = 0; i < mostSignificantFirst.length; i++) {
      mostSignificantFirst[i] = leastSignificantFirst[leastSignificantFirst.length - 1 - i];
    }
    return new BigInteger(1, mostSignificantFirst);
  }
}
