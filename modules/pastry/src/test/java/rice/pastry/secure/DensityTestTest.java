package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.pastry.Id;

class DensityTestTest {

  private static final BigInteger RING = BigInteger.ONE.shiftLeft(Id.IdBitLength);
  private static final long FRACTION_SCALE = 1L << 50;

  /** {@code count} ids, {@code spacing} (a fraction of the ring) apart, starting at {@code startFraction}. */
  static List<Id> evenIds(double startFraction, double spacing, int count) {
    List<Id> ids = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      double fraction = startFraction + i * spacing;
      BigInteger value = BigInteger.valueOf((long) (fraction * FRACTION_SCALE)).multiply(RING).shiftRight(50).mod(RING);
      byte[] raw = value.toByteArray();
      byte[] padded = new byte[Id.IdBitLength / 8];
      // Id.build(byte[]) reads the least significant byte first
      for (int b = 0; b < padded.length && b < raw.length; b++) padded[b] = raw[raw.length - 1 - b];
      ids.add(Id.build(padded));
    }
    return ids;
  }

  @Test
  @DisplayName("the id order of BigInteger and of Id agree, so the arithmetic on ids is the ring's")
  void valueFollowsIdOrder() {
    // ids that differ in a low word and in the top word: the order must follow the most significant word
    Id low = Id.build("00000000000000000000000000000000FFFFFFFF");
    Id high = Id.build("0100000000000000000000000000000000000000");
    assertTrue(low.compareTo(high) < 0);
    assertTrue(DensityTest.value(low).compareTo(DensityTest.value(high)) < 0);
    assertEquals(new java.math.BigInteger("00000000000000000000000000000000FFFFFFFF", 16), DensityTest.value(low));
  }

  @Test
  @DisplayName("the mean spacing of evenly spaced ids is the spacing")
  void evenSpacing() {
    assertEquals(0.01, DensityTest.meanSpacing(evenIds(0.2, 0.01, 25)), 1e-9);
  }

  @Test
  @DisplayName("an arc that crosses the zero of the ring is measured clockwise")
  void arcAcrossZero() {
    assertEquals(0.01, DensityTest.meanSpacing(evenIds(0.95, 0.01, 11)), 1e-9);
  }

  @Test
  @DisplayName("a set that names the same id twice covers the whole ring: one over the number of distinct ids")
  void wholeRing() {
    List<Id> ids = new ArrayList<>(evenIds(0.0, 0.25, 4));
    ids.add(ids.get(0));
    assertEquals(0.25, DensityTest.meanSpacing(ids), 1e-9);
  }

  @Test
  @DisplayName("fewer than two ids have no spacing")
  void tooFew() {
    assertTrue(Double.isNaN(DensityTest.meanSpacing(evenIds(0.5, 0.01, 1))));
    assertTrue(Double.isNaN(DensityTest.meanSpacing(List.of())));
  }

  @Test
  @DisplayName("the test passes within the factor gamma on both sides, and fails beyond it")
  void bounds() {
    double own = 0.01;
    assertEquals(DensityTest.Verdict.PASSED, DensityTest.check(0.01, own, 2.0));
    assertEquals(DensityTest.Verdict.PASSED, DensityTest.check(0.0199, own, 2.0));
    assertEquals(DensityTest.Verdict.PASSED, DensityTest.check(0.0051, own, 2.0));
    assertEquals(DensityTest.Verdict.TOO_SPARSE, DensityTest.check(0.0201, own, 2.0));
    assertEquals(DensityTest.Verdict.TOO_DENSE, DensityTest.check(0.0049, own, 2.0));
  }

  @Test
  @DisplayName("a spacing that cannot be measured does not fail the test")
  void notMeasurable() {
    assertEquals(DensityTest.Verdict.PASSED, DensityTest.check(Double.NaN, 0.01, 2.0));
    assertEquals(DensityTest.Verdict.PASSED, DensityTest.check(0.01, Double.NaN, 2.0));
  }

  @Test
  @DisplayName("gamma must be above 1")
  void gammaAboveOne() {
    assertThrows(IllegalArgumentException.class, () -> DensityTest.check(0.01, 0.01, 1.0));
  }

  @Test
  @DisplayName("a leaf set of colluders only, five times sparser than the ring, fails")
  void colluderLeafSetIsTooSparse() {
    double honest = DensityTest.meanSpacing(evenIds(0.3, 1.0 / 1000, 25));
    double colluders = DensityTest.meanSpacing(evenIds(0.3, 5.0 / 1000, 25));
    assertEquals(DensityTest.Verdict.TOO_SPARSE, DensityTest.check(colluders, honest, 2.0));
  }
}
