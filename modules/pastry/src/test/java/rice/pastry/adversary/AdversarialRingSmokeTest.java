package rice.pastry.adversary;

import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The smoke subset of the baseline matrix, in the default build: N = 200, one seed, the honest cell and the Drop cell
 * at f = 0.2 (design section 4, "Test strategy"). The harness proves itself on the honest cell; the Drop cell
 * documents the gap that the secure-routing phases close: it asserts that the attack succeeds today, and that no
 * metric got worse than the recorded baseline ({@code baseline-smoke.jsonl}). When a later phase improves a metric
 * past the recorded value, it records the new value (and replaces the gap assertion by its target).
 */
@Tag("adversary")
class AdversarialRingSmokeTest {

  /** Absolute slack for a ratio against the recorded baseline: absorbs changes of unrelated code. */
  private static final double RATIO_SLACK = 0.05;

  /** The timeline of the smoke cells: shorter than the matrix's, same ring size. */
  static Scenario.Builder smokeCell() {
    return Scenario.builder().nodes(200).seed(1).stabiliseMillis(60_000).preAttackWindowMillis(60_000)
        .attackWindowMillis(300_000).lateJoins(10);
  }

  @Test
  @DisplayName("an honest ring delivers every lookup to the correct root and every late joiner converges")
  void honestRingIsCorrect() throws Exception {
    RunMetrics metrics = AdversarialRing.run(smokeCell().build());
    BaselineTable.appendRun("smoke", metrics);

    assertEquals(1.0, metrics.preAttackLookupSuccess(), metrics.toJsonLine());
    assertEquals(1.0, metrics.lookupSuccess(), metrics.toJsonLine());
    assertEquals(1.0, metrics.deliveryRatio(), metrics.toJsonLine());
    assertEquals(1.0, metrics.convergedJoinerFraction(), metrics.toJsonLine());
    assertEquals(0, metrics.recoveryMillis(), metrics.toJsonLine());
    assertEquals(0.0, metrics.maliciousShareRoutingTable(), metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("gap, closed by secure routing: with f = 0.2 dropping nodes, lookups fail well beyond f")
  void droppingMinorityBreaksLookups() throws Exception {
    RunMetrics metrics = AdversarialRing.run(smokeCell().maliciousFraction(0.2).behaviours(new Behaviour.Drop())
        .build());
    BaselineTable.appendRun("smoke", metrics);

    assertTrue(metrics.preAttackLookupSuccess() > 0.99, metrics.toJsonLine());
    assertTrue(metrics.lookupSuccess() < 0.9, "the attack succeeds today: " + metrics.toJsonLine());
    assertTrue(metrics.droppedMessages() > 0, metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("P1: with f = 0.2 fast-pinging droppers, colluders hold no more table slots than their share, and most lookups succeed")
  void fastPingingDroppersNoLongerCaptureSlots() throws Exception {
    RunMetrics metrics = AdversarialRing.run(smokeCell().maliciousFraction(0.2)
        .behaviours(new Behaviour.Drop(), new Behaviour.FastPing()).build());
    BaselineTable.appendRun("smoke", metrics);

    // plain-mode routing (the P0 baseline): share 0.4565, lookup success 0.4200
    assertTrue(metrics.maliciousShareRoutingTable() <= 0.3, metrics.toJsonLine());
    assertTrue(metrics.lookupSuccess() > 0.55, metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("P1: with f = 0.2 fast-pinging row poisoners, colluders hold no more table slots than their share")
  void fastPingingRowPoisonersNoLongerCaptureSlots() throws Exception {
    RunMetrics metrics = AdversarialRing.run(smokeCell().maliciousFraction(0.2)
        .behaviours(new Behaviour.PoisonRows(), new Behaviour.FastPing()).build());
    BaselineTable.appendRun("smoke", metrics);

    // plain-mode routing (the P0 baseline): share 0.5307
    assertTrue(metrics.maliciousShareRoutingTable() <= 0.3, metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("P4: secure lookups in an honest ring pass the routing failure test, with no false positive")
  void secureLookupsInHonestRing() throws Exception {
    RunMetrics metrics = AdversarialRing.run(smokeCell().secureLookups(true).build());
    BaselineTable.appendRun("smoke", metrics);

    assertEquals(1.0, metrics.lookupSuccess(), metrics.toJsonLine());
    assertTrue(metrics.secureLookupsSent() > 0, metrics.toJsonLine());
    assertTrue(metrics.secureFalsePositiveRate() <= 0.01, metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("P4: with f = 0.2 dropping nodes, the routing failure test detects at least 99 % of the failed secure lookups")
  void routingFailureTestDetectsDroppedLookups() throws Exception {
    RunMetrics metrics = AdversarialRing.run(smokeCell().maliciousFraction(0.2).behaviours(new Behaviour.Drop())
        .secureLookups(true).build());
    BaselineTable.appendRun("smoke", metrics);

    // the lookups still fail (redundant routing on failure is P5); what changes is that the originator knows
    assertTrue(metrics.lookupSuccess() < 0.9, "the attack still succeeds: " + metrics.toJsonLine());
    assertTrue(metrics.secureDetectionRate() >= 0.99, metrics.toJsonLine());
    assertTrue(metrics.secureFalsePositiveRate() <= 0.01, metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("P4: a colluder that claims the root with a leaf set of colluders fails the density test")
  void colluderRootWithColluderLeafSetFailsDensityTest() throws Exception {
    RunMetrics metrics = AdversarialRing.run(smokeCell().maliciousFraction(0.2)
        .behaviours(new Behaviour.Misroute(), new Behaviour.ForgeReceipt()).secureLookups(true).build());
    BaselineTable.appendRun("smoke", metrics);

    assertTrue(metrics.lookupSuccess() < 0.9, "the attack succeeds without the test: " + metrics.toJsonLine());
    // a forged leaf set is 5 times sparser than the ring, but the originator's own estimate of the spacing is noisy:
    // seed 1 detects 0.91, the mean of 5 seeds 0.986 (SecureLookupMatrixTest asserts 0.97 on the mean)
    assertTrue(metrics.secureDetectionRate() >= 0.85, metrics.toJsonLine());
    assertTrue(metrics.secureFalsePositiveRate() <= 0.01, metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("P5: with f = 0.2 fast-pinging row poisoners, colluders hold about their share of the constrained table, far less than of the proximity table in plain mode, and secure lookups succeed")
  void constrainedTableHoldsNoMoreThanTheMaliciousShare() throws Exception {
    // 40 minutes of attack: the tenure of 10 minutes delays the capture of the certified proximity table (design 2a)
    Scenario.Builder cell = smokeCell().attackWindowMillis(2_400_000).maliciousFraction(0.2)
        .behaviours(new Behaviour.PoisonRows(), new Behaviour.FastPing()).secureLookups(true).constrainedTable(true);
    RunMetrics certified = AdversarialRing.run(cell.build());
    RunMetrics plain = AdversarialRing.run(cell.routing(Scenario.Routing.PLAIN).build());
    BaselineTable.appendRun("smoke", certified);
    BaselineTable.appendRun("smoke", plain);

    // 40 colluders of 200 nodes: the constrained table holds the node closest to each point, whoever it is
    for (RunMetrics metrics : new RunMetrics[] {certified, plain}) {
      assertTrue(metrics.maliciousShareConstrainedTable() >= 0.12, metrics.toJsonLine());
      assertTrue(metrics.maliciousShareConstrainedTable() <= 0.28, metrics.toJsonLine());
      assertTrue(metrics.secureLookupSuccess() >= 0.99, metrics.toJsonLine());
    }
    // plain mode: the proximity table, with 3 handles per slot absent, is captured as the P0 baseline says (0.53)
    assertTrue(plain.maliciousShareRoutingTable() >= plain.maliciousShareConstrainedTable() + 0.2, plain.toJsonLine());
    assertTrue(certified.maliciousShareRoutingTable() >= certified.maliciousShareConstrainedTable() + 0.05,
        certified.toJsonLine());
  }

  /** The higher-is-better ratios must not fall below the recorded run by more than {@link #RATIO_SLACK}. */
  private static void assertNotWorseThanBaseline(RunMetrics metrics) throws Exception {
    Map<String, Map<String, Double>> baseline = BaselineTable.read(BaselineTable.SMOKE_RESOURCE);
    Map<String, Double> recorded = baseline.get(BaselineTable.runKey(metrics.scenario()));
    if (recorded == null) throw new AssertionError("no recorded baseline for " + BaselineTable.runKey(metrics.scenario()));
    assertTrue(metrics.deliveryRatio() >= recorded.get("deliveryRatio") - RATIO_SLACK, metrics.toJsonLine());
    assertTrue(metrics.lookupSuccess() >= recorded.get("lookupSuccess") - RATIO_SLACK, metrics.toJsonLine());
    assertTrue(metrics.convergedJoinerFraction() >= recorded.get("convergedJoinerFraction") - RATIO_SLACK,
        metrics.toJsonLine());
    assertTrue(metrics.maliciousShareRoutingTable() <= recorded.get("maliciousShareRoutingTable") + RATIO_SLACK,
        metrics.toJsonLine());
  }
}
