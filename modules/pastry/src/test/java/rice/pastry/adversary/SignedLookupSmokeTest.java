package rice.pastry.adversary;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The {@link Behaviour.Modify} cells of the harness (design 6): N = 200, one seed, f = 0.2 nodes that alter the payload
 * of every lookup request they pass. Without {@code SendOptions.signed()} the root's application gets the altered
 * payload; with it, never: the endpoint of the root drops the envelope. The runs are recorded in
 * {@code baseline-signed-smoke.jsonl}.
 */
@Tag("adversary")
class SignedLookupSmokeTest {

  /** the resource of the recorded runs of these cells */
  static final String RESOURCE = "/rice/pastry/adversary/baseline-signed-smoke.jsonl";

  private static final double RATIO_SLACK = 0.05;

  private static Scenario.Builder cell() {
    return AdversarialRingSmokeTest.smokeCell();
  }

  @Test
  @DisplayName("P8: signed lookups in an honest ring are all delivered, and the envelope drops none")
  void signedLookupsInHonestRing() throws Exception {
    RunMetrics metrics = AdversarialRing.run(cell().signedLookups(true).build());
    BaselineTable.appendRun("signed-smoke", metrics);

    assertEquals(1.0, metrics.lookupSuccess(), metrics.toJsonLine());
    assertEquals(0, metrics.signedDropped(), metrics.toJsonLine());
    assertEquals(0, metrics.alteredDeliveries(), metrics.toJsonLine());
    assertTrue(metrics.signedDelivered() >= metrics.lookupsSent(), metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("gap, closed by SendOptions.signed(): without it, the root's application gets the altered payload")
  void unsignedLookupsDeliverAlteredPayload() throws Exception {
    RunMetrics metrics = AdversarialRing.run(cell().maliciousFraction(0.2).behaviours(new Behaviour.Modify()).build());
    BaselineTable.appendRun("signed-smoke", metrics);

    assertTrue(metrics.modifiedMessages() > 0, metrics.toJsonLine());
    assertTrue(metrics.alteredDeliveries() > 0, "the attack succeeds without the envelope: " + metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  @Test
  @DisplayName("P8: with signed(), the altered payload never reaches the root's application; the envelope drops and counts it")
  void signedLookupsNeverDeliverAlteredPayload() throws Exception {
    RunMetrics metrics = AdversarialRing.run(cell().maliciousFraction(0.2).behaviours(new Behaviour.Modify())
        .signedLookups(true).build());
    BaselineTable.appendRun("signed-smoke", metrics);

    assertTrue(metrics.modifiedMessages() > 0, metrics.toJsonLine());
    assertEquals(0, metrics.alteredDeliveries(), metrics.toJsonLine());
    assertTrue(metrics.signedDropped() > 0, metrics.toJsonLine());
    // an altered envelope is dropped once it is at its destination, so every drop is an alteration
    assertTrue(metrics.signedDropped() <= metrics.modifiedMessages(), metrics.toJsonLine());
    assertTrue(metrics.signedDelivered() > 0, metrics.toJsonLine());
    assertNotWorseThanBaseline(metrics);
  }

  private static void assertNotWorseThanBaseline(RunMetrics metrics) throws Exception {
    Map<String, Map<String, Double>> baseline = BaselineTable.read(RESOURCE);
    Map<String, Double> recorded = baseline.get(BaselineTable.runKey(metrics.scenario()));
    if (recorded == null) throw new AssertionError("no recorded baseline for " + BaselineTable.runKey(metrics.scenario()));
    assertTrue(metrics.deliveryRatio() >= recorded.get("deliveryRatio") - RATIO_SLACK, metrics.toJsonLine());
    assertTrue(metrics.lookupSuccess() >= recorded.get("lookupSuccess") - RATIO_SLACK, metrics.toJsonLine());
    assertTrue(metrics.alteredDeliveries() <= recorded.get("alteredDeliveries") * 1.5 + 5, metrics.toJsonLine());
  }
}
