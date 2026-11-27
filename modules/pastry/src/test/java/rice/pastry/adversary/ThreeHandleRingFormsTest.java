package rice.pastry.adversary;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * With three handles per routing-table slot, every node of a 1000-node ring becomes ready. Seed 4 used to leave 973 of
 * them not ready: the proximity neighbour selection of a joiner measured the same handle for every candidate, so its
 * choice among a row's handles was arbitrary and its walk through route rows could go round in a circle for ever
 * (about 4.9 million route row requests in the run).
 */
@Tag("adversary")
class ThreeHandleRingFormsTest {

  @Test
  @DisplayName("a 1000-node ring with 3 handles per slot forms: no node is left not ready, every late joiner converges")
  void thousandNodeRingForms() throws Exception {
    RunMetrics metrics = AdversarialRing.run(AdversarialRingSmokeTest.smokeCell().nodes(1000).seed(4).build());

    assertEquals(0, metrics.notReadyAtAttackStart(), metrics.toJsonLine());
    assertEquals(1.0, metrics.convergedJoinerFraction(), metrics.toJsonLine());
    assertEquals(1.0, metrics.lookupSuccess(), metrics.toJsonLine());
  }
}
