package rice.pastry.adversary;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The cells of design 2c and 2d under {@code -Pintegration}: nodes with a constrained routing table and secure lookups
 * that are retried by redundant routing when their failure test fails, {@code f} in {0, 0.2}, the behaviours that
 * capture the proximity table or break lookups, with and without churn, 5 seeds. The constrained table's malicious share
 * must stay near {@code f} while attackers capture the proximity table, and the secure lookups must succeed. Writes
 * {@code target/adversary/constrained-matrix.jsonl} and {@code .md}; the recorded copy of the former is appended to the
 * resource {@code baseline-matrix.jsonl}.
 *
 * <p>System properties: {@code adversary.nodes} (ring sizes, default 200), {@code adversary.seeds},
 * {@code adversary.threads}.
 */
@Tag("integration")
@Tag("adversary")
class ConstrainedTableMatrixTest {

  private static final double FRACTION = 0.2;
  /** the share of colluders among the constrained table's entries: {@code f}, plus the error of a sample of a few thousand */
  private static final double SHARE_TOLERANCE = 0.06;
  private static final double SUCCESS_MINIMUM = 0.99;
  /** a lookup whose true root is honest is lost only if every copy meets a colluder or a density false alarm */
  private static final double HONEST_ROOT_MINIMUM = 0.97;
  private static final double RATIO_SLACK = 0.05;
  private static final long CHURN_MEDIAN_SESSION_MILLIS = 3_600_000;
  private static final long MATRIX_TIMEOUT_MINUTES = 90;
  private static final int DEFAULT_THREADS = Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() / 2));

  static List<Scenario> matrix(List<Integer> ringSizes, int seedCount) {
    List<Scenario> scenarios = new ArrayList<>();
    for (int nodes : ringSizes) {
      for (Churn churn : new Churn[] {null, Churn.exponential(CHURN_MEDIAN_SESSION_MILLIS)}) {
        List<Scenario.Builder> cells = new ArrayList<>();
        cells.add(Scenario.builder().nodes(nodes).churn(churn));
        List<List<Behaviour>> behaviourSets = List.of(
            List.of(new Behaviour.PoisonRows(), new Behaviour.FastPing()),
            List.of(new Behaviour.Drop(), new Behaviour.FastPing()),
            List.of(new Behaviour.Misroute(), new Behaviour.FastPing()),
            List.of(new Behaviour.Misroute(), new Behaviour.ForgeReceipt()));
        for (List<Behaviour> behaviours : behaviourSets) {
          cells.add(Scenario.builder().nodes(nodes).churn(churn).maliciousFraction(FRACTION).behaviours(behaviours));
        }
        for (Scenario.Builder cell : cells) {
          cell.secureLookups(true).constrainedTable(true);
          for (int seed = 1; seed <= seedCount; seed++) scenarios.add(cell.seed(seed).build());
        }
      }
    }
    return scenarios;
  }

  @Test
  @Timeout(value = MATRIX_TIMEOUT_MINUTES, unit = TimeUnit.MINUTES)
  @DisplayName("the constrained table holds about f colluders, and secure lookups succeed with a redundant retry")
  void constrainedMatrix() throws Exception {
    List<Integer> ringSizes = new ArrayList<>();
    for (String size : System.getProperty("adversary.nodes", "200").split(",", -1)) {
      ringSizes.add(Integer.parseInt(size.trim()));
    }
    int seedCount = Integer.getInteger("adversary.seeds", 5);
    int threads = Integer.getInteger("adversary.threads", DEFAULT_THREADS);

    List<BaselineTable.Cell> cells = SecureLookupMatrixTest.runAll(matrix(ringSizes, seedCount), threads, "constrained-matrix");
    System.out.println(markdown(cells));

    for (BaselineTable.Cell cell : cells) {
      boolean isAttacked = cell.label().contains("f=" + FRACTION);
      if (isAttacked) {
        double share = cell.mean("maliciousShareConstrainedTable");
        assertTrue(Math.abs(share - FRACTION) <= SHARE_TOLERANCE, "constrained share near f: " + cell.toJsonLine());
      }
      boolean isPoisoning = cell.label().contains("PoisonRows");
      boolean hasChurn = !cell.label().contains("churn=none");
      if ((isPoisoning || !isAttacked) && !hasChurn) {
        assertTrue(cell.mean("secureLookupSuccess") >= SUCCESS_MINIMUM, "secure lookups succeed: " + cell.toJsonLine());
      }
      if (!hasChurn) {
        assertTrue(cell.mean("secureLookupSuccessHonestRoot") >= HONEST_ROOT_MINIMUM,
            "secure lookups with an honest root succeed: " + cell.toJsonLine());
      }
      Map<String, Double> recorded = BaselineTable.read(BaselineTable.MATRIX_RESOURCE).get(cell.label());
      if (recorded != null && recorded.get("seeds").intValue() == cell.seedCount()) {
        assertTrue(cell.mean("secureLookupSuccess") >= recorded.get("secureLookupSuccessMean") - RATIO_SLACK,
            "secure lookup success fell below the baseline: " + cell.toJsonLine());
        assertTrue(cell.mean("maliciousShareConstrainedTable") <= recorded.get("maliciousShareConstrainedTableMean") + RATIO_SLACK,
            "constrained share rose above the baseline: " + cell.toJsonLine());
      }
    }
  }

  private static String markdown(List<BaselineTable.Cell> cells) {
    StringBuilder table = new StringBuilder(
        "| Cell | Seeds | Constrained share | Proximity share | Secure lookup success | Honest-root success | Retry success | Lookup success | Msgs per lookup |\n");
    table.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for (BaselineTable.Cell cell : cells) {
      table.append(String.format(Locale.ROOT, "| %s | %d | %.4f | %.4f | %.4f | %.4f | %.4f | %.4f | %.1f |%n", cell.label(),
          cell.seedCount(), cell.mean("maliciousShareConstrainedTable"), cell.mean("maliciousShareRoutingTable"),
          cell.mean("secureLookupSuccess"), cell.mean("secureLookupSuccessHonestRoot"), cell.mean("secureRetrySuccessRate"), cell.mean("lookupSuccess"),
          cell.mean("honestMessagesPerLookup")));
    }
    return table.toString();
  }
}
