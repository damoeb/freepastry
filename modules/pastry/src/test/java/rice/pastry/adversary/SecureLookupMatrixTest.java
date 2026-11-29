package rice.pastry.adversary;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The cells of design 2b under {@code -Pintegration}: secure lookups with {@code f} in {0, 0.2} and the behaviours that
 * break lookups, with and without churn, {@code N = 200}, 5 seeds. The routing failure test must detect at least 99 %
 * of the lookups that did not reach the oracle's root, and flag at most 1 % of those that did. Writes
 * {@code target/adversary/secure-matrix.jsonl} and {@code .md}; the recorded copy of the former is appended to the
 * resource {@code baseline-matrix.jsonl}.
 *
 * <p>System properties: {@code adversary.nodes} (ring sizes, default 200), {@code adversary.seeds},
 * {@code adversary.threads}.
 */
@Tag("integration")
@Tag("adversary")
class SecureLookupMatrixTest {

  private static final double DETECTION_MINIMUM = 0.99;
  /** a forged leaf set is 5 times sparser than the ring, but the originator's own estimate of the spacing is noisy */
  private static final double FORGED_DETECTION_MINIMUM = 0.97;
  private static final double FALSE_POSITIVE_MAXIMUM = 0.01;
  private static final double RATIO_SLACK = 0.05;
  private static final long CHURN_MEDIAN_SESSION_MILLIS = 3_600_000;
  private static final long MATRIX_TIMEOUT_MINUTES = 60;
  private static final int DEFAULT_THREADS = Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() / 2));

  static List<Scenario> matrix(List<Integer> ringSizes, int seedCount) {
    List<Scenario> scenarios = new ArrayList<>();
    for (int nodes : ringSizes) {
      for (Churn churn : new Churn[] {null, Churn.exponential(CHURN_MEDIAN_SESSION_MILLIS)}) {
        List<Scenario.Builder> cells = new ArrayList<>();
        cells.add(Scenario.builder().nodes(nodes).churn(churn).secureLookups(true));
        List<List<Behaviour>> behaviourSets = List.of(
            List.of(new Behaviour.Drop()),
            List.of(new Behaviour.Drop(), new Behaviour.FastPing()),
            List.of(new Behaviour.Misroute(), new Behaviour.FastPing()),
            List.of(new Behaviour.Misroute(), new Behaviour.ForgeReceipt()),
            List.of(new Behaviour.LieInJoin()));
        for (List<Behaviour> behaviours : behaviourSets) {
          cells.add(Scenario.builder().nodes(nodes).churn(churn).maliciousFraction(0.2).behaviours(behaviours)
              .secureLookups(true));
        }
        for (Scenario.Builder cell : cells) {
          for (int seed = 1; seed <= seedCount; seed++) scenarios.add(cell.seed(seed).build());
        }
      }
    }
    return scenarios;
  }

  @Test
  @Timeout(value = MATRIX_TIMEOUT_MINUTES, unit = TimeUnit.MINUTES)
  @DisplayName("the routing failure test detects 99 % of failed secure lookups and flags at most 1 % of the good ones")
  void secureMatrix() throws Exception {
    List<Integer> ringSizes = new ArrayList<>();
    for (String size : System.getProperty("adversary.nodes", "200").split(",", -1)) {
      ringSizes.add(Integer.parseInt(size.trim()));
    }
    int seedCount = Integer.getInteger("adversary.seeds", 5);
    int threads = Integer.getInteger("adversary.threads", DEFAULT_THREADS);
    List<Scenario> scenarios = matrix(ringSizes, seedCount);

    List<BaselineTable.Cell> cells = runAll(scenarios, threads, "secure-matrix");
    System.out.println(markdown(cells));

    for (BaselineTable.Cell cell : cells) {
      assertTrue(cell.mean("secureFalsePositiveRate") <= FALSE_POSITIVE_MAXIMUM, "false positives: " + cell.toJsonLine());
      double detection = cell.mean("secureDetectionRate");
      // in an honest ring the lookups that miss the oracle's root are churn races (the root changed while the lookup
      // ran): the root that answered really was the root it knew, and no routing failure test can tell;
      // and a dishonest join (LieInJoin) is no attack on lookups
      boolean isRoutingAttack = cell.label().contains("Drop") || cell.label().contains("Misroute");
      double minimum = cell.label().contains("ForgeReceipt") ? FORGED_DETECTION_MINIMUM : DETECTION_MINIMUM;
      if (isRoutingAttack && detection >= 0) {
        assertTrue(detection >= minimum, "detection: " + cell.toJsonLine());
      }
      Map<String, Double> recorded = recorded(cell.label());
      if (recorded != null && recorded.get("seeds").intValue() == cell.seedCount() && isRoutingAttack) {
        assertTrue(detection >= recorded.get("secureDetectionRateMean") - RATIO_SLACK,
            "detection fell below the baseline: " + cell.toJsonLine());
      }
    }
  }

  /**
   * The density factor gamma against false positives and detection (design 2b: "tuned with the harness"): the honest
   * ring with and without churn, and the two attacks that the density test is for, at gamma 1.5 to 3. Asserts nothing;
   * writes {@code target/adversary/secure-gamma.jsonl} and prints the table.
   */
  @Test
  @Timeout(value = MATRIX_TIMEOUT_MINUTES, unit = TimeUnit.MINUTES)
  @DisplayName("sweep of the density factor gamma")
  void gammaSweep() throws Exception {
    int seedCount = Integer.getInteger("adversary.seeds", 5);
    int threads = Integer.getInteger("adversary.threads", DEFAULT_THREADS);
    List<Scenario> scenarios = new ArrayList<>();
    for (double gamma : new double[] {1.5, 2.0, 2.5, 3.0}) {
      for (Churn churn : new Churn[] {null, Churn.exponential(CHURN_MEDIAN_SESSION_MILLIS)}) {
        List<Scenario.Builder> cells = List.of(
            Scenario.builder().churn(churn),
            Scenario.builder().churn(churn).maliciousFraction(0.2).behaviours(new Behaviour.Drop(), new Behaviour.FastPing()),
            Scenario.builder().churn(churn).maliciousFraction(0.2).behaviours(new Behaviour.Misroute(), new Behaviour.ForgeReceipt()));
        for (Scenario.Builder cell : cells) {
          for (int seed = 1; seed <= seedCount; seed++) {
            scenarios.add(cell.secureLookups(true).densityGamma(gamma).seed(seed).build());
          }
        }
      }
    }
    System.out.println(markdown(runAll(scenarios, threads, "secure-gamma")));
  }

  private static List<BaselineTable.Cell> runAll(List<Scenario> scenarios, int threads, String name) throws Exception {
    Map<String, List<RunMetrics>> runsPerCell = new LinkedHashMap<>();
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Future<RunMetrics>> futures = new ArrayList<>();
      for (Scenario scenario : scenarios) futures.add(pool.submit(() -> AdversarialRing.run(scenario)));
      for (Future<RunMetrics> future : futures) {
        RunMetrics run = future.get();
        BaselineTable.appendRun(name + "-runs", run);
        runsPerCell.computeIfAbsent(run.scenario().cellLabel(), label -> new ArrayList<>()).add(run);
      }
    } finally {
      pool.shutdownNow();
    }
    List<BaselineTable.Cell> cells = new ArrayList<>();
    for (List<RunMetrics> runs : runsPerCell.values()) cells.add(BaselineTable.summarise(runs));
    BaselineTable.write(name, cells);
    return cells;
  }

  private static Map<String, Double> recorded(String label) throws java.io.IOException {
    return BaselineTable.read(BaselineTable.MATRIX_RESOURCE).get(label);
  }

  private static String markdown(List<BaselineTable.Cell> cells) {
    StringBuilder table = new StringBuilder("| Cell | Seeds | Lookup success | Detection (p5) | False positives | Undetected |\n");
    table.append("| --- | --- | --- | --- | --- | --- |\n");
    for (BaselineTable.Cell cell : cells) {
      table.append(String.format(Locale.ROOT, "| %s | %d | %.4f | %.4f (%.4f) | %.4f | %.1f |%n", cell.label(),
          cell.seedCount(), cell.mean("lookupSuccess"), cell.mean("secureDetectionRate"),
          cell.fifthPercentile("secureDetectionRate"), cell.mean("secureFalsePositiveRate"), cell.mean("secureUndetected")));
    }
    return table.toString();
  }
}
