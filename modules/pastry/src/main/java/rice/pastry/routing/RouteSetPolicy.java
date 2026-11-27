package rice.pastry.routing;

import static rice.environment.params.ConfigChecks.inRange;
import static rice.environment.params.ConfigChecks.requireNonNegative;

import rice.environment.params.Parameters;

/**
 * When a full {@link RouteSet} replaces a live entry by a closer newcomer (replacement hysteresis, design 2a): the
 * newcomer's proximity must be below {@code (1 - replaceMargin)} times the entry's, and the entry must have been in
 * the set for at least {@code minTenureMillis}. A dead entry is replaced at once, whatever the policy. Hysteresis slows
 * down a node that appears close (or forges its RTT) from pushing honest entries out, one replacement per tenure.
 *
 * @param replaceMargin {@code pastry_rt_replace_margin}: the fraction by which a newcomer must be closer, in [0, 1)
 * @param minTenureMillis {@code pastry_rt_min_tenure_millis}: how long an entry stays before it can be replaced
 */
public record RouteSetPolicy(double replaceMargin, long minTenureMillis) {

  /** Today's plain-mode rule: any closer newcomer replaces the farthest entry at once. */
  public static final RouteSetPolicy IMMEDIATE = new RouteSetPolicy(0, 0);

  public RouteSetPolicy {
    inRange("pastry_rt_replace_margin", replaceMargin, 0, 1);
    if (replaceMargin >= 1) throw new IllegalArgumentException("pastry_rt_replace_margin must be below 1: " + replaceMargin);
    requireNonNegative("pastry_rt_min_tenure_millis", minTenureMillis);
  }

  /**
   * @throws IllegalArgumentException if the margin is outside [0, 1) or the tenure is negative
   */
  public static RouteSetPolicy fromParameters(Parameters parameters) {
    return new RouteSetPolicy(parameters.getDouble("pastry_rt_replace_margin"),
        parameters.getLong("pastry_rt_min_tenure_millis"));
  }

  /** Whether a newcomer at {@code newcomerProximity} is closer by the margin than an entry at {@code entryProximity}. */
  boolean isCloserByMargin(int newcomerProximity, int entryProximity) {
    if (replaceMargin == 0) return newcomerProximity < entryProximity;
    return newcomerProximity < (1 - replaceMargin) * entryProximity;
  }
}
