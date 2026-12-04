package rice.pastry.secure;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import rice.environment.params.Parameters;
import rice.pastry.Id;

/**
 * Accepts a signed operation once (design 6): {@code |now - timestamp| <= windowMillis} and {@code (origin, nonce)}
 * not seen within the window.
 *
 * <p>Memory is bounded: the least recently used origin is forgotten beyond {@code maxOrigins}, and an origin keeps at
 * most {@code maxNoncesPerOrigin} nonces. Over that cap the oldest nonce (in order of arrival) is dropped and its
 * timestamp becomes the origin's floor: a message with a timestamp at or below the floor is refused as stale, because it
 * might be a replay of a nonce that was forgotten. A nonce whose timestamp is outside the window needs no memory: a
 * replay of it is stale anyway.
 *
 * <p>An origin that was forgotten (least recently used) can have a replay accepted within the window; that is the
 * price of the bound, and what {@code maxOrigins} is sized for.
 *
 * <p>Thread-safe.
 */
public final class ReplayWindow {

  /** The answer for one signed operation. */
  public enum Verdict {
    /** new: the operation is remembered, and may be carried out */
    ACCEPTED,
    /** its timestamp is outside the window (too old, or too far in the future), or below the origin's floor */
    STALE,
    /** the (origin, nonce) was already accepted within the window */
    DUPLICATE
  }

  /** what is remembered of one origin */
  private static final class OriginState {
    /** nonce to timestamp, in order of arrival */
    final Map<Long, Long> timestampByNonce = new LinkedHashMap<>();
    /** the largest timestamp of a nonce that was dropped for lack of room */
    long floorMillis = Long.MIN_VALUE;
  }

  private final long windowMillis;
  private final int maxNoncesPerOrigin;
  private final Map<Id, OriginState> origins;

  /**
   * @param windowMillis the half-width of the accepted time window, around the verifier's clock
   * @param maxOrigins how many origins to remember
   * @param maxNoncesPerOrigin how many nonces to remember per origin
   */
  public ReplayWindow(long windowMillis, int maxOrigins, int maxNoncesPerOrigin) {
    if (windowMillis <= 0) throw new IllegalArgumentException("pastry_replay_window_millis must be positive");
    if (maxOrigins <= 0) throw new IllegalArgumentException("pastry_replay_max_origins must be positive");
    if (maxNoncesPerOrigin <= 0) {
      throw new IllegalArgumentException("pastry_replay_max_nonces_per_origin must be positive");
    }
    this.windowMillis = windowMillis;
    this.maxNoncesPerOrigin = maxNoncesPerOrigin;
    this.origins = new LinkedHashMap<>(16, 0.75f, true) {
      @Override
      protected boolean removeEldestEntry(Map.Entry<Id, OriginState> eldest) {
        return size() > maxOrigins;
      }
    };
  }

  /**
   * @return the window of {@code pastry_replay_window_millis}, {@code pastry_replay_max_origins} and
   *     {@code pastry_replay_max_nonces_per_origin}
   */
  public static ReplayWindow fromParameters(Parameters parameters) {
    return new ReplayWindow(parameters.getLong("pastry_replay_window_millis"),
        parameters.getInt("pastry_replay_max_origins"), parameters.getInt("pastry_replay_max_nonces_per_origin"));
  }

  /** @return the half-width of the window */
  public long windowMillis() {
    return windowMillis;
  }

  /**
   * Checks an operation and, if it is {@link Verdict#ACCEPTED}, remembers it.
   *
   * @param origin who the operation is from (already authenticated by its signature)
   * @param nonce the nonce the origin chose for this operation
   * @param timestampMillis the time the origin gave the operation
   * @param nowMillis the verifier's clock
   */
  public synchronized Verdict check(Id origin, long nonce, long timestampMillis, long nowMillis) {
    if (isOutsideWindow(timestampMillis, nowMillis)) return Verdict.STALE;
    OriginState state = origins.get(origin);
    if (state == null) {
      state = new OriginState();
      origins.put(origin, state);
    }
    if (timestampMillis <= state.floorMillis) return Verdict.STALE;
    if (state.timestampByNonce.containsKey(nonce)) return Verdict.DUPLICATE;
    if (state.timestampByNonce.size() >= maxNoncesPerOrigin) makeRoom(state, nowMillis);
    state.timestampByNonce.put(nonce, timestampMillis);
    return Verdict.ACCEPTED;
  }

  /** @return how many origins are remembered */
  public synchronized int originCount() {
    return origins.size();
  }

  /** @return how many nonces are remembered for {@code origin} */
  public synchronized int nonceCount(Id origin) {
    OriginState state = origins.get(origin);
    return state == null ? 0 : state.timestampByNonce.size();
  }

  /** The distance is compared without subtracting the extremes of a long, which would overflow. */
  private boolean isOutsideWindow(long timestampMillis, long nowMillis) {
    if (timestampMillis <= nowMillis) return nowMillis - timestampMillis > windowMillis || nowMillis - timestampMillis < 0;
    return timestampMillis - nowMillis > windowMillis || timestampMillis - nowMillis < 0;
  }

  private void makeRoom(OriginState state, long nowMillis) {
    // a nonce outside the window needs no memory: a replay of it is stale
    state.timestampByNonce.values().removeIf(timestampMillis -> nowMillis - timestampMillis > windowMillis);
    Iterator<Map.Entry<Long, Long>> oldestFirst = state.timestampByNonce.entrySet().iterator();
    while (state.timestampByNonce.size() >= maxNoncesPerOrigin) {
      Map.Entry<Long, Long> oldest = oldestFirst.next();
      state.floorMillis = Math.max(state.floorMillis, oldest.getValue());
      oldestFirst.remove();
    }
  }
}
