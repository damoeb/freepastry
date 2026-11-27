package rice.p2p.aggregation;

import java.util.concurrent.CompletableFuture;

import rice.Futures;

/**
 * Joins the two inserts of a non-aggregated object (object store and aggregate store): succeeds once both
 * succeeded, and fails with the first failure.
 */
final class InsertJoin {
  private static final int EXPECTED_RESULTS = 2;

  private final CompletableFuture<Boolean[]> joined = new CompletableFuture<Boolean[]>();
  private int succeeded = 0;

  private InsertJoin() {
  }

  /**
   * @return completed with {@code {true}} on the thread that completes the second insert, if both succeed; else
   *     failed with the failure of the insert that fails first
   */
  static CompletableFuture<Boolean[]> join(CompletableFuture<Boolean[]> first, CompletableFuture<Boolean[]> second) {
    InsertJoin join = new InsertJoin();
    var _ = first.whenComplete(join::receive);
    var _ = second.whenComplete(join::receive);
    return join.joined;
  }

  private void receive(Boolean[] results, Throwable failure) {
    if (failure != null) {
      joined.completeExceptionally(Futures.unwrap(failure));
      return;
    }
    boolean isComplete;
    synchronized (this) {
      succeeded++;
      isComplete = (succeeded == EXPECTED_RESULTS);
    }
    if (isComplete)
      joined.complete(new Boolean[] {Boolean.TRUE});
  }
}
