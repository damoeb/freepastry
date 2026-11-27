package rice.p2p.aggregation;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.Futures;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

class InsertJoinTest {

  private final CompletableFuture<Boolean[]> first = new CompletableFuture<>();
  private final CompletableFuture<Boolean[]> second = new CompletableFuture<>();
  private final CompletableFuture<Boolean[]> testObj = InsertJoin.join(first, second);

  private Throwable failureOf(CompletableFuture<?> future) {
    return Futures.unwrap(future.handle((_, failure) -> failure).getNow(null));
  }

  @Test
  @DisplayName("succeeds once, after both inserts succeeded")
  void reportsSuccessAfterBoth() {
    first.complete(new Boolean[] {true});
    assertFalse(testObj.isDone());

    second.complete(new Boolean[] {true});

    assertArrayEquals(new Boolean[] {true}, testObj.getNow(null));
  }

  @Test
  @DisplayName("fails with the first failure, even if both inserts fail")
  void reportsTheFirstFailureOnly() {
    Exception failure = new Exception("first");

    first.completeExceptionally(failure);
    second.completeExceptionally(new Exception("second"));

    assertSame(failure, failureOf(testObj));
  }

  @Test
  @DisplayName("fails if one insert succeeded and the other failed")
  void reportsFailureAfterSuccess() {
    Exception failure = new Exception("failed");

    first.complete(new Boolean[] {true});
    second.completeExceptionally(failure);

    assertSame(failure, failureOf(testObj));
  }

  @Test
  @DisplayName("does not succeed if one insert failed before the other succeeded")
  void reportsNoSuccessAfterFailure() {
    Exception failure = new Exception("failed");

    first.completeExceptionally(failure);
    second.complete(new Boolean[] {true});

    assertSame(failure, failureOf(testObj));
  }
}
