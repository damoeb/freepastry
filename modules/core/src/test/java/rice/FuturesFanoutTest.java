package rice;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.selector.SelectorLoop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Characterises {@link Futures#collect} and {@link Futures#quorum}, the fan-outs of replica requests: each test
 * lists the events (one operation completes) and asserts after which event the fan-out delivers, what, how often,
 * and on which thread.
 */
public class FuturesFanoutTest {

  /** One sub-operation completes: with a value, or with an exception if {@code outcome} is one. */
  record Event(int index, Object outcome) {
  }

  /** What one side delivered, and after which event. */
  static final class Delivery {
    Object result;
    Exception failure;
    int afterEvent = -1;
    int deliveries;
    boolean onSelector;

    void result(Object value, int event, boolean isSelectorThread) {
      result = value;
      afterEvent = event;
      deliveries++;
      onSelector = isSelectorThread;
    }

    void failure(Exception exception, int event, boolean isSelectorThread) {
      failure = exception;
      afterEvent = event;
      deliveries++;
      onSelector = isSelectorThread;
    }
  }

  /** The PAST insert rule: done once half of the replicas stored the object, failed once that can't happen. */
  static final double THRESHOLD = 0.5;

  static boolean quorumReached(boolean[] haveResult, Object[] result) throws Exception {
    int successes = 0;
    for (int i = 0; i < haveResult.length; i++) {
      if (haveResult[i] && Boolean.TRUE.equals(result[i])) successes++;
    }
    if (successes >= THRESHOLD * haveResult.length) return true;
    for (boolean have : haveResult) {
      if (!have) return false;
    }
    throw new IOException("only " + successes + " successes");
  }

  static Boolean[] successes(Object[] result) {
    Boolean[] successes = new Boolean[result.length];
    for (int i = 0; i < result.length; i++) {
      successes[i] = (result[i] == null) || Boolean.TRUE.equals(result[i]);
    }
    return successes;
  }

  /** The outcomes as an Object[]: the value, or the exception. */
  static Object[] asResultArray(List<Outcome<Object>> outcomes) {
    Object[] result = new Object[outcomes.size()];
    for (int i = 0; i < result.length; i++) {
      Outcome<Object> outcome = outcomes.get(i);
      if (outcome == null) continue;
      result[i] = switch (outcome) {
        case Outcome.Success<Object> success -> success.value();
        case Outcome.Failure<Object> failure -> failure.cause();
      };
    }
    return result;
  }

  static boolean[] arrived(List<Outcome<Object>> outcomes) {
    boolean[] arrived = new boolean[outcomes.size()];
    for (int i = 0; i < arrived.length; i++) arrived[i] = outcomes.get(i) != null;
    return arrived;
  }

  /**
   * Runs the events through futures, on the calling thread.
   *
   * @param withQuorum use the PAST insert rule instead of waiting for all
   * @return what the fan-out delivered
   */
  static Delivery run(int operationCount, List<Event> events, boolean withQuorum, BooleanSupplier isSelectorThread) {
    final Delivery delivery = new Delivery();
    final int[] currentEvent = {-1};

    List<CompletableFuture<Object>> operations = new ArrayList<CompletableFuture<Object>>();
    for (int i = 0; i < operationCount; i++) operations.add(new CompletableFuture<Object>());
    CompletableFuture<?> fanout = withQuorum
        ? Futures.<Object, Boolean[]>quorum(operations,
            outcomes -> quorumReached(arrived(outcomes), asResultArray(outcomes)),
            outcomes -> successes(asResultArray(outcomes)))
        : Futures.<Object>collect(operations).thenApply(FuturesFanoutTest::asResultArray);
    var _ = fanout.whenComplete((value, throwable) -> {
      if (throwable == null) {
        delivery.result(value, currentEvent[0], isSelectorThread.getAsBoolean());
      } else {
        delivery.failure((Exception) Futures.unwrap(throwable), currentEvent[0], isSelectorThread.getAsBoolean());
      }
    });

    for (int i = 0; i < events.size(); i++) {
      currentEvent[0] = i;
      Event event = events.get(i);
      if (event.outcome() instanceof Exception exception) {
        operations.get(event.index()).completeExceptionally(exception);
      } else {
        operations.get(event.index()).complete(event.outcome());
      }
    }
    return delivery;
  }

  @Test
  void collectWaitsForAllAndKeepsTheOrderOfTheOperations() {
    Delivery delivery = run(3, List.of(new Event(2, "c"), new Event(0, "a"), new Event(1, "b")), false, ON_TEST_THREAD);
    assertEquals(2, delivery.afterEvent);
    assertTrue(Arrays.equals(new Object[] {"a", "b", "c"}, (Object[]) delivery.result));
  }

  @Test
  void collectKeepsFailuresAsEntries() {
    IOException failure = new IOException("replica down");
    Delivery delivery = run(3, List.of(new Event(0, "a"), new Event(1, failure), new Event(2, "c")), false, ON_TEST_THREAD);
    assertSame(failure, ((Object[]) delivery.result)[1]);
  }

  @Test
  void collectIgnoresASecondOutcomeOfTheSameOperation() {
    Delivery delivery = run(2, List.of(new Event(0, "a"), new Event(0, "again"), new Event(1, "b")), false, ON_TEST_THREAD);
    assertTrue(Arrays.equals(new Object[] {"a", "b"}, (Object[]) delivery.result));
  }

  @Test
  void collectKeepsNullValues() {
    List<Outcome<String>> outcomes = Futures.<String>collect(List.of(CompletableFuture.<String>completedFuture(null))).join();
    assertEquals(List.of(new Outcome.Success<String>(null)), outcomes);
  }

  @Test
  void quorumCompletesEarlyOnceEnoughSucceeded() {
    Delivery delivery = run(4, List.of(new Event(3, true), new Event(1, new IOException("down")), new Event(0, true),
        new Event(2, true)), true, ON_TEST_THREAD);
    assertEquals(2, delivery.afterEvent, "done after the second success");
    assertEquals(1, delivery.deliveries, "the late outcome is ignored");
    // a missing outcome counts as success, a failure as no success
    assertTrue(Arrays.equals(new Boolean[] {true, false, true, true}, (Boolean[]) delivery.result));
  }

  @Test
  void quorumFailsWithTheExceptionOfTheCheck() {
    Delivery delivery = run(3, List.of(new Event(0, false), new Event(1, new IOException("down")), new Event(2, true)),
        true, ON_TEST_THREAD);
    assertEquals(IOException.class, delivery.failure.getClass());
    assertEquals("only 1 successes", delivery.failure.getMessage());
  }

  @Test
  void bothDeliverOnTheSelectorThreadWhenTheOperationsCompleteThere() throws Exception {
    Environment environment = new Environment();
    try {
      SelectorLoop selector = environment.getSelectorManager();
      CompletableFuture<Delivery> ran = new CompletableFuture<Delivery>();
      selector.invoke(() -> ran.complete(run(2, List.of(new Event(1, "b"), new Event(0, "a")), false, selector::isSelectorThread)));
      Delivery delivery = ran.get(5, TimeUnit.SECONDS);
        assertTrue(delivery.onSelector);
    } finally {
      environment.destroy();
    }
  }

  @Test
  void anEmptyCollectCompletesAtOnce() {
    Delivery delivery = run(0, List.of(), false, ON_TEST_THREAD);
    assertEquals(1, delivery.deliveries, "collect() of nothing completes at once");
    assertEquals(0, ((Object[]) delivery.result).length);
  }

  @Test
  void anEmptyQuorumAsksTheCheckOnce() {
    CompletableFuture<String> decided = Futures.<String, String>quorum(List.of(), outcomes -> true, outcomes -> "decided");
    assertEquals("decided", decided.join());
    CompletableFuture<String> pending = Futures.<String, String>quorum(List.of(), outcomes -> false, outcomes -> "never");
    assertFalse(pending.isDone());
  }

  /** For the tests that run on the test thread: nothing runs on a selector there. */
  static final BooleanSupplier ON_TEST_THREAD = () -> false;
}
