/*
 * Created on Jul 6, 2005
 */
package rice.tutorial.lesson0a;

import java.util.concurrent.CompletableFuture;

import rice.Futures;
import rice.environment.Environment;
import rice.p2p.commonapi.Id;
import rice.p2p.past.Past;
import rice.p2p.past.PastContent;

/**
 * Lesson 0.a: an asynchronous call returns a {@link CompletableFuture}.
 * <p>
 * The call returns at once; the future completes later, on the selector thread, with the result or the exception.
 * Register what should happen then with the methods without {@code Async} ({@code thenApply},
 * {@code thenCompose}, {@code whenComplete}, {@code handle}): they run on the thread that completes the future.
 * End the chain with {@link Futures#reportUnhandled}, so that an exception thrown in your code still reaches the
 * environment's {@code ExceptionStrategy}. Never block on the selector thread waiting for a future; a thread of
 * your own (such as {@code main}) waits with {@link Futures#await}.
 *
 * @author Jeff Hoye
 */
public class TestFuture {

  public static void main(String[] args) {
    Environment env = null; // generated elsewhere
    Past past = null; // generated elsewhere
    Id id = null; // generated elsewhere

    // make the call; it returns at once
    CompletableFuture<PastContent> lookup = past.lookup(id);

    // say what happens when the result (or the error) arrives
    Futures.reportUnhandled(lookup.whenComplete((pastContent, failure) -> {
      if (failure != null) {
        // dependent stages wrap the failure in a CompletionException; unwrap it before you look at it
        System.out.println("There was an error: " + Futures.unwrap(failure));
      } else {
        System.out.println("Received a " + pastContent);
      }
    }), env);
  }
}
