/*
 * Created on Jul 6, 2005
 */
package rice.tutorial.lesson0a;

import java.util.concurrent.CompletableFuture;

import rice.Continuation;
import rice.Futures;
import rice.environment.Environment;
import rice.pastry.NodeHandle;
import rice.pastry.NodeHandleFetcher;

/**
 * Lesson 0.a, continued: the network APIs (pastry, transport, peerreview, filetransfer) still take a
 * {@link Continuation}, which has {@code receiveResult} and {@code receiveException}, and return a
 * {@code Cancellable}. {@link Futures#call} turns such a call into a future, so the rest of your code looks the same
 * as for the data path; {@link Futures#forward} goes the other way.
 *
 * @author Jeff Hoye
 */
public class TestContinuation {

  public static void main(String[] args) {
    Environment env = null; // generated elsewhere
    NodeHandleFetcher fetcher = null; // generated elsewhere, such as a SocketPastryNodeFactory
    Object bootAddress = null; // generated elsewhere

    // the Continuation that Futures.call passes in completes the future, on the selector thread
    CompletableFuture<NodeHandle> handle = Futures.call((Continuation<NodeHandle, Exception> continuation) -> fetcher.getNodeHandle(bootAddress, continuation));

    Futures.reportUnhandled(handle.thenAccept(nodeHandle -> System.out.println("Received " + nodeHandle)), env);
  }
}
