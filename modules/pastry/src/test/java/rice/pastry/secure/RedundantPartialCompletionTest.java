package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.NodeHandleSet;
import rice.p2p.commonapi.SecureLookupFailedException;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.Id;
import rice.pastry.PastryNode;
import rice.pastry.direct.DirectNodeHandle;
import rice.pastry.direct.DirectPastryNodeFactory;
import rice.pastry.direct.EuclideanNetwork;
import rice.pastry.standard.RandomNodeIdFactory;

/**
 * A redundant lookup at its timeout (design 2d): the verified receipts that arrived are the result, and it fails only if
 * none did. A lost copy is a copy whose future never settles within the lookup timeout; the ring is real, so the other
 * copies get their receipts.
 */
class RedundantPartialCompletionTest {

  private static final int NODES = 12;
  private static final long WAIT_SECONDS = 30;
  private static final int REDUNDANCY = 4;
  private static final long RECEIPT_TIMEOUT_MILLIS = 60_000;
  /** shorter than the receipt timeout, so a lost copy is still outstanding when the lookup timer fires */
  private static final long LOOKUP_TIMEOUT_MILLIS = 20_000;

  private Environment env;
  private final List<PastryNode> nodes = new ArrayList<>();

  @BeforeEach
  void buildRing() throws Exception {
    env = Environment.directEnvironment(11);
    env.getParameters().setBoolean("pastry_secure_routing", true);
    env.getParameters().setBoolean("pastry_secure_crt", false);
    env.getParameters().setLong("pastry_secure_receipt_timeout_millis", RECEIPT_TIMEOUT_MILLIS);
    DirectPastryNodeFactory factory = new DirectPastryNodeFactory(new RandomNodeIdFactory(env),
        new EuclideanNetwork<DirectNodeHandle, RawMessage>(env), env);
    for (int i = 0; i < NODES; i++) {
      PastryNode node = factory.newNode();
      nodes.add(node);
      node.boot(i == 0 ? null : nodes.get(0).getLocalHandle());
      await(node::isReady, "node " + i + " is ready");
    }
    await(() -> nodes.stream().allMatch(node -> node.getLeafSet().isComplete()), "every leaf set is complete");
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private Id oracleClosest(Id key) {
    return nodes.stream().map(PastryNode::getNodeId).min(Comparator.comparing((Id id) -> id.distance(key))).orElseThrow();
  }

  /** a redundant lookup from node 0 in which the first {@code lostCopies} copies are lost on the way */
  private CompletableFuture<NodeHandleSet> lookupLosing(int lostCopies, Id key) throws Exception {
    PastryNode origin = nodes.get(0);
    return onSelector(origin, () -> {
      int[] sent = {0};
      RedundantRouting routing = new RedundantRouting(origin, origin.getSecureRouting(),
          new RedundantRouting.Config(REDUNDANCY, LOOKUP_TIMEOUT_MILLIS), (copyKey, firstHop) -> {
            if (sent[0]++ < lostCopies) return new CompletableFuture<>();
            return origin.getSecureRouting().lookupRoot(copyKey, firstHop, true);
          });
      return routing.replicaSet(key, 2);
    });
  }

  @Test
  @DisplayName("a lost copy does not fail the lookup: at the timeout the receipts that arrived are the result")
  void lostCopyDoesNotFailTheLookup() throws Exception {
    Id key = Id.makeRandomId(env.getRandomSource());

    NodeHandleSet set = lookupLosing(1, key).get(WAIT_SECONDS, TimeUnit.SECONDS);

    assertTrue(set.size() >= 1, "the set has the nodes that the answered copies found");
    assertEquals(oracleClosest(key), set.getHandle(0).getId());
  }

  @Test
  @DisplayName("when no copy gets a receipt the lookup still fails at the timeout")
  void noAnswerFailsTheLookup() throws Exception {
    Id key = Id.makeRandomId(env.getRandomSource());

    CompletableFuture<NodeHandleSet> future = lookupLosing(REDUNDANCY, key);

    ExecutionException failure = assertThrows(ExecutionException.class, () -> future.get(WAIT_SECONDS, TimeUnit.SECONDS));
    assertInstanceOf(SecureLookupFailedException.class, failure.getCause());
  }

  private <T> T onSelector(PastryNode node, Callable<T> task) throws Exception {
    CompletableFuture<T> result = new CompletableFuture<>();
    node.getEnvironment().getSelectorManager().invoke(() -> {
      try {
        result.complete(task.call());
      } catch (Exception | Error e) {
        result.completeExceptionally(e);
      }
    });
    return result.get(WAIT_SECONDS, TimeUnit.SECONDS);
  }

  private static void await(BooleanSupplier condition, String what) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(50);
    }
    assertTrue(condition.getAsBoolean(), what);
  }
}
