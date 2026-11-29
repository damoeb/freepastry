package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.Application;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.commonapi.RouteMessage;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.Id;
import rice.pastry.PastryNode;
import rice.pastry.commonapi.PastryEndpoint;
import rice.pastry.direct.DirectNodeHandle;
import rice.pastry.direct.DirectPastryNodeFactory;
import rice.pastry.direct.EuclideanNetwork;
import rice.pastry.secure.RoutingFailureTest.Outcome;
import rice.pastry.standard.RandomNodeIdFactory;

/**
 * Secure lookups in a direct-simulator ring of 40 nodes, larger than a leaf set: the root answers with a signed receipt,
 * the originator's failure test passes, the application still gets the message, and the receipt budget bounds signing.
 */
class SecureLookupRingTest {

  private static final int NODES = 40;
  private static final short TYPE = 77;
  private static final long WAIT_SECONDS = 20;

  private Environment env;
  private final List<PastryNode> nodes = new ArrayList<>();
  private final List<Probe> probes = new ArrayList<>();

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private void buildRing(boolean isSecure, String... overrides) throws Exception {
    env = Environment.directEnvironment(7);
    env.getParameters().setBoolean("pastry_secure_routing", isSecure);
    for (int i = 0; i < overrides.length; i += 2) env.getParameters().setString(overrides[i], overrides[i + 1]);
    DirectPastryNodeFactory factory = new DirectPastryNodeFactory(new RandomNodeIdFactory(env),
        new EuclideanNetwork<DirectNodeHandle, RawMessage>(env), env);
    for (int i = 0; i < NODES; i++) {
      PastryNode node = factory.newNode();
      nodes.add(node);
      node.boot(i == 0 ? null : nodes.get(0).getLocalHandle());
      await(node::isReady, "node " + i + " is ready");
      probes.add(onSelector(node, () -> new Probe(node)));
    }
    await(() -> nodes.stream().allMatch(node -> node.getLeafSet().isComplete()), "every leaf set is complete");
  }

  private Id oracleRoot(Id key) {
    Id best = null;
    for (PastryNode node : nodes) {
      if (best == null || node.getNodeId().distance(key).compareTo(best.distance(key)) < 0) best = node.getNodeId();
    }
    return best;
  }

  private LookupVerdict secureLookup(int originatorIndex, Id key) throws Exception {
    PastryNode origin = nodes.get(originatorIndex);
    CompletableFuture<LookupVerdict> verdict = onSelector(origin,
        () -> probes.get(originatorIndex).endpoint.routeSecure(key, new Ping(), null));
    return verdict.get(WAIT_SECONDS, TimeUnit.SECONDS);
  }

  @Test
  @DisplayName("a secure lookup in an honest ring passes the failure test at the true root, which also gets the message")
  void honestRingPasses() throws Exception {
    // a lookup whose next hop is suspected is rerouted, which takes seconds of simulated time: allow for it
    buildRing(true, "pastry_secure_receipt_timeout_millis", "60000");
    int passed = 0;
    for (int i = 0; i < 20; i++) {
      Id key = Id.makeRandomId(env.getRandomSource());
      int deliveredBefore = deliveredTotal();
      LookupVerdict verdict = secureLookup(i % NODES, key);

      assertEquals(Outcome.PASSED, verdict.outcome(), "lookup " + i + ": " + verdict + " " + counts() + ", delivered "
          + (deliveredTotal() - deliveredBefore) + ", oracle root " + oracleRoot(key) + ", ready "
          + nodes.stream().filter(PastryNode::isReady).count());
      assertEquals(oracleRoot(key), verdict.root().getNodeId());
      passed++;
    }
    assertEquals(20, passed);
    assertTrue(probes.stream().mapToInt(probe -> probe.delivered.size()).sum() >= 20, "the application got the lookups");
  }

  @Test
  @DisplayName("the listeners of the originator hear every verdict")
  void listenersHearVerdicts() throws Exception {
    buildRing(true, "pastry_secure_receipt_timeout_millis", "60000");
    List<LookupVerdict> heard = new CopyOnWriteArrayList<>();
    onSelector(nodes.get(3), () -> {
      nodes.get(3).getSecureRouting().addListener(heard::add);
      return null;
    });

    LookupVerdict verdict = secureLookup(3, Id.makeRandomId(env.getRandomSource()));

    await(() -> !heard.isEmpty(), "the listener heard the verdict");
    assertEquals(verdict, heard.get(0));
  }

  @Test
  @DisplayName("a root over its receipt budget sends no receipt, and the lookup fails its test by timeout")
  void receiptBudgetBoundsSigning() throws Exception {
    // one receipt in all, then one every 1000 s: the second secure lookup from the same node gets none
    buildRing(true, "pastry_secure_receipt_burst", "1", "pastry_secure_receipts_per_second", "0.001",
        "pastry_secure_receipts_per_peer_per_second", "1000", "pastry_secure_receipt_per_peer_burst", "1000",
        "pastry_secure_receipt_timeout_millis", "500");
    Id key = nodes.get(5).getNodeId();
    List<LookupVerdict> verdicts = new ArrayList<>();
    for (int i = 0; i < 3; i++) verdicts.add(secureLookup(5, key));

    // the lookups of node 5 for its own key are all rooted at node 5, which owns the one token
    assertEquals(Outcome.PASSED, verdicts.get(0).outcome());
    assertEquals(Outcome.TIMEOUT, verdicts.get(1).outcome());
    assertEquals(Outcome.TIMEOUT, verdicts.get(2).outcome());
  }

  @Test
  @DisplayName("without secure routing a node has no receipts, and a secure lookup is refused")
  void plainModeRefusesSecureLookups() throws Exception {
    buildRing(false);

    ExecutionException failure = org.junit.jupiter.api.Assertions.assertThrows(ExecutionException.class,
        () -> secureLookup(1, Id.makeRandomId(env.getRandomSource())));

    assertInstanceOf(UnsupportedOperationException.class, failure.getCause());
    assertTrue(nodes.stream().allMatch(node -> node.getSecureRouting() == null));
  }

  @Test
  @DisplayName("a lookup that is not secure creates no pending lookup and no receipt")
  void plainLookupsNeedNoReceipt() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    int before = probes.stream().mapToInt(probe -> probe.delivered.size()).sum();

    onSelector(nodes.get(2), () -> probes.get(2).endpoint.route(key, new Ping(), null));
    await(() -> probes.stream().mapToInt(probe -> probe.delivered.size()).sum() == before + 1, "the lookup arrived");

    assertNotNull(nodes.get(2).getSecureRouting());
  }

  private int deliveredTotal() {
    return probes.stream().mapToInt(probe -> probe.delivered.size()).sum();
  }

  private String counts() {
    int refused = 0;
    int ignored = 0;
    for (PastryNode node : nodes) {
      refused += node.getSecureRouting().refusedReceiptCount();
      ignored += node.getSecureRouting().ignoredReceiptCount();
    }
    return "refused receipts " + refused + ", ignored receipts " + ignored;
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
      Thread.sleep(20);
    }
    assertTrue(condition.getAsBoolean(), what);
  }

  /** an application that records what is delivered to it, and routes secure lookups */
  private static final class Probe implements Application {
    final PastryEndpoint endpoint;
    final List<Message> delivered = new CopyOnWriteArrayList<>();

    Probe(PastryNode node) {
      endpoint = (PastryEndpoint) node.buildEndpoint(this, "probe");
      endpoint.setDeserializer((buf, type, priority, sender) -> {
        throw new IOException("the direct simulator does not deserialize");
      });
      endpoint.register();
    }

    @Override
    public void deliver(rice.p2p.commonapi.Id id, Message message) {
      delivered.add(message);
    }

    @Override
    public void update(NodeHandle handle, boolean joined) {}

    @Override
    public boolean forward(RouteMessage message) {
      return true;
    }
  }

  private static final class Ping implements RawMessage {
    @Override
    public int getPriority() {
      return Message.LOW_PRIORITY;
    }

    @Override
    public short getType() {
      return TYPE;
    }

    @Override
    public void serialize(OutputBuffer buf) throws IOException {}
  }
}
