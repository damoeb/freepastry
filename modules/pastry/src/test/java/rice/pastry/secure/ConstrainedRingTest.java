package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.NodeHandleSet;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.direct.DirectNodeHandle;
import rice.pastry.direct.DirectPastryNodeFactory;
import rice.pastry.direct.EuclideanNetwork;
import rice.pastry.standard.RandomNodeIdFactory;

/**
 * The constrained routing table and redundant routing (design 2c, 2d) in a direct-simulator ring of 40 nodes, larger than
 * a leaf set: the tables fill with the node closest to each point, redundant copies reach the root through them, and the
 * replica set of a key is the oracle's.
 */
class ConstrainedRingTest {

  private static final int NODES = 40;
  private static final long WAIT_SECONDS = 30;
  private static final int REPLICAS = 4;
  private static final long FILL_SIMULATED_MILLIS = TimeUnit.HOURS.toMillis(3);
  private static final long FILL_WALL_SECONDS = 600;

  private Environment env;
  private final List<PastryNode> nodes = new ArrayList<>();

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private void buildRing(boolean hasConstrainedTable) throws Exception {
    env = Environment.directEnvironment(11);
    env.getParameters().setBoolean("pastry_secure_routing", true);
    env.getParameters().setBoolean("pastry_secure_crt", hasConstrainedTable);
    env.getParameters().setLong("pastry_secure_crt_start_delay_millis", 1000);
    env.getParameters().setDouble("pastry_secure_crt_fill_rate_per_second", 20);
    // the early nodes filled their tables while the ring was still forming: a quick refresh follows the ring
    env.getParameters().setLong("pastry_secure_crt_refresh_millis", 5000);
    env.getParameters().setDouble("pastry_secure_crt_refresh_fraction", 1.0);
    env.getParameters().setLong("pastry_secure_crt_sweep_millis", 5000);
    // a lookup whose next hop is suspected is rerouted, which takes seconds of simulated time: allow for it
    env.getParameters().setLong("pastry_secure_receipt_timeout_millis", 60000);
    // a copy that gets no receipt waits that long, and the statements after it wait that long again
    env.getParameters().setLong("pastry_secure_lookup_timeout_millis", 150000);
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

  private List<Id> oracleClosest(Id key, int count) {
    return nodes.stream().map(PastryNode::getNodeId).sorted(Comparator.comparing((Id id) -> id.distance(key))).limit(count)
        .toList();
  }

  /** the slots of the populated rows whose entry is not the closest node to the slot's point, over all nodes */
  private int wrongOrMissingSlots() throws Exception {
    int wrong = 0;
    for (PastryNode node : nodes) {
      wrong += onSelector(node, () -> {
        ConstrainedRoutingTable table = node.getConstrainedRoutingTable();
        int count = 0;
        for (int significance = 0; significance < 2; significance++) {
          int row = table.rowCount() - 1 - significance;
          for (int column = 0; column < table.columnCount(); column++) {
            Id point = table.pointOf(row, column);
            if (point.equals(node.getNodeId())) continue;
            Id closest = oracleClosest(point, 2).stream().filter(id -> !id.equals(node.getNodeId())).findFirst().orElseThrow();
            boolean isSelfClosest = oracleClosest(point, 1).get(0).equals(node.getNodeId());
            NodeHandle entry = table.get(row, column);
            if (isSelfClosest) continue;
            if (entry == null || !entry.getNodeId().equals(closest)) count++;
          }
        }
        return count;
      });
    }
    return wrong;
  }

  @Test
  @DisplayName("every constrained table fills its top two rows with the node closest to each slot's point")
  void tablesFillWithTheClosestNodes() throws Exception {
    buildRing(true);

    awaitFilledTables();

  }

  /**
   * The tables fill in simulated time, which runs as fast as the selector thread gets CPU: a ring took 11 to 58
   * simulated minutes to converge in 5 measured runs (about 3 s of wall time unloaded, over 50 s at a load average of
   * 140). So the wait is bounded in simulated time, and the wall clock only guards against a hang.
   */
  private void awaitFilledTables() throws Exception {
    long deadlineMillis = env.getTimeSource().currentTimeMillis() + FILL_SIMULATED_MILLIS;
    long wallDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(FILL_WALL_SECONDS);
    int wrong = wrongOrMissingSlots();
    while (wrong > 0 && env.getTimeSource().currentTimeMillis() < deadlineMillis && System.nanoTime() < wallDeadlineNanos) {
      Thread.sleep(100);
      wrong = wrongOrMissingSlots();
    }
    assertEquals(0, wrong, "slots of the top two rows that are empty or not the closest node, over " + NODES + " nodes");
  }

  @Test
  @DisplayName("a redundant copy handed to a leaf set neighbour reaches the true root, which proves itself by its receipt")
  void redundantCopiesReachTheRoot() throws Exception {
    buildRing(true);
    awaitFilledTables();

    for (int i = 0; i < 10; i++) {
      Id key = Id.makeRandomId(env.getRandomSource());
      PastryNode origin = nodes.get(i);
      NodeHandle firstHop = nodes.get((i + 7) % NODES).getLocalHandle();
      CompletableFuture<rice.pastry.secure.LookupVerdict> verdict = onSelector(origin,
          () -> origin.getSecureRouting().lookupRoot(key, firstHop, true));

      rice.pastry.secure.LookupVerdict result = verdict.get(WAIT_SECONDS, TimeUnit.SECONDS);

      assertEquals(RoutingFailureTest.Outcome.PASSED, result.outcome(), "copy " + i);
      assertEquals(oracleClosest(key, 1).get(0), result.root().getNodeId(), "copy " + i);
    }
  }

  @Test
  @DisplayName("the replica set of a key is the nodes closest to it, found through redundant copies")
  void replicaSetIsTheOraclesSet() throws Exception {
    buildRing(true);
    awaitFilledTables();

    for (int i = 0; i < 10; i++) {
      Id key = Id.makeRandomId(env.getRandomSource());
      PastryNode origin = nodes.get(i);
      CompletableFuture<NodeHandleSet> future = onSelector(origin,
          () -> endpointOf(origin, "replica-test").secureLookup().replicaSet(key, REPLICAS));

      NodeHandleSet set = future.get(WAIT_SECONDS, TimeUnit.SECONDS);

      List<Id> found = new ArrayList<>();
      for (int index = 0; index < set.size(); index++) found.add((Id) set.getHandle(index).getId());
      assertEquals(oracleClosest(key, REPLICAS), found, "replica set " + i);
    }
  }

  @Test
  @DisplayName("the root of a key is found by one secure lookup when its test passes")
  void rootOfAKey() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    PastryNode origin = nodes.get(3);

    CompletableFuture<rice.p2p.commonapi.NodeHandle> root = onSelector(origin,
        () -> endpointOf(origin, "root-test").secureLookup().root(key));

    assertEquals(oracleClosest(key, 1).get(0), root.get(WAIT_SECONDS, TimeUnit.SECONDS).getId());
  }

  @Test
  @DisplayName("without a constrained table the node routes no redundant copy through one, and a lookup still works")
  void withoutConstrainedTable() throws Exception {
    buildRing(false);

    assertTrue(nodes.stream().allMatch(node -> node.getConstrainedRoutingTable() == null));
    Id key = Id.makeRandomId(env.getRandomSource());
    PastryNode origin = nodes.get(5);
    CompletableFuture<NodeHandleSet> future = onSelector(origin,
        () -> endpointOf(origin, "plain-test").secureLookup().replicaSet(key, 2));

    assertEquals(oracleClosest(key, 2).get(0), future.get(WAIT_SECONDS, TimeUnit.SECONDS).getHandle(0).getId());
  }

  @Test
  @DisplayName("an endpoint of a node without secure routing has an unsupported secure lookup")
  void plainModeIsUnsupported() throws Exception {
    env = Environment.directEnvironment(5);
    env.getParameters().setBoolean("pastry_secure_routing", false);
    DirectPastryNodeFactory factory = new DirectPastryNodeFactory(new RandomNodeIdFactory(env),
        new EuclideanNetwork<DirectNodeHandle, RawMessage>(env), env);
    PastryNode node = factory.newNode();
    nodes.add(node);
    node.boot((Object) null);
    await(node::isReady, "the node is ready");
    assertNull(node.getSecureRouting());
    assertNull(node.getConstrainedRoutingTable());

    CompletableFuture<NodeHandleSet> future = onSelector(node,
        () -> endpointOf(node, "unsupported-test").secureLookup()
            .replicaSet(Id.makeRandomId(env.getRandomSource()), 1));

    ExecutionException failure = assertThrows(ExecutionException.class, () -> future.get(WAIT_SECONDS, TimeUnit.SECONDS));
    assertInstanceOf(UnsupportedOperationException.class, failure.getCause());
    assertNotNull(failure.getMessage());
  }

  private static rice.p2p.commonapi.Endpoint endpointOf(PastryNode node, String name) {
    return node.buildEndpoint(new rice.p2p.commonapi.Application() {
      @Override
      public void deliver(rice.p2p.commonapi.Id id, rice.p2p.commonapi.Message message) {}

      @Override
      public void update(rice.p2p.commonapi.NodeHandle handle, boolean joined) {}

      @Override
      public boolean forward(rice.p2p.commonapi.RouteMessage message) {
        return true;
      }
    }, name);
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
