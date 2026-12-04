package rice.pastry.standard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.environment.time.simulated.DirectTimeSource;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.direct.DirectNodeHandle;
import rice.pastry.direct.DirectPastryNodeFactory;
import rice.pastry.direct.EuclideanNetwork;
import rice.pastry.direct.GenericSimulatorListener;
import rice.pastry.direct.NetworkSimulator;
import rice.pastry.leafset.BroadcastLeafSet;
import rice.pastry.leafset.LeafSet;

/**
 * Pins how the leases of {@link PeriodicLeafSetProtocol} and the join protocol share the ready state: the node is
 * ready while both direct neighbours granted a lease, it is not ready once a lease lapsed, and the join protocol
 * does not probe the leaf set again because of that (only a stalled selector does).
 */
class PeriodicLeafSetLeaseTest {

  private static final long TIMEOUT_SECONDS = 10;

  private Environment env;
  private PastryNode local;
  private PeriodicLeafSetProtocol leafSetProtocol;
  private ConsistentJoinProtocol joinProtocol;
  private NodeHandle left;
  private NodeHandle right;
  private final CopyOnWriteArrayList<RawMessage> joinMessagesSent = new CopyOnWriteArrayList<>();

  @BeforeEach
  void setUp() throws Exception {
    env = Environment.directEnvironment(1);
    // the simulated clock jumps in these tests: a long loop time must not look like a stalled selector
    env.getParameters().setInt("pastry_protocol_consistentJoin_max_time_to_be_scheduled", Integer.MAX_VALUE);
    NetworkSimulator<DirectNodeHandle, RawMessage> simulator = new EuclideanNetwork<DirectNodeHandle, RawMessage>(env);
    DirectPastryNodeFactory factory = new DirectPastryNodeFactory(new RandomNodeIdFactory(env), simulator, env);
    local = factory.newNode();
    left = factory.newNode().getLocalHandle();
    right = factory.newNode().getLocalHandle();
    simulator.addSimulatorListener(new GenericSimulatorListener<DirectNodeHandle, RawMessage>() {
      @Override
      public void messageSent(RawMessage message, DirectNodeHandle from, DirectNodeHandle receiver, int delay) {
        if (message instanceof ConsistentJoinMessage) {
          joinMessagesSent.add(message);
        }
      }

      @Override
      public void messageReceived(RawMessage message, DirectNodeHandle from, DirectNodeHandle receiver) {}
    });
    onSelector(() -> {
      local.getLeafSet().put(left);
      local.getLeafSet().put(right);
      leafSetProtocol = new PeriodicLeafSetProtocol(local, local.getLocalHandle(), local.getLeafSet(), local.getRoutingTable());
      joinProtocol = new ConsistentJoinProtocol(local, local.getLocalHandle(), local.getRoutingTable(), local.getLeafSet(), leafSetProtocol);
      leafSetProtocol.start();
      return null;
    });
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  @Test
  @DisplayName("the lease protocol calls for ready while both neighbours leased, and for not ready when the leases lapsed")
  void leasesDecideTheReadyState() throws Exception {
    // one selector task: nothing else runs between the grants and the questions
    List<Boolean> isReadyAfterEachStep = onSelector(() -> {
      List<Boolean> answers = new ArrayList<>();
      answers.add(leafSetProtocol.shouldBeReady());
      grantLease(left);
      answers.add(leafSetProtocol.shouldBeReady());
      grantLease(right);
      answers.add(leafSetProtocol.shouldBeReady());
      return answers;
    });
    assertEquals(List.of(false, false, true), isReadyAfterEachStep, "no lease, one lease, both leases");

    ((DirectTimeSource) env.getTimeSource()).incrementTime(leasePeriodMillis() + 1);
    assertFalse(onSelector(() -> leafSetProtocol.shouldBeReady()), "the leases lapsed");
    assertFalse(onSelector(() -> leafSetProtocol.hasLease(left)));
  }

  @Test
  @DisplayName("a lapsed lease does not make the join protocol probe the leaf set again")
  void aLapsedLeaseDoesNotRestartTheJoin() throws Exception {
    assertTrue(onSelector(() -> {
      grantLease(left);
      grantLease(right);
      return leafSetProtocol.shouldBeReady();
    }));
    int probeCount = joinMessagesSent.size();

    ((DirectTimeSource) env.getTimeSource()).incrementTime(leasePeriodMillis() + 1);
    assertFalse(onSelector(() -> leafSetProtocol.shouldBeReady()));

    assertEquals(probeCount, joinMessagesSent.size());
    onSelector(() -> {
      joinProtocol.sendTheMessage(left, false);
      return null;
    });
    assertEquals(probeCount, joinMessagesSent.size(), "the join protocol is not probing");
  }

  private int leasePeriodMillis() {
    return PeriodicLeafSetConfig.fromParameters(env.getParameters()).leasePeriod();
  }

  /** on the selector: the neighbour broadcasts its leaf set, which holds the local node as its neighbour, with a lease request time of now */
  private void grantLease(NodeHandle neighbour) {
    LeafSet neighbourLeafSet = new LeafSet(neighbour, local.getLeafSet().maxSize(), false);
    neighbourLeafSet.put(local.getLocalHandle());
    BroadcastLeafSet broadcast = new BroadcastLeafSet(neighbour, neighbourLeafSet, BroadcastLeafSet.Update, env.getTimeSource().currentTimeMillis());
    broadcast.setSender(neighbour);
    leafSetProtocol.receiveMessage(broadcast);
  }

  private <T> T onSelector(Callable<T> task) throws Exception {
    CompletableFuture<T> result = new CompletableFuture<>();
    env.getSelectorManager().invoke(() -> {
      try {
        result.complete(task.call());
      } catch (Exception | Error e) {
        result.completeExceptionally(e);
      }
    });
    return result.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }
}
