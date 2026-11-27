package rice.pastry.standard;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.PastryNodeListener;
import rice.pastry.direct.DirectNodeHandle;
import rice.pastry.direct.DirectPastryNodeFactory;
import rice.pastry.direct.EuclideanNetwork;
import rice.pastry.routing.BroadcastRouteRow;
import rice.pastry.routing.RouteSet;
import rice.selector.TimerTask;

/**
 * A route row that the victim never asked for (design 2a, "unsolicited rows"): today the victim puts every live
 * handle of it into its routing table. The ids are chosen so that the victim's table has one entry (the occupant) in
 * the slot of the pushed handle and none in the slot of the hole filler.
 */
class UnsolicitedRouteRowTest {
  private static final long TIMEOUT_SECONDS = 20;
  private static final long SETTLE_MILLIS = 10_000;
  private static final int SLOT_CAPACITY = 3;

  private Environment env;
  private PastryNode victim;
  private PastryNode pusher;
  private PastryNode occupant;
  private PastryNode pushed;
  private PastryNode holeFiller;

  @BeforeEach
  void setUp() throws Exception {
    env = Environment.directEnvironment(1);
    env.getParameters().setInt("pastry_rtMax", SLOT_CAPACITY);
    DirectPastryNodeFactory factory = new DirectPastryNodeFactory(new RandomNodeIdFactory(env),
        new EuclideanNetwork<DirectNodeHandle, RawMessage>(env), env);
    victim = factory.newNode(Id.build("0"));
    pusher = factory.newNode(Id.build("41"));
    occupant = factory.newNode(Id.build("81"));
    pushed = factory.newNode(Id.build("82"));
    holeFiller = factory.newNode(Id.build("C1"));
    CompletableFuture<Void> isReady = new CompletableFuture<>();
    victim.addPastryNodeListener(new PastryNodeListener() {
      @Override
      public void pastryNodeReady(PastryNode node, boolean ready) {
        if (ready) isReady.complete(null);
      }
    });
    victim.boot((Object) null);
    isReady.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    onSelector(() -> victim.getRoutingTable().put(occupant.getLocalHandle()));
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private void onSelector(Runnable action) throws Exception {
    CompletableFuture<Void> done = new CompletableFuture<>();
    env.getSelectorManager().invoke(() -> {
      action.run();
      done.complete(null);
    });
    done.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  /** {@code from} pushes a top row with {@link #pushed} and {@link #holeFiller}; the simulation then runs on a while. */
  private void push(PastryNode from) throws Exception {
    CompletableFuture<Void> settled = new CompletableFuture<>();
    env.getSelectorManager().invoke(() -> {
      int topRow = victim.getRoutingTable().numRows() - 1;
      int base = victim.getRoutingTable().baseBitLength();
      RouteSet[] row = new RouteSet[victim.getRoutingTable().numColumns()];
      for (PastryNode node : new PastryNode[] {pushed, holeFiller}) {
        int column = node.getNodeId().getDigit(topRow, base);
        row[column] = new RouteSet(SLOT_CAPACITY, topRow, column, from, node.getLocalHandle());
      }
      from.send(victim.getLocalHandle(), new BroadcastRouteRow(from.getLocalHandle(), row), null, null);
      env.getSelectorManager().getTimer().schedule(new TimerTask() {
        @Override
        public void run() {
          settled.complete(null);
        }
      }, SETTLE_MILLIS);
    });
    settled.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  private boolean isInVictimsTable(PastryNode node) {
    for (NodeHandle handle : victim.getRoutingTable().asList()) {
      if (handle.getNodeId().equals(node.getNodeId())) return true;
    }
    return false;
  }

  @Test
  @DisplayName("gap: a route row nobody asked for puts every live handle into the victim's table")
  void unsolicitedRowPutsEveryHandle() throws Exception {
    push(pusher);

    assertTrue(isInVictimsTable(pusher), "the sender");
    assertTrue(isInVictimsTable(holeFiller), "a handle for an empty slot");
    assertTrue(isInVictimsTable(pushed), "a handle for a slot that has an entry");
    assertTrue(isInVictimsTable(occupant), "the entry stays");
  }
}
