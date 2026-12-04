package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.testing.WireRoundTrip.SocketNode;

/** The constrained routing table (design 2c): the point of a slot, who may take it, and what routes through it. */
class ConstrainedRoutingTableTest {

  private static final String LOCAL_ID = "4000000000000000000000000000000000000000";
  private static final int BITS_PER_DIGIT = 4;
  private static final int TOP_ROW = 39;

  private static Environment env;
  private static SocketNode local;

  @BeforeAll
  static void setUp() throws IOException {
    env = new Environment();
    local = SocketNode.create(env, LOCAL_ID);
  }

  @AfterAll
  static void tearDown() {
    env.destroy();
  }

  private static ConstrainedRoutingTable table() {
    return new ConstrainedRoutingTable(Id.build(LOCAL_ID), BITS_PER_DIGIT);
  }

  private static NodeHandle handle(String id) throws IOException {
    return local.handle(id);
  }

  @Test
  @DisplayName("the point of a slot is the local id with that digit replaced")
  void pointReplacesOneDigit() {
    ConstrainedRoutingTable table = table();

    assertEquals(Id.build("a000000000000000000000000000000000000000"), table.pointOf(TOP_ROW, 0xa));
    assertEquals(Id.build("4000000000000000000000000000000000000003"), table.pointOf(0, 3));
    assertEquals(Id.build("4000000000000000000000000000000f00000000"), table.pointOf(8, 0xf));
  }

  @Test
  @DisplayName("an id belongs to the slot of its most significant digit that differs from the local id")
  void rowOfIsTheFirstDifferingDigit() {
    ConstrainedRoutingTable table = table();

    assertEquals(TOP_ROW, table.rowOf(Id.build("a123000000000000000000000000000000000000")));
    assertEquals(TOP_ROW - 1, table.rowOf(Id.build("4a00000000000000000000000000000000000000")));
    assertTrue(table.rowOf(Id.build(LOCAL_ID)) < 0);
  }

  @Test
  @DisplayName("an empty slot takes a handle, a closer one replaces it, a farther or equal one does not")
  void closerToThePointWins() throws Exception {
    ConstrainedRoutingTable table = table();
    NodeHandle far = handle("a300000000000000000000000000000000000000");
    NodeHandle near = handle("a000000000000000000000000000000000000100");
    NodeHandle nearer = handle("a000000000000000000000000000000000000001");
    NodeHandle otherSideOfThePoint = handle("9fffffffffffffffffffffffffffffffffffff00");

    assertTrue(table.offer(far));
    assertFalse(table.offer(far), "the same handle changes nothing");
    assertTrue(table.offer(TOP_ROW, 0xa, near));
    assertFalse(table.offer(TOP_ROW, 0xa, far), "a farther handle does not replace");
    assertTrue(table.offer(TOP_ROW, 0xa, nearer));
    assertFalse(table.offer(TOP_ROW, 0xa, otherSideOfThePoint), "0x100 away is farther than 1");
    assertEquals(nearer, table.get(TOP_ROW, 0xa));
    assertEquals(1, table.size());
  }

  @Test
  @DisplayName("the local node never takes a slot")
  void localNodeIsNotAnEntry() {
    ConstrainedRoutingTable table = table();

    assertFalse(table.offer(local.node.getLocalHandle()));
    assertEquals(0, table.size());
  }

  @Test
  @DisplayName("a handle may fill the slot of a point whose prefix it does not share, if it is the closest node")
  void closestNodeNeedNotSharePrefix() throws Exception {
    ConstrainedRoutingTable table = table();
    NodeHandle beyond = handle("9fffffffffffffffffffffffffffffffffffffff");

    assertTrue(table.offer(TOP_ROW, 0xa, beyond));

    assertEquals(beyond, table.get(TOP_ROW, 0xa));
  }

  @Test
  @DisplayName("the candidates of a key make progress: the key's slot first, then closer entries, never one farther than the local node")
  void candidatesMakeProgress() throws Exception {
    ConstrainedRoutingTable table = table();
    NodeHandle exact = handle("a300000000000000000000000000000000000000");
    NodeHandle sameRowCloser = handle("a1ffffffffffffffffffffffffffffffffffffff");
    NodeHandle otherRow = handle("5000000000000000000000000000000000000000");
    table.offer(exact);
    table.offer(sameRowCloser);
    table.offer(otherRow);
    Id key = Id.build("a200000000000000000000000000000000000000");

    List<NodeHandle> candidates = table.candidatesFor(key);

    // the key is in column 0xa of the top row, whose entry is sameRowCloser (it took the slot as the closer to a000...);
    // every candidate is closer to the key than the local id 4000..., and the key's own slot comes first
    assertEquals(List.of(sameRowCloser, otherRow), candidates);
    for (NodeHandle candidate : candidates) {
      assertTrue(candidate.getNodeId().distance(key).compareTo(Id.build(LOCAL_ID).distance(key)) < 0);
    }
  }

  @Test
  @DisplayName("a table that knows no node nearer the key has no candidates")
  void noCandidatesWithoutProgress() throws Exception {
    ConstrainedRoutingTable table = table();
    table.offer(handle("e000000000000000000000000000000000000000"));

    assertTrue(table.candidatesFor(Id.build("4100000000000000000000000000000000000000")).isEmpty());
    assertNull(table.get(TOP_ROW, 0x4));
  }
}
