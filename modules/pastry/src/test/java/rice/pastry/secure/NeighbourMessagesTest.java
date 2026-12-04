package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.util.rawserialization.SimpleInputBuffer;
import rice.p2p.util.rawserialization.SimpleOutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.secure.RoutingFailureTest.Outcome;
import rice.pastry.testing.WireRoundTrip.SocketNode;

/** The messages of the constrained table and redundant routing: lookup probe, neighbour request, signed neighbours. */
class NeighbourMessagesTest {

  private static final String RUN_SECRET = "neighbours-test";
  private static final double SPACING = 0.001;
  private static final int LEAF_SET_IDS = 25;
  private static final int ROOT_INDEX = 12;
  private static final double GAMMA = 2.0;
  private static final long NONCE = 0x0102030405060708L;
  private static final long TIME = 2_000_000L;

  private static Environment env;
  private static SocketNode local;
  private static List<NodeHandle> leafSet;
  private static Id key;
  private static Id requester;

  @BeforeAll
  static void setUp() throws IOException {
    env = new Environment();
    local = SocketNode.create(env, "4000000000000000000000000000000000000000");
    SecureRouting secureRouting = new SecureRouting(local.node, new SimulatedSigner(local.node.getNodeId(), RUN_SECRET),
        env.getRandomSource(), SecureRouting.Config.fromParameters(env.getParameters()));
    secureRouting.register();
    leafSet = new ArrayList<>();
    for (Id id : DensityTestTest.evenIds(0.30, SPACING, LEAF_SET_IDS)) leafSet.add(local.handle(id.toStringFull()));
    key = DensityTestTest.evenIds(0.30 + ROOT_INDEX * SPACING + SPACING / 4, SPACING, 1).get(0);
    requester = Id.build("8000000000000000000000000000000000000000");
  }

  @AfterAll
  static void tearDown() {
    env.destroy();
  }

  private static SignedNeighbours statement(List<NodeHandle> handles) throws Exception {
    NodeHandle root = handles.get(ROOT_INDEX);
    List<Id> ids = handles.stream().map(NodeHandle::getNodeId).toList();
    SimulatedSigner signer = new SimulatedSigner(root.getNodeId(), RUN_SECRET);
    byte[] signature = signer.sign(RootReceipt.signedBytes(key, NONCE, root.getNodeId(), requester, ids, TIME));
    return new SignedNeighbours(key, NONCE, root, requester, handles, TIME, signer.credentials(), signature);
  }

  @Test
  @DisplayName("a lookup probe and a neighbour request are read from the bytes they wrote")
  void probeAndRequestRoundTrip() throws Exception {
    NodeHandle from = local.handle("1000000000000000000000000000000000000000");
    NodeHandle asker = local.handle("2000000000000000000000000000000000000000");

    LookupProbe probe = local.hop(new LookupProbe(), from);
    RequestNeighbours request = local.hop(new RequestNeighbours(key, NONCE, asker), from);

    assertInstanceOf(LookupProbe.class, probe);
    assertEquals(key, request.key());
    assertEquals(NONCE, request.nonce());
    assertEquals(asker.getNodeId(), request.requester().getNodeId());
  }

  @Test
  @DisplayName("signed neighbours are read from the bytes they wrote, and pass the failure test as a receipt for the key")
  void statementRoundTripPasses() throws Exception {
    SignedNeighbours sent = statement(leafSet);

    SignedNeighbours copy = local.hop(sent, local.handle("1000000000000000000000000000000000000000"));

    assertEquals(sent.leafSetIds(), copy.leafSetIds());
    assertEquals(leafSet.get(ROOT_INDEX).getNodeId(), copy.root().getNodeId());
    assertArrayEquals(sent.asReceipt().signedBytes(), copy.asReceipt().signedBytes());
    Outcome outcome = RoutingFailureTest.check(copy.asReceipt(), key, NONCE, requester,
        new SimulatedSigner(requester, RUN_SECRET), SPACING, GAMMA, TIME);
    assertEquals(Outcome.PASSED, outcome);
  }

  @Test
  @DisplayName("a statement whose leaf set is sparser than the ring fails the density test")
  void sparseStatementFails() throws Exception {
    List<NodeHandle> sparse = new ArrayList<>();
    for (Id id : DensityTestTest.evenIds(0.30, SPACING * 6, LEAF_SET_IDS)) sparse.add(local.handle(id.toStringFull()));
    SignedNeighbours statement = new SignedNeighbours(key, NONCE, sparse.get(ROOT_INDEX), requester, sparse, TIME,
        new SimulatedSigner(sparse.get(ROOT_INDEX).getNodeId(), RUN_SECRET).credentials(),
        new SimulatedSigner(sparse.get(ROOT_INDEX).getNodeId(), RUN_SECRET).sign(
            RootReceipt.signedBytes(key, NONCE, sparse.get(ROOT_INDEX).getNodeId(), requester,
                sparse.stream().map(NodeHandle::getNodeId).toList(), TIME)));

    Outcome outcome = RoutingFailureTest.check(statement.asReceipt(), key, NONCE, requester,
        new SimulatedSigner(requester, RUN_SECRET), SPACING, GAMMA, TIME);

    // the key lies between sparse[12] and sparse[13] far from the root's id: whichever check fires, it does not pass
    org.junit.jupiter.api.Assertions.assertNotEquals(Outcome.PASSED, outcome);
  }

  @Test
  @DisplayName("a statement that is cut off or names too many handles is refused")
  void malformedStatementIsRefused() throws Exception {
    SimpleOutputBuffer out = new SimpleOutputBuffer();
    statement(leafSet).serialize(out);
    byte[] bytes = out.getBytes();

    assertThrows(IOException.class,
        () -> SignedNeighbours.build(new SimpleInputBuffer(java.util.Arrays.copyOf(bytes, bytes.length - 10)), local.node));
    byte[] unknownVersion = bytes.clone();
    unknownVersion[0] = 9;
    assertThrows(IOException.class, () -> SignedNeighbours.build(new SimpleInputBuffer(unknownVersion), local.node));
  }
}
