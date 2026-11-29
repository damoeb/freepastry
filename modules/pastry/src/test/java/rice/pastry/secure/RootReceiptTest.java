package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Collections;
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

/** The root receipt: its wire format, its signed bytes, and the checks of the routing failure test. */
class RootReceiptTest {

  private static final String RUN_SECRET = "receipt-test";
  private static final double SPACING = 0.001;
  private static final int LEAF_SET_IDS = 25;
  private static final int ROOT_INDEX = 12;
  private static final double GAMMA = 2.0;
  private static final long NONCE = 0x1122334455667788L;
  private static final long TIME = 1_000_000L;

  private static Environment env;
  private static SocketNode local;
  private static List<Id> ids;
  private static Id key;
  private static Id originator;

  @BeforeAll
  static void setUp() throws IOException {
    env = new Environment();
    local = SocketNode.create(env, "4000000000000000000000000000000000000000");
    ids = DensityTestTest.evenIds(0.30, SPACING, LEAF_SET_IDS);
    key = DensityTestTest.evenIds(0.30 + ROOT_INDEX * SPACING + SPACING / 4, SPACING, 1).get(0);
    originator = Id.build("8000000000000000000000000000000000000000");
  }

  @AfterAll
  static void tearDown() {
    env.destroy();
  }

  private static SimulatedSigner signerOf(Id id) {
    return new SimulatedSigner(id, RUN_SECRET);
  }

  private static RootReceipt receipt(Id rootId, List<Id> leafSet, Id lookedUpKey, long nonce, Id signer)
      throws IOException, GeneralSecurityException {
    NodeHandle root = local.handle(rootId.toStringFull());
    byte[] signed = RootReceipt.signedBytes(lookedUpKey, nonce, rootId, originator, leafSet, TIME);
    SimulatedSigner signing = signerOf(signer);
    return new RootReceipt(lookedUpKey, nonce, root, originator, leafSet, TIME, signing.credentials(), signing.sign(signed));
  }

  private static RootReceipt honestReceipt() throws IOException, GeneralSecurityException {
    return receipt(ids.get(ROOT_INDEX), ids, key, NONCE, ids.get(ROOT_INDEX));
  }

  private static Outcome check(RootReceipt receipt, double ownSpacing) {
    return RoutingFailureTest.check(receipt, key, NONCE, originator, signerOf(originator), ownSpacing, GAMMA, TIME);
  }

  @Test
  @DisplayName("a receipt is read from the bytes it wrote, and sent on as the same bytes")
  void wireRoundTrip() throws Exception {
    SecureRouting secureRouting = new SecureRouting(local.node, signerOf(local.local().getNodeId()), env.getRandomSource(),
        SecureRouting.Config.fromParameters(env.getParameters()));
    secureRouting.register();
    RootReceipt sent = honestReceipt();

    RootReceipt copy = local.hop(sent, local.handle("1000000000000000000000000000000000000000"));

    assertEquals(sent.key(), copy.key());
    assertEquals(NONCE, copy.nonce());
    assertEquals(sent.root().getNodeId(), copy.root().getNodeId());
    assertEquals(originator, copy.originatorId());
    assertEquals(ids, copy.leafSetIds());
    assertEquals(TIME, copy.timestampMillis());
    assertArrayEquals(sent.signature(), copy.signature());
    assertArrayEquals(sent.signedBytes(), copy.signedBytes());
    assertEquals(Outcome.PASSED, check(copy, SPACING));
  }

  @Test
  @DisplayName("a receipt that claims more leaf set ids than it may, or is cut off, is refused")
  void malformedWire() throws Exception {
    SimpleOutputBuffer out = new SimpleOutputBuffer();
    honestReceipt().serialize(out);
    byte[] bytes = out.getBytes();

    assertThrows(IOException.class, () -> RootReceipt.build(new SimpleInputBuffer(java.util.Arrays.copyOf(bytes, bytes.length - 10)), local.node));
    byte[] unknownVersion = bytes.clone();
    unknownVersion[0] = 9;
    assertThrows(IOException.class, () -> RootReceipt.build(new SimpleInputBuffer(unknownVersion), local.node));

    List<Id> tooMany = DensityTestTest.evenIds(0.1, SPACING, RootReceipt.MAX_LEAF_SET_IDS + 1);
    RootReceipt oversized = new RootReceipt(key, NONCE, local.handle(ids.get(ROOT_INDEX).toStringFull()), originator,
        tooMany, TIME, new byte[0], new byte[0]);
    SimpleOutputBuffer oversizedOut = new SimpleOutputBuffer();
    oversized.serialize(oversizedOut);
    assertThrows(IOException.class, () -> RootReceipt.build(new SimpleInputBuffer(oversizedOut.getBytes()), local.node));
  }

  @Test
  @DisplayName("the signed bytes cover the key, the nonce, the originator and every id: changing one changes them")
  void signedBytesCoverEverything() throws Exception {
    byte[] original = honestReceipt().signedBytes();
    Id root = ids.get(ROOT_INDEX);

    assertFalse(java.util.Arrays.equals(original, RootReceipt.signedBytes(ids.get(0), NONCE, root, originator, ids, TIME)));
    assertFalse(java.util.Arrays.equals(original, RootReceipt.signedBytes(key, NONCE + 1, root, originator, ids, TIME)));
    assertFalse(java.util.Arrays.equals(original, RootReceipt.signedBytes(key, NONCE, root, ids.get(0), ids, TIME)));
    assertFalse(java.util.Arrays.equals(original, RootReceipt.signedBytes(key, NONCE, root, originator, ids.subList(1, ids.size()), TIME)));
    assertFalse(java.util.Arrays.equals(original, RootReceipt.signedBytes(key, NONCE, root, originator, ids, TIME + 1)));
  }

  @Test
  @DisplayName("the honest root's receipt passes")
  void honestRootPasses() throws Exception {
    assertEquals(Outcome.PASSED, check(honestReceipt(), SPACING));
  }

  @Test
  @DisplayName("a receipt for another lookup is a mismatch, not a verdict")
  void otherLookup() throws Exception {
    RootReceipt otherNonce = receipt(ids.get(ROOT_INDEX), ids, key, NONCE + 1, ids.get(ROOT_INDEX));
    RootReceipt otherKey = receipt(ids.get(ROOT_INDEX), ids, ids.get(ROOT_INDEX), NONCE, ids.get(ROOT_INDEX));

    assertEquals(Outcome.MISMATCH, check(otherNonce, SPACING));
    assertEquals(Outcome.MISMATCH, check(otherKey, SPACING));
  }

  @Test
  @DisplayName("a receipt that another node signed, or whose leaf set was changed after signing, has a bad signature")
  void badSignature() throws Exception {
    RootReceipt signedByOther = receipt(ids.get(ROOT_INDEX), ids, key, NONCE, ids.get(0));
    RootReceipt original = honestReceipt();
    List<Id> changed = new ArrayList<>(ids);
    changed.remove(ids.size() - 1);
    RootReceipt changedLeafSet = new RootReceipt(key, NONCE, original.root(), originator, changed, TIME,
        original.credentials(), original.signature());

    assertEquals(Outcome.BAD_SIGNATURE, check(signedByOther, SPACING));
    assertEquals(Outcome.BAD_SIGNATURE, check(changedLeafSet, SPACING));
  }

  @Test
  @DisplayName("a root with a closer id in its own leaf set is not the root")
  void rootNotClosest() throws Exception {
    Id keyOfTheNextNode = ids.get(ROOT_INDEX + 1);
    RootReceipt receipt = receipt(ids.get(ROOT_INDEX), ids, keyOfTheNextNode, NONCE, ids.get(ROOT_INDEX));
    Outcome outcome = RoutingFailureTest.check(receipt, keyOfTheNextNode, NONCE, originator, signerOf(originator), SPACING, GAMMA, TIME);

    assertEquals(Outcome.ROOT_NOT_CLOSEST, outcome);
  }

  @Test
  @DisplayName("a key outside the arc of the leaf set is refused")
  void keyOutsideLeafSet() throws Exception {
    Id farKey = DensityTestTest.evenIds(0.9, SPACING, 1).get(0);
    RootReceipt receipt = receipt(ids.get(ROOT_INDEX), ids, farKey, NONCE, ids.get(ROOT_INDEX));
    Outcome outcome = RoutingFailureTest.check(receipt, farKey, NONCE, originator, signerOf(originator), SPACING, GAMMA, TIME);

    assertEquals(Outcome.KEY_OUTSIDE_LEAF_SET, outcome);
  }

  @Test
  @DisplayName("a leaf set that is out of ring order, or has no root, is malformed")
  void malformedLeafSet() throws Exception {
    List<Id> shuffled = new ArrayList<>(ids);
    Collections.swap(shuffled, 3, 4);
    List<Id> withoutRoot = new ArrayList<>(ids);
    withoutRoot.remove(ROOT_INDEX);

    assertEquals(Outcome.MALFORMED, check(receipt(ids.get(ROOT_INDEX), shuffled, key, NONCE, ids.get(ROOT_INDEX)), SPACING));
    assertEquals(Outcome.MALFORMED, check(receipt(ids.get(ROOT_INDEX), withoutRoot, key, NONCE, ids.get(ROOT_INDEX)), SPACING));
  }

  @Test
  @DisplayName("a root that answers with a leaf set of colluders, five times sparser than the ring, fails the density test")
  void colluderLeafSet() throws Exception {
    List<Id> colluders = DensityTestTest.evenIds(0.30, 5 * SPACING, LEAF_SET_IDS);
    Id colluderRoot = colluders.get(ROOT_INDEX);
    Id colluderKey = DensityTestTest.evenIds(0.30 + ROOT_INDEX * 5 * SPACING + SPACING, SPACING, 1).get(0);
    RootReceipt receipt = receipt(colluderRoot, colluders, colluderKey, NONCE, colluderRoot);

    Outcome outcome = RoutingFailureTest.check(receipt, colluderKey, NONCE, originator, signerOf(originator), SPACING, GAMMA, TIME);

    assertEquals(Outcome.TOO_SPARSE, outcome);
  }

  @Test
  @DisplayName("a leaf set of ids concentrated five times denser than the ring fails too")
  void concentratedLeafSet() throws Exception {
    List<Id> dense = DensityTestTest.evenIds(0.30, SPACING / 5, LEAF_SET_IDS);
    Id root = dense.get(ROOT_INDEX);
    Id denseKey = DensityTestTest.evenIds(0.30 + ROOT_INDEX * SPACING / 5 + SPACING / 20, SPACING, 1).get(0);
    RootReceipt receipt = receipt(root, dense, denseKey, NONCE, root);

    Outcome outcome = RoutingFailureTest.check(receipt, denseKey, NONCE, originator, signerOf(originator), SPACING, GAMMA, TIME);

    assertEquals(Outcome.TOO_DENSE, outcome);
  }
}
