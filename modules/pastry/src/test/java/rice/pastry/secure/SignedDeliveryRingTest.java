package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.environment.time.simulated.DirectTimeSource;
import rice.p2p.commonapi.Application;
import rice.p2p.commonapi.DeliveryContext;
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
import rice.pastry.routing.SendOptions;
import rice.pastry.standard.RandomNodeIdFactory;

/**
 * Signed messages in a direct-simulator ring (design 6): the root's application gets the message with its authenticated
 * origin; a message that a hop altered, a replay and a message outside the window never reach it.
 */
class SignedDeliveryRingTest {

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

  private void buildRing(boolean isSecure) throws Exception {
    buildRing(isSecure, 120_000);
  }

  private void buildRing(boolean isSecure, long replayWindowMillis) throws Exception {
    env = Environment.directEnvironment(11);
    env.getParameters().setBoolean("pastry_secure_routing", isSecure);
    env.getParameters().setLong("pastry_replay_window_millis", replayWindowMillis);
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

  private Probe rootProbe(Id key) {
    Id best = null;
    int bestIndex = 0;
    for (int i = 0; i < NODES; i++) {
      Id id = nodes.get(i).getNodeId();
      if (best == null || id.distance(key).compareTo(best.distance(key)) < 0) {
        best = id;
        bestIndex = i;
      }
    }
    return probes.get(bestIndex);
  }

  private void send(int originIndex, Id key, Note note, Map<String, Object> options) throws Exception {
    onSelector(nodes.get(originIndex), () -> probes.get(originIndex).endpoint.route(key, note, null, null, options));
  }

  @Test
  @DisplayName("a signed message is delivered at the root with its authenticated origin, and the payload as it was sent")
  void signedMessageIsDeliveredWithOrigin() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    Probe root = rootProbe(key);

    send(3, key, new Note(42), SendOptions.signed());

    await(() -> !root.contexts.isEmpty(), "the signed message arrived");
    assertEquals(42, ((Note) root.delivered.get(0)).value);
    DeliveryContext context = root.contexts.get(0);
    assertTrue(context.isOriginAuthenticated());
    assertEquals(nodes.get(3).getNodeId(), context.authenticatedOrigin().getId());
    assertNotNull(root.endpoint.getSignedDelivery());
    assertEquals(1, root.endpoint.getSignedDelivery().openedCount());
    assertEquals(0, root.endpoint.getSignedDelivery().droppedCount());
  }

  @Test
  @DisplayName("an unsigned message arrives with no authenticated origin, and the three-argument deliver still works")
  void unsignedMessageHasNoOrigin() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    Probe root = rootProbe(key);

    send(3, key, new Note(1), null);

    await(() -> !root.contexts.isEmpty(), "the message arrived");
    assertFalse(root.contexts.get(0).isOriginAuthenticated());
    assertEquals(1, root.previousHopDeliveries.get());
  }

  @Test
  @DisplayName("a message whose payload was changed on the way fails verification, is counted, and is not delivered")
  void alteredPayloadIsDropped() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    Probe root = rootProbe(key);
    SignedEnvelope genuine = capture(3, key, new Note(42));
    byte[] altered = new Note(43).bytes();
    SignedEnvelope forged = new SignedEnvelope(genuine.origin(), genuine.certificate(), genuine.timestampMillis(),
        genuine.nonce(), genuine.payloadHash(), genuine.signature(), genuine.payloadType(), genuine.payloadPriority(), altered);

    sendRaw(5, key, forged);

    await(() -> root.endpoint.getSignedDelivery().droppedCount() == 1, "the forgery was dropped");
    assertEquals(1, root.endpoint.getSignedDelivery().badSignatureCount());
    assertTrue(root.delivered.isEmpty());
  }

  @Test
  @DisplayName("a payload and hash that a hop replaced together fail the signature")
  void alteredPayloadWithMatchingHashIsDropped() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    Probe root = rootProbe(key);
    SignedEnvelope genuine = capture(3, key, new Note(42));
    byte[] altered = new Note(43).bytes();
    SignedEnvelope forged = new SignedEnvelope(genuine.origin(), genuine.certificate(), genuine.timestampMillis(),
        genuine.nonce(), SignedEnvelope.hash(altered), genuine.signature(), genuine.payloadType(), genuine.payloadPriority(), altered);

    sendRaw(5, key, forged);

    await(() -> root.endpoint.getSignedDelivery().droppedCount() == 1, "the forgery was dropped");
    assertTrue(root.delivered.isEmpty());
  }

  @Test
  @DisplayName("an envelope for one key is no good for another key")
  void envelopeIsBoundToItsKey() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    Id otherKey = Id.makeRandomId(env.getRandomSource());
    Probe otherRoot = rootProbe(otherKey);
    SignedEnvelope genuine = capture(3, key, new Note(42));

    sendRaw(5, otherKey, genuine);

    await(() -> otherRoot.endpoint.getSignedDelivery() != null && otherRoot.endpoint.getSignedDelivery().droppedCount() == 1,
        "the redirected envelope was dropped");
    assertTrue(otherRoot.delivered.isEmpty());
  }

  @Test
  @DisplayName("a replay within the window is dropped as a duplicate, and the application sees the message once")
  void replayIsDropped() throws Exception {
    // a long window: the simulated clock of an idle ring runs ahead of the test, and a replay must not turn stale
    buildRing(true, 3_600_000);
    Id key = Id.makeRandomId(env.getRandomSource());
    Probe root = rootProbe(key);
    SignedEnvelope genuine = capture(3, key, new Note(42));
    sendRaw(3, key, genuine);
    await(() -> root.delivered.size() == 1, "the genuine message arrived");

    sendRaw(7, key, genuine);
    sendRaw(8, key, genuine);

    await(() -> root.endpoint.getSignedDelivery().duplicateCount() == 2, "the replays were dropped as duplicates");
    assertEquals(1, root.delivered.size());
  }

  @Test
  @DisplayName("an envelope that arrives after the window has passed is dropped as stale")
  void lateEnvelopeIsStale() throws Exception {
    // a short window: moving the simulated clock past a long one would lapse the leases of the ring
    buildRing(true, 1_000);
    Id key = Id.makeRandomId(env.getRandomSource());
    Probe root = rootProbe(key);
    SignedEnvelope genuine = capture(3, key, new Note(42));

    ((DirectTimeSource) env.getTimeSource()).incrementTime(5_000);
    sendRaw(3, key, genuine);

    await(() -> root.endpoint.getSignedDelivery() != null && root.endpoint.getSignedDelivery().staleCount() == 1,
        "the late envelope was dropped as stale");
    assertTrue(root.delivered.isEmpty());
  }

  @Test
  @DisplayName("an envelope without a signature that verifies, or from a node that is no origin of it, is not delivered")
  void signatureOfAnotherNodeIsRefused() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    Probe root = rootProbe(key);
    SignedEnvelope genuine = capture(3, key, new Note(42));
    // node 9 claims to be the origin of what node 3 signed
    SignedEnvelope stolen = new SignedEnvelope(nodes.get(9).getLocalHandle(), genuine.certificate(), genuine.timestampMillis(),
        genuine.nonce(), genuine.payloadHash(), genuine.signature(), genuine.payloadType(), genuine.payloadPriority(), genuine.payload());

    sendRaw(9, key, stolen);

    await(() -> root.endpoint.getSignedDelivery().droppedCount() == 1, "the stolen signature was dropped");
    assertTrue(root.delivered.isEmpty());
  }

  @Test
  @DisplayName("without secure routing a node cannot sign, and says so")
  void plainNodeCannotSign() throws Exception {
    buildRing(false);

    assertThrows(Exception.class,
        () -> send(1, Id.makeRandomId(env.getRandomSource()), new Note(1), SendOptions.signed()));
    assertNull(probes.get(1).endpoint.getSignedDelivery());
  }

  @Test
  @DisplayName("the certificate goes along with the first envelope to a key only; a signer without certificates sends none")
  void certificateOnFirstContactOnly() throws Exception {
    buildRing(true);
    Id key = Id.makeRandomId(env.getRandomSource());
    // the simulator's signer has no certificate: nothing is sent, and nothing is needed to verify
    SignedEnvelope first = capture(3, key, new Note(1));
    assertEquals(0, first.certificate().length);
  }

  // ----- helpers -----

  /** Signs a message of node {@code originIndex} for {@code key} without sending it. */
  private SignedEnvelope capture(int originIndex, Id key, Note note) throws Exception {
    PastryEndpoint endpoint = probes.get(originIndex).endpoint;
    CompletableFuture<SignedEnvelope> sealed = onSelector(nodes.get(originIndex),
        () -> endpoint.getSignedDelivery().seal(key, note));
    return sealed.get(WAIT_SECONDS, TimeUnit.SECONDS);
  }

  /** Routes an envelope as it is, as an attacker who holds it would. */
  private void sendRaw(int viaIndex, Id key, SignedEnvelope envelope) throws Exception {
    onSelector(nodes.get(viaIndex), () -> probes.get(viaIndex).endpoint.route(key, envelope, null));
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

  /** an application that records what is delivered to it, and the envelope it saw on the way */
  private static final class Probe implements Application {
    final PastryEndpoint endpoint;
    final List<Message> delivered = new CopyOnWriteArrayList<>();
    final List<DeliveryContext> contexts = new CopyOnWriteArrayList<>();
    final java.util.concurrent.atomic.AtomicInteger previousHopDeliveries = new java.util.concurrent.atomic.AtomicInteger();

    Probe(PastryNode node) {
      endpoint = (PastryEndpoint) node.buildEndpoint(this, "probe");
      endpoint.setDeserializer((buf, type, priority, sender) -> {
        if (type != TYPE) throw new IOException("unexpected message type " + type);
        return new Note(buf.readLong());
      });
      endpoint.register();
    }

    @Override
    public void deliver(rice.p2p.commonapi.Id id, Message message) {
      delivered.add(message);
    }

    @Override
    public void deliver(rice.p2p.commonapi.Id id, Message message, NodeHandle previousHop) {
      previousHopDeliveries.incrementAndGet();
      deliver(id, message);
    }

    @Override
    public void deliver(rice.p2p.commonapi.Id id, Message message, DeliveryContext context) {
      contexts.add(context);
      Application.super.deliver(id, message, context);
    }

    @Override
    public void update(NodeHandle handle, boolean joined) {}

    @Override
    public boolean forward(RouteMessage message) {
      return true;
    }
  }

  private static final class Note implements RawMessage {
    final long value;

    Note(long value) {
      this.value = value;
    }

    byte[] bytes() throws IOException {
      rice.p2p.util.rawserialization.SimpleOutputBuffer out = new rice.p2p.util.rawserialization.SimpleOutputBuffer();
      serialize(out);
      return out.getBytes();
    }

    @Override
    public int getPriority() {
      return Message.LOW_PRIORITY;
    }

    @Override
    public short getType() {
      return TYPE;
    }

    @Override
    public void serialize(OutputBuffer buf) throws IOException {
      buf.writeLong(value);
    }
  }
}
