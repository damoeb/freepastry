package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.rawserialization.MessageDeserializer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.p2p.util.rawserialization.SimpleInputBuffer;
import rice.p2p.util.rawserialization.SimpleOutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.commonapi.PastryEndpoint;
import rice.pastry.commonapi.PastryEndpointMessage;
import rice.pastry.routing.RouteMessage;
import rice.pastry.testing.WireRoundTrip;
import rice.pastry.testing.WireRoundTrip.SocketNode;

/** The wire format of the signed envelope, and its bounds. */
class SignedEnvelopeWireTest {

  private static final int MAX_PAYLOAD = 1024;
  private static final short PAYLOAD_TYPE = 77;
  private static final long NONCE = 0x0102030405060708L;
  private static final long TIME = 1_234_567L;

  private static Environment env;
  private static SocketNode local;
  private static NodeHandle origin;

  @BeforeAll
  static void setUp() throws IOException {
    env = new Environment();
    local = SocketNode.create(env, "4000000000000000000000000000000000000000");
    origin = local.handle("2000000000000000000000000000000000000000");
  }

  @AfterAll
  static void tearDown() {
    env.destroy();
  }

  private static SignedEnvelope envelope(byte[] certificate, byte[] payload) {
    return new SignedEnvelope(origin, certificate, TIME, NONCE, SignedEnvelope.hash(payload), new byte[] {9, 8, 7},
        PAYLOAD_TYPE, Message.HIGH_PRIORITY, payload);
  }

  private static SignedEnvelope read(byte[] bytes) throws IOException {
    return SignedEnvelope.build(new SimpleInputBuffer(bytes), local.node, MAX_PAYLOAD);
  }

  @Test
  @DisplayName("an envelope with a certificate is read from the bytes it wrote, and written again as the same bytes")
  void roundTripWithCertificate() throws IOException {
    SignedEnvelope sent = envelope(new byte[] {1, 2, 3, 4}, new byte[] {5, 6});

    SignedEnvelope copy = WireRoundTrip.roundTrip(sent, buf -> SignedEnvelope.build(buf, local.node, MAX_PAYLOAD));

    assertEquals(sent.origin().getNodeId(), copy.origin().getNodeId());
    assertArrayEquals(sent.certificate(), copy.certificate());
    assertEquals(TIME, copy.timestampMillis());
    assertEquals(NONCE, copy.nonce());
    assertArrayEquals(sent.payloadHash(), copy.payloadHash());
    assertArrayEquals(sent.signature(), copy.signature());
    assertEquals(PAYLOAD_TYPE, copy.payloadType());
    assertEquals(Message.HIGH_PRIORITY, copy.payloadPriority());
    assertArrayEquals(sent.payload(), copy.payload());
    assertEquals(sent, copy);
  }

  @Test
  @DisplayName("an envelope without a certificate, and one without payload, round-trip too, and are shorter")
  void roundTripWithoutCertificate() throws IOException {
    SignedEnvelope withCertificate = envelope(new byte[] {1, 2, 3, 4}, new byte[0]);
    SignedEnvelope without = envelope(new byte[0], new byte[0]);

    SignedEnvelope copy = WireRoundTrip.roundTrip(without, buf -> SignedEnvelope.build(buf, local.node, MAX_PAYLOAD));

    assertEquals(0, copy.certificate().length);
    assertEquals(0, copy.payload().length);
    assertTrue(WireRoundTrip.bytes(without).length < WireRoundTrip.bytes(withCertificate).length);
  }

  /** an endpoint that shows the deserializer it gives to route messages */
  private static final class ReadingEndpoint extends PastryEndpoint {
    ReadingEndpoint(rice.pastry.PastryNode node, rice.p2p.commonapi.Application application, String instance) {
      super(node, application, instance);
    }

    MessageDeserializer routeMessageReader() {
      return deserializer;
    }
  }

  @Test
  @DisplayName("an envelope in a route message is read by the endpoint, whatever deserializer the application has")
  void endpointReadsEnvelope() throws IOException {
    ReadingEndpoint endpoint = new ReadingEndpoint(local.node, new rice.p2p.commonapi.Application() {
      @Override
      public boolean forward(rice.p2p.commonapi.RouteMessage message) {
        return true;
      }

      @Override
      public void deliver(rice.p2p.commonapi.Id id, Message message) {}

      @Override
      public void update(rice.p2p.commonapi.NodeHandle handle, boolean joined) {}
    }, "wire");
    endpoint.setDeserializer((buf, type, priority, sender) -> {
      throw new IOException("the application reads no envelopes");
    });
    SignedEnvelope sent = envelope(new byte[] {1}, new byte[] {2});
    RouteMessage route = new RouteMessage(Id.build("3000000000000000000000000000000000000000"),
        new PastryEndpointMessage(endpoint.getAddress(), sent, local.local()), local.node.getConfig().routeMsgVersion());
    route.setPrevNode(local.local());

    RouteMessage copy = local.hop(route, local.handle("1000000000000000000000000000000000000000"));

    assertEquals(sent, ((PastryEndpointMessage) copy.unwrap(endpoint.routeMessageReader())).getMessage());
  }

  @Test
  @DisplayName("an application message cannot have the reserved type of the envelope")
  void reservedType() {
    RawMessage impostor = new RawMessage() {
      @Override
      public short getType() {
        return SignedEnvelope.TYPE;
      }

      @Override
      public int getPriority() {
        return 0;
      }

      @Override
      public void serialize(OutputBuffer buf) {}
    };

    assertThrows(IllegalArgumentException.class, () -> PastryEndpointMessage.checkRawType(impostor));
    PastryEndpointMessage.checkRawType(envelope(new byte[0], new byte[0]));
  }

  @Test
  @DisplayName("cut-off bytes, an unknown version or flags, and fields beyond their bounds are refused")
  void boundedDeserialization() throws IOException {
    byte[] good = WireRoundTrip.bytes(envelope(new byte[] {1, 2}, new byte[] {3, 4, 5}));

    assertThrows(IOException.class, () -> read(Arrays.copyOf(good, good.length - 1)));
    assertThrows(IOException.class, () -> read(new byte[0]));
    byte[] unknownVersion = good.clone();
    unknownVersion[0] = 9;
    assertThrows(IOException.class, () -> read(unknownVersion));
    assertThrows(IOException.class, () -> read(withFlags((byte) 0x80)));
    assertThrows(IOException.class, () -> read(withCertificateLength(SignedEnvelope.MAX_CERTIFICATE_BYTES + 1)));
    assertThrows(IOException.class, () -> read(withCertificateLength(-1)));
    assertThrows(IOException.class, () -> read(withPayloadLength(MAX_PAYLOAD + 1)));
    assertThrows(IOException.class, () -> read(withPayloadLength(Integer.MAX_VALUE)));
    assertThrows(IOException.class, () -> read(withPayloadLength(-1)));
    // the payload claims more bytes than the buffer holds, within the bound
    assertThrows(IOException.class, () -> read(withPayloadLength(MAX_PAYLOAD)));
    assertEquals(3, read(good).payload().length);
  }

  @Test
  @DisplayName("the signed bytes cover the origin, the key, the type, the time, the nonce and the payload hash")
  void signedBytesCoverEverything() {
    Id originId = Id.build("2000000000000000000000000000000000000000");
    Id key = Id.build("3000000000000000000000000000000000000000");
    byte[] hash = SignedEnvelope.hash(new byte[] {1});
    byte[] original = SignedEnvelope.signedBytes(originId, key, PAYLOAD_TYPE, TIME, NONCE, hash);

    assertTrue(!Arrays.equals(original, SignedEnvelope.signedBytes(Id.build("2000000000000000000000000000000000000001"), key, PAYLOAD_TYPE, TIME, NONCE, hash)));
    assertTrue(!Arrays.equals(original, SignedEnvelope.signedBytes(originId, Id.build("3000000000000000000000000000000000000001"), PAYLOAD_TYPE, TIME, NONCE, hash)));
    assertTrue(!Arrays.equals(original, SignedEnvelope.signedBytes(originId, key, (short) (PAYLOAD_TYPE + 1), TIME, NONCE, hash)));
    assertTrue(!Arrays.equals(original, SignedEnvelope.signedBytes(originId, key, PAYLOAD_TYPE, TIME + 1, NONCE, hash)));
    assertTrue(!Arrays.equals(original, SignedEnvelope.signedBytes(originId, key, PAYLOAD_TYPE, TIME, NONCE + 1, hash)));
    assertTrue(!Arrays.equals(original, SignedEnvelope.signedBytes(originId, key, PAYLOAD_TYPE, TIME, NONCE, SignedEnvelope.hash(new byte[] {2}))));
    assertArrayEquals(original, SignedEnvelope.signedBytes(originId, key, PAYLOAD_TYPE, TIME, NONCE, hash));
  }

  // ----- hand-made envelopes -----

  private static SimpleOutputBuffer header(byte flags) throws IOException {
    SimpleOutputBuffer out = new SimpleOutputBuffer();
    out.writeByte((byte) 0);
    origin.serialize(out);
    out.writeByte(flags);
    return out;
  }

  private static byte[] withFlags(byte flags) throws IOException {
    SimpleOutputBuffer out = header(flags);
    return out.getBytes();
  }

  private static byte[] withCertificateLength(int length) throws IOException {
    SimpleOutputBuffer out = header((byte) 1);
    out.writeShort((short) length);
    out.write(new byte[16], 0, 16);
    return out.getBytes();
  }

  private static byte[] withPayloadLength(int length) throws IOException {
    SimpleOutputBuffer out = header((byte) 0);
    out.writeLong(TIME);
    out.writeLong(NONCE);
    out.write(new byte[SignedEnvelope.HASH_BYTES], 0, SignedEnvelope.HASH_BYTES);
    out.writeShort((short) 3);
    out.write(new byte[] {1, 2, 3}, 0, 3);
    out.writeShort(PAYLOAD_TYPE);
    out.writeByte((byte) 0);
    out.writeInt(length);
    out.write(new byte[4], 0, 4);
    return out.getBytes();
  }
}
