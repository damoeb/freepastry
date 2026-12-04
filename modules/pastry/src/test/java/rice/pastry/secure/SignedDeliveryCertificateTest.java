package rice.pastry.secure;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.rawserialization.MessageDeserializer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.Id;
import rice.pastry.testing.WireRoundTrip.SocketNode;

/** The certificate of the signed envelope: sent on first contact, omitted after, and needed to verify. */
class SignedDeliveryCertificateTest {

  private static final long WAIT_SECONDS = 20;
  private static final byte[] CERTIFICATE = "certificate of the node".getBytes(StandardCharsets.UTF_8);
  private static final short TYPE = 77;
  private static final MessageDeserializer NOTE_READER = (buf, type, priority, sender) -> new Note(buf.readLong());

  private static Environment env;
  private static SocketNode node;

  @BeforeAll
  static void setUp() throws IOException {
    env = new Environment();
    node = SocketNode.create(env, "4000000000000000000000000000000000000000");
  }

  @AfterAll
  static void tearDown() {
    env.destroy();
  }

  /** signs with a secret and has a certificate; verifies only with that certificate, like the certified signer */
  private static final class CertifiedLikeSigner implements NodeSigner {
    @Override
    public byte[] credentials() {
      return CERTIFICATE.clone();
    }

    @Override
    public byte[] sign(byte[] data) throws GeneralSecurityException {
      return MessageDigest.getInstance("SHA-256").digest(data);
    }

    @Override
    public boolean verify(Id signerId, byte[] credentials, byte[] data, byte[] signature, long nowMillis) {
      try {
        return java.util.Arrays.equals(CERTIFICATE, credentials) && MessageDigest.isEqual(sign(data), signature);
      } catch (GeneralSecurityException e) {
        return false;
      }
    }
  }

  private static SignedDelivery newDelivery(long resendMillis) {
    return new SignedDelivery(node.node, new CertifiedLikeSigner(), env.getRandomSource(),
        new ReplayWindow(120_000, 100, 100), 10, resendMillis);
  }

  private static SignedEnvelope seal(SignedDelivery delivery, Id key, long value) throws Exception {
    return delivery.seal(key, new Note(value)).get(WAIT_SECONDS, TimeUnit.SECONDS);
  }

  private static final Id KEY = Id.build("5000000000000000000000000000000000000000");
  private static final Id OTHER_KEY = Id.build("6000000000000000000000000000000000000000");

  @Test
  @DisplayName("the certificate is in the first envelope to a key and left out of the next ones")
  void certificateOnlyOnFirstContact() throws Exception {
    SignedDelivery sender = newDelivery(60_000);

    SignedEnvelope first = seal(sender, KEY, 1);
    SignedEnvelope second = seal(sender, KEY, 2);
    SignedEnvelope otherKey = seal(sender, OTHER_KEY, 3);

    assertArrayEquals(CERTIFICATE, first.certificate());
    assertEquals(0, second.certificate().length);
    assertArrayEquals(CERTIFICATE, otherKey.certificate());
  }

  @Test
  @DisplayName("the certificate is sent again after the resend interval")
  void certificateIsRepeated() throws Exception {
    SignedDelivery sender = newDelivery(1);
    seal(sender, KEY, 1);
    Thread.sleep(5);

    assertArrayEquals(CERTIFICATE, seal(sender, KEY, 2).certificate());
  }

  @Test
  @DisplayName("an envelope without certificate verifies once an envelope with it did, and not before")
  void cachedCertificateVerifies() throws Exception {
    SignedDelivery sender = newDelivery(60_000);
    SignedDelivery receiver = newDelivery(60_000);
    SignedEnvelope first = seal(sender, KEY, 1);
    SignedEnvelope second = seal(sender, KEY, 2);

    assertNull(receiver.open(KEY, second, NOTE_READER), "no certificate known yet");
    assertEquals(1, receiver.missingCertificateCount());
    assertEquals(0, receiver.badSignatureCount());

    SignedDelivery.Opened openedFirst = receiver.open(KEY, first, NOTE_READER);
    assertNotNull(openedFirst);
    assertEquals(1, ((Note) openedFirst.message()).value);
    assertEquals(node.local().getNodeId(), openedFirst.origin().getNodeId());
    // the envelope that was dropped for its missing certificate did not use up its nonce
    SignedDelivery.Opened openedSecond = receiver.open(KEY, second, NOTE_READER);
    assertNotNull(openedSecond);
    assertEquals(2, ((Note) openedSecond.message()).value);
    assertEquals(2, receiver.openedCount());
    assertEquals(1, receiver.droppedCount());
  }

  @Test
  @DisplayName("a certificate that goes with another signature does not verify, and is not cached")
  void wrongCertificateIsNotCached() throws Exception {
    SignedDelivery sender = newDelivery(60_000);
    SignedDelivery receiver = newDelivery(60_000);
    SignedEnvelope genuine = seal(sender, KEY, 1);
    SignedEnvelope badCertificate = new SignedEnvelope(genuine.origin(), "forged".getBytes(StandardCharsets.UTF_8),
        genuine.timestampMillis(), genuine.nonce(), genuine.payloadHash(), genuine.signature(), genuine.payloadType(),
        genuine.payloadPriority(), genuine.payload());
    SignedEnvelope noCertificate = seal(sender, KEY, 2);

    assertNull(receiver.open(KEY, badCertificate, NOTE_READER));
    assertEquals(1, receiver.badSignatureCount());
    assertNull(receiver.open(KEY, noCertificate, NOTE_READER), "the forged certificate was not remembered");
    assertEquals(1, receiver.missingCertificateCount());
  }

  @Test
  @DisplayName("a signed payload that its reader refuses is dropped and counted, after it passed the replay check")
  void unreadablePayloadIsMalformed() throws Exception {
    SignedDelivery sender = newDelivery(60_000);
    SignedDelivery receiver = newDelivery(60_000);
    SignedEnvelope envelope = seal(sender, KEY, 1);
    MessageDeserializer refusing = (buf, type, priority, from) -> {
      throw new IOException("unknown type " + type);
    };

    assertNull(receiver.open(KEY, envelope, refusing));

    assertEquals(1, receiver.malformedCount());
    assertTrue(receiver.droppedCount() == 1);
  }

  private static final class Note implements RawMessage {
    final long value;

    Note(long value) {
      this.value = value;
    }

    @Override
    public int getPriority() {
      return Message.MEDIUM_PRIORITY;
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
