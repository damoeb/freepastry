package rice.pastry.secure;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.p2p.util.rawserialization.SimpleOutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;

/**
 * The wrapper of an application message that was sent with {@code SendOptions.signed()} (design 6): the origin signs
 * {@code (origin id, key, type, timestamp, nonce, hash of the payload)}, so the destination's endpoint can check who
 * sent the message, that no hop changed it, that it was meant for this key, and that it is no replay, before the
 * application sees it. The wrapper is a message of the application's own endpoint, with the reserved type
 * {@link #TYPE}, so every hop forwards it like any other message.
 *
 * <p>The payload is the serialized application message and is only deserialized after the envelope has been verified.
 * The certificate is empty when the sender assumes that the destination has it cached.
 *
 * <p>Wire, version 0: {@code byte version, NodeHandle origin, byte flags (bit 0: certificate follows), [short
 * certificateLength, byte[] certificate], long timestamp, long nonce, byte[32] payloadHash, short signatureLength,
 * byte[] signature, short payloadType, byte payloadPriority, int payloadLength, byte[] payload}.
 */
public final class SignedEnvelope implements RawMessage {

  /** The type of an envelope on the wire; reserved, an application message cannot have it. */
  public static final short TYPE = Short.MIN_VALUE;

  /** the length of the payload hash: SHA-256 */
  public static final int HASH_BYTES = 32;
  /** the longest certificate an envelope may carry */
  public static final int MAX_CERTIFICATE_BYTES = 8192;
  /** the longest signature an envelope may carry */
  public static final int MAX_SIGNATURE_BYTES = 1024;

  private static final byte VERSION = 0;
  private static final int FLAG_HAS_CERTIFICATE = 1;
  private static final byte SIGNED_VERSION = 1;
  private static final byte[] DOMAIN = "freepastry-signed-envelope".getBytes(StandardCharsets.US_ASCII);

  private final NodeHandle origin;
  private final byte[] certificate;
  private final long timestampMillis;
  private final long nonce;
  private final byte[] payloadHash;
  private final byte[] signature;
  private final short payloadType;
  private final int payloadPriority;
  private final byte[] payload;

  /**
   * @param certificate the certificate of the origin, or empty to leave it out
   * @param payloadHash the SHA-256 of {@code payload}
   */
  public SignedEnvelope(NodeHandle origin, byte[] certificate, long timestampMillis, long nonce, byte[] payloadHash,
      byte[] signature, short payloadType, int payloadPriority, byte[] payload) {
    if (payloadHash.length != HASH_BYTES) throw new IllegalArgumentException("a payload hash has " + HASH_BYTES + " bytes");
    this.origin = origin;
    this.certificate = certificate.clone();
    this.timestampMillis = timestampMillis;
    this.nonce = nonce;
    this.payloadHash = payloadHash.clone();
    this.signature = signature.clone();
    this.payloadType = payloadType;
    this.payloadPriority = Math.max(Byte.MIN_VALUE, Math.min(Byte.MAX_VALUE, payloadPriority));
    this.payload = payload.clone();
  }

  /** @return the node that claims to have sent the message; its id is proven by the signature once verified */
  public NodeHandle origin() {
    return origin;
  }

  /** @return the certificate of the origin, empty if the sender left it out */
  public byte[] certificate() {
    return certificate.clone();
  }

  /** @return the time the origin gave the message, by its clock */
  public long timestampMillis() {
    return timestampMillis;
  }

  /** @return the nonce the origin chose, unique per origin within the replay window */
  public long nonce() {
    return nonce;
  }

  /** @return the SHA-256 of the payload, as the origin signed it */
  public byte[] payloadHash() {
    return payloadHash.clone();
  }

  /** @return the signature of the origin over {@link #signedBytes(Id)} */
  public byte[] signature() {
    return signature.clone();
  }

  /** @return the type of the application message in the payload */
  public short payloadType() {
    return payloadType;
  }

  /** @return the priority of the application message in the payload */
  public int payloadPriority() {
    return payloadPriority;
  }

  /** @return the serialized application message */
  public byte[] payload() {
    return payload.clone();
  }

  /** @return the SHA-256 of {@code payload} */
  public static byte[] hash(byte[] payload) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(payload);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("every Java platform has SHA-256", e);
    }
  }

  /**
   * @param key the key the message is routed to
   * @return the bytes the origin signs: everything but its address, certificate, signature and the payload itself
   *     (which the hash stands for)
   */
  public byte[] signedBytes(Id key) {
    return signedBytes(origin.getNodeId(), key, payloadType, timestampMillis, nonce, payloadHash);
  }

  /** @return the bytes an origin signs for an envelope */
  public static byte[] signedBytes(Id originId, Id key, short payloadType, long timestampMillis, long nonce,
      byte[] payloadHash) {
    try {
      SimpleOutputBuffer out = new SimpleOutputBuffer();
      out.write(DOMAIN, 0, DOMAIN.length);
      out.writeByte(SIGNED_VERSION);
      originId.serialize(out);
      key.serialize(out);
      out.writeShort(payloadType);
      out.writeLong(timestampMillis);
      out.writeLong(nonce);
      out.write(payloadHash, 0, payloadHash.length);
      return out.getBytes();
    } catch (IOException e) {
      throw new IllegalStateException("an in-memory buffer failed", e);
    }
  }

  @Override
  public short getType() {
    return TYPE;
  }

  @Override
  public int getPriority() {
    return payloadPriority;
  }

  @Override
  public void serialize(OutputBuffer buf) throws IOException {
    buf.writeByte(VERSION);
    origin.serialize(buf);
    buf.writeByte((byte) (certificate.length > 0 ? FLAG_HAS_CERTIFICATE : 0));
    if (certificate.length > 0) writeBytes(buf, certificate);
    buf.writeLong(timestampMillis);
    buf.writeLong(nonce);
    buf.write(payloadHash, 0, payloadHash.length);
    writeBytes(buf, signature);
    buf.writeShort(payloadType);
    buf.writeByte((byte) payloadPriority);
    buf.writeInt(payload.length);
    buf.write(payload, 0, payload.length);
  }

  /**
   * Reads an envelope written by {@link #serialize}.
   *
   * @param maxPayloadBytes the longest payload to accept; a longer one is refused before it is read
   */
  public static SignedEnvelope build(InputBuffer buf, PastryNode node, int maxPayloadBytes) throws IOException {
    byte version = buf.readByte();
    if (version != VERSION) throw new IOException("Unknown SignedEnvelope version " + version);
    NodeHandle origin = node.readNodeHandle(buf);
    int flags = buf.readByte();
    if ((flags & ~FLAG_HAS_CERTIFICATE) != 0) throw new IOException("SignedEnvelope with unknown flags " + flags);
    byte[] certificate = (flags & FLAG_HAS_CERTIFICATE) != 0 ? readBytes(buf, MAX_CERTIFICATE_BYTES) : new byte[0];
    long timestampMillis = buf.readLong();
    long nonce = buf.readLong();
    byte[] payloadHash = readFully(buf, HASH_BYTES);
    byte[] signature = readBytes(buf, MAX_SIGNATURE_BYTES);
    short payloadType = buf.readShort();
    byte payloadPriority = buf.readByte();
    int payloadLength = buf.readInt();
    if (payloadLength < 0 || payloadLength > maxPayloadBytes) {
      throw new IOException("SignedEnvelope with a payload of " + payloadLength + " bytes");
    }
    byte[] payload = readFully(buf, payloadLength);
    return new SignedEnvelope(origin, certificate, timestampMillis, nonce, payloadHash, signature, payloadType,
        payloadPriority, payload);
  }

  private static void writeBytes(OutputBuffer buf, byte[] bytes) throws IOException {
    buf.writeShort((short) bytes.length);
    buf.write(bytes, 0, bytes.length);
  }

  private static byte[] readBytes(InputBuffer buf, int maximum) throws IOException {
    int length = buf.readShort();
    if (length < 0 || length > maximum) throw new IOException("SignedEnvelope field of " + length + " bytes");
    return readFully(buf, length);
  }

  private static byte[] readFully(InputBuffer buf, int length) throws IOException {
    byte[] bytes = new byte[length];
    int done = 0;
    while (done < length) {
      int read = buf.read(bytes, done, length - done);
      if (read <= 0) throw new IOException("SignedEnvelope ends inside a field");
      done += read;
    }
    return bytes;
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof SignedEnvelope that && origin.getNodeId().equals(that.origin.getNodeId())
        && nonce == that.nonce && timestampMillis == that.timestampMillis && payloadType == that.payloadType
        && Arrays.equals(payloadHash, that.payloadHash) && Arrays.equals(signature, that.signature)
        && Arrays.equals(payload, that.payload);
  }

  @Override
  public int hashCode() {
    return Long.hashCode(nonce) * 31 + origin.getNodeId().hashCode();
  }

  @Override
  public String toString() {
    return "SignedEnvelope(from " + origin.getNodeId() + " nonce " + nonce + " type " + payloadType + ")";
  }
}
