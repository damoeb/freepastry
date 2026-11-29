package rice.pastry.secure;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.util.rawserialization.SimpleOutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.messaging.PastryRawMessage;

/**
 * The receipt a node sends to the originator of a secure lookup when it delivers the lookup as the root (design 2b):
 * {@code (key, nonce, root, leaf set ids, timestamp)}, signed with the root's key, and the root's credentials (its
 * certificate), because the originator is usually no TLS peer of the root. The signature also covers the originator's
 * id, so a receipt for one originator is of no use to another.
 *
 * <p>The leaf set ids are in ring order, from the counter-clockwise end to the clockwise end, and include the root.
 *
 * <p>Wire, version 0: {@code byte version, Id key, long nonce, NodeHandle root, Id originator, short count, Id[count]
 * leaf set, long timestamp, short credentialsLength, byte[] credentials, short signatureLength, byte[] signature}.
 */
public final class RootReceipt extends PastryRawMessage {

  /** the most leaf set ids a receipt may carry: twice the largest leaf set that is sensible */
  public static final int MAX_LEAF_SET_IDS = 256;
  /** the longest credentials (an X.509 certificate) a receipt may carry */
  public static final int MAX_CREDENTIALS_BYTES = 8192;
  /** the longest signature a receipt may carry */
  public static final int MAX_SIGNATURE_BYTES = 1024;

  private static final byte VERSION = 0;
  private static final byte SIGNED_VERSION = 1;

  private final Id key;
  private final long nonce;
  private final NodeHandle root;
  private final Id originatorId;
  private final List<Id> leafSetIds;
  private final long timestampMillis;
  private final byte[] credentials;
  private final byte[] signature;

  public RootReceipt(Id key, long nonce, NodeHandle root, Id originatorId, List<Id> leafSetIds, long timestampMillis,
      byte[] credentials, byte[] signature) {
    super(SecureRoutingAddress.getCode());
    this.key = key;
    this.nonce = nonce;
    this.root = root;
    this.originatorId = originatorId;
    this.leafSetIds = List.copyOf(leafSetIds);
    this.timestampMillis = timestampMillis;
    this.credentials = credentials.clone();
    this.signature = signature.clone();
    setPriority(MAX_PRIORITY);
  }

  /** @return the key that was looked up */
  public Id key() {
    return key;
  }

  /** @return the nonce of the lookup this receipt answers */
  public long nonce() {
    return nonce;
  }

  /** @return the node that claims to be the root of the key */
  public NodeHandle root() {
    return root;
  }

  /** @return the originator the receipt is for */
  public Id originatorId() {
    return originatorId;
  }

  /** @return the root's leaf set, in ring order from the counter-clockwise end to the clockwise end, root included */
  public List<Id> leafSetIds() {
    return leafSetIds;
  }

  /** @return the time the root made the receipt, by its clock */
  public long timestampMillis() {
    return timestampMillis;
  }

  /** @return the credentials of the root, see {@link NodeSigner#credentials()} */
  public byte[] credentials() {
    return credentials.clone();
  }

  /** @return the signature of the root over {@link #signedBytes()} */
  public byte[] signature() {
    return signature.clone();
  }

  /** @return the bytes the root signed */
  public byte[] signedBytes() {
    return signedBytes(key, nonce, root.getNodeId(), originatorId, leafSetIds, timestampMillis);
  }

  /**
   * @return the bytes a root signs for a receipt: everything but the root's address, credentials and the signature
   *     itself
   */
  public static byte[] signedBytes(Id key, long nonce, Id rootId, Id originatorId, List<Id> leafSetIds,
      long timestampMillis) {
    try {
      SimpleOutputBuffer out = new SimpleOutputBuffer();
      out.writeByte(SIGNED_VERSION);
      key.serialize(out);
      out.writeLong(nonce);
      rootId.serialize(out);
      originatorId.serialize(out);
      out.writeShort((short) leafSetIds.size());
      for (Id id : leafSetIds) id.serialize(out);
      out.writeLong(timestampMillis);
      return out.getBytes();
    } catch (IOException e) {
      throw new IllegalStateException("an in-memory buffer failed", e);
    }
  }

  @Override
  public short getType() {
    return SecureMessageType.ROOT_RECEIPT.id();
  }

  @Override
  public void serialize(OutputBuffer buf) throws IOException {
    buf.writeByte(VERSION);
    key.serialize(buf);
    buf.writeLong(nonce);
    root.serialize(buf);
    originatorId.serialize(buf);
    buf.writeShort((short) leafSetIds.size());
    for (Id id : leafSetIds) id.serialize(buf);
    buf.writeLong(timestampMillis);
    writeBytes(buf, credentials);
    writeBytes(buf, signature);
  }

  /** Reads a receipt written by {@link #serialize}. */
  public static RootReceipt build(InputBuffer buf, PastryNode node) throws IOException {
    byte version = buf.readByte();
    if (version != VERSION) throw new IOException("Unknown RootReceipt version " + version);
    Id key = Id.build(buf);
    long nonce = buf.readLong();
    NodeHandle root = node.readNodeHandle(buf);
    Id originatorId = Id.build(buf);
    int count = buf.readShort();
    if (count < 0 || count > MAX_LEAF_SET_IDS) throw new IOException("RootReceipt with " + count + " leaf set ids");
    List<Id> ids = new ArrayList<>(count);
    for (int i = 0; i < count; i++) ids.add(Id.build(buf));
    long timestampMillis = buf.readLong();
    byte[] credentials = readBytes(buf, MAX_CREDENTIALS_BYTES);
    byte[] signature = readBytes(buf, MAX_SIGNATURE_BYTES);
    return new RootReceipt(key, nonce, root, originatorId, ids, timestampMillis, credentials, signature);
  }

  private static void writeBytes(OutputBuffer buf, byte[] bytes) throws IOException {
    buf.writeShort((short) bytes.length);
    buf.write(bytes, 0, bytes.length);
  }

  private static byte[] readBytes(InputBuffer buf, int maximum) throws IOException {
    int length = buf.readShort();
    if (length < 0 || length > maximum) throw new IOException("RootReceipt field of " + length + " bytes");
    byte[] bytes = new byte[length];
    int done = 0;
    while (done < length) {
      int read = buf.read(bytes, done, length - done);
      if (read <= 0) throw new IOException("RootReceipt ends inside a field");
      done += read;
    }
    return bytes;
  }

  @Override
  public String toString() {
    return "RootReceipt(" + key + " root " + root.getNodeId() + " nonce " + nonce + ")";
  }
}
