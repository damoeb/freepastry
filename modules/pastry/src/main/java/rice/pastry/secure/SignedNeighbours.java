package rice.pastry.secure;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.messaging.PastryRawMessage;

/**
 * A node's signed statement of its leaf set around {@code key} (design 2c): a {@link RootReceipt} without a routed
 * message, answering a {@link RequestNeighbours}, and with the leaf set as handles (a receipt names ids only). It
 * carries the same signed bytes as a receipt for {@code key}, so {@link RoutingFailureTest} checks it the same way:
 * signature and credentials, ring order, the key within the arc, the node the closest, the density.
 *
 * <p>Wire, version 0: {@code byte version, Id key, long nonce, NodeHandle root, Id requester, short count,
 * NodeHandle[count] leaf set, long timestamp, short credentialsLength, byte[] credentials, short signatureLength,
 * byte[] signature}.
 */
public final class SignedNeighbours extends PastryRawMessage {

  private static final byte VERSION = 0;

  private final Id key;
  private final long nonce;
  private final NodeHandle root;
  private final Id requesterId;
  private final List<NodeHandle> leafSet;
  private final long timestampMillis;
  private final byte[] credentials;
  private final byte[] signature;

  public SignedNeighbours(Id key, long nonce, NodeHandle root, Id requesterId, List<NodeHandle> leafSet,
      long timestampMillis, byte[] credentials, byte[] signature) {
    super(SecureRoutingAddress.getCode());
    this.key = key;
    this.nonce = nonce;
    this.root = root;
    this.requesterId = requesterId;
    this.leafSet = List.copyOf(leafSet);
    this.timestampMillis = timestampMillis;
    this.credentials = credentials.clone();
    this.signature = signature.clone();
    setPriority(MAX_PRIORITY);
  }

  public Id key() {
    return key;
  }

  public long nonce() {
    return nonce;
  }

  /** @return the node that makes the statement */
  public NodeHandle root() {
    return root;
  }

  /** @return the leaf set of {@link #root()} in ring order from the counter-clockwise end, root included */
  public List<NodeHandle> leafSet() {
    return leafSet;
  }

  /** @return the ids of {@link #leafSet()} */
  public List<Id> leafSetIds() {
    List<Id> ids = new ArrayList<>(leafSet.size());
    for (NodeHandle handle : leafSet) ids.add(handle.getNodeId());
    return ids;
  }

  /** @return the statement as the receipt it is signed as, for {@link RoutingFailureTest#check} */
  public RootReceipt asReceipt() {
    return new RootReceipt(key, nonce, root, requesterId, leafSetIds(), timestampMillis, credentials, signature);
  }

  @Override
  public short getType() {
    return SecureMessageType.SIGNED_NEIGHBOURS.id();
  }

  @Override
  public void serialize(OutputBuffer buf) throws IOException {
    buf.writeByte(VERSION);
    key.serialize(buf);
    buf.writeLong(nonce);
    root.serialize(buf);
    requesterId.serialize(buf);
    buf.writeShort((short) leafSet.size());
    for (NodeHandle handle : leafSet) handle.serialize(buf);
    buf.writeLong(timestampMillis);
    RootReceipt.writeBytes(buf, credentials);
    RootReceipt.writeBytes(buf, signature);
  }

  /** Reads a statement written by {@link #serialize}. */
  public static SignedNeighbours build(InputBuffer buf, PastryNode node) throws IOException {
    byte version = buf.readByte();
    if (version != VERSION) throw new IOException("Unknown SignedNeighbours version " + version);
    Id key = Id.build(buf);
    long nonce = buf.readLong();
    NodeHandle root = node.readNodeHandle(buf);
    Id requesterId = Id.build(buf);
    int count = buf.readShort();
    if (count < 0 || count > RootReceipt.MAX_LEAF_SET_IDS) throw new IOException("SignedNeighbours with " + count + " handles");
    List<NodeHandle> leafSet = new ArrayList<>(count);
    for (int i = 0; i < count; i++) leafSet.add(node.readNodeHandle(buf));
    long timestampMillis = buf.readLong();
    byte[] credentials = RootReceipt.readBytes(buf, RootReceipt.MAX_CREDENTIALS_BYTES);
    byte[] signature = RootReceipt.readBytes(buf, RootReceipt.MAX_SIGNATURE_BYTES);
    return new SignedNeighbours(key, nonce, root, requesterId, leafSet, timestampMillis, credentials, signature);
  }

  @Override
  public String toString() {
    return "SignedNeighbours(" + key + " root " + root.getNodeId() + " nonce " + nonce + ")";
  }
}
