package rice.pastry.secure;

import java.io.IOException;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.messaging.PastryRawMessage;

/**
 * Asks a node for a {@link SignedNeighbours} statement about {@code key}, sent directly (design 2c): a node that says
 * it is the closest to a point proves it by naming its leaf set, signed; the density test then decides.
 *
 * <p>Wire, version 0: {@code byte version, Id key, long nonce, NodeHandle requester}.
 */
public final class RequestNeighbours extends PastryRawMessage {

  private static final byte VERSION = 0;

  private final Id key;
  private final long nonce;
  private final NodeHandle requester;

  public RequestNeighbours(Id key, long nonce, NodeHandle requester) {
    super(SecureRoutingAddress.getCode());
    this.key = key;
    this.nonce = nonce;
    this.requester = requester;
    setPriority(MAX_PRIORITY);
  }

  /** @return the key the statement is about */
  public Id key() {
    return key;
  }

  /** @return the nonce the requester waits under */
  public long nonce() {
    return nonce;
  }

  /** @return the node that asked, where the answer goes; a claim of the sender, bounded by the responder's budget */
  public NodeHandle requester() {
    return requester;
  }

  @Override
  public short getType() {
    return SecureMessageType.REQUEST_NEIGHBOURS.id();
  }

  @Override
  public void serialize(OutputBuffer buf) throws IOException {
    buf.writeByte(VERSION);
    key.serialize(buf);
    buf.writeLong(nonce);
    requester.serialize(buf);
  }

  /** Reads a request written by {@link #serialize}. */
  public static RequestNeighbours build(InputBuffer buf, PastryNode node) throws IOException {
    byte version = buf.readByte();
    if (version != VERSION) throw new IOException("Unknown RequestNeighbours version " + version);
    Id key = Id.build(buf);
    long nonce = buf.readLong();
    NodeHandle requester = node.readNodeHandle(buf);
    return new RequestNeighbours(key, nonce, requester);
  }

  @Override
  public String toString() {
    return "RequestNeighbours(" + key + " nonce " + nonce + ")";
  }
}
