package rice.pastry.secure;

import rice.p2p.commonapi.rawserialization.MessageTypeId;
import rice.p2p.commonapi.rawserialization.MessageTypeIndex;

/** The type ids of the messages at {@link SecureRoutingAddress}. */
public enum SecureMessageType implements MessageTypeId {
  /** {@link RootReceipt} */
  ROOT_RECEIPT(1),
  /** {@link LookupProbe} */
  LOOKUP_PROBE(2),
  /** {@link RequestNeighbours} */
  REQUEST_NEIGHBOURS(3),
  /** {@link SignedNeighbours} */
  SIGNED_NEIGHBOURS(4);

  private static final MessageTypeIndex<SecureMessageType> INDEX = MessageTypeIndex.of(values());

  private final short id;

  SecureMessageType(int id) {
    this.id = (short) id;
  }

  @Override
  public short id() {
    return id;
  }

  /**
   * @param id a type id
   * @return the type with that id, or {@code null} if no type has it
   */
  public static SecureMessageType find(short id) {
    return INDEX.find(id);
  }
}
