package rice.pastry.secure;

import java.io.IOException;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.pastry.messaging.PastryRawMessage;

/**
 * The payload of a lookup that nobody wants an application message from: a secure lookup of a key made only to learn
 * who its root is (the constrained table's fill, {@code SecureLookup.root}). The root's {@link SecureRouting} receives
 * and ignores it; the signed receipt is the answer.
 */
public final class LookupProbe extends PastryRawMessage {

  private static final byte VERSION = 0;

  public LookupProbe() {
    super(SecureRoutingAddress.getCode());
  }

  @Override
  public short getType() {
    return SecureMessageType.LOOKUP_PROBE.id();
  }

  @Override
  public void serialize(OutputBuffer buf) throws IOException {
    buf.writeByte(VERSION);
  }

  /** Reads a probe written by {@link #serialize}. */
  public static LookupProbe build(InputBuffer buf) throws IOException {
    byte version = buf.readByte();
    if (version != VERSION) throw new IOException("Unknown LookupProbe version " + version);
    return new LookupProbe();
  }

  @Override
  public String toString() {
    return "LookupProbe";
  }
}
