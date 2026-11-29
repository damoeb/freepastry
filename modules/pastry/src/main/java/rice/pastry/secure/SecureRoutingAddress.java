package rice.pastry.secure;

/** The address of the secure routing service at a pastry node: root receipts are sent to it. */
public final class SecureRoutingAddress {
  private static final int CODE = 0x5EC0ED17;

  private SecureRoutingAddress() {}

  public static int getCode() {
    return CODE;
  }
}
