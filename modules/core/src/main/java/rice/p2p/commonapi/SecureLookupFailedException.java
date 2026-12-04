package rice.p2p.commonapi;

/** A {@link SecureLookup} found no root whose receipt passed the routing failure test. */
public class SecureLookupFailedException extends Exception {

  private static final long serialVersionUID = 1L;

  public SecureLookupFailedException(String message) {
    super(message);
  }
}
