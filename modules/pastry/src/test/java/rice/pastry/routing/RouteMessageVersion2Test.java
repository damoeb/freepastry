package rice.pastry.routing;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.join.JoinRequest;
import rice.pastry.testing.WireRoundTrip.SocketNode;

/** Version 2 of the route message: a flags byte, and for a secure lookup the nonce and the originator (design 2b). */
class RouteMessageVersion2Test {

  private static final long NONCE = 0x0102030405060708L;
  private static final Id TARGET = Id.build("9000");

  private static Environment env;
  private static SocketNode local;
  private static NodeHandle hop;
  private static NodeHandle originator;
  private static JoinRequest inner;

  @BeforeAll
  static void setUp() throws IOException {
    env = new Environment();
    local = SocketNode.create(env, "4000");
    hop = local.handle("1000");
    originator = local.handle("C000");
    inner = new JoinRequest(hop, (byte) 4, 1234L);
  }

  @AfterAll
  static void tearDown() {
    env.destroy();
  }

  private static RouteMessage secureMessage(byte configuredVersion) {
    RouteMessage message = new RouteMessage(TARGET, inner, configuredVersion);
    message.setSecureLookup(NONCE, originator);
    return message;
  }

  @Test
  @DisplayName("a secure lookup keeps its nonce and originator over two hops, and its inner message unwraps")
  void secureLookupRoundTrip() throws IOException {
    RouteMessage copy = local.hop(secureMessage((byte) 2), hop);

    assertTrue(copy.getOptions().isSecure());
    assertFalse(copy.getOptions().isRedundantCopy());
    assertEquals(NONCE, copy.getNonce());
    assertEquals(originator, copy.getOriginator());
    assertEquals(TARGET, copy.getTarget());
    assertInstanceOf(JoinRequest.class, copy.unwrap(local.deserializer(inner.getDestination())));
  }

  @Test
  @DisplayName("a secure lookup is written as version 2 whatever version is configured")
  void configuredVersionIsRaised() throws IOException {
    RouteMessage configuredOne = local.hop(secureMessage((byte) 1), hop);
    RouteMessage configuredZero = local.hop(secureMessage((byte) 0), hop);

    assertEquals(NONCE, configuredOne.getNonce());
    assertEquals(originator, configuredOne.getOriginator());
    assertEquals(NONCE, configuredZero.getNonce());
    assertArrayEquals(local.wire(secureMessage((byte) 2)), local.wire(secureMessage((byte) 1)));
  }

  @Test
  @DisplayName("a message that is not secure carries no nonce and no originator, in version 2 as in version 1")
  void plainMessageInVersion2() throws IOException {
    // read once, as it arrives; a hop writes it on in its own configured version, 1, so there is no second round
    RouteMessage copy = assertInstanceOf(RouteMessage.class, local.read(local.wire(new RouteMessage(TARGET, inner, (byte) 2)), hop));

    assertFalse(copy.getOptions().isSecure());
    assertNull(copy.getOriginator());
    assertEquals(0, copy.getNonce());
    // version 1 is unchanged: one byte shorter than version 2, which adds the flags byte
    assertEquals(local.wire(new RouteMessage(TARGET, inner, (byte) 1)).length + 1,
        local.wire(new RouteMessage(TARGET, inner, (byte) 2)).length);
  }

  @Test
  @DisplayName("the redundant copy flag round-trips, with and without the secure flag")
  void redundantCopyFlag() throws IOException {
    RouteMessage redundantOnly = new RouteMessage(TARGET, inner, (byte) 2);
    redundantOnly.getOptions().setRedundantCopy(true);
    RouteMessage redundantSecure = secureMessage((byte) 2);
    redundantSecure.getOptions().setRedundantCopy(true);

    RouteMessage onlyCopy = local.hop(redundantOnly, hop);
    RouteMessage secureCopy = local.hop(redundantSecure, hop);

    assertTrue(onlyCopy.getOptions().isRedundantCopy());
    assertFalse(onlyCopy.getOptions().isSecure());
    assertTrue(secureCopy.getOptions().isRedundantCopy());
    assertTrue(secureCopy.getOptions().isSecure());
    assertEquals(originator, secureCopy.getOriginator());
  }

  @Test
  @DisplayName("a message to a destination handle keeps it in version 2")
  void destinationHandle() throws IOException {
    RouteMessage message = secureMessage((byte) 2);
    message.setDestinationHandle(originator);

    RouteMessage copy = local.hop(message, hop);

    assertEquals(originator, copy.getDestinationHandle());
    assertEquals(NONCE, copy.getNonce());
  }

  @Test
  @DisplayName("a secure message without an originator cannot be written")
  void secureWithoutOriginator() {
    RouteMessage message = new RouteMessage(TARGET, inner, (byte) 2);
    message.getOptions().setSecure(true);

    assertThrows(IOException.class, () -> local.wire(message));
  }

  @Test
  @DisplayName("flags this node does not know are refused")
  void unknownFlags() throws IOException {
    byte[] version1 = local.wire(new RouteMessage(TARGET, inner, (byte) 1));
    byte[] version2 = local.wire(new RouteMessage(TARGET, inner, (byte) 2));
    int versionIndex = 0;
    while (version1[versionIndex] == version2[versionIndex]) versionIndex++;
    // version byte, int auxAddress, boolean hasDestinationHandle, the target id, then the flags byte
    int flagsIndex = versionIndex + 1 + Integer.BYTES + 1 + Id.IdBitLength / 8;
    assertEquals(0, version2[flagsIndex]);
    byte[] unknown = version2.clone();
    unknown[flagsIndex] = (byte) 0x80;

    assertThrows(IOException.class, () -> local.read(unknown, hop));
    assertInstanceOf(RouteMessage.class, local.read(version2, hop));
  }
}
