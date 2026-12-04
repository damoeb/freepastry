package rice.p2p.commonapi;

import org.jspecify.annotations.Nullable;

/**
 * What an endpoint knows about where a delivered message came from (design 6, message integrity).
 *
 * @param previousHop the node the message arrived from, as the transport saw it; null if it was created on this node
 *     or the endpoint cannot tell. For a message routed over several hops this is only the last relay.
 * @param authenticatedOrigin the node that sent the message, proved by its signature, for a message that was sent
 *     with {@code SendOptions.signed()} and passed verification; null for every other message, whatever sender the
 *     message names inside.
 */
public record DeliveryContext(@Nullable NodeHandle previousHop, @Nullable NodeHandle authenticatedOrigin) {

  /** @return the context of a message that carries no proof of its origin */
  public static DeliveryContext unsigned(@Nullable NodeHandle previousHop) {
    return new DeliveryContext(previousHop, null);
  }

  /** @return whether the origin of the message was verified by a signature */
  public boolean isOriginAuthenticated() {
    return authenticatedOrigin != null;
  }
}
