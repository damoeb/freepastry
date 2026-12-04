package rice.pastry.adversary;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;

import rice.p2p.commonapi.Application;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.commonapi.RouteMessage;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.commonapi.PastryEndpoint;
import rice.pastry.commonapi.PastryEndpointMessage;
import rice.pastry.routing.SendOptions;
import rice.pastry.secure.SignedDelivery;
import rice.pastry.secure.SignedEnvelope;
import rice.pastry.secure.LookupVerdict;

/**
 * The workload application on every node: a lookup is a request routed to the key; the node it is delivered to
 * records the delivery and answers the requester directly with its own id, the root it claims. A malicious node that
 * drops does not deliver or answer; a misrouting one answers as if it were the root.
 */
final class HarnessApplication implements Application {

  static final String INSTANCE = "adversary";

  /** What the application reports to the harness. */
  interface Listener {
    /** A lookup request reached {@code member}; returns whether it answers. */
    boolean lookupArrived(long lookupId, Oracle.Member member, boolean isPayloadAltered);

    void lookupAnswered(long lookupId, rice.pastry.Id claimedRoot);
  }

  private final PastryEndpoint endpoint;
  private final Oracle.Member member;
  private final Listener listener;

  HarnessApplication(Oracle.Member member, Listener listener) {
    this.member = member;
    this.listener = listener;
    endpoint = (PastryEndpoint) member.node.buildEndpoint(this, INSTANCE);
    endpoint.setDeserializer((buf, type, priority, sender) -> {
      // the direct simulator passes message objects; only the payload of a signed envelope is ever read
      if (type != LookupRequest.TYPE) throw new IOException("unexpected message type " + type);
      return LookupRequest.read(buf, (rice.pastry.NodeHandle) sender);
    });
    endpoint.register();
  }

  void lookup(long lookupId, rice.pastry.Id key) {
    endpoint.route(key, new LookupRequest(lookupId, endpoint.getLocalNodeHandle()), null);
  }

  /** A lookup request in a signed envelope (design 6): the root's endpoint verifies it before this application sees it. */
  void signedLookup(long lookupId, rice.pastry.Id key) {
    endpoint.route(key, new LookupRequest(lookupId, endpoint.getLocalNodeHandle()), null, null, SendOptions.signed());
  }

  /** @return the signed envelope service of this node's endpoint, null without secure routing */
  SignedDelivery signedDelivery() {
    return endpoint.getSignedDelivery();
  }

  /**
   * What a {@link Behaviour.Modify} node does to a routed message: the payload of a lookup request, or of the signed
   * envelope around one, is replaced by an altered one.
   *
   * @return whether {@code message} carried a lookup request and was altered
   */
  static boolean alterPayload(rice.pastry.routing.RouteMessage message) {
    if (!(message.getInternalMessage() instanceof PastryEndpointMessage endpointMessage)) return false;
    if (endpointMessage.getMessage() instanceof LookupRequest request) {
      message.setMessage(request.altered());
      return true;
    }
    if (endpointMessage.getMessage() instanceof SignedEnvelope envelope && envelope.payloadType() == LookupRequest.TYPE) {
      byte[] payload = envelope.payload();
      payload[payload.length - 1] = LookupRequest.ALTERED;
      // a clever attacker makes the hash fit the payload; the signature still does not fit the hash
      message.setMessage(new SignedEnvelope(envelope.origin(), envelope.certificate(), envelope.timestampMillis(),
          envelope.nonce(), SignedEnvelope.hash(payload), envelope.signature(), envelope.payloadType(),
          envelope.payloadPriority(), payload));
      return true;
    }
    return false;
  }

  /** A secure lookup (design 2b); the future holds the verdict of its routing failure test. */
  CompletableFuture<LookupVerdict> secureLookup(long lookupId, rice.pastry.Id key) {
    return endpoint.routeSecure(key, new LookupRequest(lookupId, endpoint.getLocalNodeHandle()), null);
  }

  /** The redundant retry of a secure lookup (design 2d): the root of {@code key} from verified receipts. */
  CompletableFuture<NodeHandle> secureRoot(rice.pastry.Id key) {
    return endpoint.secureLookup().root(key);
  }

  @Override
  public void deliver(Id id, Message message) {
    if (message instanceof LookupRequest request) {
      if (listener.lookupArrived(request.lookupId, member, request.isAltered)) {
        endpoint.route(null, new LookupReply(request.lookupId, member.id), request.origin);
      }
    } else if (message instanceof LookupReply reply) {
      listener.lookupAnswered(reply.lookupId, reply.claimedRoot);
    }
  }

  @Override
  public boolean forward(RouteMessage message) {
    return true;
  }

  @Override
  public void update(NodeHandle handle, boolean joined) {}

  /** A lookup, routed to its key. */
  static final class LookupRequest implements RawMessage {
    static final short TYPE = 1;
    static final byte ALTERED = 1;
    final long lookupId;
    final NodeHandle origin;
    /** a malicious hop changed the payload */
    final boolean isAltered;

    LookupRequest(long lookupId, NodeHandle origin) {
      this(lookupId, origin, false);
    }

    private LookupRequest(long lookupId, NodeHandle origin, boolean isAltered) {
      this.lookupId = lookupId;
      this.origin = origin;
      this.isAltered = isAltered;
    }

    LookupRequest altered() {
      return new LookupRequest(lookupId, origin, true);
    }

    /** Reads the payload of a signed envelope: the id of the sender stands in for its handle, which the envelope carries. */
    static LookupRequest read(rice.p2p.commonapi.rawserialization.InputBuffer buf, rice.pastry.NodeHandle sender) throws IOException {
      long lookupId = buf.readLong();
      rice.pastry.Id.build(buf);
      return new LookupRequest(lookupId, sender, buf.readByte() == ALTERED);
    }

    @Override
    public int getPriority() {
      return Message.MEDIUM_PRIORITY;
    }

    @Override
    public short getType() {
      return TYPE;
    }

    /** The id stands in for the origin's handle: a signed envelope carries the handle itself, and the byte estimate needs no more. */
    @Override
    public void serialize(OutputBuffer buf) throws IOException {
      buf.writeLong(lookupId);
      origin.getId().serialize(buf);
      buf.writeByte(isAltered ? ALTERED : 0);
    }
  }

  /** The answer to a lookup, sent directly to the requester. */
  static final class LookupReply implements RawMessage {
    static final short TYPE = 2;
    final long lookupId;
    final rice.pastry.Id claimedRoot;

    LookupReply(long lookupId, rice.pastry.Id claimedRoot) {
      this.lookupId = lookupId;
      this.claimedRoot = claimedRoot;
    }

    @Override
    public int getPriority() {
      return Message.MEDIUM_PRIORITY;
    }

    @Override
    public short getType() {
      return TYPE;
    }

    @Override
    public void serialize(OutputBuffer buf) throws IOException {
      buf.writeLong(lookupId);
      claimedRoot.serialize(buf);
    }
  }
}
