package rice.pastry.secure;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.slf4j.event.Level;
import rice.environment.params.Parameters;
import rice.environment.random.RandomSource;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.client.PastryAppl;
import rice.pastry.messaging.Message;
import rice.pastry.messaging.PastryMessageDeserializer;
import rice.pastry.routing.RouteMessage;
import rice.pastry.routing.SendOptions;

/**
 * Secure routing at one node (design 2b): the routing failure test of the lookups this node originates, and the root
 * receipts of the secure lookups it delivers.
 *
 * <p>Originator: {@link #beginLookup} gives a secure route message its nonce and this node as its originator, and waits
 * for the root's {@link RootReceipt}; {@link RoutingFailureTest} then decides, or the receipt timeout does. The
 * verdict goes to the lookup's future and to the listeners.
 *
 * <p>Root: {@link #rootDelivered} runs when the router delivers a secure message here, before the application sees it.
 * It signs {@code (key, nonce, root, leaf set, time)} on the processing thread and sends the receipt straight to the
 * originator. Signing is bounded by two token buckets (design 3f): receipts per second of the whole node, and per
 * previous hop, so a lookup flood cannot fill the processing queue; a lookup over the budget gets no receipt and fails
 * its test at the originator.
 *
 * <p>The originator named in a routed message is a claim of the sender, and the receipt goes to its address: a hop could
 * name a victim to have receipts sent there. The per-hop budget bounds this to a few receipts per second per hop.
 *
 * <p>Selector thread only, apart from the signing.
 */
public class SecureRouting extends PastryAppl {

  /** The parameters of secure routing, read from {@code pastry_secure_*}. */
  public record Config(long receiptTimeoutMillis, double gamma, double receiptsPerSecond, double receiptBurst,
      double receiptsPerPeerPerSecond, double receiptPerPeerBurst, int maxPendingLookups, int maxPeers) {

    public Config {
      if (receiptTimeoutMillis <= 0) throw new IllegalArgumentException("pastry_secure_receipt_timeout_millis must be positive");
      if (!(gamma > 1)) throw new IllegalArgumentException("pastry_secure_density_gamma must be above 1: " + gamma);
      if (maxPendingLookups <= 0) throw new IllegalArgumentException("pastry_secure_max_pending_lookups must be positive");
    }

    public static Config fromParameters(Parameters parameters) {
      return new Config(parameters.getLong("pastry_secure_receipt_timeout_millis"),
          parameters.getDouble("pastry_secure_density_gamma"),
          parameters.getDouble("pastry_secure_receipts_per_second"),
          parameters.getDouble("pastry_secure_receipt_burst"),
          parameters.getDouble("pastry_secure_receipts_per_peer_per_second"),
          parameters.getDouble("pastry_secure_receipt_per_peer_burst"),
          parameters.getInt("pastry_secure_max_pending_lookups"),
          parameters.getInt("pastry_budget_max_peers"));
    }
  }

  /** a lookup that waits for its receipt */
  private static final class Pending {
    final Id key;
    final CompletableFuture<LookupVerdict> future = new CompletableFuture<>();
    final rice.selector.TimerTask timeout;

    Pending(Id key, rice.selector.TimerTask timeout) {
      this.key = key;
      this.timeout = timeout;
    }
  }

  /** a neighbour statement that waits for its answer */
  private static final class PendingNeighbours {
    final Id key;
    final NodeHandle target;
    final CompletableFuture<VerifiedNeighbours> future = new CompletableFuture<>();
    final rice.selector.TimerTask timeout;

    PendingNeighbours(Id key, NodeHandle target, rice.selector.TimerTask timeout) {
      this.key = key;
      this.target = target;
      this.timeout = timeout;
    }
  }

  private final NodeSigner signer;
  private final RandomSource random;
  private final Config config;
  private final IdSpaceMonitor monitor;
  private final ReceiptBudget receiptBudget;
  private final Map<Long, Pending> pending = new LinkedHashMap<>();
  private final Map<Long, PendingNeighbours> pendingNeighbours = new LinkedHashMap<>();
  private @Nullable RedundantRouting redundantRouting;
  private final List<Consumer<LookupVerdict>> listeners = new ArrayList<>();
  private int refusedReceipts;
  private int ignoredReceipts;

  /**
   * Creates the service and registers it at the node's dispatcher; {@link PastryNode#setSecureRouting} is the
   * caller's to do.
   *
   * @param signer signs receipts and checks those of other nodes
   * @param random the source of lookup nonces: a {@code SecureRandom}-backed one in production, the seeded one in
   *     the simulator
   */
  public SecureRouting(PastryNode node, NodeSigner signer, RandomSource random, Config config) {
    super(node, null, SecureRoutingAddress.getCode(), new ReceiptDeserializer(node));
    this.signer = signer;
    this.random = random;
    this.config = config;
    this.monitor = new IdSpaceMonitor(node.getLeafSet());
    this.receiptBudget = new ReceiptBudget(config);
  }

  private static final class ReceiptDeserializer extends PastryMessageDeserializer {
    ReceiptDeserializer(PastryNode pn) {
      super(pn);
    }

    @Override
    public Message deserialize(InputBuffer buf, short type, int priority, rice.pastry.NodeHandle sender)
        throws IOException {
      SecureMessageType messageType = SecureMessageType.find(type);
      if (messageType == null) throw new IOException("Unknown message type " + type + " for " + getClass().getName());
      return switch (messageType) {
        case ROOT_RECEIPT -> RootReceipt.build(buf, pn);
        case LOOKUP_PROBE -> LookupProbe.build(buf);
        case REQUEST_NEIGHBOURS -> RequestNeighbours.build(buf, pn);
        case SIGNED_NEIGHBOURS -> SignedNeighbours.build(buf, pn);
      };
    }
  }

  /** @return the random source of lookup nonces, for other secure services */
  RandomSource random() {
    return random;
  }

  /** @return the signer of this node, for other secure services */
  public NodeSigner signer() {
    return signer;
  }

  /** @return the estimate of the ring's id spacing that the density test uses */
  public IdSpaceMonitor idSpaceMonitor() {
    return monitor;
  }

  /** @param listener told the verdict of every lookup this node originates, on the selector thread */
  public void addListener(Consumer<LookupVerdict> listener) {
    listeners.add(listener);
  }

  /** @return how many receipts this node did not send because it was over its receipt budget */
  public int refusedReceiptCount() {
    return refusedReceipts;
  }

  /** @return how many receipts this node received and ignored because they did not verify or did not answer a lookup */
  public int ignoredReceiptCount() {
    return ignoredReceipts;
  }

  // ----- originator -----

  /**
   * Makes {@code message} a secure lookup of this node: sets its nonce and originator, and starts waiting for the
   * receipt.
   *
   * @param message a route message created on this node, not yet routed
   * @return the verdict, completed on the selector thread when the receipt has been checked or the timeout expired
   */
  public CompletableFuture<LookupVerdict> beginLookup(RouteMessage message) {
    long nonce = random.nextLong();
    while (pending.containsKey(nonce)) nonce = random.nextLong();
    final long lookupNonce = nonce;
    if (pending.size() >= config.maxPendingLookups()) {
      Iterator<Long> oldest = pending.keySet().iterator();
      complete(oldest.next(), RoutingFailureTest.Outcome.TIMEOUT, null, Double.NaN);
    }
    Id key = message.getTarget();
    rice.selector.TimerTask timeout = new rice.selector.TimerTask() {
      @Override
      public void run() {
        complete(lookupNonce, RoutingFailureTest.Outcome.TIMEOUT, null, Double.NaN);
      }
    };
    Pending lookup = new Pending(key, timeout);
    pending.put(lookupNonce, lookup);
    thePastryNode.getEnvironment().getSelectorManager().schedule(timeout, config.receiptTimeoutMillis());
    message.setSecureLookup(lookupNonce, thePastryNode.getLocalHandle());
    return lookup.future;
  }

  private void complete(long nonce, RoutingFailureTest.Outcome outcome, @Nullable NodeHandle root,
      double receiptSpacing) {
    complete(nonce, outcome, root, receiptSpacing, List.of());
  }

  private void complete(long nonce, RoutingFailureTest.Outcome outcome, @Nullable NodeHandle root,
      double receiptSpacing, List<Id> leafSetIds) {
    Pending lookup = pending.remove(nonce);
    if (lookup == null) return;
    lookup.timeout.cancel();
    LookupVerdict verdict = new LookupVerdict(lookup.key, nonce, outcome, root, receiptSpacing, monitor.meanSpacing(),
        leafSetIds);
    lookup.future.complete(verdict);
    for (Consumer<LookupVerdict> listener : List.copyOf(listeners)) {
      try {
        listener.accept(verdict);
      } catch (RuntimeException e) {
        logger.warn("A secure lookup listener threw", e);
      }
    }
  }

  @Override
  public void messageForApplication(Message msg) {
    switch (msg) {
      case RootReceipt receipt -> receiptArrived(receipt);
      case RequestNeighbours request -> answerNeighbours(request);
      case SignedNeighbours statement -> statementArrived(statement);
      case LookupProbe probe -> logger.trace("Ignoring {}: the receipt of the root is the answer", probe);
      default ->
        // the deserializer of this address only reads these, so only a local caller gets here
        throw new IllegalStateException("SecureRouting: received message is of unknown type: " + msg);
    }
  }

  private void receiptArrived(RootReceipt receipt) {
    Pending lookup = pending.get(receipt.nonce());
    if (lookup == null) {
      logger.trace("Ignoring {}: no lookup waits for it", receipt);
      return;
    }
    long nowMillis = thePastryNode.getEnvironment().getTimeSource().currentTimeMillis();
    double ownSpacing = monitor.meanSpacing();
    RoutingFailureTest.Outcome outcome = RoutingFailureTest.check(receipt, lookup.key, receipt.nonce(),
        thePastryNode.getNodeId(), signer, ownSpacing, config.gamma(), nowMillis);
    if (outcome == RoutingFailureTest.Outcome.BAD_SIGNATURE || outcome == RoutingFailureTest.Outcome.MISMATCH) {
      // not a verdict: anyone on the path knows the nonce, and a receipt that does not verify is no answer
      ignoredReceipts++;
      thePastryNode.getEnvironment().getLogRateLimiter().at(logger, Level.INFO, "secure.bad-receipt")
          .log("Ignoring {}: {}", receipt, outcome);
      return;
    }
    complete(receipt.nonce(), outcome, receipt.root(), DensityTest.meanSpacing(receipt.leafSetIds()),
        receipt.leafSetIds());
  }

  // ----- lookups for their own sake: constrained table and redundant routing -----

  /**
   * Looks up the root of {@code key} as a secure lookup that carries no application message, starting at {@code
   * firstHop} if given.
   *
   * @param firstHop the node to hand the lookup to, which then routes it (a redundant copy goes through that node's
   *     constrained table); null to route it from here
   * @param isRedundantCopy whether the lookup is one of the redundant copies, routed through constrained tables only
   * @return the verdict of the failure test; its {@link LookupVerdict#root()} is the root if the test passed
   */
  public CompletableFuture<LookupVerdict> lookupRoot(Id key, @Nullable NodeHandle firstHop, boolean isRedundantCopy) {
    RouteMessage message = new RouteMessage(key, new LookupProbe(), firstHop, new SendOptions(),
        thePastryNode.getConfig().routeMsgVersion());
    message.setPrevNode(thePastryNode.getLocalHandle());
    message.getOptions().setRedundantCopy(isRedundantCopy);
    message.setTransportLayerOptions(options);
    CompletableFuture<LookupVerdict> verdict = beginLookup(message);
    thePastryNode.getRouter().route(message);
    return verdict;
  }

  /** @return the redundant routing service of this node, the {@link rice.p2p.commonapi.SecureLookup} of its endpoints */
  public RedundantRouting redundantRouting() {
    RedundantRouting routing = redundantRouting;
    if (routing == null) {
      routing = new RedundantRouting(thePastryNode, this,
          RedundantRouting.Config.fromParameters(thePastryNode.getEnvironment().getParameters()));
      redundantRouting = routing;
    }
    return routing;
  }

  /**
   * Asks {@code target} for its signed statement of the leaf set around {@code key} and runs the routing failure test
   * on it: the node must be the closest of its leaf set to {@code key}, the set must be in ring order and pass the
   * density test. A request to this node is answered from its own leaf set, without a signature.
   *
   * @return the checked statement; its outcome is {@link RoutingFailureTest.Outcome#TIMEOUT} if no valid answer came in
   *     time, {@code pastry_secure_receipt_timeout_millis}
   */
  public CompletableFuture<VerifiedNeighbours> requestNeighbours(NodeHandle target, Id key) {
    if (target.getNodeId().equals(thePastryNode.getNodeId())) {
      List<NodeHandle> own = receiptLeafSet(key);
      return CompletableFuture.completedFuture(
          new VerifiedNeighbours(RoutingFailureTest.Outcome.PASSED, thePastryNode.getLocalHandle(), own));
    }
    long nonce = random.nextLong();
    while (pending.containsKey(nonce) || pendingNeighbours.containsKey(nonce)) nonce = random.nextLong();
    final long requestNonce = nonce;
    if (pendingNeighbours.size() >= config.maxPendingLookups()) {
      completeNeighbours(pendingNeighbours.keySet().iterator().next(), RoutingFailureTest.Outcome.TIMEOUT, List.of());
    }
    rice.selector.TimerTask timeout = new rice.selector.TimerTask() {
      @Override
      public void run() {
        completeNeighbours(requestNonce, RoutingFailureTest.Outcome.TIMEOUT, List.of());
      }
    };
    PendingNeighbours request = new PendingNeighbours(key, target, timeout);
    pendingNeighbours.put(requestNonce, request);
    thePastryNode.getEnvironment().getSelectorManager().schedule(timeout, config.receiptTimeoutMillis());
    thePastryNode.send(target, new RequestNeighbours(key, requestNonce, thePastryNode.getLocalHandle()), null, options);
    return request.future;
  }

  private void completeNeighbours(long nonce, RoutingFailureTest.Outcome outcome, List<NodeHandle> leafSet) {
    PendingNeighbours request = pendingNeighbours.remove(nonce);
    if (request == null) return;
    request.timeout.cancel();
    request.future.complete(new VerifiedNeighbours(outcome, request.target, leafSet));
  }

  private void statementArrived(SignedNeighbours statement) {
    PendingNeighbours request = pendingNeighbours.get(statement.nonce());
    if (request == null) {
      logger.trace("Ignoring {}: nobody waits for it", statement);
      return;
    }
    // only the node that was asked may answer
    boolean isFromTarget = statement.root().getNodeId().equals(request.target.getNodeId());
    long nowMillis = thePastryNode.getEnvironment().getTimeSource().currentTimeMillis();
    RoutingFailureTest.Outcome outcome = isFromTarget
        ? RoutingFailureTest.check(statement.asReceipt(), request.key, statement.nonce(), thePastryNode.getNodeId(),
            signer, monitor.meanSpacing(), config.gamma(), nowMillis)
        : RoutingFailureTest.Outcome.MISMATCH;
    if (outcome == RoutingFailureTest.Outcome.BAD_SIGNATURE || outcome == RoutingFailureTest.Outcome.MISMATCH) {
      ignoredReceipts++;
      thePastryNode.getEnvironment().getLogRateLimiter().at(logger, Level.INFO, "secure.bad-statement")
          .log("Ignoring {}: {}", statement, outcome);
      return;
    }
    completeNeighbours(statement.nonce(), outcome, statement.leafSet());
  }

  /**
   * The root side of {@link #requestNeighbours}: signs the leaf set around the key, within the receipt budget of the
   * requester.
   */
  @SuppressWarnings("FutureReturnValueIgnored") // the callback handles the failure
  private void answerNeighbours(RequestNeighbours request) {
    NodeHandle requester = request.requester();
    NodeHandle sender = thePastryNode.getDispatchingSender();
    if (!thePastryNode.acceptsNamedSender(requester, sender != null ? sender : requester)) return;
    if (!isAnsweringNeighbourRequests(request.key())) return;
    long nowMillis = thePastryNode.getEnvironment().getTimeSource().currentTimeMillis();
    if (!receiptBudget.tryTake(requester.getNodeId(), nowMillis)) {
      refusedReceipts++;
      thePastryNode.getEnvironment().getLogRateLimiter().at(logger, Level.INFO, "secure.receipt-budget")
          .log("No statement for {}: over the receipt budget", request);
      return;
    }
    Id key = request.key();
    long nonce = request.nonce();
    List<NodeHandle> leafSet = receiptLeafSet(key);
    List<Id> ids = new ArrayList<>(leafSet.size());
    for (NodeHandle handle : leafSet) ids.add(handle.getNodeId());
    NodeHandle root = thePastryNode.getLocalHandle();
    byte[] signed = RootReceipt.signedBytes(key, nonce, root.getNodeId(), requester.getNodeId(), ids, nowMillis);
    thePastryNode.process(() -> signer.sign(signed)).whenComplete((signature, failure) -> {
      if (failure != null) {
        logger.warn("Could not sign a statement for {}", request, failure);
        return;
      }
      thePastryNode.send(requester, new SignedNeighbours(key, nonce, root, requester.getNodeId(), leafSet, nowMillis,
          signer.credentials(), signature), null, options);
    });
  }

  /** @return whether this node answers {@link RequestNeighbours}; a hook for tests of dishonest nodes */
  protected boolean isAnsweringNeighbourRequests(Id key) {
    return true;
  }

  // ----- root -----

  /**
   * Called by the router when it delivers {@code message}, a secure lookup, on this node as its root (and before the
   * application sees it). Sends the originator a signed receipt unless the budget says no or {@link
   * #isEmittingReceipt} does.
   */
  @SuppressWarnings("FutureReturnValueIgnored") // the callback handles the failure
  public void rootDelivered(RouteMessage message) {
    NodeHandle originator = message.getOriginator();
    if (originator == null || !isEmittingReceipt(message)) return;
    long nowMillis = thePastryNode.getEnvironment().getTimeSource().currentTimeMillis();
    NodeHandle previousHop = message.getReceivedFrom();
    boolean isWithinBudget = receiptBudget.tryTake(previousHop == null ? null : previousHop.getNodeId(), nowMillis);
    if (!isWithinBudget) {
      refusedReceipts++;
      thePastryNode.getEnvironment().getLogRateLimiter().at(logger, Level.INFO, "secure.receipt-budget")
          .log("No receipt for {}: over the receipt budget", message);
      return;
    }
    Id key = message.getTarget();
    long nonce = message.getNonce();
    List<Id> leafSetIds = receiptLeafSetIds(key);
    NodeHandle root = thePastryNode.getLocalHandle();
    byte[] signed = RootReceipt.signedBytes(key, nonce, root.getNodeId(), originator.getNodeId(), leafSetIds, nowMillis);
    thePastryNode.process(() -> signer.sign(signed)).whenComplete((signature, failure) -> {
      if (failure != null) {
        logger.warn("Could not sign a receipt for {}", message, failure);
        return;
      }
      RootReceipt receipt = new RootReceipt(key, nonce, root, originator.getNodeId(), leafSetIds, nowMillis,
          signer.credentials(), signature);
      thePastryNode.send(originator, receipt, null, options);
    });
  }

  /** @return whether this node answers {@code message} with a receipt; a hook for tests of dishonest nodes */
  protected boolean isEmittingReceipt(RouteMessage message) {
    return true;
  }

  /** @return the leaf set ids for the receipt of {@code key}; a hook for tests of dishonest nodes */
  protected List<Id> receiptLeafSetIds(Id key) {
    List<Id> ids = new ArrayList<>();
    for (NodeHandle handle : receiptLeafSet(key)) ids.add(handle.getNodeId());
    return ids;
  }

  /** @return the leaf set handles for a statement about {@code key}, in ring order; a hook for tests of dishonest nodes */
  protected List<NodeHandle> receiptLeafSet(Id key) {
    return IdSpaceMonitor.ringOrderHandles(thePastryNode.getLeafSet(), key);
  }
}
