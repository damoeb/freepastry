package rice.pastry.secure;

import org.jspecify.annotations.Nullable;
import org.mpisws.p2p.transport.util.TokenBucketMap;
import rice.pastry.Id;

/** The two token buckets that bound how many receipts a root signs: one for the whole node, one per previous hop. */
final class ReceiptBudget {

  private final TokenBucketMap<Boolean> nodeWide;
  private final TokenBucketMap<Id> perHop;

  ReceiptBudget(SecureRouting.Config config) {
    this.nodeWide = new TokenBucketMap<>(config.receiptsPerSecond(), config.receiptBurst(), 1);
    this.perHop = new TokenBucketMap<>(config.receiptsPerPeerPerSecond(), config.receiptPerPeerBurst(),
        config.maxPeers());
  }

  /**
   * Takes one token from the bucket of the previous hop first, then one from the node-wide bucket, so a hop over its
   * own budget cannot drain the node-wide budget that honest hops share. If the hop's token is taken but the
   * node-wide bucket is empty, the hop's token stays spent.
   *
   * @param previousHopId the hop that delivered the lookup, or null if it came from this node
   * @return whether a receipt may be sent
   */
  boolean tryTake(@Nullable Id previousHopId, long nowMillis) {
    return (previousHopId == null || perHop.tryTake(previousHopId, nowMillis))
        && nodeWide.tryTake(Boolean.TRUE, nowMillis);
  }
}
