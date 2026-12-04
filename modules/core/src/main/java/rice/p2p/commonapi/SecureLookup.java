package rice.p2p.commonapi;

import java.util.concurrent.CompletableFuture;

/**
 * Lookups that do not trust one root's word (secure design 2d, Castro et al.): the lookup is sent as several redundant
 * copies, each started at a different neighbour and forwarded through the constrained routing table only, and every
 * copy's root proves itself with a signed receipt that passes the routing failure test. Obtained from
 * {@link Endpoint#secureLookup()}.
 *
 * <p>All futures complete on the node's selector thread. A lookup that cannot find a verified root fails with a
 * {@link SecureLookupFailedException}; one on a node without secure routing (plain mode) fails with an
 * {@link UnsupportedOperationException}.
 */
public interface SecureLookup {

  /**
   * @param key the key to look up
   * @param k how many handles to return, at least 1
   * @return the (at most) {@code k} nodes closest to {@code key} named by the verified leaf sets of the roots that the
   *     redundant copies reached: the replica set of the key, closest first
   */
  CompletableFuture<NodeHandleSet> replicaSet(Id key, int k);

  /**
   * @param key the key to look up
   * @return the root of {@code key}: from one secure lookup if its failure test passes, otherwise by redundant routing
   */
  CompletableFuture<NodeHandle> root(Id key);

  /** @return a lookup service that fails every request with an {@link UnsupportedOperationException} */
  static SecureLookup unsupported() {
    return new SecureLookup() {
      @Override
      public CompletableFuture<NodeHandleSet> replicaSet(Id key, int k) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException("this endpoint has no secure lookup: secure routing is off"));
      }

      @Override
      public CompletableFuture<NodeHandle> root(Id key) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException("this endpoint has no secure lookup: secure routing is off"));
      }
    };
  }
}
