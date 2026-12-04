package rice.pastry.secure;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import rice.environment.params.Parameters;
import rice.p2p.commonapi.NodeHandleSet;
import rice.p2p.commonapi.SecureLookup;
import rice.p2p.commonapi.SecureLookupFailedException;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.NodeSet;
import rice.pastry.PastryNode;
import rice.selector.TimerTask;

/**
 * Redundant routing to the replica set (design 2d, Castro et al.), the node's {@link SecureLookup}.
 *
 * <p>A lookup is sent as {@code pastry_secure_redundancy} copies, each handed to a different member of this node's
 * leaf set and from there forwarded through the constrained routing tables only, which a colluder cannot steer by
 * faking proximity. Every copy's root answers with a signed receipt that must pass the routing failure test. Each
 * verified root is then asked for a signed statement of its leaf set (also checked), and the replica set is the
 * {@code k} nodes closest to the key among the union of the verified leaf sets that pass this node's identity policy.
 * A lookup succeeds if one copy reached an honest root, which with independent paths has probability about
 * {@code 1 - (1 - (1 - f)^h)^r}.
 *
 * <p>Selector thread only; the futures complete on it.
 */
@SuppressWarnings("FutureReturnValueIgnored") // every callback completes the future that the caller holds
public final class RedundantRouting implements SecureLookup {

  /** The parameters of redundant routing, {@code pastry_secure_redundancy} and {@code pastry_secure_lookup_timeout_millis}. */
  public record Config(int redundancy, long lookupTimeoutMillis) {

    public Config {
      if (redundancy < 1) throw new IllegalArgumentException("pastry_secure_redundancy must be at least 1: " + redundancy);
      if (lookupTimeoutMillis <= 0) throw new IllegalArgumentException("pastry_secure_lookup_timeout_millis must be positive");
    }

    public static Config fromParameters(Parameters parameters) {
      return new Config(parameters.getInt("pastry_secure_redundancy"),
          parameters.getLong("pastry_secure_lookup_timeout_millis"));
    }
  }

  private final PastryNode node;
  private final SecureRouting secureRouting;
  private final Config config;

  RedundantRouting(PastryNode node, SecureRouting secureRouting, Config config) {
    this.node = node;
    this.secureRouting = secureRouting;
    this.config = config;
  }

  @Override
  public CompletableFuture<NodeHandleSet> replicaSet(rice.p2p.commonapi.Id key, int k) {
    CompletableFuture<NodeHandleSet> result = new CompletableFuture<>();
    if (k < 1) return CompletableFuture.failedFuture(new IllegalArgumentException("k must be at least 1: " + k));
    Id target = (Id) key;
    node.getEnvironment().getSelectorManager().invoke(() -> start(target, k, result));
    return result;
  }

  @Override
  public CompletableFuture<rice.p2p.commonapi.NodeHandle> root(rice.p2p.commonapi.Id key) {
    CompletableFuture<rice.p2p.commonapi.NodeHandle> result = new CompletableFuture<>();
    Id target = (Id) key;
    node.getEnvironment().getSelectorManager().invoke(() -> {
      secureRouting.lookupRoot(target, null, false).whenComplete((verdict, failure) -> {
        if (failure == null && verdict.isPassed() && verdict.root() != null) {
          result.complete(verdict.root());
          return;
        }
        // the cheap path failed its test: go redundant
        replicaSet(target, 1).whenComplete((set, redundantFailure) -> {
          if (redundantFailure != null) {
            result.completeExceptionally(redundantFailure);
          } else {
            result.complete(set.getHandle(0));
          }
        });
      });
    });
    return result;
  }

  private void start(Id key, int k, CompletableFuture<NodeHandleSet> result) {
    TimerTask timeout = new TimerTask() {
      @Override
      public void run() {
        result.completeExceptionally(new SecureLookupFailedException("the lookup of " + key + " timed out"));
      }
    };
    node.getEnvironment().getSelectorManager().schedule(timeout, config.lookupTimeoutMillis());
    result.whenComplete((ignored, failure) -> timeout.cancel());

    List<NodeHandle> firstHops = firstHops();
    List<CompletableFuture<LookupVerdict>> copies = new ArrayList<>();
    if (firstHops.isEmpty()) {
      // no neighbour to start at: one copy from here, through this node's own constrained table
      copies.add(secureRouting.lookupRoot(key, null, true));
    } else {
      for (NodeHandle firstHop : firstHops) copies.add(secureRouting.lookupRoot(key, firstHop, true));
    }
    CompletableFuture.allOf(copies.toArray(CompletableFuture[]::new)).whenComplete((ignored, failure) -> {
      Map<Id, NodeHandle> roots = new LinkedHashMap<>();
      for (CompletableFuture<LookupVerdict> copy : copies) {
        LookupVerdict verdict = copy.getNow(null);
        if (verdict != null && verdict.isPassed() && verdict.root() != null) {
          roots.putIfAbsent(verdict.root().getNodeId(), verdict.root());
        }
      }
      if (roots.isEmpty()) {
        result.completeExceptionally(new SecureLookupFailedException("none of " + copies.size()
            + " redundant copies of the lookup of " + key + " reached a root that passed the failure test"));
        return;
      }
      collectNeighbours(key, k, new ArrayList<>(roots.values()), result);
    });
  }

  private void collectNeighbours(Id key, int k, List<NodeHandle> roots, CompletableFuture<NodeHandleSet> result) {
    List<CompletableFuture<VerifiedNeighbours>> statements = new ArrayList<>();
    for (NodeHandle root : roots) statements.add(secureRouting.requestNeighbours(root, key));
    CompletableFuture.allOf(statements.toArray(CompletableFuture[]::new)).whenComplete((ignored, failure) -> {
      Map<Id, NodeHandle> candidates = new LinkedHashMap<>();
      for (NodeHandle root : roots) candidates.putIfAbsent(root.getNodeId(), root);
      for (CompletableFuture<VerifiedNeighbours> statement : statements) {
        VerifiedNeighbours verified = statement.getNow(null);
        if (verified == null || !verified.isPassed()) continue;
        for (NodeHandle handle : verified.leafSet()) candidates.putIfAbsent(handle.getNodeId(), handle);
      }
      List<NodeHandle> ordered = new ArrayList<>(candidates.values());
      ordered.sort(Comparator.comparing((NodeHandle handle) -> handle.getNodeId().distance(key)));
      NodeSet set = new NodeSet();
      for (NodeHandle handle : ordered) {
        if (set.size() >= k) break;
        if (node.acceptsIdentity(handle)) set.put(handle);
      }
      if (set.size() == 0) {
        result.completeExceptionally(new SecureLookupFailedException("no node near " + key + " passed the identity policy"));
      } else {
        result.complete(set);
      }
    });
  }

  /** @return up to {@code pastry_secure_redundancy} distinct live members of the leaf set, drawn at random */
  private List<NodeHandle> firstHops() {
    List<NodeHandle> candidates = new ArrayList<>();
    for (NodeHandle handle : node.getLeafSet().getUniqueSet()) {
      if (!handle.equals(node.getLocalHandle()) && handle.getLiveness() < NodeHandle.LIVENESS_SUSPECTED) {
        candidates.add(handle);
      }
    }
    // a stable order first, so that the shuffle depends on the random source alone
    candidates.sort(Comparator.comparing(NodeHandle::getNodeId));
    for (int i = candidates.size() - 1; i > 0; i--) Collections.swap(candidates, i, secureRouting.random().nextInt(i + 1));
    return candidates.subList(0, Math.min(config.redundancy(), candidates.size()));
  }
}
