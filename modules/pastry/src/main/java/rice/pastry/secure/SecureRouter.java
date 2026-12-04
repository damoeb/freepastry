package rice.pastry.secure;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.messaging.MessageDispatch;
import rice.pastry.routing.RouteMessage;
import rice.pastry.routing.RouterStrategy;
import rice.pastry.standard.RapidRerouter;

/**
 * The router of a node with a constrained routing table (design 2c): a {@link RapidRerouter} that forwards the
 * redundant copies of a secure lookup through the {@link ConstrainedRoutingTable} only, and every other message as
 * before. The constrained table cannot be steered by faked proximity, so a copy's path depends on ids, not on who
 * answers pings fastest. Where the table has no entry that makes progress the copy falls back to the leaf set, which is
 * also id-defined; it never uses the proximity table.
 *
 * <p>A node whose table is empty yet (just joined) still routes redundant copies, by the leaf set alone, so a copy
 * reaches the key's root as soon as the key is within the leaf set range of some hop.
 */
public class SecureRouter extends RapidRerouter {

  public SecureRouter(PastryNode thePastryNode, MessageDispatch dispatch, RouterStrategy strategy) {
    super(thePastryNode, dispatch, strategy);
  }

  @Override
  protected Iterator<NodeHandle> getBestRoutingCandidates(RouteMessage msg, Id target) {
    ConstrainedRoutingTable table = thePastryNode.getConstrainedRoutingTable();
    if (table == null || !msg.getOptions().isRedundantCopy()) return super.getBestRoutingCandidates(msg, target);
    int lsPos = thePastryNode.getLeafSet().mostSimilar(target);
    if (lsPos == 0) return Collections.singleton(thePastryNode.getLocalHandle()).iterator();
    List<NodeHandle> candidates = new ArrayList<>();
    if (!isWithinLeafSetRange(target, lsPos)) candidates.addAll(table.candidatesFor(target));
    candidates.addAll(getLeafSetCandidates(lsPos));
    return candidates.iterator();
  }
}
