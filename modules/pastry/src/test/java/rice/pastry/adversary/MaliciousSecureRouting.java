package rice.pastry.adversary;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import rice.environment.random.RandomSource;
import rice.pastry.Id;
import rice.pastry.PastryNode;
import rice.pastry.routing.RouteMessage;
import rice.pastry.secure.NodeSigner;
import rice.pastry.secure.SecureRouting;

/**
 * The secure routing service of a malicious node. A dropping node that is the root of a lookup answers nothing, so it
 * sends no receipt ({@link Behaviour.Drop}); with {@link Behaviour.ForgeReceipt}, a colluder that a misrouting node
 * sent a lookup to signs a receipt for itself with a leaf set of colluders only, the ones around it in the id space,
 * to pass as the root.
 */
final class MaliciousSecureRouting extends SecureRouting {

  private static final int FORGED_SIDE_SIZE = 12;

  private final PastryNode local;
  private final Colluders colluders;
  private final Behaviour.Drop drop;
  private final boolean isForging;

  MaliciousSecureRouting(PastryNode local, NodeSigner signer, RandomSource random, Config config, Colluders colluders) {
    super(local, signer, random, config);
    this.local = local;
    this.colluders = colluders;
    this.drop = colluders.scenario().behaviour(Behaviour.Drop.class);
    this.isForging = colluders.scenario().has(Behaviour.ForgeReceipt.class);
  }

  @Override
  protected boolean isEmittingReceipt(RouteMessage message) {
    if (!colluders.isAttacking()) return true;
    // a dropper that is the root delivers nothing and answers nothing, as AdversarialRing.lookupArrived has it
    if (drop != null && (drop.targetRange() == null || drop.targetRange().containsId(message.getTarget()))
        && drop.probability() >= 1.0) {
      return false;
    }
    return true;
  }

  @Override
  protected List<Id> receiptLeafSetIds(Id key) {
    if (!isForging || !colluders.isAttacking()) return super.receiptLeafSetIds(key);
    List<Id> ring = new ArrayList<>();
    for (Oracle.Member colluder : colluders.oracle().liveMalicious()) ring.add(colluder.id);
    ring.sort(Comparator.naturalOrder());
    int self = ring.indexOf(local.getNodeId());
    List<Id> forged = new ArrayList<>();
    for (int offset = -FORGED_SIDE_SIZE; offset <= FORGED_SIDE_SIZE; offset++) {
      int index = self + offset;
      if (index >= 0 && index < ring.size()) forged.add(ring.get(index));
    }
    return forged;
  }
}
