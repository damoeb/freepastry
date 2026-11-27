/*******************************************************************************

"FreePastry" Peer-to-Peer Application Development Substrate

Copyright 2002-2007, Rice University. Copyright 2006-2007, Max Planck Institute
for Software Systems.  All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are
met:

- Redistributions of source code must retain the above copyright
notice, this list of conditions and the following disclaimer.

- Redistributions in binary form must reproduce the above copyright
notice, this list of conditions and the following disclaimer in the
documentation and/or other materials provided with the distribution.

- Neither the name of Rice  University (RICE), Max Planck Institute for Software
Systems (MPI-SWS) nor the names of its contributors may be used to endorse or
promote products derived from this software without specific prior written
permission.

This software is provided by RICE, MPI-SWS and the contributors on an "as is"
basis, without any representations or warranties of any kind, express or implied
including, but not limited to, representations or warranties of
non-infringement, merchantability or fitness for a particular purpose. In no
event shall RICE, MPI-SWS or contributors be liable for any direct, indirect,
incidental, special, exemplary, or consequential damages (including, but not
limited to, procurement of substitute goods or services; loss of use, data, or
profits; or business interruption) however caused and on any theory of
liability, whether in contract, strict liability, or tort (including negligence
or otherwise) arising in any way out of the use of this software, even if
advised of the possibility of such damage.

*******************************************************************************/
package rice.pastry.standard;

import static rice.environment.params.ConfigChecks.requireNonNegative;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;

import org.jspecify.annotations.Nullable;
import org.slf4j.event.Level;
import rice.environment.Environment;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.MessageDeserializer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.client.PastryAppl;
import rice.pastry.messaging.Message;
import rice.pastry.messaging.PastryMessageDeserializer;
import rice.pastry.routing.BroadcastRouteRow;
import rice.pastry.routing.InitiateRouteSetMaintenance;
import rice.pastry.routing.RequestRouteRow;
import rice.pastry.routing.RouteProtocolAddress;
import rice.pastry.routing.RouteSet;
import rice.pastry.routing.RouteSetMessageType;
import rice.pastry.routing.RouteSetProtocol;
import rice.pastry.routing.RouteSetProtocolMessage;
import rice.pastry.routing.RoutingTable;

/**
 * An implementation of a simple route set protocol.
 *
 * @version $Id: StandardRouteSetProtocol.java,v 1.15 2005/03/11 00:58:02 jeffh
 *          Exp $
 *
 * @author Andrew Ladd
 * @author Peter Druschel
 */

public class StandardRouteSetProtocol extends PastryAppl implements RouteSetProtocol {
  /** how long a route row request of this node waits for its answer; a later row from that peer is unsolicited */
  static final long ROW_ANSWER_TIMEOUT_MILLIS = 60_000;

  /** peers and candidates the unsolicited-row rule remembers; the least recently used one is forgotten beyond */
  static final int MAX_REMEMBERED_PEERS = 1024;

  private final int maxTrials;

  /**
   * The unsolicited-row rule (design 2a), on in hardened routing: a route row this node never asked for is taken in at
   * most once per {@code pastry_rt_unsolicited_row_interval_millis} per sender, and puts only its sender directly
   * (the connection's peer) and handles for empty slots (the hole repair the row is for); every other handle becomes a
   * candidate that needs a second, independent source (another peer's row) before it enters the table.
   */
  private final boolean isCheckingUnsolicitedRows;

  /** {@code pastry_rt_unsolicited_row_interval_millis} */
  private final long unsolicitedRowIntervalMillis;

  /** when this node sent the route row requests not yet answered, per peer (selector thread only) */
  private final Map<Id, Deque<Long>> pendingRequestMillis = lruMap();

  /** when this node last took in an unsolicited row, per sender (selector thread only) */
  private final Map<Id, Long> lastUnsolicitedRowMillis = lruMap();

  /** handles named by one unsolicited row: candidate id to the id of the peer that named it (selector thread only) */
  private final Map<Id, Id> candidateSources = lruMap();

  private RoutingTable routeTable;

  private Environment environmet;


  static class SRSPDeserializer extends PastryMessageDeserializer {
    public SRSPDeserializer(PastryNode pn) {
      super(pn);
    }

    @Override
    public Message deserialize(InputBuffer buf, short type, int priority, NodeHandle sender) throws IOException {
      return switch (RouteSetMessageType.find(type)) {
        case REQUEST_ROUTE_ROW -> new RequestRouteRow(sender,buf);
        case BROADCAST_ROUTE_ROW -> {
          BroadcastRouteRow broadcastRouteRow = new BroadcastRouteRow(buf,pn,pn);
          // the connection's sender, for the maintenance budget; the body names a sender too
          broadcastRouteRow.setSender(sender);
          yield broadcastRouteRow;
        }
        case null -> throw new IOException("Unknown message type " + type + " for " + getClass().getName());
      };
    }
  }

  /**
   * Constructor.
   *
   * @param localNode the local node
   * @param routingTable the routing table
   */
  public StandardRouteSetProtocol(PastryNode localNode, RoutingTable routingTable) {
    this(localNode, routingTable, null);
  }

  public StandardRouteSetProtocol(PastryNode localNode, RoutingTable routingTable, MessageDeserializer deserializer) {
    this(localNode, routingTable, deserializer, false);
  }

  /**
   * @param isCheckingUnsolicitedRows whether the unsolicited-row rule applies (hardened routing, design 2a)
   */
  public StandardRouteSetProtocol(PastryNode localNode, RoutingTable routingTable,
      @Nullable MessageDeserializer deserializer, boolean isCheckingUnsolicitedRows) {
    super(localNode, null, RouteProtocolAddress.getCode(),  deserializer == null ? new SRSPDeserializer(localNode) : deserializer);
    this.environmet = localNode.getEnvironment();
    maxTrials = (1 << routingTable.baseBitLength()) / 2;
    routeTable = routingTable;
    this.isCheckingUnsolicitedRows = isCheckingUnsolicitedRows;
    this.unsolicitedRowIntervalMillis = isCheckingUnsolicitedRows
        ? requireNonNegative("pastry_rt_unsolicited_row_interval_millis",
            localNode.getEnvironment().getParameters().getLong("pastry_rt_unsolicited_row_interval_millis"))
        : 0;
  }

  private static <K, V> Map<K, V> lruMap() {
    return new LinkedHashMap<>(16, 0.75f, true) {
      @Override
      protected boolean removeEldestEntry(Map.Entry<K, V> eldest) {
        return size() > MAX_REMEMBERED_PEERS;
      }
    };
  }

  /**
   * Receives a message.
   *
   * @param msg the message.
   */

  @Override
  public void messageForApplication(Message msg) {
    if (!(msg instanceof RouteSetProtocolMessage routeSetMessage)) {
      // the deserializer of this address only reads route set messages, so only a local caller gets here
      throw new IllegalStateException(
          "StandardRouteSetProtocol: received message is of unknown type: " + msg);
    }
    switch (routeSetMessage) {
      case BroadcastRouteRow broadcastRouteRow -> {
        if (logger.isTraceEnabled()) logger.trace("Received "+broadcastRouteRow.toStringFull());
        if (!isWithinBudget(broadcastRouteRow.getSender(), false)) {
          return;
        }

        NodeHandle sender = broadcastRouteRow.getSender();
        if (isCheckingUnsolicitedRows && sender != null && !sender.equals(thePastryNode.getLocalHandle())
            && !isAnswerToRequest(sender)) {
          takeInUnsolicitedRow(sender, broadcastRouteRow.getRow());
          return;
        }

        RouteSet[] row = broadcastRouteRow.getRow();

        NodeHandle nodeHandle = broadcastRouteRow.from();
        if (nodeHandle.getLiveness() < NodeHandle.LIVENESS_DEAD)
          routeTable.put(nodeHandle);

        for (RouteSet routeSet : row) {
          RouteSet rs = routeSet;

          for (int j = 0; rs != null && j < rs.size(); j++) {
            nodeHandle = rs.get(j);
            if (nodeHandle.getLiveness() >= NodeHandle.LIVENESS_DEAD)
              continue;
            routeTable.put(nodeHandle);
          }
        }
      }

      // a remote node request one of our routeTable rows
      case RequestRouteRow requestRouteRow -> {

        int reqRow = requestRouteRow.getRow();
        NodeHandle currentHandle = requestRouteRow.returnHandle();
        if (!isWithinBudget(currentHandle, true)) {
          return;
        }

        RouteSet row[] = routeTable.getRow(reqRow);
        BroadcastRouteRow brr = new BroadcastRouteRow(thePastryNode.getLocalHandle(), row);
        if (logger.isTraceEnabled()) logger.trace("Responding to "+requestRouteRow+" with "+brr.toStringFull());
        thePastryNode.send(currentHandle,brr,null,options);
      }

      // request for routing table maintenance
      case InitiateRouteSetMaintenance irsm -> {
        // perform routing table maintenance
        maintainRouteSet();
      }
    }

  }

  /** Whether a row from {@code sender} answers a route row request of this node, which it then counts as answered. */
  private boolean isAnswerToRequest(NodeHandle sender) {
    Deque<Long> pending = pendingRequestMillis.get(sender.getNodeId());
    if (pending == null) return false;
    long nowMillis = thePastryNode.getEnvironment().getTimeSource().currentTimeMillis();
    while (!pending.isEmpty() && nowMillis - pending.peekFirst() > ROW_ANSWER_TIMEOUT_MILLIS) pending.pollFirst();
    boolean isAnswer = pending.pollFirst() != null;
    if (pending.isEmpty()) pendingRequestMillis.remove(sender.getNodeId());
    return isAnswer;
  }

  private void rememberRequest(NodeHandle peer) {
    pendingRequestMillis.computeIfAbsent(peer.getNodeId(), id -> new ArrayDeque<>())
        .addLast(thePastryNode.getEnvironment().getTimeSource().currentTimeMillis());
  }

  /** The unsolicited-row rule, see {@link #isCheckingUnsolicitedRows}. */
  private void takeInUnsolicitedRow(NodeHandle sender, RouteSet[] row) {
    long nowMillis = thePastryNode.getEnvironment().getTimeSource().currentTimeMillis();
    Long lastMillis = lastUnsolicitedRowMillis.get(sender.getNodeId());
    if (lastMillis != null && nowMillis - lastMillis < unsolicitedRowIntervalMillis) {
      logger.debug("Ignoring an unsolicited route row from {}, it sent one {} ms ago", sender, nowMillis - lastMillis);
      return;
    }
    lastUnsolicitedRowMillis.put(sender.getNodeId(), nowMillis);

    if (sender.getLiveness() < NodeHandle.LIVENESS_DEAD) routeTable.put(sender);
    for (RouteSet routeSet : row) {
      for (int j = 0; routeSet != null && j < routeSet.size(); j++) {
        NodeHandle handle = routeSet.get(j);
        if (handle.getLiveness() >= NodeHandle.LIVENESS_DEAD || handle.equals(sender)) continue;
        Id id = handle.getNodeId();
        RouteSet slot = routeTable.getBestEntry(id);
        if (slot == null || slot.isEmpty()) {
          // a hole: what the patch is for
          routeTable.put(handle);
          continue;
        }
        if (slot.getIndex(id) >= 0) continue;
        Id firstSource = candidateSources.get(id);
        if (firstSource == null) {
          candidateSources.put(id, sender.getNodeId());
        } else if (!firstSource.equals(sender.getNodeId())) {
          candidateSources.remove(id);
          routeTable.put(handle);
        }
      }
    }
  }

  /**
   * Whether the peer's maintenance budget (design 3f) admits a route row request or broadcast from it. Messages
   * created on this node have no sender and are always admitted.
   */
  private boolean isWithinBudget(@Nullable NodeHandle sender, boolean isRequest) {
    if (sender == null || sender.equals(thePastryNode.getLocalHandle())) return true;
    MaintenanceBudget budget = thePastryNode.getMaintenanceBudget();
    if (isRequest ? budget.admitRouteRowRequest(sender) : budget.admitRouteRowBroadcast(sender)) return true;
    thePastryNode.getEnvironment().getLogRateLimiter().at(logger, Level.INFO, "budget.route-row")
        .log("Ignoring a route row {} from {}, it is over its maintenance budget", isRequest ? "request" : "broadcast", sender);
    return false;
  }

  /**
   * performs periodic maintenance of the routing table for each populated row
   * of the routing table, it picks a random column and swaps routing table rows
   * with the closest entry in that column
   */

  private void maintainRouteSet() {

    logger.info("maintainRouteSet {}", thePastryNode.getLocalHandle().getNodeId());

    // for each populated row in our routing table
    for (short i = (short)(routeTable.numRows() - 1); i >= 0; i--) {
      RouteSet row[] = routeTable.getRow(i);
      BroadcastRouteRow broadcastRouteRow = new BroadcastRouteRow(thePastryNode.getLocalHandle(), row);
      RequestRouteRow requestRouteRow = new RequestRouteRow(thePastryNode.getLocalHandle(), i);
      int myCol = thePastryNode.getLocalHandle().getNodeId().getDigit(i,
          routeTable.baseBitLength());
      int j;

      // try up to maxTrials times to find a column with live entries
      for (j = 0; j < maxTrials; j++) {
        // pick a random column
        int column = environmet.getRandomSource().nextInt(routeTable.numColumns());
        if (column == myCol)
          continue;

        RouteSet routeSet = row[column];

        // swap row with closest node only

        if (routeSet != null && routeSet.size() > 0) {
          NodeHandle nodeHandle;

          nodeHandle = routeSet.closestNode(10); // any liveness status will work

          // this logic is to make this work correctly in the simulator
          // if we find him not alive, then we would have routed to him and the liveness would have failed
          // thus the correct behavior is to break, not continue.  In other words, we waste this cycle
          // finding the node faulty and removing it rather than doing an actual swap
          // - Jeff Hoye,  Aug 9, 2006
          if (nodeHandle.getLiveness() >= NodeHandle.LIVENESS_DEAD) {
            logger.debug("found dead node in table:{}", nodeHandle);
            routeSet.remove(nodeHandle);
            break;
          }

          if (logger.isDebugEnabled()) logger.debug("swapping with "+(i+1)+"/"+routeTable.numRows()+" "+(j+1)+"/"+maxTrials+":"+nodeHandle);
          thePastryNode.send(nodeHandle,broadcastRouteRow,null,options);
          if (isCheckingUnsolicitedRows) rememberRequest(nodeHandle);
          thePastryNode.send(nodeHandle,requestRouteRow,null,options);
          break;
        }
      }

      // once we hit a row where we can't find a populated entry after numTrial
      // trials, we finish
      if (j == maxTrials)
        break;

    }

  }

  @Override
  public boolean deliverWhenNotReady() {
    return true;
  }

}
