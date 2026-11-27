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
package rice.pastry.pns;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

import org.mpisws.p2p.transport.proximity.ProximityListener;
import org.mpisws.p2p.transport.proximity.ProximityProvider;
import org.slf4j.Logger;
import rice.Continuation;
import rice.environment.Environment;
import rice.p2p.commonapi.Cancellable;
import rice.p2p.commonapi.exception.TimeoutException;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.MessageDeserializer;
import rice.p2p.util.AttachableCancellable;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.client.PastryAppl;
import rice.pastry.leafset.LeafSet;
import rice.pastry.messaging.Message;
import rice.pastry.pns.messages.LeafSetResponse;
import rice.pastry.pns.messages.PNSMessageType;
import rice.pastry.pns.messages.ProximityLeafSetRequest;
import rice.pastry.pns.messages.ProximityNeighborSelectionMessage;
import rice.pastry.pns.messages.RouteRowRequest;
import rice.pastry.pns.messages.RouteRowResponse;
import rice.pastry.routing.RouteSet;
import rice.pastry.standard.ProximityNeighborSelector;
import rice.pastry.transport.PastryMessageReceipt;
import rice.pastry.transport.PastryMessageSendListener;
import rice.selector.TimerTask;

/**
 * Can request LeafSet, RouteRow, Proximity of nodes, implements the PNS algorithm.
 *
 * Flow:
 *   call getLeafSet(...)
 *     waitingForLeafSet.add()
 *
 *   cancellable.cancel()
 *     waitingForLeafSet.remove()
 *
 *
 * @author Jeff Hoye
 *
 */
public class ProximityNeighborSelectionApplication extends PastryAppl implements ProximityNeighborSelector, ProximityListener<NodeHandle> {
  public static final int DEFAULT_PROXIMITY = ProximityProvider.DEFAULT_PROXIMITY;

  /**
   * Hashtable which keeps track of temporary ping values, which are
   * only used during the getNearest() method
   */
  private final Map<NodeHandle,Integer> pingCache = new HashMap<NodeHandle,Integer>();

  private final byte rtBase;

  private final Environment environment;

  final short depth; // = (Id.IdBitLength / rtBase);

  /**
   * empty for all rows
   */
  private final OptionalInt numRowsToUse;

  public ProximityNeighborSelectionApplication(PastryNode pn) {
    this(pn, pn.getEnvironment().getLogManager().getLogger(ProximityNeighborSelectionApplication.class, null));
  }

  public ProximityNeighborSelectionApplication(PastryNode pn, Logger logger) {
    super(pn, null, 0, null, logger);
    setDeserializer(new PNSDeserializer());
    this.environment = pn.getEnvironment();
    rtBase = pn.getConfig().rtBaseBitLength();
    numRowsToUse = PnsConfig.fromParameters(environment.getParameters()).numRowsToUse();
    depth = (short)(Id.IdBitLength / rtBase);
  }

  /**
   * We always want to receive messages.
   */
  @Override
  public boolean deliverWhenNotReady() {
    return true;
  }

  @Override
  public void messageForApplication(Message msg) {
    logger.trace("messageForAppl({})", msg);

    if (!(msg instanceof ProximityNeighborSelectionMessage pnsMessage)) {
      logger.warn("unrecognized message in messageForAppl({})", msg);
      return;
    }
    switch (pnsMessage) {
      case ProximityLeafSetRequest req -> {
        thePastryNode.send(req.getSender(), new LeafSetResponse(thePastryNode.getLeafSet(), getAddress()), null, null);
      }

      case LeafSetResponse response -> {
        LeafSet leafSet = response.getLeafSet();
        // the request is answered by the node the leaf set is of: in certified mode, only that node may send it
        if (!thePastryNode.acceptsNamedSender(leafSet.get(0), response.getSender())) {
          logger.info("Dropping a leaf set of {} that came from {}", leafSet.get(0), response.getSender());
          return;
        }
        waitingForLeafSet.complete(leafSet.get(0), leafSet);
      }

      case RouteRowRequest req -> {
        thePastryNode.send(req.getSender(),
            new RouteRowResponse(
                thePastryNode.getLocalHandle(),
                req.getIndex(),
                thePastryNode.getRoutingTable().getRow(req.getIndex()), getAddress()), null, null);
      }

      case RouteRowResponse response -> {
        waitingForRouteRow.complete(new RouteRowKey(response.getSender(), response.getIndex()), response.getRow());
      }
    }
  }

  @Override
  public Cancellable getNearHandles(final Collection<NodeHandle> bootHandles, final Continuation<Collection<NodeHandle>, Exception> deliverResultToMe) {
    if (bootHandles == null || bootHandles.size() == 0 || bootHandles.iterator().next() == null) {
      deliverResultToMe.receiveResult(bootHandles);
      return null;
    }

    final AttachableCancellable ret = new AttachableCancellable();

    // when this goes empty, return what we have
    @SuppressWarnings("ModifiedButNotUsed") // TODO: finish early once every ping has failed; nothing reads it yet
    final Collection<NodeHandle> remaining = new HashSet<NodeHandle>(bootHandles);

    thePastryNode.addProximityListener(this);

    // our best candidate so far, initially null
    class Best {
      NodeHandle handle;
      Cancellable cancellable;
    }
    final Best best = new Best();

    // get the proximity of everyone in the list
    for (NodeHandle nodeHandle : bootHandles) {
      final NodeHandle handle = nodeHandle;
      Continuation<Integer, IOException> continuation = new Continuation<Integer, IOException>() {

        @Override
        public void receiveResult(Integer result) {
          logger.debug("got proximity for {} in getNearHandles()", handle);
          if ((best.handle != null) &&
              (pingCache.get(best.handle).intValue() < result.intValue())) {
            // we're not the best, just return
            return;
          }

          // we are the best

          // cancel the last task
          if (best.cancellable != null) best.cancellable.cancel();

          // set ourself as best
          Cancellable cancellable = getNearest(handle, new Continuation<Collection<NodeHandle>, Exception>() {

            @Override
            public void receiveResult(Collection<NodeHandle> result) {
              logger.debug("receiveResult({}) in getNearHandles()", result);
              ret.cancel(); // go ahead and cancel everything
              finish();
            }

            @Override
            public void receiveException(Exception exception) {
              logger.warn("PNS got an exception in getNearHandles() returning what we got.", exception);
              finish();
            }

            void finish() {
              thePastryNode.removeProximityListener(ProximityNeighborSelectionApplication.this);
              List<NodeHandle> result = sortedProximityCache();
              purgeProximityCache();
              logger.info("getNearHandles({}):{}{}", bootHandles, result.size(), result);
              deliverResultToMe.receiveResult(getNearHandlesHelper(result));
            }
          });

          ret.attach(cancellable);
          best.handle = handle;
          best.cancellable = cancellable;
        }

        @Override
        public void receiveException(IOException exception) {
          remaining.remove(handle);
        }
      };
      getProximity(handle, continuation, 10000); // TODO: make the 10 s proximity timeout configurable
    }
    return ret;
  }

  /**
   * Helper for getNearHandles
   *
   * Can be overridden to select out any handles that shouldn't be returned.
   *
   */
  protected List<NodeHandle> getNearHandlesHelper(List<NodeHandle> handles) {
    return handles;
  }

  /**
   * This method returns the remote leafset of the provided handle
   * to the caller, in a protocol-dependent fashion.  Note that this method
   * may block while sending the message across the wire.
   *
   * Non-blocking version.
   *
   * @param handle The node to connect to
   * @param continuation Continuation to return the LeafSet to
   * @return a handle to cancel the request
   */
  public Cancellable getLeafSet(final NodeHandle handle, final Continuation<LeafSet, Exception> continuation) {
    final AttachableCancellable cancellable = new AttachableCancellable(){
      @Override
      public boolean cancel() {
        waitingForLeafSet.remove(handle, continuation);
        super.cancel();

        // it was cancelled if it was removed from the list, and if not then it was already cancelled
        return true;
      }
    };

    final TimerTask task = new TimerTask(){
      @Override
      public void run() {
        cancellable.cancel();
        continuation.receiveException(new TimeoutException("Ping to "+handle+" timed out."));
      }
    };

    waitingForLeafSet.add(handle, continuation, task);
    cancellable.attach(task);

    cancellable.attach(thePastryNode.send(handle, new ProximityLeafSetRequest(this.getNodeHandle(), this.getAddress()), new PastryMessageSendListener() {
      @Override
      public void sent(PastryMessageReceipt msg) {
      }
      @Override
      public void sendFailed(PastryMessageReceipt msg, Exception reason) {
        cancellable.cancel();
        continuation.receiveException(reason);
      }
    }, null));

    return cancellable;
  }

  /** the getLeafSet requests waiting for an answer, by the node asked */
  private final PendingRequests<NodeHandle, LeafSet> waitingForLeafSet = new PendingRequests<>();

  /**
   * Non-blocking version.
   *
   * @param handle the node to ask
   * @param row the row number to retrieve
   * @param continuation receives the route row
   * @return a handle to cancel the request
   */
  public Cancellable getRouteRow(final NodeHandle handle, final short row, final Continuation<RouteSet[], Exception> continuation) {
    final AttachableCancellable cancellable = new AttachableCancellable(){
      @Override
      public boolean cancel() {
        waitingForRouteRow.remove(new RouteRowKey(handle, row), continuation);
        super.cancel();

        // it was cancelled if it was removed from the list, and if not then it was already cancelled
        return true;
      }
    };

    final TimerTask task = new TimerTask(){
      @Override
      public void run() {
        cancellable.cancel();
        continuation.receiveException(new TimeoutException("Ping to "+handle+" timed out."));
      }
    };

    waitingForRouteRow.add(new RouteRowKey(handle, row), continuation, task);
    cancellable.attach(task);

    cancellable.attach(thePastryNode.send(handle, new RouteRowRequest(this.getNodeHandle(), row, this.getAddress()), new PastryMessageSendListener() {
      @Override
      public void sent(PastryMessageReceipt msg) {
      }
      @Override
      public void sendFailed(PastryMessageReceipt msg, Exception reason) {
        cancellable.cancel();
        continuation.receiveException(reason);
      }
    }, null));

    return cancellable;
  }

  /** a route row request: the node asked and the row */
  private record RouteRowKey(NodeHandle handle, int row) {}

  /** the getRouteRow requests waiting for an answer */
  private final PendingRequests<RouteRowKey, RouteSet[]> waitingForRouteRow = new PendingRequests<>();

  /**
   * Non-blocking version, no timeout.
   *
   * TODO: fail early if the handle is already known to be faulty.
   *
   */
  public Cancellable getProximity(final NodeHandle handle, final Continuation<Integer, IOException> continuation, int timeout) {
    logger.trace("getProximity({})", handle);
    int prox;

    // acquire a lock that will block proximityChanged()
    synchronized(waitingForPing) {
      // see what we have for proximity (will initiate a checkLiveness => proximityChanged() if DEFAULT)
      prox = thePastryNode.proximity(handle);
      if (prox == DEFAULT_PROXIMITY) {
        logger.debug("getProximity({}): waiting for proximity update", handle);
        // need to find it
        Collection<Continuation<Integer, IOException>> waiters = waitingForPing.get(handle);
        if (waiters == null) {
          waiters = new ArrayList<Continuation<Integer,IOException>>();
          waitingForPing.put(handle, waiters);
        }
        waiters.add(continuation);

        final AttachableCancellable cancellable = new AttachableCancellable(){
          @Override
          public boolean cancel() {
            synchronized(waitingForPing) {
              Collection<Continuation<Integer, IOException>> waiters = waitingForPing.get(handle);
              if (waiters != null) {
                waiters.remove(continuation);
                if (waiters.isEmpty()) {
                  waitingForPing.remove(handle);
                }
              }
            }
            super.cancel();

            // it was cancelled if it was removed from the list, and if not then it was already cancelled
            return true;
          }
        };

        TimerTask task = new TimerTask(){
          @Override
          public void run() {
            cancellable.cancel();
            continuation.receiveException(new TimeoutException("Ping to "+handle+" timed out."));
          }
        };

        cancellable.attach(task);
        environment.getSelectorManager().schedule(task, timeout);
        return cancellable;
      }

      // else we have the proximity, no need to wait for it, just return the correct result
    }

    synchronized(pingCache) {
      pingCache.put(handle,prox);
    }

    // we already had the right proximity
    continuation.receiveResult(prox);
    return null;
  }


  final Map<NodeHandle, Collection<Continuation<Integer, IOException>>> waitingForPing =
    new HashMap<NodeHandle, Collection<Continuation<Integer, IOException>>>();
  @Override
  public void proximityChanged(NodeHandle i, int newProximity, Map<String, Object> options) {
    logger.debug("proximityChanged({},{})", i, newProximity);
    synchronized(pingCache) {
      pingCache.put(i, newProximity);
    }
    synchronized(waitingForPing) {
      if (waitingForPing.containsKey(i)) {
        Collection<Continuation<Integer, IOException>> waiting = waitingForPing.remove(i);
        for (Continuation<Integer, IOException>continuation : waiting) {
          continuation.receiveResult(newProximity);
        }
      }
    }
  }


  private void purgeProximityCache() {
    pingCache.clear();
  }

  public List<NodeHandle> sortedProximityCache() {
    ArrayList<NodeHandle> handles = new ArrayList<NodeHandle>(pingCache.keySet());
    Collections.sort(handles,(a, nodeHandle) -> pingCache.get(a).intValue()-pingCache.get(nodeHandle).intValue());

    return handles;
  }

  /**
   * This method implements the algorithm in the Pastry locality paper
   * for finding a close node the the current node through iterative
   * leafset and route row requests.  The seed node provided is any
   * node in the network which is a member of the pastry ring.  This
   * algorithm is designed to work in a protocol-independent manner, using
   * the getResponse(Message) method provided by subclasses.
   *
   * @param seed Any member of the pastry ring
   * @return A node suitable to boot off of (which is close the this node)
   */
  public Cancellable getNearest(final NodeHandle seed, final Continuation<Collection<NodeHandle>, Exception> retToMe) {
    logger.debug("getNearest({})", seed);
      // if the seed is null, we can't do anything
    if (seed == null) {
      logger.warn("getNearest({})", seed, new Exception("Stack Trace"));
      environment.getSelectorManager().invoke(() -> retToMe.receiveResult(null));
      return null;
    }

    final AttachableCancellable cancellable = new AttachableCancellable();

    // get closest node in leafset
    cancellable.attach(getLeafSet(seed,
      new Continuation<LeafSet, Exception>() {

        @Override
        public void receiveResult(LeafSet result) {
          // ping everyone in the leafset:
          logger.debug("getNearest({}) got {}", seed, result);

          // seed is the bootstrap node that we use to enter the pastry ring
          NodeHandle nearNode = seed;

          cancellable.attach(closestToMe(nearNode, result, new Continuation<NodeHandle, Exception>() {

            /**
             * Now we have the closest node in the leafset.
             */
            @Override
            public void receiveResult(NodeHandle result) {
              NodeHandle nearNode = result;
              // get the number of rows in a routing table
              // -- Here, we're going to be a little inefficient now.  It doesn't
              // -- impact correctness, but we're going to walk up from the bottom
              // -- of the routing table, even through some of the rows are probably
              // -- unfilled.  We'll optimize this in a later iteration.
              short i = 0;

              // make "ALL" work
              if (numRowsToUse.isPresent()) {
                i = (short)(depth-(short)numRowsToUse.getAsInt());
              }

              // fix it up to not throw an error if the number is too big
              if (i < 0) i = 0;

              cancellable.attach(seekThroughRouteRows(i,depth,nearNode,MAX_ROUTE_ROW_STEPS,new Continuation<NodeHandle, Exception>(){

                @Override
                public void receiveResult(NodeHandle result) {
                  retToMe.receiveResult(sortedProximityCache());
                }

                @Override
                public void receiveException(Exception exception) {
                  retToMe.receiveResult(sortedProximityCache());
                }
              }));
            }

            @Override
            public void receiveException(Exception exception) {
              retToMe.receiveResult(sortedProximityCache());
            }
          }));
        }

        @Override
        public void receiveException(Exception exception) {
          retToMe.receiveException(exception);
        }
      }));

    return cancellable;
  }


  /**
   * This method recursively seeks through the routing tables of the other nodes, always taking the closest node.
   * When it gets to the top, it keeps taking the top row of the closest node.  Tail recursion with the continuation.
   *
   * @param i the routing table row to fetch
   * @param depth the number of rows in the routing table
   * @param currentClosest the closest node found so far
   * @param stepsLeft route rows it may still fetch; at 0 it settles for {@code currentClosest}, so that rows that lead
   *     round in a circle (equal proximities, or rows a colluder made up) cannot keep a joiner fetching for ever
   * @param returnToMe receives the closest node
   * @return a handle to cancel the search
   */
  /** The most route rows one search for a near node fetches: a few walks up a 40-row table. */
  static final int MAX_ROUTE_ROW_STEPS = 128;

  private Cancellable seekThroughRouteRows(final short i, final short depth, final NodeHandle currentClosest,
      final int stepsLeft, final Continuation<NodeHandle, Exception> returnToMe) {
    if (stepsLeft <= 0) {
      logger.info("Stopping the search for a near node at {} after {} route rows", currentClosest, MAX_ROUTE_ROW_STEPS);
      returnToMe.receiveResult(currentClosest);
      return null;
    }
    final AttachableCancellable cancellable = new AttachableCancellable();

    // base case
    cancellable.attach(getRouteRow(currentClosest, i, new Continuation<RouteSet[], Exception>(){
      @Override
      public void receiveResult(RouteSet[] result) {
        cancellable.attach(closestToMe(currentClosest,result,new Continuation<NodeHandle, Exception>() {
          @Override
          public void receiveResult(NodeHandle nearNode) {
            if ((i >= depth-1) && currentClosest.equals(nearNode)) {
              // base case
              // i == depth and we didn't find a closer node
              returnToMe.receiveResult(nearNode);
            } else {
              // recursive case
              short newIndex = (short)(i+1);
              if (newIndex > depth-1) newIndex = (short)(depth-1);
              seekThroughRouteRows(newIndex, depth, nearNode, stepsLeft - 1, returnToMe);
            }
          }

          @Override
          public void receiveException(Exception exception) {
            returnToMe.receiveException(exception);
          }
        }));

      }

      @Override
      public void receiveException(Exception exception) {
        returnToMe.receiveException(exception);
      }

    }));

    return cancellable;
  }


  /**
   * This method returns the closest node to the current node out of
   * the union of the provided handle and the node handles in the
   * leafset
   *
   * @param handle The handle to include
   * @param leafSet The leafset to include
   * @return The closest node out of handle union leafset
   */
  private Cancellable closestToMe(NodeHandle handle, LeafSet leafSet, Continuation<NodeHandle, Exception> continuation)  {
    if (leafSet == null) {
      continuation.receiveResult(handle);
      return null;
    }
    HashSet<NodeHandle> handles = new HashSet<NodeHandle>();

    for (int i = 1; i <= leafSet.clockwiseSize() ; i++)
      handles.add(leafSet.get(i));

    for (int i = -leafSet.counterClockwiseSize(); i < 0; i++)
      handles.add(leafSet.get(i));

    return closestToMe(handle, handles, continuation);
  }

  /**
   * This method returns the closest node to the current node out of
   * the union of the provided handle and the node handles in the
   * routeset
   *
   * @param handle The handle to include
   * @param routeSets the route sets to include
   * @return a handle to cancel the computation (c receives the closest node out of handle union routeSets)
   */
  private Cancellable closestToMe(NodeHandle handle, RouteSet[] routeSets, Continuation<NodeHandle, Exception> continuation) {
    ArrayList<NodeHandle> handles = new ArrayList<NodeHandle>();

    for (RouteSet routeSet : routeSets) {
      RouteSet set = routeSet;

      if (set != null) {
        for (int j=0; j<set.size(); j++)
          handles.add(set.get(j));
      }
    }

    return closestToMe(handle, handles, continuation);
  }

  /**
   * This method returns the closest node to the current node out of
   * the union of the provided handle and the node handles in the
   * array
   *
   * @param handle The handle to include
   * @param handles The array to include
   * @return The closest node out of handle union array
   */
  private Cancellable closestToMe(final NodeHandle handle, final Collection<NodeHandle> handles, final Continuation<NodeHandle, Exception> continuation) {
    logger.debug("closestToMe({},{})", handle, handles);
    final AttachableCancellable cancellable = new AttachableCancellable();
    final NodeHandle[] closestNode = {handle};

    final Collection<NodeHandle> remaining = new HashSet<NodeHandle>(handles);
    if (!remaining.contains(handle)) remaining.add(handle);

    // shortest distance found till now
    final int[] nearestdist = {Integer.MAX_VALUE};

    ArrayList<NodeHandle> temp = new ArrayList<NodeHandle>(remaining); // need to include handle when looping
    for (NodeHandle nodeHandle : temp) {
      final NodeHandle tempNode = nodeHandle;
      logger.trace("closestToMe checking prox on {}({},{})", tempNode, handle, handles);
      // the proximity of each candidate: measuring handle for all of them made the choice arbitrary
      cancellable.attach(getProximity(tempNode, new Continuation<Integer, IOException>(){

        @Override
        public void receiveResult(Integer result) {
          logger.atTrace().log(() -> "closestToMe got prox("+result.intValue()+") on "+tempNode+"("+handle+","+handles+")");
          remaining.remove(tempNode);
          int prox = result.intValue();
          if ((prox >= 0) && (prox < nearestdist[0]) && tempNode.getLiveness() < NodeHandle.LIVENESS_DEAD) {
            nearestdist[0] = prox;
            closestNode[0] = tempNode;
          }
          finish();
        }

        @Override
        public void receiveException(IOException exception) {
          remaining.remove(tempNode);
          finish();
        }

        void finish() {
          if (remaining.isEmpty()) {
            cancellable.cancel();
            continuation.receiveResult(closestNode[0]);
          }
        }
      }, 10000));
    }

    return cancellable;
  }



  class PNSDeserializer implements MessageDeserializer {
    @Override
    public rice.p2p.commonapi.Message deserialize(InputBuffer buf, short type, int priority, rice.p2p.commonapi.NodeHandle sender) throws IOException {
      return switch (PNSMessageType.find(type)) {
        case LEAF_SET_REQUEST -> ProximityLeafSetRequest.build(buf, (NodeHandle)sender, getAddress());
        case LEAF_SET_RESPONSE -> LeafSetResponse.build(buf, thePastryNode, (NodeHandle)sender, getAddress());
        case ROUTE_ROW_REQUEST -> RouteRowRequest.build(buf, (NodeHandle)sender, getAddress());
        case ROUTE_ROW_RESPONSE -> new RouteRowResponse(buf, thePastryNode, (NodeHandle)sender, getAddress());
        case null -> throw new IOException("Unknown message type " + type + " for " + getClass().getName());
      };
    }

  }
}
