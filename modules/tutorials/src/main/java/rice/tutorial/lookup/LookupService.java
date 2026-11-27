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
package rice.tutorial.lookup;

import java.io.IOException;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;


import org.slf4j.Logger;
import rice.Continuation;
import rice.p2p.commonapi.Application;
import rice.p2p.commonapi.Endpoint;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.Node;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.commonapi.NodeHandleSet;
import rice.p2p.commonapi.RouteMessage;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.commonapi.rawserialization.RawMessage;

/**
 * The LookupService provides a way to find out what nodes are responsible for a
 * given Id. It does this by routing a request across the ring, doing a
 * replicaSet lookup at the destination, and sending the result back. It is
 * perhaps the simplest useful application.
 *
 * @author jstewart
 *
 */
public class LookupService implements Application {

  private Endpoint endpoint;

  private int seqno;

  private HashMap<Integer, Continuation<NodeHandleSet, Exception>> pending;

  private long timeout;

  private Logger logger;

  private long firstTimeout;

  /**
   * Build a LookupService application with a specified timeout
   *
   * @param node
   *                the local node
   * @param timeout
   *                query timeout in milliseconds
   */
  public LookupService(Node node, long timeout) {
    this.pending = new HashMap<Integer, Continuation<NodeHandleSet, Exception>>();
    this.seqno = 42;

    this.endpoint = node.buildEndpoint(this, null);
    endpoint.setDeserializer((buf, type, priority, sender) -> {
      switch (type) {
        case NodeLookupQuery.TYPE:
          return new NodeLookupQuery(buf, endpoint);
        case NodeLookupResponse.TYPE:
          return new NodeLookupResponse(buf, endpoint);
        default:
          throw new IOException("Unknown message type: " + type);
      }
    });
    endpoint.register();

    this.logger = endpoint.getEnvironment().getLogManager().getLogger(getClass(), null);
    LookupServiceConfig config = LookupServiceConfig.fromParameters(endpoint.getEnvironment().getParameters());
    this.firstTimeout = config.firstTimeout();

    // timeouts should really be adaptive, but that takes more code than this
    // simple app is worth
    if (timeout > 0) {
      this.timeout = timeout;
    } else {
      // get a default from the parameters file
      this.timeout = config.timeout();
      if (this.timeout <= 0) this.timeout = 30000; // a sane but very large
                                                    // value
    }

    if (this.firstTimeout <= 0) this.firstTimeout = this.timeout / 16;
  }

  /**
   * Build a LookupService application with the default lookup timeout
   *
   * @param node
   *                the local node
   */
  public LookupService(Node node) {
    this(node, -1);
  }

  /**
   * This Application always forwards its messages
   *
   * @see rice.p2p.commonapi.Application#forward(rice.p2p.commonapi.RouteMessage)
   */
  @Override
  public boolean forward(RouteMessage message) {
    return true;
  }

  @Override
  public void deliver(Id id, Message message) {
    if (message instanceof NodeLookupQuery query) {

      logger.trace("NodeLookup query received for {} with sequence number {}", id, query.seqno);

      // this is the only interesting line of code in this method, if you can
      // call it interesting
      // get our local replica set and ship it back in a response message
      endpoint.route(null, new NodeLookupResponse(endpoint.replicaSet(id, query.numNodes), query.seqno), query.source);

    } else if (message instanceof NodeLookupResponse response) {

      if (pending.containsKey(response.seqno)) {

        logger.trace("NodeLookup response received with sequence number {}", response.seqno);

        pending.remove(response.seqno).receiveResult(response.nodes);

      } else {
        logger.info("NodeLookup received response for non-existent or expired lookup {}", response.seqno);
      }

    } else if (message instanceof NodeLookupTimeout response) {

      // if it's not in pending, then a message has already been delivered
      if (pending.containsKey(response.seqno)) {

        logger.debug("NodeLookup timed out with sequence number {}", response.seqno);

        pending.remove(response.seqno).receiveException(new NodeLookupTimeoutException());

      }

    } else {
      logger.warn("NodeLookup received unexpected message {}", message);
    }
  }

  @Override
  public void update(NodeHandle handle, boolean joined) {
    // do nothing
    // this is part of the Application interface, but we don't care about
    // updates
  }

  /**
   * Requests a replicaSet from a node across the ring. This method will return
   * via its continuation the set of <code>num</code> NodeHandles that are in
   * <code>id</code>'s replicaSet. Calling requestNodeHandles with a <code>num</code>
   * of 1 will return the node currently responsible for Id id.
   *
   * If there is a network problem or the Id of interest is not currently owned
   * by any node (for example due to churn in the overlay), the continuation
   * will receive a NodeLookupTimeoutException.
   *
   * @param id
   *                the Id of interest
   * @param num
   *                the number of nodes to return
   * @return completed on the selector thread with the replica set, or failed with a NodeLookupTimeoutException
   */
  public CompletableFuture<NodeHandleSet> requestNodeHandles(final Id id, final int num) {
    final CompletableFuture<NodeHandleSet> result = new CompletableFuture<NodeHandleSet>();
    endpoint.getEnvironment().getSelectorManager().invoke(() -> sendMessageWithRetries(id, num, result));
    return result;
  }

  /**
   * Sends the query and retransmits it on each timeout, with a doubling timeout, until the total timeout. The
   * pending table holds one Continuation per sequence number: the protocol's request bookkeeping, which completes
   * the future handed out.
   */
  protected void sendMessageWithRetries(final Id id, final int num, final CompletableFuture<NodeHandleSet> cont) {
    final int sequenceNumber = seqno++;
    sendMessage(sequenceNumber, id, num, new Continuation<NodeHandleSet, Exception>() {
      long currentTimeout = firstTimeout; // how long our current timeout is

      long totalWaitMillis = 0; // how long we've been waiting total

      @Override
      public void receiveException(Exception exception) {
        if (exception instanceof NodeLookupTimeoutException) {
          totalWaitMillis += currentTimeout;
          // have we hit our final timeout?
          if (totalWaitMillis < timeout) {
            currentTimeout *= 2;
            // would we surpass our final timeout wit the new currentTimeout?
            if (totalWaitMillis + currentTimeout < timeout) {
              // retransmit: same sequence number, same continuation, new timeout
              sendMessage(sequenceNumber, id, num, this, currentTimeout);
            } else {
              // for some values of firstTimeout,timeout this will retransmit
              // the last time with stupidly low timeouts
              sendMessage(sequenceNumber, id, num, this, timeout - totalWaitMillis);
            }
          } else {
            cont.completeExceptionally(exception);
          }
        } else {
          cont.completeExceptionally(exception);
        }
      }

      @Override
      public void receiveResult(NodeHandleSet result) {
        cont.complete(result);
      }
    }, firstTimeout);
  }

  /**
   * This does the internal processing for requestNodeHandle(s). It adds the
   * continuation to the pending table, updates the sequence number, schedules
   * this timeout, and finally sends the actual message.
   *
   * @param id
   *                the Id of interest
   * @param num
   *                the number of nodes to return
   * @param cont
   *                the continuation to return the result to
   */
  protected void sendMessage(int sequenceNumber, Id id, int num, Continuation<NodeHandleSet, Exception> cont, long timeout) {
    pending.put(sequenceNumber, cont);

    logger.trace("NodeLookup being sent to id  {} with sequence number {}", id, sequenceNumber);

    endpoint.route(id, new NodeLookupQuery(endpoint.getLocalNodeHandle(), num, sequenceNumber), null);
    endpoint.scheduleMessage(new NodeLookupTimeout(sequenceNumber), timeout);
  }

  /**
   * Find the primary replica of a key. This is the node with the Id closest to
   * the key in pastry. This method will return via its continuation the
   * NodeHandle that is closest to <code>id</code>.
   *
   * If there is a network problem or the Id of interest is not currently owned
   * by any node (for example due to churn in the overlay), the continuation
   * will receive a NodeLookupTimeoutException.
   *
   * @param id
   *                the Id of interest
   * @return completed on the selector thread with the handle, or failed with a NodeLookupTimeoutException
   */
  public CompletableFuture<NodeHandle> requestNodeHandle(final Id id) {
    return requestNodeHandles(id, 1).thenApply(result -> {
      if (result.size() != 1) {
        // this really shouldn't happen
        throw new IndexOutOfBoundsException("Expected 1 result, got " + result.size());
      }
      return result.getHandle(0);
    });
  }

  /**
   * This is a message used internally for implementing timeouts
   *
   * @author jstewart
   */
  public static class NodeLookupTimeout implements Message {
    int seqno;

    public NodeLookupTimeout(int seqno) {
      this.seqno = seqno;
    }

    @Override
    public int getPriority() {
      return 0;
    }

  }

  /**
   * The query message
   *
   * @author jstewart
   */
  public static class NodeLookupQuery implements RawMessage {
    public static final short TYPE = 1;
    private final NodeHandle source;
    private final int numNodes;
    private final int seqno;

    public NodeLookupQuery(NodeHandle localHandle, int num, int seqno) {
      this.numNodes = num;
      this.seqno = seqno;
      this.source = localHandle;
    }

    NodeLookupQuery(InputBuffer buf, Endpoint endpoint) throws IOException {
      source = endpoint.readNodeHandle(buf);
      numNodes = buf.readInt();
      seqno = buf.readInt();
    }

    @Override
    public int getPriority() {
      return 0;
    }

    @Override
    public short getType() {
      return TYPE;
    }

    @Override
    public void serialize(OutputBuffer buf) throws IOException {
      source.serialize(buf);
      buf.writeInt(numNodes);
      buf.writeInt(seqno);
    }
  }

  /**
   * The response message
   *
   * @author jstewart
   */
  public static class NodeLookupResponse implements RawMessage {
    public static final short TYPE = 2;
    private final NodeHandleSet nodes;
    private final int seqno;

    public NodeLookupResponse(NodeHandleSet nodes, int seqno) {
      this.nodes = nodes;
      this.seqno = seqno;
    }

    NodeLookupResponse(InputBuffer buf, Endpoint endpoint) throws IOException {
      nodes = endpoint.readNodeHandleSet(buf, buf.readShort());
      seqno = buf.readInt();
    }

    @Override
    public int getPriority() {
      return 0;
    }

    @Override
    public short getType() {
      return TYPE;
    }

    @Override
    public void serialize(OutputBuffer buf) throws IOException {
      buf.writeShort(nodes.getType());
      nodes.serialize(buf);
      buf.writeInt(seqno);
    }
  }

  /**
   * Returned by continuations handed to requestNodeHandles when a request times
   * out.
   *
   * @author jstewart
   */
  public static class NodeLookupTimeoutException extends Exception {
    private static final long serialVersionUID = -9138111846775601203L;
  }
}
