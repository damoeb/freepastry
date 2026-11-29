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
package rice.p2p.glacier.v2;

import java.security.SecureRandom;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.event.Level;
import rice.environment.Environment;
import rice.p2p.commonapi.CancellableTask;
import rice.p2p.commonapi.Endpoint;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.glacier.v2.messaging.GlacierDataMessage;
import rice.p2p.glacier.v2.messaging.GlacierFetchMessage;
import rice.p2p.glacier.v2.messaging.GlacierMessage;
import rice.p2p.glacier.v2.messaging.GlacierNeighborRequestMessage;
import rice.p2p.glacier.v2.messaging.GlacierNeighborResponseMessage;
import rice.p2p.glacier.v2.messaging.GlacierQueryMessage;
import rice.p2p.glacier.v2.messaging.GlacierRangeQueryMessage;
import rice.p2p.glacier.v2.messaging.GlacierRangeResponseMessage;
import rice.p2p.glacier.v2.messaging.GlacierRefreshCompleteMessage;
import rice.p2p.glacier.v2.messaging.GlacierRefreshPatchMessage;
import rice.p2p.glacier.v2.messaging.GlacierRefreshProbeMessage;
import rice.p2p.glacier.v2.messaging.GlacierRefreshResponseMessage;
import rice.p2p.glacier.v2.messaging.GlacierResponseMessage;
import rice.p2p.glacier.v2.messaging.GlacierTimeoutMessage;

/**
 * Keeps Glacier's pending {@link GlacierContinuation}s by UID, and drives their timeouts with a single
 * self-scheduled {@link GlacierTimeoutMessage}. Runs on the selector thread.
 *
 * <p>A response completes only the request it may answer. The continuation UIDs are random 64-bit numbers, so a node
 * that did not see a request cannot guess its UID. The registry notes each request a continuation sends
 * ({@link #expectResponses}): a response must be of a type the request is answered with, and a request sent directly
 * to a node may be answered only by that node, as the endpoint reports the previous hop. A routed request may be
 * answered by any node on its route; there the UID is the only binding. A response whose sender the endpoint cannot
 * tell is checked by UID and type only. In plain mode the previous hop is the peer's claim, so there the check stops
 * an honest mix-up and the random UID stops an off-route node.
 */
final class GlacierContinuationRegistry {
  /** Terminated continuations removed per pass; a full pass triggers another one. */
  private static final int MAX_DELETES_PER_PASS = 100;

  private final Endpoint endpoint;
  private final Environment environment;
  private final Logger logger;
  private final ConcurrentHashMap<Long, GlacierContinuation> continuations;
  // the source of the UIDs, which must not be guessable
  private final SecureRandom random = new SecureRandom();
  private long nextContinuationTimeout;
  private CancellableTask timer;

  GlacierContinuationRegistry(Endpoint endpoint, Environment environment, Logger logger) {
    this.endpoint = endpoint;
    this.environment = environment;
    this.logger = logger;
    this.continuations = new ConcurrentHashMap<>();
    this.nextContinuationTimeout = -1;
    this.timer = null;
  }

  /**
   * @return the continuation waiting for responses with this UID, or null
   */
  GlacierContinuation get(long uid) {
    return continuations.get(Long.valueOf(uid));
  }

  /**
   * Notes that a request was sent, and which responses may answer it. Requests of no pending continuation (a
   * message numbered with {@link #getUID()} that nothing waits for) are not noted.
   *
   * @param directlyTo the node the request was sent to directly, which alone may answer it, or null for a routed request
   */
  void expectResponses(GlacierMessage request, NodeHandle directlyTo) {
    if (request.isResponse())
      return;
    GlacierContinuation continuation = get(request.getUID());
    if (continuation == null)
      return;
    for (Class<? extends GlacierMessage> responseType : responseTypes(request))
      continuation.expectResponse(responseType, directlyTo == null ? null : directlyTo.getId());
  }

  /** The classes of the responses a request is answered with: none for a message that is not answered. */
  private static List<Class<? extends GlacierMessage>> responseTypes(GlacierMessage request) {
    return switch (request) {
      case GlacierQueryMessage _ -> List.of(GlacierResponseMessage.class);
      case GlacierFetchMessage _ -> List.of(GlacierDataMessage.class, GlacierResponseMessage.class);
      case GlacierNeighborRequestMessage _ -> List.of(GlacierNeighborResponseMessage.class);
      case GlacierRangeQueryMessage _ -> List.of(GlacierRangeResponseMessage.class);
      case GlacierRefreshProbeMessage _ -> List.of(GlacierRefreshResponseMessage.class);
      case GlacierRefreshPatchMessage _ -> List.of(GlacierRefreshResponseMessage.class, GlacierRefreshCompleteMessage.class);
      // a fragment or manifest that is sent is confirmed with a response
      case GlacierDataMessage _ -> List.of(GlacierResponseMessage.class);
      default -> List.of();
    };
  }

  /**
   * @param response a message flagged as a response
   * @param sender the node the response arrived from, or null if the endpoint cannot tell
   * @return the continuation that the response may answer, or null if no continuation waits for its UID, or it did
   *     not send a request that this response answers, or the response comes from a node that may not answer
   *     (the continuation then keeps waiting)
   */
  GlacierContinuation getAnswered(GlacierMessage response, NodeHandle sender) {
    GlacierContinuation continuation = get(response.getUID());
    if (continuation == null) {
      logger.debug("Dropping response {}: no request waits for it", response);
      return null;
    }
    if (!continuation.mayBeAnsweredBy(response.getClass(), sender == null ? null : sender.getId())) {
      environment.getLogRateLimiter().at(logger, Level.WARN, "glacier.unbound-response")
          .log("Dropping response {} from {}: the request was not sent to this node or is not answered with this type", response, sender);
      return null;
    }
    return continuation;
  }

  /**
   * @return the continuations that are registered, terminated ones not yet removed included
   */
  List<GlacierContinuation> pending() {
    return List.copyOf(continuations.values());
  }

  int size() {
    return continuations.size();
  }

  void addContinuation(GlacierContinuation continuation) {
    long thisUID = getUID();
    continuation.setup(thisUID);
    continuations.put(Long.valueOf(thisUID), continuation);
    continuation.init();

    long thisTimeout = continuation.getTimeout();
    long now = environment.getTimeSource().currentTimeMillis();

    if ((nextContinuationTimeout == -1) || (thisTimeout < nextContinuationTimeout)) {
      if (nextContinuationTimeout != -1)
        cancelTimer();

      nextContinuationTimeout = thisTimeout;
      if (nextContinuationTimeout > now)
        setTimer((int)(nextContinuationTimeout - now));
      else
        timerExpired();
    }
  }

  /**
   * @return a random UID that no pending continuation has
   */
  long getUID() {
    long uid;
    do {
      uid = random.nextLong();
    } while (continuations.containsKey(Long.valueOf(uid)));
    return uid;
  }

  /**
   * Schedule a timer event
   *
   * @param timeoutMsec Length of the delay (in milliseconds)
   */
  private void setTimer(int timeoutMsec) {
    cancelTimer();
    timer = endpoint.scheduleMessage(new GlacierTimeoutMessage(0, endpoint.getLocalNodeHandle()), timeoutMsec);
  }

  /**
   * Cancel a timer event that has not yet occurred
   */
  private void cancelTimer() {
    if (timer != null) {
      timer.cancel();
      timer = null;
    }
  }

  void timerExpired() {
    logger.debug("Timer expired");
    // Cancelling is a no-op for a timer that fired; it stops a second chain when timerExpired() is called directly.
    cancelTimer();
    nextContinuationTimeout = -1;

    long earliestTimeout;
    int numDelete;

    do {
      long now = environment.getTimeSource().currentTimeMillis();
      long[] deleteList = new long[MAX_DELETES_PER_PASS];
      numDelete = 0;
      earliestTimeout = -1;

      logger.debug("Timer run at {}", now);

      for (GlacierContinuation continuation : continuations.values()) {
        long currentTimeout = continuation.getTimeout();

        if (!continuation.hasTerminated() && currentTimeout < (now + 1*GlacierConfig.SECONDS)) {
          logger.debug("Timer: Resuming [{}]", continuation);
          continuation.syncTimeoutExpired();
          if (!continuation.hasTerminated() && (continuation.getTimeout() <= currentTimeout)) {
            // a local bug: the continuation would expire again at once, forever; stop it, keep the others running
            logger.error("Terminating {}: its timeout expired and it did not set a later one", continuation);
            continuation.terminate();
          }
        }

        if (!continuation.hasTerminated()) {
          if ((earliestTimeout == -1) || (continuation.getTimeout() < earliestTimeout))
            earliestTimeout = continuation.getTimeout();
        } else {
          if (numDelete < MAX_DELETES_PER_PASS)
            deleteList[numDelete++] = continuation.getMyUID();
        }
      }

      if (numDelete > 0) {
        logger.debug("Deleting {} expired continuations", numDelete);
        for (int i=0; i<numDelete; i++)
          continuations.remove(Long.valueOf(deleteList[i]));
      }

    } while ((numDelete == MAX_DELETES_PER_PASS) || ((earliestTimeout >= 0) && (earliestTimeout < environment.getTimeSource().currentTimeMillis())));

    if (earliestTimeout >= 0) {
      logger.debug("Next timeout is at {}", earliestTimeout);
      nextContinuationTimeout = earliestTimeout;
      setTimer((int)Math.max(earliestTimeout - environment.getTimeSource().currentTimeMillis(), 1*GlacierConfig.SECONDS));
    } else logger.debug("No more timeouts");
  }
}
