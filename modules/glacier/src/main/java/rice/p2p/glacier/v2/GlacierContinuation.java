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

import java.util.LinkedHashMap;
import java.util.Map;

import rice.p2p.commonapi.Id;
import rice.p2p.glacier.v2.messaging.GlacierMessage;

public abstract class GlacierContinuation {

  /** The most distinct (response type, responder) pairs a continuation remembers; the oldest is forgotten beyond. */
  private static final int MAX_EXPECTED_RESPONSES = 1024;

  /**
   * A response a continuation waits for.
   *
   * @param type the class of the response message
   * @param responder the id of the node that alone may send it, or null if the request was routed and any node on
   *     its route may answer
   */
  private record ExpectedResponse(Class<? extends GlacierMessage> type, Id responder) {
  }

  private final Map<ExpectedResponse, Boolean> expectedResponses = new LinkedHashMap<>() {
    @Override
    protected boolean removeEldestEntry(Map.Entry<ExpectedResponse, Boolean> eldest) {
      return size() > MAX_EXPECTED_RESPONSES;
    }
  };

  private long myUID;

  private boolean terminated;

  abstract public void receiveResult(Object result);

  abstract public void receiveException(Exception exception);

  abstract public void timeoutExpired();

  /** When the scheduler calls {@link #timeoutExpired()}; continuations that are never scheduled need not override this. */
  public long getTimeout() {
    return Long.MAX_VALUE;
  }

  public void init() {
  }

  public void syncReceiveResult(Object result) {
    if (!terminated)
      receiveResult(result);
  }

  public void syncTimeoutExpired() {
    if (!terminated)
      timeoutExpired();
  }

  public void setup(long uid) {
    myUID = uid;
    terminated = false;
  }

  public long getMyUID() {
    return myUID;
  }

  /**
   * Notes that a request of this continuation was sent, and which response may answer it.
   *
   * @param responder the id of the node the request was sent to directly, or null for a routed request
   */
  synchronized void expectResponse(Class<? extends GlacierMessage> type, Id responder) {
    expectedResponses.put(new ExpectedResponse(type, responder), Boolean.TRUE);
  }

  /**
   * @param sender the id of the node the response arrived from, or null if the endpoint cannot tell
   * @return whether a request of this continuation may be answered by a response of this class from this node
   */
  synchronized boolean mayBeAnsweredBy(Class<? extends GlacierMessage> type, Id sender) {
    for (ExpectedResponse expected : expectedResponses.keySet()) {
      if (expected.type() == type && (expected.responder() == null || sender == null || expected.responder().equals(sender)))
        return true;
    }
    return false;
  }

  public boolean hasTerminated() {
    return terminated;
  }

  public void terminate() {
    terminated = true;
  }

  @Override
  public String toString() {
    return "Unknown continuation #"+getMyUID();
  }
}
