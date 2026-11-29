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

import org.slf4j.Logger;
import rice.p2p.commonapi.Endpoint;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.glacier.v2.messaging.GlacierMessage;

/**
 * Sends Glacier's messages, and counts them for the statistics. A request is noted with the registry of the
 * continuations, which then lets only a fitting response from the right node answer it.
 */
final class GlacierMessageSender {
  private final Endpoint endpoint;
  private final GlacierStatisticsCollector statisticsCollector;
  // null if the sender serves nobody that waits for responses
  private final GlacierContinuationRegistry continuations;
  private final Logger logger;

  GlacierMessageSender(Endpoint endpoint, GlacierStatisticsCollector statisticsCollector, Logger logger) {
    this(endpoint, statisticsCollector, null, logger);
  }

  GlacierMessageSender(Endpoint endpoint, GlacierStatisticsCollector statisticsCollector, GlacierContinuationRegistry continuations, Logger logger) {
    this.endpoint = endpoint;
    this.statisticsCollector = statisticsCollector;
    this.continuations = continuations;
    this.logger = logger;
  }

  /**
   * @param hint the node to send the message to directly, which alone may answer a request, or null to route the
   *     message to the id, where any node on the route may answer
   */
  void sendMessage(Id id, GlacierMessage message, NodeHandle hint) {
    String className = message.getClass().getName();
    logger.atInfo().log(() -> "Send " + ((hint == null) ? "OVR" : "DIR") + " T" + ((int)message.getTag()) + " " + className.substring(className.lastIndexOf('.') + 8));
    statisticsCollector.countMessageSent(message.getTag());
    if (continuations != null)
      continuations.expectResponses(message, hint);
    endpoint.route(id, message, hint);
  }

  NodeHandle getLocalNodeHandle() {
    return endpoint.getLocalNodeHandle();
  }
}
