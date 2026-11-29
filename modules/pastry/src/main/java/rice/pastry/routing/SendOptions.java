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
package rice.pastry.routing;


/**
 * This is the options for a client to send messages.
 *
 * @version $Id: SendOptions.java 3613 2007-02-15 14:45:14Z jstewart $
 *
 * @author Andrew Ladd
 */

public class SendOptions {
  private boolean allowMultipleHops;

  private boolean rerouteIfSuspected;

  private boolean secure;

  private boolean redundantCopy;

  public static final boolean defaultAllowMultipleHops = true;

  public static final boolean defaultRerouteIfSuspected = true;

  /**
   * Constructor.
   */

  public SendOptions() {
    allowMultipleHops = defaultAllowMultipleHops;
    rerouteIfSuspected = defaultRerouteIfSuspected;
  }

  /**
   * Returns whether multiple hops are allowed during the transmission of this
   * message.
   *
   * @return true if so, false otherwise.
   */

  public boolean areMultipleHopsAllowed() {
    return allowMultipleHops;
  }

  public void setMultipleHopsAllowed(boolean multipleHopsAllowed) {
    allowMultipleHops = multipleHopsAllowed;
  }

  public boolean rerouteIfSuspected() {
    return rerouteIfSuspected;
  }

  public void setRerouteIfSuspected(boolean b) {
    rerouteIfSuspected = b;
  }

  /**
   * Whether this is a secure lookup (design 2b): the originator waits for a signed receipt of the root, and the root
   * sends one. Travels in the {@link RouteMessage} (version 2 of its wire format).
   */
  public boolean isSecure() {
    return secure;
  }

  public void setSecure(boolean isSecure) {
    secure = isSecure;
  }

  /**
   * Whether this message is one of the redundant copies of a secure lookup (design 2d, a later phase): it is routed
   * through the constrained table only. Travels in the {@link RouteMessage}; no router reads it yet.
   */
  public boolean isRedundantCopy() {
    return redundantCopy;
  }

  public void setRedundantCopy(boolean isRedundantCopy) {
    redundantCopy = isRedundantCopy;
  }

}
