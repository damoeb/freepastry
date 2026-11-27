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

package rice;


import org.slf4j.Logger;
import rice.environment.Environment;

/**
 * Asynchronously receives the result to a given method call, using
 * the command pattern.
 *
 * Implementations of this class contain the remainder of a computation
 * which included an asynchronous method call.  When the result to the
 * call becomes available, the receiveResult method on this command
 * is called.
 *
 * <p>The network APIs (pastry, transport, peerreview, filetransfer) take a Continuation; the data path returns
 * {@link java.util.concurrent.CompletableFuture}s instead (see {@link Futures}, which also crosses between the two).
 *
 * @version $Id: Continuation.java 4654 2009-01-08 16:33:07Z jeffh $
 *
 * @author Alan Mislove
 * @author Andreas Haeberlen
 */
public interface Continuation<R, E extends Exception> {

  /**
   * Called when a previously requested result is now available.
   *
   * @param result The result of the command.
   */
  public void receiveResult(R result);

  /**
   * Called when an exception occurred as a result of the
   * previous command.
   *
   * @param exception The exception which was caused.
   */
  public void receiveException(E exception);

  /**
   * This class is a Continuation provided for simplicity which
   * listens for any errors and ignores any success values.  This
   * Continuation is provided for testing convenience only and should *NOT* be
   * used in production environment.
   */
  public static class ListenerContinuation<R, E extends Exception> implements Continuation<R, E> {

    /**
     * The name of this continuation
     */
    private final String name;

    protected Logger logger;

    /**
     * Constructor which takes in a name
     *
     * @param name A name which uniquely identifies this continuation for
     *   debugging purposes
     */
    public ListenerContinuation(String name, Environment env) {
      this.name = name;
      this.logger = env.getLogManager().getLogger(getClass(), null);
    }

    /**
     * Called when a previously requested result is now available. Does
     * absolutely nothing.
     *
     * @param result The result
     */
    @Override
    public void receiveResult(R result) {
    }

    /**
     * Called when an exception occurred as a result of the
     * previous command.  Simply prints an error message to the screen.
     *
     * @param result The exception which was caused.
     */
    @Override
    public void receiveException(E result) {
      logger.warn("ERROR - Received exception {} during task {}", result, name, result);
    }
  }

}
