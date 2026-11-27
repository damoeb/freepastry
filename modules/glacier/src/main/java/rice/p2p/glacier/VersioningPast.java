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
package rice.p2p.glacier;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import rice.Outcome;
import rice.p2p.commonapi.Id;
import rice.p2p.past.PastContent;
import rice.p2p.past.PastContentHandle;

/**
 * This interface is exported by a PAST instance that offers access to
 * specific versions of an object. Its futures complete on the selector thread.
 *
 * @version $Id: VersioningPast.java 4654 2009-01-08 16:33:07Z jeffh $
 * @author Andreas Haeberlen
 */
public interface VersioningPast {

  /**
   * Retrieves the given version of the object stored under the given id.
   *
   * @param id the key to be queried
   * @param version the requested version
   * @return completed on the selector thread with the object, or null if it was not found, or failed with the
   *     implementation's exception (such as a GlacierException)
   */
  public CompletableFuture<PastContent> lookup(Id id, long version);

  /**
   * Retrieves the handles of up to {@code num} replicas of the given version of the object stored under the
   * given id. Each replica handle is obtained from a different primary storage root for the given key; if
   * {@code num} exceeds the replication factor r of this Past instance, only r replicas are returned.
   *
   * @param id the key to be queried
   * @param version the requested version
   * @param num the maximal number of replicas requested
   * @return completed on the selector thread with the handles (null entries where no handle was found)
   */
  public CompletableFuture<PastContentHandle[]> lookupHandles(Id id, long version, int num);

  /**
   * Updates the given versions of the objects stored under the given keys to expire no earlier than the given
   * expiration times.
   *
   * @param ids The keys which to refresh
   * @param versions The versions which to refresh, one per key
   * @param expirations The times to extend the lifetimes to, one per key
   * @return completed on the selector thread with one outcome per key, in the order of the keys: a Success
   *     (true) if the refresh went through, a Failure with the reason (such as a GlacierException) otherwise
   */
  public CompletableFuture<List<Outcome<Boolean>>> refresh(Id[] ids, long[] versions, long[] expirations);

}
