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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.slf4j.Logger;
import rice.Futures;
import rice.p2p.commonapi.Id;
import rice.p2p.glacier.FragmentKey;
import rice.p2p.glacier.GlacierException;
import rice.persistence.CachedStorage;
import rice.persistence.PersistentStorage;
import rice.persistence.Storage;

/**
 * Deletes fragments from the fragment storage. When a trash storage is set, deleted fragments are
 * moved there first, and fragments that must be recovered are looked up there before asking other nodes.
 */
class GlacierTrash {
  private final CachedStorage fragmentStorage;
  private final Logger logger;
  private CachedStorage trashStorage;

  GlacierTrash(CachedStorage fragmentStorage, Logger logger) {
    this.fragmentStorage = fragmentStorage;
    this.logger = logger;
    this.trashStorage = null;
  }

  /**
   * @return completed by the storage with the result of removing the fragment; failed with a GlacierException if
   *     the fragment cannot be read to move it to the trash
   */
  CompletableFuture<Boolean> deleteFragment(final Id fragmentKey) {
    if (trashStorage == null) {
      logger.atInfo().log(() -> "Deleting fragment "+fragmentKey.toStringFull());
      return fragmentStorage.unstore(fragmentKey);
    }

    logger.atInfo().log(() -> "Moving fragment "+fragmentKey.toStringFull()+" to trash");
    return fragmentStorage.getObject(fragmentKey).handle((result, failure) -> {
      Throwable cause = (failure != null) ? Futures.unwrap(failure) : null;
      if (cause == null) {
        logger.atDebug().log(() -> "Fragment "+fragmentKey.toStringFull()+" retrieved, storing in trash");
        if (result != null)
          return result;
        cause = new GlacierException("Move to trash: Fragment "+fragmentKey+" does not exist?!?");
      }
      logger.warn("Cannot retrieve fragment {} for deletion: e=", fragmentKey, cause);
      throw new CompletionException(new GlacierException("Cannot retrieve fragment "+fragmentKey+" for deletion"));
    }).thenCompose(fragmentAndManifest -> moveToTrash(fragmentKey, fragmentAndManifest));
  }

  /**
   * Stores a fragment in the trash, then removes it from the fragment storage.
   */
  private CompletableFuture<Boolean> moveToTrash(final Id fragmentKey, Object fragmentAndManifest) {
    return trashStorage.store(fragmentKey, null, fragmentAndManifest).handle((_, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.atWarn().setCause(cause).log(() -> "Cannot store in trash: "+fragmentKey.toStringFull()+", e=");
        throw new CompletionException(cause);
      }
      logger.atDebug().log(() -> "Deleting fragment "+fragmentKey.toStringFull());
      return fragmentKey;
    }).thenCompose(fragmentStorage::unstore);
  }

  /**
   * Looks for a deleted fragment in the trash.
   *
   * @return the stored object, or null if there is no trash, the fragment is not in it, or the trash cannot be
   *     read; never fails
   */
  CompletableFuture<Object> lookupFragment(final FragmentKey key) {
    if (trashStorage == null) {
      logger.atDebug().log(() -> "retrieveFragment: Key "+key.toStringFull()+" not found in trash");
      return CompletableFuture.completedFuture(null);
    }

    return trashStorage.getObject(key).handle((result, failure) -> {
      if (failure != null) {
        logger.atWarn().log(() -> "Exception while getting object " + key + " from trash " + Futures.unwrap(failure));
        return null;
      }
      if (result != null) {
        logger.atDebug().log(() -> "retrieveFragment: Key "+key.toStringFull()+" found in trash, retrieving...");
      } else {
        logger.atDebug().log(() -> "retrieveFragment: Key "+key.toStringFull()+" not found in trash");
      }
      return result;
    });
  }

  long getTrashSize() {
    if (trashStorage == null)
      return 0;

    return trashStorage.getStorage().getTotalSize();
  }

  void addStatistics(GlacierStatistics statistics) {
    if (trashStorage != null)
      statistics.setNumObjectsInTrash(trashStorage.scan().numElements());

    Storage storageT = (trashStorage == null) ? null : trashStorage.getStorage();
    if (storageT instanceof PersistentStorage persistentStorage)
      statistics.setTrashStorageSize(persistentStorage.getTotalSize());
  }
}
