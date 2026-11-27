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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.slf4j.Logger;
import rice.Futures;
import rice.Outcome;
import rice.environment.Environment;
import rice.p2p.commonapi.Endpoint;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.glacier.Fragment;
import rice.p2p.glacier.FragmentKey;
import rice.p2p.glacier.GlacierException;
import rice.p2p.glacier.VersionKey;
import rice.p2p.glacier.v2.messaging.GlacierDataMessage;
import rice.p2p.glacier.v2.messaging.GlacierQueryMessage;
import rice.p2p.glacier.v2.messaging.GlacierResponseMessage;
import rice.p2p.past.PastContent;
import rice.p2p.past.gc.ExpiringPastContent;

/**
 * Inserts objects (erasure-codes them, creates their manifests and sends the fragments to their
 * holders), and refreshes the expiration of stored objects one by one or through {@link GlacierBulkRefresh}.
 */
final class GlacierInserter {
  private final GlacierConfig config;
  private final int numFragments;
  private final int numSurvivors;
  private final GlacierPolicy policy;
  private final Endpoint endpoint;
  private final GlacierContinuationRegistry scheduler;
  private final GlacierMessageSender router;
  private final FragmentLocator locator;
  private final GlacierTrafficShaper trafficShaper;
  private final GlacierRetriever retriever;
  private final GlacierBulkRefresh bulkRefresh;
  private final Environment environment;
  private final Logger logger;

  GlacierInserter(GlacierConfig config, int numFragments, int numSurvivors, GlacierPolicy policy, Endpoint endpoint, GlacierContinuationRegistry scheduler, GlacierMessageSender router, FragmentLocator locator, GlacierTrafficShaper trafficShaper, GlacierRetriever retriever, GlacierBulkRefresh bulkRefresh, Environment environment, Logger logger) {
    this.config = config;
    this.numFragments = numFragments;
    this.numSurvivors = numSurvivors;
    this.policy = policy;
    this.endpoint = endpoint;
    this.scheduler = scheduler;
    this.router = router;
    this.locator = locator;
    this.trafficShaper = trafficShaper;
    this.retriever = retriever;
    this.bulkRefresh = bulkRefresh;
    this.environment = environment;
    this.logger = logger;
  }

  /**
   * Erasure-codes the object and creates its manifests on the processing thread, then sends the fragments to
   * their holders.
   *
   * @return completed on the selector thread with {@code {true}} once enough holders confirmed their fragments;
   *     failed with a GlacierException otherwise
   */
  CompletableFuture<Boolean[]> insert(final PastContent content, final long expiration) {
    long theVersion = (content instanceof ExpiringPastContent gcPastContent) ? gcPastContent.getVersion() : 0;
    final VersionKey versionKey = new VersionKey(policy.storageId(content.getId()), theVersion);

    logger.atInfo().log(() -> "insert(" + content + " (id=" + versionKey.toStringFull() + ", mutable=" + content.isMutable() + ")");

    return endpoint.<Fragment[]>process(() -> {
      boolean[] generateFragment = new boolean[numFragments];
      Arrays.fill(generateFragment, true);
      return policy.encodeObject(content, generateFragment);
    }).handle((fragments, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.error("EncodeObject failed: e=", cause);
        throw new CompletionException(new GlacierException("EncodeObject failed: e="+cause));
      }
      if (fragments == null)
        throw new CompletionException(new GlacierException("Cannot encode object"));

      logger.atDebug().log(() -> "insert(" + versionKey.toStringFull() + ") encoded fragments OK, creating manifests...");
      return fragments;
    }).thenCompose(fragments -> createManifestsAndDistribute(versionKey, content, fragments, expiration));
  }

  /**
   * Second step of an insertion: creates the manifests of the encoded fragments on the processing
   * thread, then sends fragments and manifests to their holders.
   */
  private CompletableFuture<Boolean[]> createManifestsAndDistribute(final VersionKey versionKey, final PastContent content, final Fragment[] fragments, final long expiration) {
    return endpoint.<Manifest[]>process(() -> policy.createManifests(versionKey, content, fragments, expiration)).handle((manifests, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.atWarn().log(() -> "insert(" + versionKey.toStringFull() + ") cannot create manifests - exception e="+cause);
        throw new CompletionException(cause);
      }
      if (manifests == null) {
        logger.atWarn().log(() -> "insert(" + versionKey.toStringFull() + ") cannot create manifests - returned o=null");
        throw new CompletionException(new GlacierException("Cannot create manifests in insert()"));
      }
      return manifests;
    }).thenCompose(manifests -> distribute(versionKey, fragments, manifests, expiration, GlacierTags.INSERT))
      .thenApply(isStored -> new Boolean[] { isStored });
  }

  /**
   * Refreshes the objects stored under the given storage ids, which only their owner can.
   *
   * @return completed on the selector thread with one outcome per id, in the order of the ids: a Success (true) if
   *     enough holders took the new expiration, a Failure with a GlacierException otherwise
   */
  CompletableFuture<List<Outcome<Boolean>>> refresh(final Id[] ids, final long[] versions, final long[] expirations) {
    if (config.enableBulkRefresh()) {
      /* Aggregated refresh method */

      return bulkRefresh.refresh(ids, versions, expirations);
    }

    /* Ordinary refresh method (safe in 'hostile' environments) */

    List<CompletableFuture<Boolean>> refreshes = new ArrayList<CompletableFuture<Boolean>>(ids.length);
    for (int i=0; i<ids.length; i++) {
      final Id thisId = ids[i];
      final long thisVersion = versions[i];
      final long thisExpiration = expirations[i];

      logger.atInfo().log(() -> "refresh("+thisId.toStringFull()+"v"+thisVersion+", exp="+thisExpiration+")");

      final VersionKey thisVersionKey = new VersionKey(thisId, thisVersion);
      /* A job displaced by a newer one for the same key fails this refresh instead of running unshaped */
      refreshes.add(trafficShaper.enqueue(thisVersionKey, "refresh").thenCompose(_ -> refreshOne(thisVersionKey, thisExpiration)));
    }
    return Futures.collect(refreshes);
  }

  /**
   * Refreshes one object once the traffic shaper lets it: fetches its manifest, extends it, and sends the
   * new manifest to the holders of its fragments.
   */
  private CompletableFuture<Boolean> refreshOne(final VersionKey thisVersionKey, final long thisExpiration) {
    final Id thisId = thisVersionKey.id();
    final long thisVersion = thisVersionKey.version();
    return retriever.retrieveManifest(thisVersionKey, GlacierTags.REFRESH).thenCompose(manifest -> {
      if (manifest == null) {
        logger.warn("refresh({}v{}): Cannot retrieve manifest", thisId, thisVersion);
        return CompletableFuture.failedFuture(new GlacierException("Cannot retrieve manifest -- retry later"));
      }

      logger.atDebug().log(() -> "refresh("+thisId.toStringFull()+"v"+thisVersion+"): Got manifest");
      Manifest extended = policy.updateManifest(new VersionKey(thisId, thisVersion), manifest, thisExpiration);
      if (extended == null) {
        logger.warn("refresh({}v{}): Cannot extend the manifest, this node is not the owner", thisId, thisVersion);
        return CompletableFuture.failedFuture(new GlacierException("Cannot refresh "+thisId+"v"+thisVersion+": only its owner can extend it"));
      }
      Manifest[] manifests = new Manifest[numFragments];
      for (int i=0; i<numFragments; i++)
        manifests[i] = extended;
      return distribute(new VersionKey(thisId, thisVersion), null, manifests, thisExpiration, GlacierTags.REFRESH);
    });
  }

  /**
   * Sends fragments and manifests (an insertion) or manifests only (a refresh, {@code fragments} null) to the
   * holders of the object's fragments.
   *
   * @return completed on the selector thread with true once enough holders confirmed; failed with a
   *     GlacierException otherwise
   */
  private CompletableFuture<Boolean> distribute(final VersionKey key, final Fragment[] fragments, final Manifest[] manifests, final long expiration, final char tag) {
    final long tStart = environment.getTimeSource().currentTimeMillis();
    final CompletableFuture<Boolean> distributed = environment.track(new CompletableFuture<Boolean>());
    scheduler.addContinuation(new GlacierContinuation() {
      NodeHandle[] holder;
      boolean[] receiptReceived;
      boolean doInsert = (fragments != null);
      boolean doRefresh = !doInsert;
      boolean answered = false;
      boolean inhibitInsertions = true;
      int minAcceptable = (int)(numSurvivors * config.minFragmentsAfterInsert());

      @Override
      public String toString() {
        return whoAmI() + " continuation for "+key;
      }
      private int numReceiptsReceived() {
        int result = 0;
        for (int i=0; i<receiptReceived.length; i++)
          if (receiptReceived[i])
            result ++;
        return result;
      }
      private int numHoldersKnown() {
        int result = 0;
        for (int i=0; i<holder.length; i++)
          if (holder[i] != null)
            result ++;
        return result;
      }
      private String whoAmI() {
        return doRefresh ? "Refresh" : "Insert";
      }
      @Override
      public void init() {
        logger.atInfo().log(() -> "Initializing "+whoAmI()+" continuation for " + key);
        holder = new NodeHandle[numFragments];
        receiptReceived = new boolean[numFragments];

        /* Send queries */

        logger.debug("Sending queries for {}", key);
        for (int i = 0; i < numFragments; i++) {
          Id fragmentLoc = locator.getFragmentLocation(key.id(), i, key.version());
          FragmentKey keys[] = new FragmentKey[1];
          keys[0] = new FragmentKey(key, i);

          logger.debug("Query #{} to {}", i, fragmentLoc);
          router.sendMessage(
            fragmentLoc,
            new GlacierQueryMessage(getMyUID(), keys, router.getLocalNodeHandle(), fragmentLoc, tag),
            null
          );
        }
      }
      @Override
      public void receiveResult(Object result) {
        if (result instanceof GlacierResponseMessage responseMessage) {
          if (!responseMessage.getKey(0).versionKey().equals(key)) {
            logger.atWarn().log(() -> whoAmI()+" response got routed to the wrong key: "+key);
            return;
          }

          /* Sanity checks */

          int fragmentID = responseMessage.getKey(0).fragmentId();
          if (fragmentID < numFragments) {
            if (responseMessage.getAuthoritative(0)) {

              /* OK, so the message makes sense. Let's see... */

              if (doInsert && !responseMessage.hasFragment(0)) {

                /* If this is an insertion, and the holder is telling us that he does not
                   have the fragment, we send it to him */

                if (holder[fragmentID] == null) {
                  holder[fragmentID] = responseMessage.getSource();
                  if (!inhibitInsertions) {
                    logger.atDebug().log(() -> "Got insert response, sending fragment "+responseMessage.getKey(0));
                    router.sendMessage(
                      null,
                      new GlacierDataMessage(getMyUID(), responseMessage.getKey(0), fragments[fragmentID], manifests[fragmentID], router.getLocalNodeHandle(), responseMessage.getSource().getId(), false, tag),
                      responseMessage.getSource()
                    );
                  } else {
                    if (numHoldersKnown() >= minAcceptable) {
                      logger.atDebug().log(() -> "Got "+numHoldersKnown()+" insert responses, sending fragments...");
                      inhibitInsertions = false;
                      for (int i=0; i<holder.length; i++) {
                        if (holder[i] != null) {
                          logger.debug("Sending fragment #{}", i);
                          router.sendMessage(
                            null,
                            new GlacierDataMessage(getMyUID(), new FragmentKey(key, i), fragments[i], manifests[i], router.getLocalNodeHandle(), holder[i].getId(), false, tag),
                            holder[i]
                          );
                        }
                      }

                      logger.debug("Done sending fragments, now accepting further responses");
                    } else {
                      logger.atDebug().log(() -> "Got insert response #"+numHoldersKnown()+" ("+minAcceptable+" needed to start insertion)");
                    }
                  }
                } else {
                  logger.warn("Received two insert responses for the same fragment -- discarded");
                }

              } else if (responseMessage.hasFragment(0) && (responseMessage.getExpiration(0) < expiration)) {

                /* If the holder has an old version of the fragment, we send the manifest only. */

                if (holder[fragmentID] == null) {
                  holder[fragmentID] = responseMessage.getSource();
                  logger.atDebug().log(() -> "Got refresh response (exp="+responseMessage.getExpiration(0)+"<"+expiration+"), sending manifest "+responseMessage.getKey(0));
                  router.sendMessage(
                    null,
                    new GlacierDataMessage(getMyUID(), responseMessage.getKey(0), null, manifests[fragmentID], router.getLocalNodeHandle(), responseMessage.getSource().getId(), false, tag),
                    responseMessage.getSource()
                  );

                  /* Refreshes are not acknowledged */

                  if (doRefresh) {
                    receiptReceived[fragmentID] = true;
                    if ((numReceiptsReceived() >= minAcceptable) && !answered) {
                      answered = true;
                      reportSuccess();
                    }
                  }
                } else {
                  logger.warn("Received two refresh responses for the same fragment -- discarded");
                }
              } else if (responseMessage.hasFragment(0) && (responseMessage.getExpiration(0) >= expiration)) {

                /* If the holder has a current version of the fragment, we are happy */

                logger.atDebug().log(() -> "Receipt received after "+whoAmI()+": "+responseMessage.getKey(0));
                receiptReceived[fragmentID] = true;
                if ((numReceiptsReceived() >= minAcceptable) && !answered) {
                  answered = true;
                  reportSuccess();
                }
              }
            } else {
              logger.atDebug().log(() -> whoAmI() + " response, but not authoritative -- ignoring");
            }
          } else {
            logger.atWarn().log(() -> "Fragment ID too large in " + whoAmI() + " response -- discarded");
          }

          return;
        } else {
          logger.atWarn().log(() -> "Unknown response to "+whoAmI()+" continuation: "+result+" -- discarded");
        }
      }
      @Override
      public void receiveException(Exception e) {
        logger.atWarn().setCause(e).log(() -> "Exception during "+whoAmI()+"("+key+"): ");
        if (!answered) {
          answered = true;
          distributed.completeExceptionally(new GlacierException("Exception while inserting/refreshing: "+e));
        }
        terminate();
      }
      private void reportSuccess() {
        logger.atDebug().log(() -> "Reporting success for "+key+", "+numReceiptsReceived()+"/"+numFragments+" receipts received so far");
        distributed.complete(Boolean.TRUE);
      }
      @Override
      public void timeoutExpired() {
        if (numReceiptsReceived() >= minAcceptable) {
          logger.atInfo().log(() -> whoAmI()+" of "+key+" successful, "+numReceiptsReceived()+"/"+numFragments+" receipts received");
          if (!answered) {
            answered = true;
            reportSuccess();
          }
        } else {
          logger.atWarn().log(() -> whoAmI()+" "+key+" failed, only "+numReceiptsReceived()+"/"+numFragments+" receipts received");
          if (!answered) {
            answered = true;
            distributed.completeExceptionally(new GlacierException(whoAmI()+" failed, did not receive enough receipts"));
          }
        }

        terminate();
      }
      @Override
      public long getTimeout() {
        return tStart + (doRefresh ? config.refreshTimeout() : config.insertTimeout());
      }
    });
    return distributed;
  }
}
