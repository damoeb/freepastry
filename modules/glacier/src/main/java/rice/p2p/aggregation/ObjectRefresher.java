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
package rice.p2p.aggregation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.BiFunction;

import org.slf4j.Logger;
import rice.Futures;
import rice.Outcome;
import rice.p2p.commonapi.Id;
import rice.p2p.glacier.VersionKey;
import rice.p2p.glacier.VersioningPast;
import rice.p2p.past.Past;
import rice.p2p.past.PastContent;
import rice.p2p.past.PastImpl;
import rice.p2p.past.gc.ExpiringPast;
import rice.p2p.past.gc.ExpiringPastContent;
import rice.persistence.CachedStorage;

/**
 * Extends the lifetimes of objects: in the object store, and in the aggregate list or the waiting list,
 * whichever holds the object. An object found in neither is reaggregated from the object store (up to
 * {@code maxReaggregationPerRefresh} per refresh).
 */
final class ObjectRefresher {
  private static final Outcome<Boolean> REFRESHED = new Outcome.Success<Boolean>(true);

  private final Past objectStore;
  private final CachedStorage waitingList;
  private final AggregateList aggregateList;
  private final AggregationPolicy policy;
  private final AggregationSettings config;
  private final Logger logger;

  ObjectRefresher(Past objectStore, CachedStorage waitingList, AggregateList aggregateList, AggregationPolicy policy, AggregationSettings config, Logger logger) {
    this.objectStore = objectStore;
    this.waitingList = waitingList;
    this.aggregateList = aggregateList;
    this.policy = policy;
    this.config = config;
    this.logger = logger;
  }

  private static Outcome<Boolean> failure(Throwable cause) {
    return new Outcome.Failure<Boolean>(cause);
  }

  /**
   * Refreshes the newest versions of the objects: in the object store, then one after the other in the aggregate
   * list or the waiting list.
   *
   * @return one outcome per id, in the order of the ids, as the aggregate list or the waiting list refreshed it;
   *     failed with an AggregationException if the aggregate list is inconsistent
   */
  CompletableFuture<List<Outcome<Boolean>>> refresh(final Id[] ids, final long[] expirations) {
    if (ids.length < 1) {
      return CompletableFuture.completedFuture(List.of());
    }

    logger.info("Refreshing {} keys", ids.length);

    return refreshInObjectStore(ids, expirations).handle((outcomes, failure) -> {
      List<Outcome<Boolean>> result = new ArrayList<Outcome<Boolean>>(ids.length);
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.warn("", cause);
        for (int i=0; i<ids.length; i++)
          result.add(failure(cause));
      } else {
        for (int i=0; i<ids.length; i++)
          result.add((i < outcomes.size()) ? outcomes.get(i) : failure(new AggregationException("Object store returned "+outcomes.size()+" results for "+ids.length+" ids")));
      }
      return result;
    }).thenCompose(result -> refreshInAggregates(ids, expirations, result));
  }

  /**
   * Refreshes the given versions of the objects in the aggregate list and, if it supports versions, in the object
   * store.
   *
   * @return one outcome per id, in the order of the ids: a Success if both refreshed it, else the Failure of the
   *     aggregate list or of the object store
   */
  CompletableFuture<List<Outcome<Boolean>>> refresh(final Id[] ids, final long[] versions, final long[] expirations) {
    final List<Outcome<Boolean>> result = new ArrayList<Outcome<Boolean>>(ids.length);

    for (int i=0; i<ids.length; i++) {
      logger.info("Refresh({}v{}, expiration={})", ids[i], versions[i], expirations[i]);

      AggregateDescriptor aggregate = (AggregateDescriptor) aggregateList.getAggregateDescriptor(new VersionKey(ids[i], versions[i]));
      if (aggregate!=null) {
        int objDescIndex = aggregate.lookupSpecific(ids[i], versions[i]);
        if (objDescIndex < 0) {
          result.add(failure(new AggregationException("Inconsistency detected in aggregate list -- try restarting the application")));
        } else {
          if (aggregate.getObjects()[objDescIndex].getRefreshedLifetime() < expirations[i])
            aggregateList.setObjectRefreshedLifetime(aggregate, objDescIndex, expirations[i]);

          result.add(REFRESHED);
        }
      } else result.add(failure(new AggregationException("Not found")));
    }

    if (!(objectStore instanceof VersioningPast versioningPast)) {
      return CompletableFuture.completedFuture(Collections.unmodifiableList(result));
    }

    return versioningPast.refresh(ids, versions, expirations).thenApply(results -> {
      if (results != null) {
        for (int i=0; i<result.size(); i++) {
          if (!result.get(i).isSuccess())
            continue;

          if (i >= results.size())
            result.set(i, failure(new AggregationException("Object store returned "+results.size()+" results for "+result.size()+" ids")));
          else if (!results.get(i).isSuccess())
            result.set(i, results.get(i));
        }
      } else {
        Exception e = new AggregationException("Object store returns unexpected result: null");
        for (int i=0; i<result.size(); i++)
          result.set(i, failure(e));
      }

      return Collections.unmodifiableList(result);
    });
  }

  private CompletableFuture<List<Outcome<Boolean>>> refreshInObjectStore(Id[] ids, long[] expirations) {
    if (objectStore instanceof ExpiringPast gcPast) {
      return gcPast.refresh(ids, expirations);
    }
    // same contract as ExpiringPast.refresh: one result per id
    return CompletableFuture.completedFuture(Collections.nCopies(ids.length, REFRESHED));
  }

  private CompletableFuture<List<Outcome<Boolean>>> refreshInAggregates(Id[] ids, long[] expirations, List<Outcome<Boolean>> result) {
    logger.info("refreshInternal: Accepted {} keys, starting with first key...", ids.length);
    return new RefreshRun(ids, expirations, result).start().handle((results, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.warn("", cause);
        throw new CompletionException(cause);
      }
      aggregateList.writeToDisk();
      return results;
    });
  }

  /**
   * Refreshes the objects one after the other in the aggregate list or the waiting list. Each step either
   * returns its outcome right away, or returns null and later reports it to {@link #stepDone}.
   */
  private final class RefreshRun {
    private final Id[] ids;
    private final long[] expirations;
    private final List<Outcome<Boolean>> result;
    private final CompletableFuture<List<Outcome<Boolean>>> done = new CompletableFuture<List<Outcome<Boolean>>>();
    private int objectsMissing = 0;
    private int objectsFetched = 0;
    private int currentIndex = -1;

    RefreshRun(Id[] ids, long[] expirations, List<Outcome<Boolean>> result) {
      this.ids = ids;
      this.expirations = expirations;
      this.result = result;
    }

    CompletableFuture<List<Outcome<Boolean>>> start() {
      stepDone(null);
      return done;
    }

    /**
     * Records the outcome of the current object (there is none before the first one), and refreshes the next
     * ones until one of them completes asynchronously.
     */
    private void stepDone(Outcome<Boolean> received) {
      Outcome<Boolean> lastResult = received;
      while (true) {
        if (currentIndex >= 0) {
          logger.debug("receiveResult({}) for index {}, length={}", lastResult, currentIndex, ids.length);
          if (logger.isDebugEnabled()) logger.debug("Internal refresh of "+ids[currentIndex].toStringFull()+" returned "+lastResult);
          result.set(currentIndex, lastResult);
        }

        /* If we completed the entire list, return */

        currentIndex ++;
        if (currentIndex >= ids.length) {
          complete();
          return;
        }

        lastResult = refreshObject(ids[currentIndex], expirations[currentIndex]);
        if (lastResult == null)
          return;
      }
    }

    private void stepFailed(Throwable e) {
      logger.atWarn().setCause(e).log(() -> "Exception while refreshing "+ids[currentIndex].toStringFull()+", e=");
      stepDone(failure(e));
    }

    /**
     * Runs the next step once {@code operation} completes; what the step throws fails the whole run.
     */
    private <T> void then(CompletableFuture<T> operation, BiFunction<? super T, ? super Throwable, Void> step) {
      var _ = operation.handle((value, failure) -> step.apply(value, (failure == null) ? null : Futures.unwrap(failure))).exceptionally(thrown -> {
        done.completeExceptionally(Futures.unwrap(thrown));
        return null;
      });
    }

    private void complete() {
      if (objectsMissing > 0)
        logger.warn("refresh: {}/{} objects not in aggregate list, fetched {} (max {})", objectsMissing, ids.length, objectsFetched, config.getMaxReaggregationPerRefresh());

      int nOK = 0;
      for (int i=0; i<ids.length; i++)
        if (result.get(i).isSuccess())
          nOK ++;

      logger.info("refreshInternal: Processed {} keys, completed {}", ids.length, nOK);
      for (int i=0; i<ids.length; i++)
        if (logger.isTraceEnabled()) logger.trace(" - "+ids[i].toStringFull()+": "+result.get(i));

      done.complete(Collections.unmodifiableList(new ArrayList<Outcome<Boolean>>(result)));
    }

    /**
     * @return the outcome, or null if the step completes asynchronously (or aborted the run)
     */
    private Outcome<Boolean> refreshObject(final Id id, final long expiration) {
      logger.atInfo().log(() -> "Refresh("+id.toStringFull()+", expiration="+expiration+") started");

      /* In the common case, the aggregate is in the list, and we can simply update its lifetime there */

      AggregateDescriptor aggregate = (AggregateDescriptor) aggregateList.getAggregateDescriptor(id);
      if (aggregate!=null)
        return refreshInAggregateList(aggregate, id, expiration);

      /* If the aggregate is not in the list, check whether it is still in the waiting list */

      Iterator<Id> iter = waitingList.scan().getIterator();
      while (iter.hasNext()) {
        final VersionKey versionKey = (VersionKey) iter.next();
        if (versionKey.id().equals(id))
          return refreshInWaitingList(versionKey, expiration);
      }

      /* If the object is neither in the aggregate list nor in the waiting list, there must have
         been a failure, and we need to reaggregate this object. */

      objectsMissing ++;
      if (!config.isAddMissingAfterRefresh()) {
        logger.atWarn().log(() -> "Refresh: Refreshed object not found in any aggregate: "+id.toStringFull());
        return REFRESHED;
      }

      if (objectsFetched >= config.getMaxReaggregationPerRefresh()) {
        logger.atDebug().log(() -> "Refresh: Limit of "+config.getMaxReaggregationPerRefresh()+" reaggregations exceeded; postponing id="+id.toStringFull());
        return REFRESHED;
      }

      objectsFetched ++;
      reaggregate(id, expiration);
      return null;
    }

    private Outcome<Boolean> refreshInAggregateList(AggregateDescriptor aggregate, Id id, long expiration) {
      int objDescIndex = aggregate.lookupNewest(id);
      if (objDescIndex < 0) {
        logger.warn("NL: Aggregate found, but object not found in aggregate?!? -- aborted");
        done.completeExceptionally(new AggregationException("Inconsistency detected in aggregate list -- try restarting the application"));
        return null;
      }

      if (aggregate.getObjects()[objDescIndex].getRefreshedLifetime() < expiration) {
        logger.debug("Changing expiration date from {} to {}", aggregate.getObjects()[objDescIndex].getRefreshedLifetime(), expiration);
        aggregateList.setObjectRefreshedLifetime(aggregate, objDescIndex, expiration);
      } else {
        logger.debug("Expiration is {} already, no update needed", aggregate.getObjects()[objDescIndex].getRefreshedLifetime());
      }

      return REFRESHED;
    }

    private Outcome<Boolean> refreshInWaitingList(final VersionKey versionKey, long expiration) {
      ObjectDescriptor thisObject = (ObjectDescriptor) waitingList.getMetadata(versionKey);
      logger.atInfo().log(() -> "Refreshing in waiting list: " + versionKey.toStringFull());

      if (thisObject == null) {
        logger.atWarn().log(() -> "Broken object in waiting list: " + versionKey.toStringFull() + ", removing...");
        then(waitingList.unstore(versionKey), (_, e) -> {
          if (e != null) {
            logger.atWarn().setCause(e).log(() -> "Cannot remove broken object "+versionKey.toStringFull()+" from waiting list (exception: "+e+")");
            stepDone(failure(new AggregationException("Object broken, in waiting list, and cannot remove: "+versionKey.toStringFull()+" (e="+e+")")));
          } else {
            logger.atInfo().log(() -> "Broken object "+versionKey.toStringFull()+" removed successfully");
            stepDone(failure(new AggregationException("Object in waiting list, but broken: "+versionKey.toStringFull())));
          }
          return null;
        });
        return null;
      }

      if (thisObject.getRefreshedLifetime() >= expiration) {
        logger.atDebug().log(() -> "Object found in waiting list and no update needed: "+versionKey.toStringFull());
        return REFRESHED;
      }

      ObjectDescriptor newDescriptor = new ObjectDescriptor(
        thisObject.getKey(), thisObject.getVersion(), thisObject.getCurrentLifetime(),
        expiration, thisObject.getSize()
      );

      then(waitingList.setMetadata(versionKey, newDescriptor), (_, e) -> {
        if (e != null) {
          logger.atWarn().setCause(e).log(() -> "Cannot refresh waiting object "+versionKey.toStringFull()+", e=");
          stepDone(failure(new AggregationException("Cannot refresh waiting object "+versionKey.toStringFull()+", setMetadata() failed (e="+e+")")));
        } else {
          logger.atDebug().log(() -> "Refreshed metadata written ok for "+versionKey.toStringFull());
          stepDone(REFRESHED);
        }
        return null;
      });
      return null;
    }

    /**
     * Looks the object up in the object store and adds it to the waiting list again.
     */
    private void reaggregate(final Id id, final long expiration) {
      then(objectStore.lookup(id, false), (content, e) -> {
        if (e != null) {
          logger.atWarn().log(() -> "Refresh: Exception received while reaggregating "+id.toStringFull()+", e="+e);
          stepFailed(e);
        } else if (content != null) {
          addMissingObject(id, expiration, content);
        } else {
          logger.atWarn().log(() -> "Refresh: Cannot find refreshed object "+id.toStringFull()+", lookup returns null");
          stepFailed(new AggregationException("Object not found during reaggregation: "+id.toStringFull()));
        }
        return null;
      });
    }

    private void addMissingObject(final Id id, long expiration, final PastContent content) {
      logger.atWarn().log(() -> "Refresh: Found in PAST, but not in aggregate list: "+id.toStringFull());

      long theVersion;
      if (content instanceof ExpiringPastContent gcPastContent) {
        theVersion = gcPastContent.getVersion();
      } else {
        theVersion = 0;
      }

      final VersionKey versionKey = new VersionKey(content.getId(), theVersion);
      final int theSize = AggregateStorer.getSize(content, logger);

      if (!policy.shouldBeAggregated(content, theSize)) {
        logger.atDebug().log(() -> "Refresh: Missing object should not be aggregated: "+id.toStringFull());
        stepDone(REFRESHED);
        return;
      }

      if (waitingList.exists(versionKey)) {
        logger.atDebug().log(() -> "Refresh: Missing object already in waiting list: "+id.toStringFull());
        stepDone(REFRESHED);
        return;
      }

      logger.debug("ADDING MISSING OBJECT AFTER REFRESH: {}", content.getId());

      then(waitingList.store(versionKey, new ObjectDescriptor(content.getId(), theVersion, expiration, expiration, theSize), content), (_, e) -> {
        if (e != null) {
          logger.atWarn().setCause(e).log(() -> "Refresh: Exception while refreshing aggregate: "+id.toStringFull()+" (e="+e+")");
          stepDone(failure(new AggregationException("Cannot store reaggregated object in waiting list: "+id.toStringFull())));
        } else if (!(objectStore instanceof PastImpl pastImpl)) {
          /* Precaching only speeds up later lookups; other Past implementations simply skip it */
          stepDone(REFRESHED);
        } else {
          then(pastImpl.cache(content), (_, cacheFailure) -> {
            if (cacheFailure != null)
              logger.atWarn().setCause(cacheFailure).log(() -> "Refresh: Exception while precaching object: "+id.toStringFull()+" (e="+cacheFailure+")");
            else
              logger.atDebug().log(() -> "Refresh: Missing object "+id.toStringFull()+" added ok");
            stepDone(REFRESHED);
            return null;
          });
        }
        return null;
      });
    }
  }
}
