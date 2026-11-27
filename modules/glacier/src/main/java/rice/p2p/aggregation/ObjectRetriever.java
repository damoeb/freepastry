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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.slf4j.Logger;
import rice.Futures;
import rice.environment.time.TimeSource;
import rice.p2p.commonapi.Endpoint;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.IdFactory;
import rice.p2p.glacier.VersionKey;
import rice.p2p.glacier.VersioningPast;
import rice.p2p.past.Past;
import rice.p2p.past.PastContent;
import rice.p2p.past.PastContentHandle;
import rice.p2p.past.gc.ExpiringPastContent;

/**
 * Looks objects up: in the object store first, and in their aggregate (found through the aggregate list) if
 * the object store does not have them. An object retrieved from an aggregate is reinserted into the object
 * store.
 */
final class ObjectRetriever {
  private final Past objectStore;
  private final Past aggregateStore;
  private final AggregateList aggregateList;
  private final Endpoint endpoint;
  private final IdFactory factory;
  private final TimeSource timeSource;
  private final Logger logger;

  ObjectRetriever(Past objectStore, Past aggregateStore, AggregateList aggregateList, Endpoint endpoint, IdFactory factory, TimeSource timeSource, Logger logger) {
    this.objectStore = objectStore;
    this.aggregateStore = aggregateStore;
    this.aggregateList = aggregateList;
    this.endpoint = endpoint;
    this.factory = factory;
    this.timeSource = timeSource;
    this.logger = logger;
  }

  /**
   * @return the newest version of the object, or null if neither the object store nor an aggregate has it
   */
  CompletableFuture<PastContent> lookup(final Id id, boolean cache) {
    logger.info("lookup({}, cache={})", id, cache);

    return objectStore.lookup(id, cache).thenCompose(result -> {
      if (result != null) {
        logger.debug("NL: Found in PAST: {}", id);
        return CompletableFuture.completedFuture(result);
      }
      return lookupInAggregate(id);
    });
  }

  private CompletableFuture<PastContent> lookupInAggregate(Id id) {
    AggregateDescriptor aggregate = (AggregateDescriptor) aggregateList.getAggregateDescriptor(id);
    if (aggregate==null) {
      logger.warn("NL: LOOKUP FAILED, OBJECT NOT FOUND: {}", id);
      return CompletableFuture.completedFuture(null);
    }

    logger.debug("NL: Must retrieve from aggregate");

    int objDescIndex = aggregate.lookupNewest(id);
    if (objDescIndex < 0) {
      logger.warn("NL: Aggregate found, but object not found in aggregate?!? -- aborted");
      return CompletableFuture.failedFuture(new AggregationException("Inconsistency detected in aggregate list -- try restarting the application"));
    }

    return retrieveObjectFromAggregate(aggregate, objDescIndex);
  }

  /**
   * @return the given version of the object, or null if it is not found
   */
  CompletableFuture<PastContent> lookup(final Id id, final long version) {
    logger.info("lookup({}, version={})", id, version);

    AggregateDescriptor aggregate = (AggregateDescriptor) aggregateList.getAggregateDescriptor(new VersionKey(id, version));
    if (aggregate!=null) {
      logger.debug("VL: Retrieving from aggregate");

      int objDescIndex = aggregate.lookupSpecific(id, version);
      if (objDescIndex < 0) {
        logger.warn("VL: Aggregate found, but object not found in aggregate?!? -- aborted");
        return CompletableFuture.failedFuture(new AggregationException("Inconsistency detected in aggregate list -- try restarting the application"));
      }

      return retrieveObjectFromAggregate(aggregate, objDescIndex);
    }

    logger.debug("VL: Not found in aggregate list: {}v{}", id, version);
    if (!(aggregateStore instanceof VersioningPast versioningPast)) {
      logger.debug("VL: Aggregate store does not support versioning");
      return lookupVersionInObjectStore(id, version, false);
    }

    return versioningPast.lookup(id, version).handle((result, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.warn("Aggregate.VersioningPAST returned exception for {}v{}: ", id, version, cause);
        throw new CompletionException(new AggregationException("Aggregate.VersioningPAST returned exception for "+id+"v"+version+": "+cause));
      }
      return result;
    }).thenCompose(result -> {
      if (result != null) {
        logger.debug("VL: Found in Aggregate.VersioningPAST: {}v{}", id, version);
        return CompletableFuture.completedFuture(result);
      }
      logger.debug("VL: Not found in Aggregate.VersioningPAST: {}v{}", id, version);
      return lookupVersionInObjectStore(id, version, true);
    });
  }

  /**
   * Looks up a specific version in the object store.
   *
   * @param failIfUnsupported whether to fail (rather than answer null) if the object store does not support
   *          versioning
   */
  private CompletableFuture<PastContent> lookupVersionInObjectStore(final Id id, final long version, boolean failIfUnsupported) {
    if (!(objectStore instanceof VersioningPast versioningPast)) {
      logger.debug("VL: Object store does not support versioning");
      if (failIfUnsupported)
        return CompletableFuture.failedFuture(new AggregationException("Cannot find "+id+"v"+version+" -- try rebuilding aggregate list?"));
      return CompletableFuture.completedFuture(null);
    }

    return versioningPast.lookup(id, version).thenApply(result -> {
      if (result != null) {
        logger.debug("VL: Found in Object.VersioningPAST: {}v{}", id, version);
      } else {
        logger.warn("VL: LOOKUP FAILED, OBJECT NOT FOUND: {}v{}", id, version);
      }
      return result;
    });
  }

  /**
   * @return the handles from the object store; if it has none, the object is retrieved from its aggregate (which
   *     reinserts it) and its handles looked up again
   */
  CompletableFuture<PastContentHandle[]> lookupHandles(final Id id, final int max) {
    logger.info("lookupHandles({},{})", id, max);
    return objectStore.lookupHandles(id, max).handle((results, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.atWarn().log(() -> "Exception in lookupHandles: "+cause);
        throw new CompletionException(cause);
      }
      return results;
    }).thenCompose(results -> {
      PastContentHandle[] result = (results != null) ? results : new PastContentHandle[] {};
      boolean foundHandle = false;

      for (int i=0; i<result.length; i++)
        if (result[i] != null)
          foundHandle = true;

      if (foundHandle) {
        logger.debug("lookupHandles({},{}) handled by PAST; ret={}", id, max, results);
        return CompletableFuture.completedFuture(results);
      }
      logger.info("lookupHandles({},{}) failed, ret={}", id, max, results);
      return lookupHandlesInAggregate(id, max);
    });
  }

  /**
   * Retrieves the object from its aggregate, which reinserts it into the object store, and then looks up its
   * handles in the object store again.
   */
  private CompletableFuture<PastContentHandle[]> lookupHandlesInAggregate(final Id id, final int max) {
    AggregateDescriptor aggregate = (AggregateDescriptor) aggregateList.getAggregateDescriptor(id);
    if (aggregate==null) {
      logger.info("lookupHandles: {} is neither in object store nor in aggregate list", id);
      /* Note that we have to give up here... even if the object has not been
         aggregated, there is no efficient way to find out its version number.
         The user must call lookupVersion in this case. */
      return CompletableFuture.completedFuture(new PastContentHandle[] { null });
    }

    logger.debug("lookupHandles: Retrieving from aggregate");

    int objDescIndex = aggregate.lookupNewest(id);
    if (objDescIndex < 0) {
      logger.warn("lookupHandles: Aggregate found, but object not found in aggregate?!? -- aborted");
      return CompletableFuture.failedFuture(new AggregationException("Inconsistency detected in aggregate list -- try restarting the application"));
    }

    if (aggregate.getObjects()[objDescIndex].getRefreshedLifetime() < timeSource.currentTimeMillis()) {
      logger.debug("Object {} exists, but has expired -- ignoring", id);
      return CompletableFuture.completedFuture(new PastContentHandle[] { null });
    }

    return retrieveObjectFromAggregate(aggregate, objDescIndex).handle((result, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.atWarn().log(() -> "lookupHandles: Cannot retrieve from aggregate, exception "+cause);
        throw new CompletionException(cause);
      }
      logger.debug("lookupHandles: Retrieved from aggregate: {}, result={}", id, result);
      return result;
    }).thenCompose(_ -> {
      /* re-inserted implicitly by retrieveObjectFromAggregate */
      return objectStore.lookupHandles(id, max);
    });
  }

  /**
   * Fetches the aggregate, validates its content hash (on the processing thread), reinserts the object into
   * the object store and returns it.
   *
   * @return the object, or null if the aggregate store does not answer with an aggregate
   */
  private CompletableFuture<PastContent> retrieveObjectFromAggregate(final AggregateDescriptor aggregateDescriptor, final int objDescIndex) {
    return aggregateStore.lookup(aggregateDescriptor.getKey()).handle((result, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.warn("retrieveObjectFromAggregate failed; receiveException({})", cause, cause);
        throw new CompletionException(cause);
      }
      return result;
    }).thenCompose(result -> {
      if (result instanceof Aggregate aggregate) {
        return validateAndExtract(aggregateDescriptor, objDescIndex, aggregate);
      }
      logger.warn("retrieveObjectFromAggregate failed; receiveResult({})", result);
      return CompletableFuture.completedFuture(null);
    });
  }

  private CompletableFuture<PastContent> validateAndExtract(final AggregateDescriptor aggregate, final int objDescIndex, final Aggregate fetchedAggregate) {
    return endpoint.<Id>process(() -> factory.buildId(fetchedAggregate.getContentHash())).handle((aggrNominalKey, failure) -> {
      if (failure != null) {
        Throwable cause = Futures.unwrap(failure);
        logger.warn("retrieveObjectFromAggregate cannot determine content hash, exception ", cause);
        throw new CompletionException(cause);
      }
      if (aggrNominalKey == null) {
        logger.warn("retrieveObjectFromAggregate cannot determine content hash, received {}", aggrNominalKey);
        throw new CompletionException(new AggregationException("retrieveObjectFromAggregate cannot determine content hash"));
      }

      if (!aggrNominalKey.equals(aggregate.getKey())) {
        logger.warn("Cannot validate aggregate {}, hash={}", aggregate.getKey(), aggrNominalKey);
        throw new CompletionException(new AggregationException("Cannot validate aggregate -- retry?"));
      }

      logger.debug("Object {} (#{}) successfully retrieved from {}", aggregate.getObjects()[objDescIndex].getKey(), objDescIndex, aggregate.getKey());

      ExpiringPastContent component = fetchedAggregate.getComponent(objDescIndex);
      /* reinsert into the object store; whether that works does not matter for the lookup */
      var _ = objectStore.insert(component);

      return component;
    });
  }
}
