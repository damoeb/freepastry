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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.slf4j.Logger;
import rice.Futures;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.IdSet;
import rice.p2p.glacier.VersionKey;
import rice.p2p.past.gc.ExpiringPastContent;
import rice.persistence.CachedStorage;

/**
 * Forms aggregates from the objects in the waiting list: packs them into bins, builds and stores one aggregate
 * per bin, and removes the aggregated objects from the waiting list. Only one flush runs at a time; a flush
 * requested meanwhile is daisy-chained and starts when the running one completes.
 */
final class AggregateFlusher {
  private final CachedStorage waitingList;
  private final AggregateList aggregateList;
  private final AggregateFactory aggregateFactory;
  private final AggregateStorer storer;
  private final AggregationSettings config;
  private final Logger logger;

  /** The requested flushes that wait for the running one, in the order of the requests. */
  private final Queue<CompletableFuture<Boolean>> waitingFlushes;
  private boolean isFlushing;

  AggregateFlusher(CachedStorage waitingList, AggregateList aggregateList, AggregateFactory aggregateFactory, AggregateStorer storer, AggregationSettings config, Logger logger) {
    this.waitingList = waitingList;
    this.aggregateList = aggregateList;
    this.aggregateFactory = aggregateFactory;
    this.storer = storer;
    this.config = config;
    this.logger = logger;
    this.waitingFlushes = new ArrayDeque<CompletableFuture<Boolean>>();
    this.isFlushing = false;
  }

  /**
   * @return completed with true once this flush has built (or tried to build) its aggregates; a flush requested
   *     while another one runs starts once that one completes
   */
  CompletableFuture<Boolean> formAggregates() {
    CompletableFuture<Boolean> flushed = new CompletableFuture<Boolean>();
    if (isFlushing) {
      logger.info("Flush in progress... daisy-chaining continuation");
      waitingFlushes.add(flushed);
      return flushed;
    }

    run(flushed);
    return flushed;
  }

  private void run(final CompletableFuture<Boolean> flushed) {
    isFlushing = true;
    var _ = flushOnce().whenComplete((result, failure) -> {
      isFlushing = false;
      if (failure != null)
        flushed.completeExceptionally(Futures.unwrap(failure));
      else
        flushed.complete(result);

      CompletableFuture<Boolean> next = waitingFlushes.poll();
      if (next != null) {
        logger.info("Daisy-chain completed, restarting {}", next);
        run(next);
      }
    });
  }

  private CompletableFuture<Boolean> flushOnce() {
    IdSet waitingKeys = waitingList.scan();
    if (waitingKeys.numElements() == 0) {
      logger.info("NO BINS TO PACK");
      return CompletableFuture.completedFuture(Boolean.TRUE);
    }

    logger.info("BIN PACKING STARTED");

    List<Id> deletionVector = new ArrayList<Id>();
    List<ObjectDescriptor[]> aggregates = packBins(waitingKeys, deletionVector);
    if (aggregates == null) {
      logger.warn("Waiting list seems to consist entirely of damaged objects -- please remove!");
      deleteDamagedObjects(deletionVector);
      return CompletableFuture.completedFuture(Boolean.TRUE);
    }

    deleteDamagedObjects(deletionVector);

    /* a failed aggregate does not fail the flush */
    List<CompletableFuture<Object>> builds = new ArrayList<CompletableFuture<Object>>(aggregates.size());
    for (int i=0; i<aggregates.size(); i++)
      builds.add(new AggregateBuilder(i, aggregates.get(i)).start());
    return Futures.collect(builds).thenApply(_ -> Boolean.TRUE);
  }

  /**
   * Packs the waiting objects into bins, one per aggregate, and collects the keys of objects with damaged
   * metadata in {@code deletionVector}.
   *
   * @return the bins, or null if the first bin would be empty because all objects are damaged
   */
  List<ObjectDescriptor[]> packBins(IdSet waitingKeys, List<Id> deletionVector) {
    List<ObjectDescriptor> currentAggregate = new ArrayList<ObjectDescriptor>();
    List<ObjectDescriptor[]> aggregates = new ArrayList<ObjectDescriptor[]>();
    Iterator<Id> iter = waitingKeys.getIterator();
    long currentAggregateSize = 0;
    int currentObjectsInAggregate = 0;

    while (true) {
      ObjectDescriptor thisObject = null;
      boolean mustAddObject = false;

      if (aggregates.size() >= config.getMaxAggregatesPerRun())
        break;

      while (iter.hasNext()) {
        Id thisId = (Id) iter.next();
        thisObject = (ObjectDescriptor) waitingList.getMetadata(thisId);
        if (thisObject != null) {
          thisObject = new ObjectDescriptor(
            thisObject.getKey(), thisObject.getVersion(), thisObject.getCurrentLifetime(),
            thisObject.getRefreshedLifetime(), thisObject.getSize()
          );
          if ((((currentAggregateSize + thisObject.getSize()) <= config.getMaxAggregateSize()) || currentAggregate.isEmpty()) && (currentObjectsInAggregate < config.getMaxObjectsInAggregate())) {
            currentAggregateSize += thisObject.getSize();
            currentObjectsInAggregate ++;
            currentAggregate.add(thisObject);
          } else {
            mustAddObject = true;
            break;
          }
        } else {
          logger.atWarn().log(() -> "Metadata in waiting object "+thisId.toStringFull()+" appears to be damaged. Scheduling for deletion...");
          deletionVector.add(thisId);
        }
      }

      int numObjectsInAggregate = currentAggregate.size();
      if (numObjectsInAggregate < 1)
        return null;

      ObjectDescriptor[] desc = new ObjectDescriptor[numObjectsInAggregate];
      for (int i=0; i<numObjectsInAggregate; i++) {
        desc[i] = currentAggregate.get(i);
        logger.debug("#{}: {} {} bytes", i, desc[i].getKey(), desc[i].getSize());
      }

      aggregates.add(desc);
      currentAggregate.clear();
      currentObjectsInAggregate = 0;
      currentAggregateSize = 0;

      if (mustAddObject) {
        currentAggregate.add(thisObject);
        currentAggregateSize += thisObject.getSize();
        currentObjectsInAggregate ++;
      } else {
        if (!iter.hasNext())
          break;
      }
    }

    return aggregates;
  }

  private void deleteDamagedObjects(List<Id> deletionVector) {
    for (final Id thisId : deletionVector) {
      logger.atInfo().log(() -> "Deleting object "+thisId.toStringFull()+" from waiting list (broken metadata)");
      var _ = waitingList.unstore(thisId).whenComplete((_, failure) -> {
        if (failure != null)
          logger.warn("Cannot delete: {}, e=", thisId, Futures.unwrap(failure));
        else
          logger.debug("Successfully deleted: {}", thisId);
      });
    }
  }

  /**
   * Builds one aggregate: fetches its components from the waiting list one after the other, stores the
   * aggregate, and then removes the components from the waiting list.
   */
  private final class AggregateBuilder {
    private final int index;
    private final ObjectDescriptor[] desc;
    private final ExpiringPastContent[] contents;
    private final long aggrExpiration;

    AggregateBuilder(int index, ObjectDescriptor[] desc) {
      this.index = index;
      this.desc = desc;
      this.contents = new ExpiringPastContent[desc.length];
      this.aggrExpiration = AggregateStorer.chooseAggregateLifetime(desc);
    }

    /**
     * @return completed once the components are removed from the waiting list; failed if a step failed
     */
    CompletableFuture<Object> start() {
      return fetchFrom(0).thenCompose(_ -> storeAggregate()).thenCompose(_ -> unstoreComponents());
    }

    private CompletableFuture<Void> fetchFrom(final int currentQuery) {
      if (currentQuery >= desc.length)
        return CompletableFuture.completedFuture(null);

      logger.debug("Retrieving #{}.{}: {}", index, currentQuery, desc[currentQuery].getKey());
      return waitingList.getObject(new VersionKey(desc[currentQuery].getKey(), desc[currentQuery].getVersion())).handle((result, failure) -> {
        if (failure != null) {
          Throwable cause = Futures.unwrap(failure);
          logger.atWarn().log(() -> "Exception while building aggregate: "+cause);
          throw new CompletionException(cause);
        }
        if (!(result instanceof ExpiringPastContent gcPastContent)) {
          logger.warn("Aggregation cannot retrieve {} (found o={})", desc[currentQuery].getKey(), result);
          throw new CompletionException(new AggregationException("Cannot retrieve object from waiting list: "+desc[currentQuery].getKey()));
        }
        contents[currentQuery] = gcPastContent;
        return currentQuery + 1;
      }).thenCompose(this::fetchFrom);
    }

    private CompletableFuture<Boolean> storeAggregate() {
      Id[] pointers = aggregateList.getSomePointers(config.getNominalReferenceCount(), config.getMaxPointersPerAggregate(), null);
      return storer.storeAggregate(aggregateFactory.buildAggregate(contents, pointers), aggrExpiration, desc, pointers).whenComplete((_, failure) -> {
        if (failure != null)
          logger.warn("Exception while storing new aggregate: ", Futures.unwrap(failure));
      });
    }

    private CompletableFuture<Object> unstoreComponents() {
      List<CompletableFuture<Boolean>> unstores = new ArrayList<CompletableFuture<Boolean>>(desc.length);
      for (int i=0; i<desc.length; i++) {
        unstores.add(waitingList.unstore(new VersionKey(desc[i].getKey(), desc[i].getVersion())).whenComplete((_, failure) -> {
          if (failure != null)
            logger.warn("Exception while unstoring aggregate component: ", Futures.unwrap(failure));
        }));
      }
      return Futures.collect(unstores).thenApply(outcomes -> outcomes);
    }
  }
}
