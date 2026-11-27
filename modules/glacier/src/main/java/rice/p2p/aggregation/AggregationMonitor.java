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

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

import org.slf4j.Logger;
import rice.Futures;
import rice.environment.Environment;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.IdFactory;
import rice.p2p.glacier.v2.DebugContent;
import rice.p2p.past.Past;
import rice.p2p.past.PastContentHandle;
import rice.p2p.past.gc.ExpiringPastContentHandle;

/**
 * The monitor: a set of test objects, inserted with the "monitor add" debug command, whose lifetimes are
 * refreshed periodically and can be checked with "monitor check".
 */
final class AggregationMonitor {
  private final AggregationImpl aggregation;
  private final Past objectStore;
  private final Past aggregateStore;
  private final AggregateList aggregateList;
  private final IdFactory factory;
  private final Environment environment;
  private final AggregationSettings config;
  private final Logger logger;

  private final List<Id> monitorIDs;

  AggregationMonitor(AggregationImpl aggregation, Past objectStore, Past aggregateStore, AggregateList aggregateList, IdFactory factory, Environment environment, AggregationSettings config, Logger logger) {
    this.aggregation = aggregation;
    this.objectStore = objectStore;
    this.aggregateStore = aggregateStore;
    this.aggregateList = aggregateList;
    this.factory = factory;
    this.environment = environment;
    this.config = config;
    this.logger = logger;
    this.monitorIDs = new CopyOnWriteArrayList<>();
  }

  /**
   * Refreshes the monitored objects; runs on the monitor timer.
   */
  CompletableFuture<Void> refreshMonitored() {
    Id[] ids = (Id[]) monitorIDs.toArray(new Id[] {});
    logger.info("Monitor: Refreshing {} objects", ids.length);
    return aggregation.refresh(ids, environment.getTimeSource().currentTimeMillis() + 3 * config.getMonitorRefreshInterval()).handle((results, failure) -> {
      if (failure != null)
        logger.debug("Monitor: Refresh failed, exception=", Futures.unwrap(failure));
      else
        logger.debug("Monitor: Refresh completed, result={}", results);
      return null;
    });
  }

  /**
   * @return the output of a "monitor ..." debug command, or null if {@code cmd} is none (or the monitor is
   *         disabled)
   */
  @SuppressWarnings("StringSplitter") // splits debug command arguments; dropping trailing empty ones is intended
  String handleDebugCommand(String command) {
    if (command.startsWith("monitor remove") && config.isMonitorEnabled()) {
      String[] args = command.substring(15).split(" ");
      if (args.length == 1) {
        int howMany = Integer.parseInt(args[0]);

        if (howMany > monitorIDs.size())
          howMany = monitorIDs.size();

        for (int i=0; i<howMany; i++)
          monitorIDs.remove(environment.getRandomSource().nextInt(monitorIDs.size()));

        return "Removed "+howMany+" elements; "+monitorIDs.size()+" elements left";
      } else return "Syntax: monitor remove <howMany>";
    }

    if (command.startsWith("monitor status") && config.isMonitorEnabled()) {
      return "Monitor is "+(config.isMonitorEnabled() ? ("enabled, monitoring "+monitorIDs.size()+" objects") : "disabled");
    }

    if (command.startsWith("monitor ls") && config.isMonitorEnabled()) {
      StringBuilder result = new StringBuilder();
      for (Id id : monitorIDs)
        result.append(id.toStringFull() + "\n");

      result.append(monitorIDs.size() + " object(s)");
      return result.toString();
    }

    if (command.startsWith("monitor check") && config.isMonitorEnabled()) {
      return check();
    }

    if (command.startsWith("monitor add") && config.isMonitorEnabled()) {
      String[] args = command.substring(12).split(" ");
      if (args.length == 6) {
        final int numFiles = Integer.parseInt(args[0]);
        final int avgBurstSize = Integer.parseInt(args[1]);
        final double sizeSkew = Double.parseDouble(args[2]);
        final int smallSize = Integer.parseInt(args[3]);
        final int largeSize = Integer.parseInt(args[4]);
        final long expiration = environment.getTimeSource().currentTimeMillis() + Long.parseLong(args[5]);

        new BurstInsert(numFiles, avgBurstSize, sizeSkew, smallSize, largeSize, expiration).next();
        return "In progress...";
      }

      return "Syntax: monitor add <#files> <avgBurstSize> <sizeSkew> <smallSize> <largeSize> <lifetime>";
    }

    return null;
  }

  /**
   * Looks up each monitored object in the object store, the aggregate list and the aggregate store, and
   * reports the remaining lifetimes.
   */
  private String check() {
    @SuppressWarnings("JdkObsolete") // appended from lookup continuations that may run on different threads
    final StringBuffer result = new StringBuffer();
    final CompletableFuture<String> reply = new CompletableFuture<String>();

    if (monitorIDs.isEmpty())
      return "Add objects first!";

    final long now = environment.getTimeSource().currentTimeMillis();

    /* Looks the monitored objects up one after the other */
    final class Check {
      int currentLookup = 0;
      boolean lookupInAggrStore = false;

      void lookUp(CompletableFuture<PastContentHandle[]> handles) {
        Futures.reportUnhandled(handles.handle((results, failure) -> {
          if (failure != null) {
            logger.warn("Montior: Failed, e=", Futures.unwrap(failure));
            reply.complete("done");
          } else {
            receiveResult(results);
          }
          return null;
        }), environment);
      }

      void receiveResult(PastContentHandle[] results) {
        logger.debug("Monitor: Retr {} a={} got {}", currentLookup, lookupInAggrStore, results);
        Id currentId = (Id) monitorIDs.get(currentLookup);
        PastContentHandle[] handles = (PastContentHandle[]) results;
        ExpiringPastContentHandle handle = null;
        boolean skipToNext = true;

        for (int i=0; i<handles.length; i++)
          if (handles[i] != null)
            handle = (ExpiringPastContentHandle) handles[i];

        if (!lookupInAggrStore) {
          result.append(currentId.toStringFull() + " - OS ");
          result.append((handle==null) ? "--" : ""+(handle.getExpiration()-now));

          AggregateDescriptor aggregate = (AggregateDescriptor) aggregateList.getAggregateDescriptor(currentId);
          if (aggregate != null) {
            result.append(" AD " + (aggregate.getCurrentLifetime() - now));

            int objDescIndex = aggregate.lookupNewest(currentId);
            if (objDescIndex >= 0) {
              ObjectDescriptor objectDescriptor = aggregate.getObjects()[objDescIndex];
              result.append(" OD " + (objectDescriptor.getCurrentLifetime() - now));
              lookupInAggrStore = true;
              skipToNext = false;
              lookUp(aggregateStore.lookupHandles(aggregate.getKey(), 1));
            } else {
              result.append(" OD ??\n");
            }
          } else {
            result.append(" AD ??\n");
          }
        } else {
          result.append(" AS " + ((handle==null) ? "--\n" : ""+(handle.getExpiration()-now) + "\n"));
          lookupInAggrStore = false;
        }

        if (skipToNext) {
          currentLookup++;
          if (currentLookup < monitorIDs.size()) {
            logger.debug("Monitor: Continuing with element {}", currentLookup);
            lookUp(objectStore.lookupHandles((Id) monitorIDs.get(currentLookup), 1));
          } else {
            logger.debug("Monitor: Done");
            reply.complete("done");
          }
        }
      }
    }

    new Check().lookUp(objectStore.lookupHandles((Id) monitorIDs.get(0), 1));
    String outcome = AggregationDebugCommands.await(reply, environment);
    // the StringBuffer is synchronized, and complete() happens-after the last append
    return outcome.equals("done") ? result.toString() : result.toString() + outcome;
  }

  /**
   * Inserts the "monitor add" objects in bursts of random size, flushing after each burst.
   */
  private final class BurstInsert {
    private final int numFiles;
    private final int avgBurstSize;
    private final double sizeSkew;
    private final int smallSize;
    private final int largeSize;
    private final long expiration;
    private int remainingTotal;

    BurstInsert(int numFiles, int avgBurstSize, double sizeSkew, int smallSize, int largeSize, long expiration) {
      this.numFiles = numFiles;
      this.avgBurstSize = avgBurstSize;
      this.sizeSkew = sizeSkew;
      this.smallSize = smallSize;
      this.largeSize = largeSize;
      this.expiration = expiration;
      this.remainingTotal = numFiles;
    }

    void next() {
      if (remainingTotal > 0) {
        final int burstSize = Math.min((int)((avgBurstSize*0.3) + environment.getRandomSource().nextInt((int)(1.4*avgBurstSize))), remainingTotal);
        remainingTotal -= burstSize;
        logger.debug("Inserting burst of size {}, remaining objects: {}", burstSize, remainingTotal);
        new Burst(burstSize).next();
      } else {
        logger.info("Monitor add completed, {} objects created successfully", numFiles);
      }
    }

    /**
     * Inserts one burst of objects one after the other, then flushes and continues with the next burst.
     */
    private final class Burst {
      private long remainingHere;

      Burst(int burstSize) {
        this.remainingHere = burstSize;
      }

      void next() {
        if (remainingHere > 0) {
          logger.debug("Continuing burst insert, {} remaining", remainingHere);
          int thisAvgSize = ((0.001*environment.getRandomSource().nextInt(1000)) < sizeSkew) ? smallSize : largeSize;
          int thisSize = (int)(0.3*thisAvgSize + environment.getRandomSource().nextInt((int)(1.4*thisAvgSize)));
          Id randomID = factory.buildRandomId(environment.getRandomSource());
          remainingHere --;
          monitorIDs.add(randomID);
          Futures.reportUnhandled(aggregation.insert(new DebugContent(randomID, false, 0, new byte[thisSize]), expiration).handle((_, failure) -> {
            if (failure != null)
              logger.warn("Monitor.add component insertion failed: ", Futures.unwrap(failure));
            next();
            return null;
          }), environment);
        } else {
          logger.debug("Burst insertion complete, flushing...");
          Futures.reportUnhandled(aggregation.flush().handle((_, failure) -> {
            if (failure != null)
              logger.warn("Monitor.add aggregate insertion failed: ", Futures.unwrap(failure));
            BurstInsert.this.next();
            return null;
          }), environment);
        }
      }
    }
  }
}
