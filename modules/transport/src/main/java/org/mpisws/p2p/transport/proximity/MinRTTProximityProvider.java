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
package org.mpisws.p2p.transport.proximity;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static rice.environment.params.ConfigChecks.requireNonNegative;
import static rice.environment.params.ConfigChecks.requirePositive;

import org.jspecify.annotations.Nullable;
import org.mpisws.p2p.transport.liveness.PingListener;
import org.mpisws.p2p.transport.liveness.Pinger;
import org.slf4j.Logger;
import rice.environment.Environment;
import rice.environment.time.TimeSource;

/**
 * The proximity of a peer from the RTTs of the pings to it: the median of the last {@code transport_proximity_window}
 * samples that are younger than {@code transport_proximity_max_age_millis} (design 2a, "windowed RTT"). It used to be
 * the minimum ever, so that one forged low sample (an on-path pong forger) stuck for ever. When every sample is older
 * than the maximum age, the last value stays and the next {@link #proximity} pings again. Listeners hear of every
 * change, also of a rise. The name stays for compatibility.
 */
public class MinRTTProximityProvider<Identifier> implements ProximityProvider<Identifier>, PingListener<Identifier> {

   /**
    * Holds only pending DeadCheckers
    */
   final Map<Identifier, PeerMessageWriter> managers;

   Pinger<Identifier> tl;

   Logger logger;

   TimeSource time;

   /** {@code transport_proximity_ping_throttle_millis}: at most one ping per peer in this time */
  final long pingThrottleMillis;

  /** {@code transport_proximity_window}: the RTT samples the median is taken over */
  final int sampleWindow;

  /** {@code transport_proximity_max_age_millis}: older samples do not count */
  final long sampleMaxAgeMillis;

  public MinRTTProximityProvider(Pinger<Identifier> pinger, Environment env) {
    this.pingThrottleMillis = requireNonNegative("transport_proximity_ping_throttle_millis",
        env.getParameters().getLong("transport_proximity_ping_throttle_millis"));
    this.sampleWindow = requirePositive("transport_proximity_window", env.getParameters().getInt("transport_proximity_window"));
    this.sampleMaxAgeMillis = requirePositive("transport_proximity_max_age_millis",
        env.getParameters().getLong("transport_proximity_max_age_millis"));
    this.tl = pinger;
    this.logger = env.getLogManager().getLogger(MinRTTProximityProvider.class, null);
    this.time = env.getTimeSource();
    pinger.addPingListener(this);
    this.managers = new HashMap<Identifier, PeerMessageWriter>();
  }

  @Override
  public int proximity(Identifier identifier, @Nullable Map<String, Object> options) {
    PeerMessageWriter manager = getManager(identifier);
    int ret = manager.proximity;
    if (ret == DEFAULT_PROXIMITY || manager.isStale()) {
      manager.ping(options);
    }
    return ret;
  }

  @Override
  public void pingResponse(Identifier identifier, int rtt, @Nullable Map<String, Object> options) {
    getManager(identifier).markProximity(rtt, options);
  }

  @Override
  public void pingReceived(Identifier identifier, @Nullable Map<String, Object> options) {

  }

  @Override
  public void clearState(Identifier identifier) {
    synchronized(managers) {
      managers.remove(identifier);
    }
  }

  public PeerMessageWriter getManager(Identifier identifier) {
    synchronized(managers) {
      PeerMessageWriter manager = managers.get(identifier);
      if (manager == null) {
        manager = new PeerMessageWriter(identifier);
        logger.trace("Creating EM for {}", identifier);
        managers.put(identifier,manager);
      }
      return manager;
    }
  }

  /**
   * Internal class which is charges with managing the remote connection via
   * a specific route
   */
  public class PeerMessageWriter {

    // the remote route of this manager
    private final Identifier identifier;

    // the current proximity of this route: the median of the fresh samples
    private int proximity;

    // the last samples, a ring buffer: RTT and when it arrived
    private final int[] sampleRtts = new int[sampleWindow];
    private final long[] sampleMillis = new long[sampleWindow];
    private int sampleCount;
    private int nextSample;
    private long lastSampleMillis = Long.MIN_VALUE;

    private long lastPingTime = Integer.MIN_VALUE; // we don't want underflow, but we don't want this to be zero either
    /**
     * Constructor - builds a manager for the given identifier
     *
     * @param route The remote identifier
     */
    public PeerMessageWriter(Identifier route) {
      if (route == null) throw new IllegalArgumentException("route is null");
      this.identifier = route;
      proximity = DEFAULT_PROXIMITY;
    }

    public void ping(@Nullable Map<String, Object> options) {
      long now = time.currentTimeMillis();
      if ((now - lastPingTime) < pingThrottleMillis) {
        logger.atDebug().log(() -> "Dropping ping because pingThrottle."+(pingThrottleMillis - (now - lastPingTime)));
        return;
      }
      lastPingTime = now;
      tl.ping(identifier, options);
    }

    /**
     * This method should be called when this route has its proximity updated
     *
     * @param proximity The proximity
     */
    protected void markProximity(int proximity, @Nullable Map<String, Object> options) {
      if (proximity < 0) throw new IllegalArgumentException("proximity must be >= 0, was:"+proximity);
      logger.trace("{}.markProximity({})", this, proximity);
      long nowMillis = time.currentTimeMillis();
      sampleRtts[nextSample] = proximity;
      sampleMillis[nextSample] = nowMillis;
      nextSample = (nextSample + 1) % sampleWindow;
      if (sampleCount < sampleWindow) sampleCount++;
      lastSampleMillis = nowMillis;
      int median = freshMedian(nowMillis);
      if (this.proximity != median) {
        logger.debug("{} updating proximity to {}", this, median);
        this.proximity = median;
        notifyProximityListeners(identifier, median, options);
      }
    }

    /** The upper median of the samples younger than the maximum age; the newest sample is always one of them. */
    private int freshMedian(long nowMillis) {
      int[] fresh = new int[sampleCount];
      int freshCount = 0;
      for (int i = 0; i < sampleCount; i++) {
        if (nowMillis - sampleMillis[i] <= sampleMaxAgeMillis) fresh[freshCount++] = sampleRtts[i];
      }
      Arrays.sort(fresh, 0, freshCount);
      return fresh[freshCount / 2];
    }

    /** Whether the newest sample is older than the maximum age, so that the proximity needs a new ping. */
    boolean isStale() {
      return sampleCount > 0 && time.currentTimeMillis() - lastSampleMillis > sampleMaxAgeMillis;
    }

    @Override
    public String toString() {
      return identifier.toString();
    }
  }

  final Collection<ProximityListener<Identifier>> listeners = new CopyOnWriteArrayList<ProximityListener<Identifier>>();
  @Override
  public void addProximityListener(ProximityListener<Identifier> listener) {
    listeners.add(listener);
  }

  @Override
  public boolean removeProximityListener(ProximityListener<Identifier> listener) {
    return listeners.remove(listener);
  }

  public void notifyProximityListeners(Identifier identifier, int prox, @Nullable Map<String, Object> options) {
    for (ProximityListener<Identifier> proximityListener : listeners) {
      proximityListener.proximityChanged(identifier, prox, options);
    }
  }
}
