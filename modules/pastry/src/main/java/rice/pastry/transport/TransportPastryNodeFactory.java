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
package rice.pastry.transport;

import java.io.IOException;

import org.jspecify.annotations.Nullable;
import rice.environment.Environment;
import rice.environment.random.RandomSource;
import rice.pastry.NodeHandle;
import rice.pastry.NodeHandleFactory;
import rice.pastry.PastryNode;
import rice.pastry.PastryNodeFactory;
import rice.pastry.ReadyStrategy;
import rice.pastry.boot.Bootstrapper;
import rice.pastry.join.JoinProtocol;
import rice.pastry.leafset.LeafSet;
import rice.pastry.leafset.LeafSetProtocol;
import rice.pastry.messaging.MessageDispatch;
import rice.pastry.pns.ProximityNeighborSelectionApplication;
import rice.pastry.routing.RouteSetPolicy;
import rice.pastry.routing.RouteSetProtocol;
import rice.pastry.routing.RouterStrategy;
import rice.pastry.routing.RoutingTable;
import rice.pastry.standard.ConsistentJoinConfig;
import rice.pastry.standard.ConsistentJoinProtocol;
import rice.pastry.standard.PeriodicLeafSetProtocol;
import rice.pastry.standard.ProximityNeighborSelector;
import rice.pastry.standard.RandomizedRouterStrategy;
import rice.pastry.standard.RapidRerouter;
import rice.pastry.standard.StandardRouteSetProtocol;
import rice.pastry.secure.ConstrainedRoutingTable;
import rice.pastry.secure.ConstrainedTableMaintenance;
import rice.pastry.secure.NodeSigner;
import rice.pastry.secure.SecureRouter;
import rice.pastry.secure.SecureRouting;
import rice.pastry.standard.StandardRouter;

@SuppressWarnings("unchecked")
public abstract class TransportPastryNodeFactory extends PastryNodeFactory {

  /**
   * Large period (in seconds) means infrequent, 0 means never.
   */
  private final int leafSetMaintFreq;

  private final int routeSetMaintFreq;

  /**
   * The factory parameters, read at construction.
   */
  protected final PastryFactoryConfig factoryConfig;


  /**
   * Constructor.
   *
   * @param env The environment.
   */
  public TransportPastryNodeFactory(Environment env) {
    super(env);
    factoryConfig = PastryFactoryConfig.fromParameters(env.getParameters());
    leafSetMaintFreq = factoryConfig.leafSetMaintFreq();
    routeSetMaintFreq = factoryConfig.routeSetMaintFreq();
  }

  public PastryNode nodeHandleHelper(PastryNode pn) throws IOException {

    NodeHandleFactory<?> handleFactory = getNodeHandleFactory(pn);
    NodeHandle localhandle = getLocalHandle(pn, handleFactory);

    TransportLayerDeserializer deserializer = getTransportLayerDeserializer(handleFactory,pn);

    MessageDispatch msgDisp = new MessageDispatch(pn, deserializer);
    RoutingTable routeTable = new RoutingTable(localhandle, getRouteSetCapacity(), rtBase,
        pn, getRouteSetPolicy(pn));
    LeafSet leafSet = new LeafSet(localhandle, lSetSize, routeTable);
    StandardRouter router = getRouter(pn, msgDisp, getRouterStrategy(pn));
    pn.setElements(localhandle, msgDisp, leafSet, routeTable, router);


    NodeHandleAdapter nodeHandleAdapter = getNodeHandleAdapter(pn, handleFactory, deserializer);

    pn.setSocketElements(leafSetMaintFreq, routeSetMaintFreq,
        nodeHandleAdapter, nodeHandleAdapter, nodeHandleAdapter, handleFactory);

    router.register();

    if (isSecureRoutingEnabled()) {
      NodeSigner signer = getNodeSigner(pn);
      if (signer == null) {
        throw new IllegalStateException("pastry_secure_routing is on, but this factory has no signer for its nodes");
      }
      SecureRouting secureRouting = getSecureRouting(pn, signer);
      secureRouting.register();
      pn.setSecureRouting(secureRouting);
      if (isConstrainedTableEnabled()) {
        ConstrainedRoutingTable constrainedTable = new ConstrainedRoutingTable(pn.getNodeId(), rtBase);
        pn.setConstrainedRoutingTable(constrainedTable);
        getConstrainedTableMaintenance(pn, constrainedTable, secureRouting).register();
      }
    }

    registerApps(pn, leafSet, routeTable, nodeHandleAdapter, handleFactory);

    return pn;
  }

  /**
   * The router of a new node; a subclass can install another one (the secure router of a later phase, or a router of
   * the adversarial harness). The default is a {@link RapidRerouter}.
   *
   * @param strategy the strategy from {@link #getRouterStrategy(PastryNode)}, null for the default one
   */
  protected StandardRouter getRouter(PastryNode pn, MessageDispatch msgDisp, RouterStrategy strategy) {
    return isConstrainedTableEnabled() ? new SecureRouter(pn, msgDisp, strategy) : new RapidRerouter(pn, msgDisp, strategy);
  }

  /**
   * Whether this factory's nodes keep a constrained routing table (design 2c) and route the redundant copies of
   * secure lookups through it: {@code pastry_secure_crt}, off by default in plain mode, and only together with
   * secure routing; the certified factory always does.
   */
  protected boolean isConstrainedTableEnabled() {
    return isSecureRoutingEnabled() && environment.getParameters().getBoolean("pastry_secure_crt");
  }

  /** The maintenance that fills the constrained table of a new node; a subclass can install another one. */
  protected ConstrainedTableMaintenance getConstrainedTableMaintenance(PastryNode pn, ConstrainedRoutingTable table,
      SecureRouting secureRouting) {
    return new ConstrainedTableMaintenance(pn, table, secureRouting, getRoutingRandomSource(pn),
        ConstrainedTableMaintenance.Config.fromParameters(pn.getEnvironment().getParameters()));
  }

  /**
   * The next-hop strategy of a new node: with hardened routing a {@link RandomizedRouterStrategy} that draws from
   * {@link #getRoutingRandomSource}; otherwise null, the router's default.
   */
  protected RouterStrategy getRouterStrategy(PastryNode pn) {
    if (isRoutingHardened()) {
      return new RandomizedRouterStrategy(pn, getRoutingRandomSource(pn),
          pn.getEnvironment().getParameters().getDouble("pastry_route_random_rtt_factor"));
    }
    return null; // use the default one
  }

  /**
   * Whether this factory's nodes harden their routing (design 2a): random near-best next hop, replacement hysteresis
   * in the routing table ({@link RouteSetPolicy}), and the unsolicited-row rule of {@link StandardRouteSetProtocol}.
   * {@code pastry_routing_hardened}, off by default in plain mode; the certified factory always hardens.
   */
  protected boolean isRoutingHardened() {
    return environment.getParameters().getBoolean("pastry_routing_hardened");
  }

  /** The handles kept per routing-table slot: {@code pastry_rtMax}. */
  protected int getRouteSetCapacity() {
    return rtMax;
  }

  /** When a full routing-table slot replaces a live entry: by the parameters with hardened routing, at once otherwise. */
  protected RouteSetPolicy getRouteSetPolicy(PastryNode pn) {
    return isRoutingHardened() ? RouteSetPolicy.fromParameters(pn.getEnvironment().getParameters()) : RouteSetPolicy.IMMEDIATE;
  }

  /**
   * The random source of the randomized next hop: the environment's, which the simulator seeds. The certified factory
   * returns a {@code SecureRandom}-backed one, which an observer cannot predict.
   */
  protected RandomSource getRoutingRandomSource(PastryNode pn) {
    return pn.getEnvironment().getRandomSource();
  }

  /**
   * Whether this factory's nodes run secure routing (design 2b): signed root receipts for secure lookups and the
   * routing failure test. {@code pastry_secure_routing}, off by default in plain mode; the certified factory always
   * does.
   */
  protected boolean isSecureRoutingEnabled() {
    return environment.getParameters().getBoolean("pastry_secure_routing");
  }

  /**
   * The signer of a new node, used when {@link #isSecureRoutingEnabled()}: the certified factory signs with the key
   * of its key store, the direct simulator with a deterministic {@code SimulatedSigner}.
   */
  protected @Nullable NodeSigner getNodeSigner(PastryNode pn) {
    return null;
  }

  /** The secure routing service of a new node; a subclass can install one of a dishonest node (the adversarial harness). */
  protected SecureRouting getSecureRouting(PastryNode pn, NodeSigner signer) {
    return new SecureRouting(pn, signer, getRoutingRandomSource(pn),
        SecureRouting.Config.fromParameters(pn.getEnvironment().getParameters()));
  }

  protected void registerApps(PastryNode pn, LeafSet leafSet, RoutingTable routeTable, NodeHandleAdapter nodeHandleAdapter, NodeHandleFactory<?> handleFactory) {
    ProximityNeighborSelector neighborSelector = getProximityNeighborSelector(pn);

    Bootstrapper<?> bootstrapper = getBootstrapper(pn, nodeHandleAdapter, handleFactory, neighborSelector);

    RouteSetProtocol rsProtocol = getRouteSetProtocol(pn, leafSet, routeTable);

    LeafSetProtocol lsProtocol = getLeafSetProtocol(pn, leafSet, routeTable);

    ReadyStrategy readyStrategy;
    if (lsProtocol instanceof ReadyStrategy rs) {
      readyStrategy = rs;
    } else {
      readyStrategy = pn.getDefaultReadyStrategy();
    }

    JoinProtocol jProtocol = getJoinProtocol(pn, leafSet, routeTable, readyStrategy);

    pn.setJoinProtocols(bootstrapper, jProtocol, lsProtocol, rsProtocol);
  }

  protected RouteSetProtocol getRouteSetProtocol(PastryNode pn, LeafSet leafSet, RoutingTable routeTable) {
    StandardRouteSetProtocol rsProtocol = new StandardRouteSetProtocol(pn, routeTable, null, isRoutingHardened());
    rsProtocol.register();
    return rsProtocol;
  }

  protected LeafSetProtocol getLeafSetProtocol(PastryNode pn, LeafSet leafSet, RoutingTable routeTable) {
    PeriodicLeafSetProtocol lsProtocol = new PeriodicLeafSetProtocol(pn,
        pn.getLocalHandle(), leafSet, routeTable);
    lsProtocol.register();
    return lsProtocol;

  }

  protected JoinProtocol getJoinProtocol(PastryNode pn, LeafSet leafSet, RoutingTable routeTable, ReadyStrategy lsProtocol) {
    ConsistentJoinProtocol jProtocol = new ConsistentJoinProtocol(pn,
        pn.getLocalHandle(), routeTable, leafSet, lsProtocol, null, getConsistentJoinConfig(pn));
    jProtocol.register();
    return jProtocol;
  }

  /**
   * The parameters of the join protocol; can be overridden to differ from the environment's without changing them.
   */
  protected ConsistentJoinConfig getConsistentJoinConfig(PastryNode pn) {
    return ConsistentJoinConfig.fromParameters(pn.getEnvironment().getParameters());
  }

  protected TransportLayerDeserializer getTransportLayerDeserializer(NodeHandleFactory<?> handleFactory, PastryNode pn) {
    TransportLayerDeserializer deserializer = new TransportLayerDeserializer(handleFactory, pn.getEnvironment());
    return deserializer;
  }

  /**
   * Can be overridden.
   */
  protected ProximityNeighborSelector getProximityNeighborSelector(PastryNode pn) {
    if (factoryConfig.usePns()) {
      ProximityNeighborSelectionApplication pns = new ProximityNeighborSelectionApplication(pn);
      pns.register();
      return pns;
    }

    // do nothing
    return (bootHandles, deliverResultToMe) -> {
      deliverResultToMe.receiveResult(bootHandles);
      return null;
    };
  }

  protected abstract NodeHandle getLocalHandle(PastryNode pn,
      NodeHandleFactory<?> handleFactory) throws IOException;
  protected abstract NodeHandleAdapter getNodeHandleAdapter(PastryNode pn,
      NodeHandleFactory<?> handleFactory, TransportLayerDeserializer deserializer) throws IOException;
  protected abstract NodeHandleFactory<?> getNodeHandleFactory(PastryNode pn) throws IOException;
  protected abstract Bootstrapper<?> getBootstrapper(PastryNode pn,
      NodeHandleAdapter nodeHandleAdapter,
      NodeHandleFactory<?> handleFactory,
      ProximityNeighborSelector neighborSelector);
}
