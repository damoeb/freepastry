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
package rice.pastry.socket;

import java.io.IOException;
import java.net.BindException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

import org.mpisws.p2p.transport.ErrorHandler;
import org.mpisws.p2p.transport.TransportLayer;
import org.mpisws.p2p.transport.commonapi.CommonAPITransportLayer;
import org.mpisws.p2p.transport.commonapi.IdReader;
import org.mpisws.p2p.transport.commonapi.MessageOptionsDecorator;
import org.mpisws.p2p.transport.commonapi.CommonAPITransportLayer;
import org.mpisws.p2p.transport.exception.NodeIsFaultyException;
import org.mpisws.p2p.transport.identity.BindStrategy;
import org.mpisws.p2p.transport.identity.IdentityLayerCore;
import org.mpisws.p2p.transport.identity.IdentitySerializer;
import org.mpisws.p2p.transport.identity.LowerIdentity;
import org.mpisws.p2p.transport.identity.NodeChangeStrategy;
import org.mpisws.p2p.transport.identity.SanityChecker;
import org.mpisws.p2p.transport.identity.UpperIdentity;
import org.mpisws.p2p.transport.limitsockets.LimitSocketsTransportLayer;
import org.mpisws.p2p.transport.limitsockets.SocketPinPolicy;
import org.mpisws.p2p.transport.liveness.LivenessConfig;
import org.mpisws.p2p.transport.liveness.LivenessProvider;
import org.mpisws.p2p.transport.liveness.LivenessTransportLayer;
import org.mpisws.p2p.transport.liveness.OverrideLiveness;
import org.mpisws.p2p.transport.liveness.Pinger;
import org.mpisws.p2p.transport.multiaddress.AddressStrategy;
import org.mpisws.p2p.transport.multiaddress.MultiInetAddressTransportLayer;
import org.mpisws.p2p.transport.multiaddress.MultiInetAddressTransportLayer;
import org.mpisws.p2p.transport.multiaddress.MultiInetSocketAddress;
import org.mpisws.p2p.transport.multiaddress.SimpleAddressStrategy;
import org.mpisws.p2p.transport.networkinfo.NetworkInfoTransportLayer;
import org.mpisws.p2p.transport.networkinfo.ProbeStrategy;
import org.mpisws.p2p.transport.priority.PriorityConfig;
import org.mpisws.p2p.transport.sourceroute.factory.SourceRouteConfig;
import org.mpisws.p2p.transport.sourceroute.manager.SourceRouteSelectingTransportLayer;
import org.mpisws.p2p.transport.priority.PriorityTransportLayer;
import org.mpisws.p2p.transport.priority.PriorityTransportLayer;
import org.mpisws.p2p.transport.proximity.MinRTTProximityProvider;
import org.mpisws.p2p.transport.proximity.ProximityProvider;
import org.mpisws.p2p.transport.sourceroute.AddressPolicyForwardStrategy;
import org.mpisws.p2p.transport.sourceroute.SourceRoute;
import org.mpisws.p2p.transport.sourceroute.SourceRouteForwardStrategy;
import org.mpisws.p2p.transport.sourceroute.SourceRouteTransportLayer;
import org.mpisws.p2p.transport.sourceroute.SourceRouteTransportLayer;
import org.mpisws.p2p.transport.sourceroute.factory.MultiAddressSourceRouteFactory;
import org.mpisws.p2p.transport.sourceroute.manager.SourceRouteStrategy;
import org.mpisws.p2p.transport.sourceroute.manager.simple.NextHopStrategy;
import org.mpisws.p2p.transport.sourceroute.manager.simple.SimpleSourceRouteStrategy;
import org.mpisws.p2p.transport.util.OptionsFactory;
import org.mpisws.p2p.transport.util.PrefixKey;
import org.mpisws.p2p.transport.wire.WireTransportLayer;
import org.mpisws.p2p.transport.wire.magicnumber.MagicNumberTransportLayer;
import org.slf4j.Logger;
import rice.Continuation;
import rice.FutureContinuation;
import rice.Futures;
import rice.environment.Environment;
import rice.environment.logging.LogManager;
import rice.environment.random.RandomSource;
import rice.p2p.commonapi.Cancellable;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.p2p.util.rawserialization.SimpleInputBuffer;
import rice.p2p.util.rawserialization.SimpleOutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.NodeHandleFactory;
import rice.pastry.NodeHandleFetcher;
import rice.pastry.NodeIdFactory;
import rice.pastry.PastryNode;
import rice.pastry.boot.Bootstrapper;
import rice.pastry.commonapi.PastryEndpointMessage;
import rice.pastry.leafset.LeafSet;
import rice.pastry.routing.RouteMessage;
import rice.pastry.routing.RoutingTable;
import rice.pastry.socket.nat.probe.ConnectivityProbeApplication;
import rice.pastry.standard.ProximityNeighborSelector;
import rice.pastry.transport.BootstrapAddressNodeHandle;
import rice.pastry.transport.LeafSetNodeHandleStrategy;
import rice.pastry.transport.NodeHandleAdapter;
import rice.pastry.transport.TransportLayerDeserializer;
import rice.pastry.transport.TransportPastryNodeFactory;

/**
 * Pastry node factory for Socket-linked nodes.
 *
 * @version $Id: SocketPastryNodeFactory.java,v 1.6 2004/03/08 19:53:57 amislove
 *          Exp $
 * @author Alan Mislove
 */
public class SocketPastryNodeFactory extends TransportPastryNodeFactory {
  /** How long a new socket may take to send the magic number. */
  private static final int MAGIC_NUMBER_TIMEOUT_MILLIS = 5000;
  /** How many bytes of unexpected data are logged. */
  private static final int UNEXPECTED_BYTES_TO_LOG = 8;

  /**
   * Maps to a MultiInetSocketAddress
   */
  public static final String PROXY_ADDRESS = "SocketPastryNodeFactory.proxyAddress";
  /**
   * Maps to a InetSocketAddressLookup
   */
  public static final String IP_SERVICE = "SocketPastryNodeFactory.ip-service";

  /**
   * Maps to MultiInetAddressTransportLayer
   */
  public static final String MULTI_INET_TL = "SocketPastryNodeFactory.milti-inet-tl";

  /**
   * maps to a PriorityTransportLayer&lt;MultiInetSocketAddress&gt;
   */
  public static final String PRIORITY_TL = "PriorityTransportLayer.PRIORITY_TL";

  public static final String MULTI_ADDRESS_STRATEGY = "SocketPastryNodeFactory.milti-inet-addressStrategy";

  @SuppressWarnings("MutablePublicArray") // public API: the wire header that identifies Pastry
  public static final byte[] PASTRY_MAGIC_NUMBER = new byte[] {0x27, 0x40, 0x75, 0x3A};
  private int port;
  private final NodeIdFactory nidFactory;

  private InetAddress localAddress;


  /**
   * The socket parameters, read at construction.
   */
  protected final SocketFactoryConfig socketConfig;

  private final NodeEnvironments nodeEnvironments;


  public SocketPastryNodeFactory(NodeIdFactory nodeIdFactory, int startPort, Environment env) throws IOException {
    this(nodeIdFactory, null, startPort, env);
  }

  /**
   * Constructor.
   *
   * Here is order for bind address 1) bindAddress parameter 2) if bindAddress
   * is null, then parameter: socket_bindAddress (if it exists) 3) if
   * socket_bindAddress doesn't exist, then InetAddress.getLocalHost(), or, if
   * no interface holds that address, the first up non-loopback IPv4 address
   *
   * @param nodeIdFactory The factory for building node ids
   * @param bindAddress which address to bind to
   * @param startPort The port to start creating nodes on
   * @param env The environment.
   * @throws IOException if the local address cannot be determined
   */
  public SocketPastryNodeFactory(NodeIdFactory nodeIdFactory, InetAddress bindAddress, int startPort, Environment env) throws IOException {
    super(env);

    environment = env;
    nidFactory = nodeIdFactory;
    port = startPort;
    socketConfig = SocketFactoryConfig.fromParameters(env.getParameters());
    nodeEnvironments = new NodeEnvironments(factoryConfig, this::cloneRandomSource);

    localAddress = bindAddress;
    if (localAddress == null) {
      if (socketConfig.bindAddress() != null) {
        localAddress = InetAddress.getByName(socketConfig.bindAddress());
      }
    }

    // user didn't specify localAddress via param or config file, ask OS
    if (localAddress == null) {
      localAddress = InetAddress.getLocalHost();
      if (NetworkInterface.getByInetAddress(localAddress) == null) {
        // the host name resolves (stale DNS, /etc/hosts) to an address no interface holds, so nothing can bind to it
        InetAddress heldAddress = firstHeldNonLoopbackIpv4Address();
        logger.warn("Host name resolves to {}, which no interface holds, using {}", localAddress, heldAddress);
        localAddress = heldAddress;
      }

      Socket temp = null;
      ServerSocket test2 = null;
      if (localAddress.isLoopbackAddress() &&
          !socketConfig.allowLoopback()) {
      try {
        // os gave us the loopback address, and the user doesn't want that

        // try the internet
        temp = new Socket(socketConfig.knownNetworkAddress(), socketConfig.knownNetworkAddressPort());
        if (temp.getLocalAddress().equals(localAddress)) throw new IllegalStateException("Cannot bind to "+localAddress+":"+port);
        localAddress = temp.getLocalAddress();
        temp.close();
        temp = null;

        logger.warn("Error binding to default IP, using {}:{}", localAddress, port);

        try {
          test2 = new ServerSocket();
          test2.bind(new InetSocketAddress(localAddress, port));
        } catch (SocketException exception) {
          throw new IllegalStateException("Cannot bind to "+localAddress+":"+port,exception);
        }
      } finally {
        // best-effort cleanup of the probe sockets, the bind result is already known
        try {
          if (test2 != null)
            test2.close();
        } catch (IOException ignored) {
          // best effort: the bind result is already known
        }
        try {
          if (temp != null)
            temp.close();
        } catch (IOException ignored) {
          // best effort: the bind result is already known
        }
      }
      }
    }
  }

  /** The first up, non-loopback, non-link-local IPv4 address of an interface of this machine, else loopback. */
  private static InetAddress firstHeldNonLoopbackIpv4Address() throws SocketException {
    for (NetworkInterface networkInterface : Collections.list(NetworkInterface.getNetworkInterfaces())) {
      if (!networkInterface.isUp() || networkInterface.isLoopback()) continue;
      for (InetAddress address : Collections.list(networkInterface.getInetAddresses())) {
        if (address instanceof Inet4Address && !address.isLinkLocalAddress()) return address;
      }
    }
    return InetAddress.getLoopbackAddress();
  }

  public InetAddress getBindAddress() {
    return localAddress;
  }

  public InetSocketAddress getNextInetSocketAddress() {
    return new InetSocketAddress(localAddress, port);
  }

  @Override
  protected void registerApps(PastryNode pn, LeafSet leafSet, RoutingTable routeTable, NodeHandleAdapter nodeHandleAdapter, NodeHandleFactory<?> handleFactory) {
    super.registerApps(pn, leafSet, routeTable, nodeHandleAdapter, handleFactory);

    getProbeStrategy(pn); // registers the ConnectivityProbeApplication and hands it to the IP service
  }

  protected ProbeStrategy getProbeStrategy(PastryNode pn) {
    NetworkInfoTransportLayer ipService = (NetworkInfoTransportLayer)pn.getAttributes().get(IP_SERVICE);
    MultiInetAddressTransportLayer transportLayer = (MultiInetAddressTransportLayer)pn.getAttributes().get(MULTI_INET_TL);
    ConnectivityProbeApplication probeApp = new ConnectivityProbeApplication(pn, ipService, transportLayer.getAddressStrategy());
    probeApp.register();
    ipService.setProbeStrategy(probeApp);
    return probeApp;
  }


  // ********************** abstract methods **********************
  @Override
  public NodeHandle getLocalHandle(PastryNode pn, NodeHandleFactory<?> nodeHandleFactory) {
    SocketNodeHandleFactory pnhf = (SocketNodeHandleFactory)nodeHandleFactory;
    MultiInetSocketAddress proxyAddress = (MultiInetSocketAddress)pn.getAttributes().get(PROXY_ADDRESS);
    return pnhf.getNodeHandle(proxyAddress, pn.getEnvironment().getTimeSource().currentTimeMillis(), pn.getNodeId());
  }


  public static final String NODE_HANDLE_FACTORY = "SocketPastryNodeFactory.NODE_HANDLE_FACTORY";
  @Override
  public NodeHandleFactory<?> getNodeHandleFactory(PastryNode pn) {
    if (pn.getAttributes().containsKey(NODE_HANDLE_FACTORY)) {
      return (NodeHandleFactory<?>) pn.getAttributes().get(NODE_HANDLE_FACTORY);
    }
    NodeHandleFactory<?> result = new SocketNodeHandleFactory(pn);
    pn.getAttributes().put(NODE_HANDLE_FACTORY, result);
    return result;
  }

  /**
   * This is split off so we can get the IpServiceLayer easily.
   */
  public TransportLayer<InetSocketAddress, ByteBuffer> getBottomLayers(PastryNode pn, MultiInetSocketAddress proxyAddress) throws IOException {
    // wire layer
    TransportLayer<InetSocketAddress, ByteBuffer> wireTransportLayer = buildWireTransportLayer(proxyAddress.getInnermostAddress(), pn);

    // magic number layer
    TransportLayer<InetSocketAddress, ByteBuffer> mntl = getMagicNumberTransportLayer(wireTransportLayer,pn);

    // Limited sockets layer
    TransportLayer<InetSocketAddress, ByteBuffer> lstl = getLimitSocketsTransportLayer(mntl,pn);

    // Network Info layer
    TransportLayer<InetSocketAddress, ByteBuffer> iptl = getIpServiceTransportLayer(lstl, pn);

    return iptl;
  }

  @Override
  public NodeHandleAdapter getNodeHandleAdapter(
      final PastryNode pn,
      NodeHandleFactory<?> handleFactory2,
      TransportLayerDeserializer deserializer) throws IOException {


    SocketNodeHandle localhandle = (SocketNodeHandle)pn.getLocalHandle();
    final SocketNodeHandleFactory handleFactory = (SocketNodeHandleFactory)handleFactory2;
    MultiInetSocketAddress proxyAddress = localhandle.getAddress();
    MultiAddressSourceRouteFactory esrFactory = getMultiAddressSourceRouteFactory(pn);

    // Network Info layer
    TransportLayer<InetSocketAddress, ByteBuffer> iptl = getBottomLayers(pn, proxyAddress);

    // MultiInet layer
    TransportLayer<MultiInetSocketAddress, ByteBuffer> etl = buildMultiAddressSourceRouteTransportLayer(iptl, pn, proxyAddress);
    pn.getAttributes().put(MULTI_INET_TL, etl);

    // SourceRoute<MultiInet> layer
    TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> srl = getSourceRouteTransportLayer(etl, pn, esrFactory);

    // Identity (who knows how to simplify this one...)
    IdentityLayerCore<TransportLayerNodeHandle<MultiInetSocketAddress>, MultiInetSocketAddress,
        ByteBuffer, SourceRoute<MultiInetSocketAddress>> identity = getIdentityImpl(pn, handleFactory);

    // LowerIdentity
    TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> lowerIdentityLayer = getLowerIdentityLayer(srl, pn, identity);

    // Liveness
    TransLiveness<SourceRoute<MultiInetSocketAddress>, ByteBuffer> ltl = getLivenessTransportLayer(lowerIdentityLayer, pn);
    notifyLivenessTransportLayerConstructed(pn, ltl);

    // Source Route Manager
    TransLivenessProximity<MultiInetSocketAddress, ByteBuffer> srm = getSourceRouteManagerLayer(
        ltl.getTransportLayer(), ltl.getLivenessProvider(), ltl.getPinger(), pn, proxyAddress, esrFactory);

    // Priority
    PriorityTransportLayer<MultiInetSocketAddress> priorityTL = getPriorityTransportLayer(
        srm.getTransportLayer(), srm.getLivenessProvider(), srm.getProximityProvider(), pn);

    // UpperIdentiy
    TransLivenessProximity<TransportLayerNodeHandle<MultiInetSocketAddress>, ByteBuffer> upperIdentityLayer = getUpperIdentityLayer(
        priorityTL, pn, identity, srm.getLivenessProvider(), srm.getProximityProvider(), ltl.getOverrideLiveness());

    // CommonAPI
    TransportLayer<TransportLayerNodeHandle<MultiInetSocketAddress>, RawMessage> commonAPItl = getCommonAPITransportLayer(
        upperIdentityLayer.getTransportLayer(), pn, deserializer);

    NodeHandleAdapter nodeHandleAdapter = new NodeHandleAdapter(
        commonAPItl,
        upperIdentityLayer.getLivenessProvider(),
        upperIdentityLayer.getProximityProvider());

    return nodeHandleAdapter;
  }

  protected interface TransLiveness<Identifier, MessageType> {
    TransportLayer<Identifier, MessageType> getTransportLayer();
    LivenessProvider<Identifier> getLivenessProvider();
    OverrideLiveness<Identifier> getOverrideLiveness();
    Pinger<Identifier> getPinger();
  }

  protected interface TransLivenessProximity<Identifier, MessageType> {
    TransportLayer<Identifier, ByteBuffer> getTransportLayer();
    LivenessProvider<Identifier> getLivenessProvider();
    ProximityProvider<Identifier> getProximityProvider();
  }

  protected MultiAddressSourceRouteFactory getMultiAddressSourceRouteFactory(PastryNode pn) {
    return new MultiAddressSourceRouteFactory(SourceRouteConfig.fromParameters(pn.getEnvironment().getParameters()).maxNumHops());
  }

  protected TransportLayer<InetSocketAddress, ByteBuffer> buildWireTransportLayer(InetSocketAddress innermostAddress, final PastryNode pn) throws IOException {
    Environment environment = pn.getEnvironment();
    WireTransportLayer wireTransportLayer = new WireTransportLayer(innermostAddress,environment, null);
    wireTransportLayer.setDatagramPinPolicy(getSocketPinPolicy(pn));
    return wireTransportLayer;
  }

  protected TransportLayer<InetSocketAddress, ByteBuffer> getMagicNumberTransportLayer(TransportLayer<InetSocketAddress, ByteBuffer> wireTransportLayer, PastryNode pn) {
    Environment environment = pn.getEnvironment();
    MagicNumberTransportLayer<InetSocketAddress> mntl =
      new MagicNumberTransportLayer<InetSocketAddress>(wireTransportLayer,environment,null,PASTRY_MAGIC_NUMBER, MAGIC_NUMBER_TIMEOUT_MILLIS);
    return mntl;
  }

  protected TransportLayer<InetSocketAddress, ByteBuffer> getLimitSocketsTransportLayer(
      TransportLayer<InetSocketAddress, ByteBuffer> mntl, PastryNode pn) {
    Environment environment = pn.getEnvironment();
    LimitSocketsTransportLayer<InetSocketAddress, ByteBuffer> lstl =
      new LimitSocketsTransportLayer<InetSocketAddress, ByteBuffer>(socketConfig.maxOpenSockets(),mntl,null,environment);
    lstl.setPinPolicy(getSocketPinPolicy(pn));
    return lstl;
  }

  /**
   * Pins the sockets of the peers in the node's leaf set and routing table: the limit-sockets layer never closes them
   * to make room for a newcomer. The layer sees remote addresses only, and an incoming socket carries the peer's
   * ephemeral port there, so a socket is pinned when its IP address is one of a neighbour's addresses. Another host
   * behind that IP address (a NAT) shares the pin, but its sockets get there only after their handshake.
   */
  protected SocketPinPolicy<InetSocketAddress> getSocketPinPolicy(PastryNode pn) {
    return () -> {
      Set<InetAddress> neighbourAddresses = new HashSet<>();
      NodeHandle localHandle = pn.getLocalHandle();
      LeafSet leafSet = pn.getLeafSet();
      if (leafSet != null) {
        for (NodeHandle handle : leafSet.asList()) addAddresses(handle, localHandle, neighbourAddresses);
      }
      RoutingTable routingTable = pn.getRoutingTable();
      if (routingTable != null) {
        for (NodeHandle handle : routingTable.asList()) addAddresses(handle, localHandle, neighbourAddresses);
      }
      return address -> neighbourAddresses.contains(address.getAddress());
    };
  }

  private static void addAddresses(NodeHandle handle, NodeHandle localHandle, Set<InetAddress> addresses) {
    if (handle.equals(localHandle) || !(handle instanceof SocketNodeHandle socketHandle)) return;
    MultiInetSocketAddress address = socketHandle.getAddress();
    for (int i = 0; i < address.getNumAddresses(); i++) {
      addresses.add(address.getAddress(i).getAddress());
    }
  }

  /**
   * The pin policy of the priority layer's message and memory budgets (design 3d, 3e): a peer is pinned when its IP
   * address is that of a leaf set or routing table member, as in {@link #getSocketPinPolicy}. A peer is the IP address
   * its socket connects from ({@code InetAddress}), or the address it claims ({@code MultiInetSocketAddress}).
   */
  protected SocketPinPolicy<Object> getPeerPinPolicy(PastryNode pn) {
    SocketPinPolicy<InetSocketAddress> byAddress = getSocketPinPolicy(pn);
    return () -> {
      Predicate<InetSocketAddress> pinned = byAddress.pinnedIdentifiers();
      return peer -> {
        if (peer instanceof InetAddress address) return pinned.test(new InetSocketAddress(address, 0));
        if (!(peer instanceof MultiInetSocketAddress claimed)) return false;
        for (int i = 0; i < claimed.getNumAddresses(); i++) {
          if (pinned.test(claimed.getAddress(i))) return true;
        }
        return false;
      };
    };
  }

  /** The network prefix (transport_prefix_bits_v4/_v6) of a peer (see {@link #getPeerPinPolicy}), for its prefix bucket. */
  protected Function<Object, @Nullable PrefixKey> getPeerPrefix(PastryNode pn) {
    PrefixKey.Lengths lengths = PrefixKey.Lengths.fromParameters(pn.getEnvironment().getParameters());
    return peer -> {
      if (peer instanceof InetAddress address) return lengths.of(address);
      if (peer instanceof MultiInetSocketAddress claimed) return lengths.of(claimed.getOutermostAddress().getAddress());
      return null;
    };
  }

  public static final byte NETWORK_INFO_NODE_HANDLE_INDEX = 1;
  protected TransportLayer<InetSocketAddress, ByteBuffer> getIpServiceTransportLayer(
      TransportLayer<InetSocketAddress, ByteBuffer> wireTransportLayer, final PastryNode pn) throws IOException {

    // make the network layer
    Environment environment = pn.getEnvironment();
    final NetworkInfoTransportLayer ipTL =
      new NetworkInfoTransportLayer(wireTransportLayer,environment,null);
    pn.getAttributes().put(IP_SERVICE, ipTL);

    // install the NodeHandle as an ID
    SimpleOutputBuffer outputBuffer = new SimpleOutputBuffer();
    pn.getLocalHandle().serialize(outputBuffer);
    ipTL.setId(NETWORK_INFO_NODE_HANDLE_INDEX, outputBuffer.getBytes());

    // install the NodeHandleFetcher for the NodeHandle
    pn.setNodeHandleFetcher(new NodeHandleFetcher() {
      @Override
      public Cancellable getNodeHandle(Object o, final Continuation<NodeHandle, Exception> continuation) {
        InetSocketAddress addr = (InetSocketAddress)o;
        return ipTL.getId(addr, NETWORK_INFO_NODE_HANDLE_INDEX, new Continuation<byte[], IOException>() {

          @Override
          public void receiveResult(byte[] result) {
            try {
              NodeHandle nodeHandle = getNodeHandleFactory(pn).readNodeHandle(new SimpleInputBuffer(result));
              continuation.receiveResult(nodeHandle);
            } catch (IOException ioe) {
              continuation.receiveException(ioe);
            }
          }

          @Override
          public void receiveException(IOException exception) {
            continuation.receiveException(exception);
          }
        }, null);
      }
    });
    return ipTL;
  }

  protected TransportLayer<MultiInetSocketAddress, ByteBuffer> buildMultiAddressSourceRouteTransportLayer(
      TransportLayer<InetSocketAddress, ByteBuffer> mntl,
      PastryNode pn,
      MultiInetSocketAddress localAddress) {
    AddressStrategy adrStrat = new SimpleAddressStrategy();
    pn.getAttributes().put(MULTI_ADDRESS_STRATEGY, adrStrat);
    return new MultiInetAddressTransportLayer(localAddress, mntl, pn.getEnvironment(), null, adrStrat);
  }

  protected TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> getSourceRouteTransportLayer(
      TransportLayer<MultiInetSocketAddress, ByteBuffer> etl,
      PastryNode pn,
      MultiAddressSourceRouteFactory esrFactory) {
    Environment environment = pn.getEnvironment();
    SourceRouteTransportLayer<MultiInetSocketAddress> srl =
      new SourceRouteTransportLayer<MultiInetSocketAddress>(esrFactory,etl,getSourceRouteForwardStrategy(pn, esrFactory),environment, null);
    return srl;
  }

  Map<PastryNode, LivenessSourceRouteForwardStrategy<MultiInetSocketAddress>> livenesSourceRouteForwardStrategy =
    new HashMap<PastryNode, LivenessSourceRouteForwardStrategy<MultiInetSocketAddress>>();
  /**
   * Relays a source route only to a next hop whose address passes {@link AddressPolicyForwardStrategy} (no loopback,
   * link-local, wildcard or multicast address unless the node has one itself, never the node itself) and, for sockets,
   * that is not known to be dead.
   */
  protected SourceRouteForwardStrategy<MultiInetSocketAddress> getSourceRouteForwardStrategy(
      PastryNode pn, MultiAddressSourceRouteFactory esrFactory) {
    LivenessSourceRouteForwardStrategy<MultiInetSocketAddress> liveness = new LivenessSourceRouteForwardStrategy<MultiInetSocketAddress>(esrFactory, pn.getEnvironment());
    livenesSourceRouteForwardStrategy.put(pn, liveness);
    AddressStrategy addressStrategy = pn.getAttributes().get(MULTI_ADDRESS_STRATEGY) instanceof AddressStrategy as
        ? as : new SimpleAddressStrategy();
    AddressPolicyForwardStrategy<MultiInetSocketAddress> policy = AddressPolicyForwardStrategy.forMultiInetSocketAddress(
        ((SocketNodeHandle) pn.getLocalHandle()).getAddress(), addressStrategy);
    return (nextHop, sr, socket, options) ->
        policy.forward(nextHop, sr, socket, options) && liveness.forward(nextHop, sr, socket, options);
  }

  private void notifyLivenessTransportLayerConstructed(PastryNode pn,
      TransLiveness<SourceRoute<MultiInetSocketAddress>, ByteBuffer> ltl) {
    LivenessSourceRouteForwardStrategy<MultiInetSocketAddress> srFs = livenesSourceRouteForwardStrategy.remove(pn);
    if (srFs != null) {
      srFs.setLivenessProvider(ltl.getLivenessProvider());
    }
  }



  protected IdentitySerializer<TransportLayerNodeHandle<MultiInetSocketAddress>, MultiInetSocketAddress, SourceRoute<MultiInetSocketAddress>> getIdentitySerializer(PastryNode pn, SocketNodeHandleFactory handleFactory) {
    return new SocketNodeHandleIdentitySerializer(pn, handleFactory);
  }

  protected IdentityLayerCore<TransportLayerNodeHandle<MultiInetSocketAddress>,
                       MultiInetSocketAddress, ByteBuffer,
                       SourceRoute<MultiInetSocketAddress>>
      getIdentityImpl(final PastryNode pn, final SocketNodeHandleFactory handleFactory) throws IOException {
    Environment environment = pn.getEnvironment();
    SocketNodeHandle localhandle = (SocketNodeHandle)pn.getLocalHandle();

    IdentitySerializer<TransportLayerNodeHandle<MultiInetSocketAddress>, MultiInetSocketAddress, SourceRoute<MultiInetSocketAddress>> serializer =
      getIdentitySerializer(pn, handleFactory);

    SimpleOutputBuffer buf = new SimpleOutputBuffer();
    serializer.serialize(buf, localhandle);
    byte[] localHandleBytes = new byte[buf.getWritten()];
    System.arraycopy(buf.getBytes(), 0, localHandleBytes, 0, localHandleBytes.length);

    final IdentityLayerCore<TransportLayerNodeHandle<MultiInetSocketAddress>, MultiInetSocketAddress,
        ByteBuffer, SourceRoute<MultiInetSocketAddress>> identity =
      new IdentityLayerCore<TransportLayerNodeHandle<MultiInetSocketAddress>, MultiInetSocketAddress,
            ByteBuffer, SourceRoute<MultiInetSocketAddress>>(
          localHandleBytes, serializer,
          new NodeChangeStrategy<TransportLayerNodeHandle<MultiInetSocketAddress>>(){
            @Override
            public boolean isChangeAllowed(
                TransportLayerNodeHandle<MultiInetSocketAddress> oldDest,
                TransportLayerNodeHandle<MultiInetSocketAddress> newDest) {
              if (newDest.getAddress().equals(oldDest.getAddress())) {
                logger.info("canChange({},{})", oldDest, newDest);
                if (newDest.getEpoch() > oldDest.getEpoch()) {
                  logger.info("canChange({}:{},{}:{}):true", oldDest, oldDest.getEpoch(), newDest, newDest.getEpoch());
                  return true;
                }
              } else {
                throw new RuntimeException("canChange("+oldDest+","+newDest+") doesn't make any sense, these aren't comparable to each other.");
              }
              logger.info("canChange({}:{},{}:{}):false", oldDest, oldDest.getEpoch(), newDest, newDest.getEpoch());
              return false;

            }
          },
          new SanityChecker<TransportLayerNodeHandle<MultiInetSocketAddress>, MultiInetSocketAddress>() {

            @Override
            public boolean isSane(TransportLayerNodeHandle<MultiInetSocketAddress> upper,
                MultiInetSocketAddress middle) {
              return upper.getAddress().equals(middle);
            }

          },
          getBindStrategy(),
          environment);
    return identity;
  }

  protected BindStrategy<TransportLayerNodeHandle<MultiInetSocketAddress>, SourceRoute<MultiInetSocketAddress>> getBindStrategy() {
    return null;
  }

  protected TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> getLowerIdentityLayer(
      TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> srl,
      PastryNode pn,
      IdentityLayerCore<TransportLayerNodeHandle<MultiInetSocketAddress>,
                   MultiInetSocketAddress,
                   ByteBuffer,
                   SourceRoute<MultiInetSocketAddress>> identity) {

    identity.initLowerLayer(srl, null);
    LowerIdentity<SourceRoute<MultiInetSocketAddress>, ByteBuffer> lowerIdentityLayer = identity.getLowerIdentity();
    return lowerIdentityLayer;
  }

  protected TransLiveness<SourceRoute<MultiInetSocketAddress>, ByteBuffer> getLivenessTransportLayer(
      TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> transportLayer,
      PastryNode pn) {
    Environment environment = pn.getEnvironment();
    final LivenessTransportLayer<SourceRoute<MultiInetSocketAddress>> livenessTransportLayer =
      new LivenessTransportLayer<SourceRoute<MultiInetSocketAddress>>(transportLayer,environment, null,
          LivenessConfig.fromParameters(environment.getParameters()));

    return new TransLiveness<SourceRoute<MultiInetSocketAddress>, ByteBuffer>(){
        @Override
        public TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> getTransportLayer() {
          return livenessTransportLayer;
        }
        @Override
        public LivenessProvider<SourceRoute<MultiInetSocketAddress>> getLivenessProvider() {
          return livenessTransportLayer;
        }
        @Override
        public OverrideLiveness<SourceRoute<MultiInetSocketAddress>> getOverrideLiveness() {
          return livenessTransportLayer;
        }
        @Override
        public Pinger<SourceRoute<MultiInetSocketAddress>> getPinger() {
          return livenessTransportLayer;
        }
    };
  }

  protected TransLivenessProximity<MultiInetSocketAddress, ByteBuffer> getSourceRouteManagerLayer(
      TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> livenessTransportLayer,
      LivenessProvider<SourceRoute<MultiInetSocketAddress>> livenessProvider,
      Pinger<SourceRoute<MultiInetSocketAddress>> pinger,
      PastryNode pn,
      MultiInetSocketAddress proxyAddress,
      MultiAddressSourceRouteFactory esrFactory) throws IOException {
    Environment environment = pn.getEnvironment();

    SourceRouteStrategy<MultiInetSocketAddress> srStrategy = getSourceRouteStrategy(livenessTransportLayer, livenessProvider, pinger, pn, proxyAddress, esrFactory);
    MinRTTProximityProvider<SourceRoute<MultiInetSocketAddress>> prox =
      new MinRTTProximityProvider<SourceRoute<MultiInetSocketAddress>>(pinger, environment);
    final SourceRouteSelectingTransportLayer<MultiInetSocketAddress> srm =
      new SourceRouteSelectingTransportLayer<MultiInetSocketAddress>(esrFactory,livenessTransportLayer,livenessProvider,prox,environment,srStrategy);
    return new TransLivenessProximity<MultiInetSocketAddress, ByteBuffer>(){
        @Override
        public TransportLayer<MultiInetSocketAddress, ByteBuffer> getTransportLayer() {
          return srm;
        }
        @Override
        public ProximityProvider<MultiInetSocketAddress> getProximityProvider() {
          return srm;
        }
        @Override
        public LivenessProvider<MultiInetSocketAddress> getLivenessProvider() {
          return srm;
        }
    };
  }

  protected SourceRouteStrategy<MultiInetSocketAddress> getSourceRouteStrategy(
      TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> livenessTransportLayer,
      LivenessProvider<SourceRoute<MultiInetSocketAddress>> livenessProvider,
      Pinger<SourceRoute<MultiInetSocketAddress>> pinger,
      PastryNode pn,
      MultiInetSocketAddress proxyAddress,
      MultiAddressSourceRouteFactory esrFactory) throws IOException {

    NextHopStrategy<MultiInetSocketAddress> nhStrategy = getNextHopStrategy(livenessTransportLayer, livenessProvider, pinger, pn, proxyAddress, esrFactory);
    return new SimpleSourceRouteStrategy<MultiInetSocketAddress>(proxyAddress,esrFactory,nhStrategy,environment);
  }

  protected NextHopStrategy<MultiInetSocketAddress> getNextHopStrategy(
      TransportLayer<SourceRoute<MultiInetSocketAddress>, ByteBuffer> livenessTransportLayer,
      LivenessProvider<SourceRoute<MultiInetSocketAddress>> livenessProvider,
      Pinger<SourceRoute<MultiInetSocketAddress>> pinger,
      PastryNode pn,
      MultiInetSocketAddress proxyAddress,
      MultiAddressSourceRouteFactory esrFactory) throws IOException {

    return new LeafSetNodeHandleStrategy(pn.getLeafSet());
  }

  protected PriorityTransportLayer<MultiInetSocketAddress> getPriorityTransportLayer(TransportLayer<MultiInetSocketAddress, ByteBuffer> trans, LivenessProvider<MultiInetSocketAddress> liveness, ProximityProvider<MultiInetSocketAddress> prox, PastryNode pn) {
    Environment environment = pn.getEnvironment();
    PriorityTransportLayer<MultiInetSocketAddress> priorityTL =
      new PriorityTransportLayer<MultiInetSocketAddress>(
          trans,
          liveness,
          prox,
          environment,
          PriorityConfig.fromParameters(environment.getParameters()),
          null);
    priorityTL.setPeerBudgetPolicy(getPeerPinPolicy(pn), getPeerPrefix(pn));
    pn.getAttributes().put(PRIORITY_TL, priorityTL);

    return priorityTL;
  }

  protected TransLivenessProximity<TransportLayerNodeHandle<MultiInetSocketAddress>, ByteBuffer> getUpperIdentityLayer(
      TransportLayer<MultiInetSocketAddress, ByteBuffer> priorityTL,
      PastryNode pn,
      IdentityLayerCore<TransportLayerNodeHandle<MultiInetSocketAddress>,
                   MultiInetSocketAddress,
                   ByteBuffer,
                   SourceRoute<MultiInetSocketAddress>> identity,
      LivenessProvider<MultiInetSocketAddress> live,
      ProximityProvider<MultiInetSocketAddress> prox,
      OverrideLiveness<SourceRoute<MultiInetSocketAddress>> overrideLiveness) {

    SocketNodeHandle localhandle = (SocketNodeHandle)pn.getLocalHandle();
    identity.initUpperLayer(localhandle, priorityTL, live, prox, overrideLiveness);
    final UpperIdentity<TransportLayerNodeHandle<MultiInetSocketAddress>, ByteBuffer> upperIdentityLayer = identity.getUpperIdentity();
    return new TransLivenessProximity<TransportLayerNodeHandle<MultiInetSocketAddress>, ByteBuffer>(){
        @Override
        public TransportLayer<TransportLayerNodeHandle<MultiInetSocketAddress>, ByteBuffer> getTransportLayer() {
          return upperIdentityLayer;
        }
        @Override
        public ProximityProvider<TransportLayerNodeHandle<MultiInetSocketAddress>> getProximityProvider() {
          return upperIdentityLayer;
        }
        @Override
        public LivenessProvider<TransportLayerNodeHandle<MultiInetSocketAddress>> getLivenessProvider() {
          return upperIdentityLayer;
        }
    };
  }

  protected TransportLayer<TransportLayerNodeHandle<MultiInetSocketAddress>, RawMessage> getCommonAPITransportLayer(
      TransportLayer<TransportLayerNodeHandle<MultiInetSocketAddress>, ByteBuffer> upperIdentity,
      PastryNode pn, TransportLayerDeserializer deserializer) {
    final Environment environment = pn.getEnvironment();
    IdReader idFactory = new IdReader(){
      @Override
      public rice.p2p.commonapi.Id build(InputBuffer buf) throws IOException {
        return Id.build(buf);
      }
    };


    CommonAPITransportLayer<TransportLayerNodeHandle<MultiInetSocketAddress>> commonAPItl =
    new CommonAPITransportLayer<TransportLayerNodeHandle<MultiInetSocketAddress>>(
        upperIdentity,
        idFactory,
        deserializer,
        getOptionsAdder(pn),
        new ErrorHandler<TransportLayerNodeHandle<MultiInetSocketAddress>>() {
          Logger logger = environment.getLogManager().getLogger(SocketPastryNodeFactory.class, null);
          @Override
          public void receivedUnexpectedData(
              TransportLayerNodeHandle<MultiInetSocketAddress> id, byte[] bytes,
              int location, Map<String, Object> options) {
            if (logger.isWarnEnabled()) {
              // make this pretty
              String s = "";
              int numBytes = UNEXPECTED_BYTES_TO_LOG;
              if (bytes.length < numBytes) numBytes = bytes.length;
              for (int i = 0; i < numBytes; i++) {
                s+=bytes[i]+",";
              }
              logger.warn("Unexpected data from "+id+" "+s);
            }
          }

          @Override
          public void receivedException(
              TransportLayerNodeHandle<MultiInetSocketAddress> i, Throwable error) {
            if (logger.isInfoEnabled()) {
              if (error instanceof NodeIsFaultyException nife) {
                logger.info("Dropping message "+nife.getAttemptedMessage()+" to "+nife.getIdentifier()+" because it is faulty.");
                if (i.getLiveness() < NodeHandle.LIVENESS_DEAD) {
                  TransportLayerNodeHandle<MultiInetSocketAddress> nodeHandle = (TransportLayerNodeHandle<MultiInetSocketAddress>)i;
                  logger.info("NodeIsFaultyException thrown for non-dead node. "+i+" "+nodeHandle.getLiveness(), nife);
                }
              }
            }
          }
        },
        environment);
    return commonAPItl;
  }

  protected MessageOptionsDecorator getOptionsAdder(PastryNode pn) {

    return (options, m1) -> {
      Message message = m1;
      if (message instanceof RouteMessage) {
        RouteMessage routeMessage = (RouteMessage)message;
        message = routeMessage.getInternalMessage();
        if (message == null) message = routeMessage;
      }
      if (message instanceof PastryEndpointMessage) {
        PastryEndpointMessage endpointMessage = (PastryEndpointMessage)message;
        message = endpointMessage.getMessage();
        options = OptionsFactory.addOption(options, CommonAPITransportLayer.MSG_ADDR, endpointMessage.getDestination());
      }
      if (message instanceof rice.pastry.messaging.Message) {
        rice.pastry.messaging.Message pm = (rice.pastry.messaging.Message)message;
        options = OptionsFactory.addOption(options, CommonAPITransportLayer.MSG_ADDR, pm.getDestination());
      }
      if (message instanceof RawMessage) {
        RawMessage rm = (RawMessage)message;
        options = OptionsFactory.addOption(options, CommonAPITransportLayer.MSG_TYPE, rm.getType());
      }

      return OptionsFactory.addOption(options, CommonAPITransportLayer.MSG_STRING, message.toString(), CommonAPITransportLayer.MSG_CLASS, message.getClass().getName());
    };
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Bootstrapper<InetSocketAddress> getBootstrapper(PastryNode pn,
      NodeHandleAdapter nodeHandleAdapter,
      NodeHandleFactory<?> handleFactory,
      ProximityNeighborSelector neighborSelector) {

    SocketNodeBootstrapper bootstrapper = new SocketNodeBootstrapper(pn, (TransportLayer<TransportLayerNodeHandle<MultiInetSocketAddress>, RawMessage>)nodeHandleAdapter.getTransportLayer(), (SocketNodeHandleFactory)handleFactory, neighborSelector,
        socketConfig.seed(), environment.getSelectorManager());
    return bootstrapper;
  }

  public NodeHandle getNodeHandle(InetSocketAddress bootstrap, int i) {
    return getNodeHandle(bootstrap);
  }

  public NodeHandle getNodeHandle(InetSocketAddress bootstrap) {
    return new BootstrapAddressNodeHandle(bootstrap);
  }

  public void getNodeHandle(InetSocketAddress[] bootstraps, Continuation<NodeHandle, Exception> continuation) {
    continuation.receiveResult(getNodeHandle(bootstraps, 0));
  }

  public NodeHandle getNodeHandle(InetSocketAddress[] bootstraps, int int1) {
    return new BootstrapAddressNodeHandle(bootstraps);
  }


  /**
   * Need to boot manually.
   *
   * n.getBootstrapper().boot(addresses);
   *
   */
  @Override
  public PastryNode newNode() {
    return newNode(nidFactory.generateNodeId(), (InetSocketAddress)null);
  }
  @Override
  public PastryNode newNode(Id id) {
    return newNode(id, (InetSocketAddress)null);
  }

  /**
   * This method uses the pAddress as the outer address if it's non-null.
   * It automatically generates the internal address from the localAddress, and increments the port as necessary.
   *
   */
  public synchronized PastryNode newNode(final Id nodeId, InetSocketAddress pAddress) {
    if (pAddress == null) {
      if (socketConfig.hasExternalAddress()) {
        pAddress = socketConfig.externalAddress();
      }
    }

    try {
      MultiInetSocketAddress multiAddress;
      if (pAddress == null) {
        multiAddress = new MultiInetSocketAddress(new InetSocketAddress(localAddress, port));
      } else {
        multiAddress = new MultiInetSocketAddress(pAddress, new InetSocketAddress(localAddress, port));
      }
      PastryNode result = newNode(nodeId, multiAddress); // fix the method just
      if (socketConfig.incrementPortAfterConstruction()) {
        port++;
      }
      return result;

      // below if you change
      // this
    } catch (BindException e) {
      logger.warn("Warning: ", e);

      if (socketConfig.incrementPortAfterConstruction()) {
        port++;
        try {
          return newNode(nodeId, pAddress); // recursion, this will
          // prevent from things
          // getting too out of
          // hand in
          // case the node can't bind to anything, expect a
          // StackOverflowException
        } catch (StackOverflowError error) {
          logger.error("SEVERE: SocketPastryNodeFactory: Could not bind on any ports!" + error);
          throw error;
        }
      } else {
        throw new RuntimeException(e);
      }
    } catch (IOException ioe) {

      throw new RuntimeException(ioe);
    }
  }

  /**
   * Method which creates a Pastry node from the next port with the specified
   * nodeId (or one generated from the NodeIdFactory if not specified)
   *
   * @param nodeId
   *          if non-null, will use this nodeId for the node, rather than using
   *          the NodeIdFactory
   * @param pAddress
   *          The address to claim that this node is at - used for proxies
   *          behind NATs
   * @return A node with a random ID and next port number.
   */
  public synchronized PastryNode newNode(final Id nodeId, final MultiInetSocketAddress pAddress) throws IOException {
    /**
     * This code fixes a bug on some combinations of linux/java that causes binding to the socket
     * to deadlock.  By putting this on the selector thread, we make sure the selector is not
     * selecting.
     */
    final FutureContinuation<PastryNode, IOException> result = new FutureContinuation<PastryNode, IOException>();
    Runnable task = () -> {
      try {
        newNodeSelector(nodeId, pAddress, result, null);
      } catch (RuntimeException | Error e) {
        // newNodeSelector rethrows these without completing the result, and the caller below waits for it
        result.future().completeExceptionally(e);
        throw e;
      }
    };
    if (environment.getSelectorManager().isSelectorThread()) {
      task.run();
    } else {
      environment.getSelectorManager().invoke(task);
    }
    try {
      return Futures.await(result.future(), environment.getSelectorManager());
    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(ie);
    } catch (ExecutionException exception) {
      if (exception.getCause() instanceof Error error) throw error;
      Exception e = FutureContinuation.toException(exception);
      if (e instanceof IOException ioException) throw ioException;
      if (e instanceof RuntimeException runtimeException) throw runtimeException;
      throw new RuntimeException(e);
    }
  }

  /**
   * Only call this on the selector thread.
   * @param nodeId the id of the new node
   * @param proxyAddress the external address of the node, or null
   * @param deliverResultToMe receives the new node, or the exception
   * @param initialVars initial values for the node's vars
   */
  protected void newNodeSelector(Id nodeId,
      MultiInetSocketAddress proxyAddress, Continuation<PastryNode, IOException> deliverResultToMe, Map<String, Object> initialVars) {

    Environment environment = null;
    PastryNode pn = null;
    boolean delivered = false;
    try {
      // this code builds a different environment for each PastryNode
      environment = cloneEnvironment(this.environment, nodeId);

      pn = new PastryNode(nodeId, environment);
      if (initialVars != null) pn.getAttributes().putAll(initialVars);
      pn.getAttributes().put(PROXY_ADDRESS, proxyAddress);

      nodeHandleHelper(pn);

      delivered = true;
      deliverResultToMe.receiveResult(pn);
    } catch (IOException ioe) {
      if (!delivered) {
        if (pn != null) pn.destroy();
        if (environment != null) NodeEnvironments.releaseClonedEnvironment(this.environment, environment);
      }
      deliverResultToMe.receiveException(ioe);
    } catch (RuntimeException | Error e) {
      if (!delivered) {
        if (pn != null) pn.destroy();
        if (environment != null) NodeEnvironments.releaseClonedEnvironment(this.environment, environment);
      }
      throw e;
    }
  }

  /**
   * Gives a new node its own environment, or the factory's, as {@code pastry_factory_multipleNodes} asks.
   */
  protected Environment cloneEnvironment(Environment rootEnvironment, Id nodeId) {
    return nodeEnvironments.cloneEnvironment(rootEnvironment, nodeId);
  }

  /**
   * The random source of a node's own environment; by default seeded from the root environment's.
   */
  protected RandomSource cloneRandomSource(Environment rootEnvironment, Id nodeId, LogManager lman) {
    return NodeEnvironments.seededFrom(rootEnvironment, lman);
  }
}
