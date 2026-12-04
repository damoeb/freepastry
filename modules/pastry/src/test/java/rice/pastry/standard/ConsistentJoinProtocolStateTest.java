package rice.pastry.standard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.environment.Environment;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.ReadyStrategy;
import rice.pastry.direct.DirectNodeHandle;
import rice.pastry.direct.DirectPastryNodeFactory;
import rice.pastry.direct.EuclideanNetwork;
import rice.pastry.direct.GenericSimulatorListener;
import rice.pastry.direct.NetworkSimulator;
import rice.pastry.join.JoinRequest;
import rice.pastry.leafset.LeafSet;

/**
 * Pins the join state of {@link ConsistentJoinProtocol} as it is: joining (the join request is retransmitted),
 * probing (the leaf set is asked, and answers are counted), and handing the readiness over. The protocol is driven
 * through its message entry point on the selector thread, the peers are unbooted simulator nodes that answer nothing.
 */
class ConsistentJoinProtocolStateTest {

  private static final long TIMEOUT_SECONDS = 10;
  private static final int PEER_COUNT = 3;

  private Environment env;
  private DirectPastryNodeFactory factory;
  private PastryNode local;
  private ConsistentJoinProtocol protocol;
  private final RecordingReadyStrategy nextReadyStrategy = new RecordingReadyStrategy();
  private final List<ConsistentJoinMessage> probesSent = new CopyOnWriteArrayList<>();
  private final List<Id> probeReceivers = new CopyOnWriteArrayList<>();
  private List<NodeHandle> peers;
  private NodeHandle bootstrap;

  private static final class RecordingReadyStrategy implements ReadyStrategy {
    int startCount = 0;
    int stopCount = 0;

    @Override
    public void setReady(boolean ready) {}

    @Override
    public boolean isReady() {
      return false;
    }

    @Override
    public void start() {
      startCount++;
    }

    @Override
    public void stop() {
      stopCount++;
    }
  }

  @BeforeEach
  void setUp() throws Exception {
    env = Environment.directEnvironment(1);
    NetworkSimulator<DirectNodeHandle, RawMessage> simulator = new EuclideanNetwork<DirectNodeHandle, RawMessage>(env);
    factory = new DirectPastryNodeFactory(new RandomNodeIdFactory(env), simulator, env);
    local = factory.newNode();
    bootstrap = factory.newNode().getLocalHandle();
    peers = new ArrayList<>();
    for (int i = 0; i < PEER_COUNT; i++) {
      peers.add(factory.newNode().getLocalHandle());
    }
    simulator.addSimulatorListener(new GenericSimulatorListener<DirectNodeHandle, RawMessage>() {
      @Override
      public void messageSent(RawMessage message, DirectNodeHandle from, DirectNodeHandle receiver, int delay) {
        if (message instanceof ConsistentJoinMessage joinMessage && from.getNodeId().equals(local.getNodeId())) {
          probesSent.add(joinMessage);
          probeReceivers.add(receiver.getNodeId());
        }
      }

      @Override
      public void messageReceived(RawMessage message, DirectNodeHandle from, DirectNodeHandle receiver) {}
    });
    protocol = new ConsistentJoinProtocol(local, local.getLocalHandle(), local.getRoutingTable(), local.getLeafSet(), nextReadyStrategy);
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  @Test
  @DisplayName("no probe is sent to a new leaf set member before the join completed")
  void noProbeBeforeTheJoinCompleted() throws Exception {
    onSelector(() -> {
      peers.forEach(local.getLeafSet()::put);
      return null;
    });

    assertEquals(0, probesSent.size());
    assertFalse(isProbing());
  }

  @Test
  @DisplayName("an accepted answer is ignored while the node is not joining")
  void acceptedAnswerIsIgnoredWhileNotJoining() throws Exception {
    onSelector(() -> {
      protocol.receiveMessage(acceptedAnswer());
      return null;
    });

    assertEquals(0, onSelector(() -> local.getLeafSet().size()).intValue());
    assertEquals(0, probesSent.size());
    assertFalse(isProbing());
  }

  @Test
  @DisplayName("an accepted answer is ignored once the node is ready")
  void acceptedAnswerIsIgnoredOnceTheNodeIsReady() throws Exception {
    onSelector(() -> {
      protocol.initiateJoin(List.of(bootstrap));
      local.setReady();
      protocol.receiveMessage(acceptedAnswer());
      return null;
    });

    assertEquals(0, onSelector(() -> local.getLeafSet().size()).intValue());
    assertEquals(0, probesSent.size());
    assertFalse(isProbing());
  }

  @Test
  @DisplayName("an accepted answer while joining starts probing the leaf set, and a second answer is ignored")
  void acceptedAnswerWhileJoiningStartsProbing() throws Exception {
    startProbing();

    Set<Id> members = ids(onSelector(() -> protocol.whoDoWeNeedAResponseFrom()));
    assertEquals(PEER_COUNT + 1, members.size(), "the root and the peers of its leaf set are asked");
    assertEquals(members, requestReceivers());
    assertTrue(probesSent.stream().allMatch(message -> message.request));
    assertEquals(0, nextReadyStrategy.startCount);

    int probeCount = probesSent.size();
    onSelector(() -> {
      protocol.receiveMessage(acceptedAnswer());
      return null;
    });
    assertEquals(probeCount, probesSent.size(), "the join is over: a second answer changes nothing");
    assertTrue(isProbing());
  }

  @Test
  @DisplayName("the node hands its readiness over only after every leaf set member answered, and only once")
  void readinessIsHandedOverAfterTheLastAnswer() throws Exception {
    startProbing();
    List<NodeHandle> members = new ArrayList<>(onSelector(() -> protocol.whoDoWeNeedAResponseFrom()));

    for (int i = 0; i < members.size() - 1; i++) {
      answer(members.get(i));
      assertEquals(0, nextReadyStrategy.startCount, "member " + i + " of " + members.size() + " answered");
    }
    assertTrue(isProbing());
    answer(members.get(members.size() - 1));

    assertEquals(1, nextReadyStrategy.startCount);
    assertFalse(isProbing());
    assertNull(onSelector(() -> protocol.retryTask), "the retry timer is cancelled with the handover");

    answer(members.get(0));
    assertEquals(1, nextReadyStrategy.startCount, "a later answer does not hand over again");
  }

  @Test
  @DisplayName("a retry resends the probe to the members that have not answered, and to nobody else")
  void retryAsksOnlyTheMembersThatHaveNotAnswered() throws Exception {
    startProbing();
    List<NodeHandle> members = new ArrayList<>(onSelector(() -> protocol.whoDoWeNeedAResponseFrom()));
    answer(members.get(0));
    int probeCount = probesSent.size();

    onSelector(() -> {
      protocol.receiveMessage(new ConsistentJoinProtocol.RequestFromEveryoneMsg(protocol.getAddress()));
      return null;
    });

    assertEquals(ids(members.subList(1, members.size())), new HashSet<>(probeReceivers.subList(probeCount, probeReceivers.size())));
    assertTrue(probesSent.subList(probeCount, probesSent.size()).stream().allMatch(message -> message.request));
  }

  @Test
  @DisplayName("a stalled selector takes the readiness back and probes the whole leaf set again")
  void stallRestartsProbing() throws Exception {
    startProbing();
    List<NodeHandle> members = new ArrayList<>(onSelector(() -> protocol.whoDoWeNeedAResponseFrom()));
    for (NodeHandle member : members) {
      answer(member);
    }
    assertEquals(1, nextReadyStrategy.startCount);
    int probeCount = probesSent.size();

    onSelector(() -> {
      protocol.otherNodesMaySuspectFaulty(60000);
      return null;
    });

    assertEquals(1, nextReadyStrategy.stopCount);
    assertEquals(members.size(), probesSent.size() - probeCount, "everybody is asked again, nobody counts as answered");
    assertEquals(ids(members), ids(onSelector(() -> protocol.whoDoWeNeedAResponseFrom())));
    assertTrue(isProbing());
  }

  @Test
  @DisplayName("a stall while joining does not end the join: no probing, and the answer that comes later is adopted")
  void stallWhileJoiningKeepsTheJoin() throws Exception {
    onSelector(() -> {
      protocol.initiateJoin(List.of(bootstrap));
      protocol.otherNodesMaySuspectFaulty(60000);
      return null;
    });
    assertEquals(0, probesSent.size(), "there is no leaf set to probe yet");
    assertFalse(isProbing());

    onSelector(() -> {
      protocol.receiveMessage(acceptedAnswer());
      return null;
    });

    assertEquals(PEER_COUNT + 1, ids(onSelector(() -> protocol.whoDoWeNeedAResponseFrom())).size(), "the root and the peers of its leaf set are asked");
    assertTrue(isProbing());
  }

  @Test
  @DisplayName("a retry tick that arrives after the retry timer was stopped is ignored")
  void staleRetryTickIsIgnored() throws Exception {
    startProbing();
    for (NodeHandle member : new ArrayList<>(onSelector(() -> protocol.whoDoWeNeedAResponseFrom()))) {
      answer(member);
    }
    assertNull(onSelector(() -> protocol.retryTask), "the retry timer is stopped with the handover");
    onSelector(() -> {
      local.setReady();
      return null;
    });
    int probeCount = probesSent.size();

    onSelector(() -> {
      protocol.receiveMessage(new ConsistentJoinProtocol.RequestFromEveryoneMsg(protocol.getAddress()));
      return null;
    });

    assertEquals(probeCount, probesSent.size());
    assertEquals(1, nextReadyStrategy.startCount);
  }

  @Test
  @DisplayName("a node that is ready already does not hand over, and stops probing, when its leaf set answered after a stall")
  void noHandoverAndNoProbingWhenTheNodeIsReadyAlready() throws Exception {
    onSelector(() -> {
      local.setReady();
      peers.forEach(local.getLeafSet()::put);
      protocol.otherNodesMaySuspectFaulty(60000);
      return null;
    });
    assertTrue(onSelector(() -> local.isReady()));
    for (NodeHandle member : new ArrayList<>(onSelector(() -> protocol.whoDoWeNeedAResponseFrom()))) {
      answer(member);
    }

    assertEquals(0, nextReadyStrategy.startCount);
    assertFalse(isProbing(), "the node is ready, there is nothing left to wait for");
    assertNull(onSelector(() -> protocol.retryTask), "the retry timer is stopped with it");
  }

  @Test
  @DisplayName("initiating a join without a bootstrap node makes the node ready at once")
  void joinWithoutBootstrapIsReadyAtOnce() throws Exception {
    onSelector(() -> {
      protocol.initiateJoin(List.of());
      return null;
    });

    assertTrue(onSelector(() -> local.isReady()));
  }

  private void startProbing() throws Exception {
    onSelector(() -> {
      protocol.initiateJoin(List.of(bootstrap));
      protocol.receiveMessage(acceptedAnswer());
      return null;
    });
  }

  /** @return whether a probe request is sent when asked for: the protocol sends none while it is not probing */
  private boolean isProbing() throws Exception {
    int probeCount = probesSent.size();
    onSelector(() -> {
      protocol.sendTheMessage(peers.get(0), false);
      return null;
    });
    return probesSent.size() > probeCount;
  }

  private static Set<Id> ids(java.util.Collection<NodeHandle> handles) {
    return handles.stream().map(NodeHandle::getNodeId).collect(Collectors.toSet());
  }

  private Set<Id> requestReceivers() {
    Set<Id> result = new HashSet<>();
    for (int i = 0; i < probesSent.size(); i++) {
      if (probesSent.get(i).request) {
        result.add(probeReceivers.get(i));
      }
    }
    return result;
  }

  /** an answer to the join of the local node: the root is the bootstrap, its leaf set holds the peers */
  private JoinRequest acceptedAnswer() {
    JoinRequest joinRequest = new JoinRequest(local.getLocalHandle(), (byte) 4, 1L);
    LeafSet rootLeafSet = new LeafSet(bootstrap, local.getLeafSet().maxSize(), false);
    peers.forEach(rootLeafSet::put);
    joinRequest.acceptJoin(bootstrap, rootLeafSet);
    joinRequest.setSender(bootstrap);
    return joinRequest;
  }

  /** the consistent join message of {@code member}: its leaf set, based at itself, and no request */
  private void answer(NodeHandle member) throws Exception {
    ConsistentJoinMessage message = new ConsistentJoinMessage(new LeafSet(member, local.getLeafSet().maxSize(), false), new HashSet<>(), false);
    message.setSender(member);
    onSelector(() -> {
      protocol.receiveMessage(message);
      return null;
    });
  }

  private <T> T onSelector(Callable<T> task) throws Exception {
    CompletableFuture<T> result = new CompletableFuture<>();
    env.getSelectorManager().invoke(() -> {
      try {
        result.complete(task.call());
      } catch (Exception | Error e) {
        result.completeExceptionally(e);
      }
    });
    return result.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }
}
