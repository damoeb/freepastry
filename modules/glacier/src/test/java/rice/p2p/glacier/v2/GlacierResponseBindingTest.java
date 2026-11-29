package rice.p2p.glacier.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import rice.environment.Environment;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.glacier.FragmentKey;
import rice.p2p.glacier.VersionKey;
import rice.p2p.glacier.v2.messaging.GlacierNeighborResponseMessage;
import rice.p2p.glacier.v2.messaging.GlacierQueryMessage;
import rice.p2p.glacier.v2.messaging.GlacierResponseMessage;
import rice.pastry.commonapi.PastryIdFactory;

/**
 * An insider that answers requests of another node: a response completes only the request it answers, from a node
 * that may answer it, and only if it is of a type the request is answered with. Request ids are random, so a node
 * that did not see a request cannot guess its id.
 */
@DisplayName("Glacier response binding")
class GlacierResponseBindingTest {
  private static final Logger LOGGER = LoggerFactory.getLogger(GlacierResponseBindingTest.class);
  private static final int GUESSES = 64;

  private Environment env;
  private PastryIdFactory factory;
  private NodeHandle local;
  private NodeHandle holder;
  private NodeHandle insider;
  private GlacierContinuationRegistry registry;
  private GlacierMessageSender router;
  private GlacierMessageDispatcher testObj;
  private Recorder pending;
  private final List<Object> routed = new ArrayList<>();

  /** A continuation that records the responses it is resumed with. */
  private final class Recorder extends GlacierContinuation {
    final List<Object> resumedWith = new ArrayList<>();

    @Override
    public void receiveResult(Object result) {
      resumedWith.add(result);
    }

    @Override
    public void receiveException(Exception exception) {
    }

    @Override
    public void timeoutExpired() {
    }

    @Override
    public long getTimeout() {
      return env.getTimeSource().currentTimeMillis() + 600_000;
    }
  }

  @BeforeEach
  void setUp() {
    env = Environment.directEnvironment(1);
    factory = new PastryIdFactory(env);
    local = GlacierFakes.nodeHandle(factory.buildId("local"));
    holder = GlacierFakes.nodeHandle(factory.buildId("holder"));
    insider = GlacierFakes.nodeHandle(factory.buildId("insider"));
    registry = new GlacierContinuationRegistry(GlacierFakes.endpoint(local, routed), env, LOGGER);
    router = GlacierFakes.router(local, routed, env, registry);
    GlacierTrafficShaper trafficShaper = new GlacierTrafficShaper(GlacierConfig.fromParameters(env.getParameters()), 4, env, LOGGER);
    testObj = new GlacierMessageDispatcher(registry, trafficShaper, null, null, null, null, null, LOGGER);
    pending = new Recorder();
    registry.addContinuation(pending);
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private FragmentKey fragmentKey() {
    return new FragmentKey(new VersionKey(factory.buildId("object"), 1), 0);
  }

  /** The pending continuation asks the holder, directly, which fragments it has. */
  private void queryTheHolder() {
    router.sendMessage(holder.getId(), new GlacierQueryMessage(requestId(), new FragmentKey[] {fragmentKey()}, local, holder.getId(), GlacierTags.LOOKUP), holder);
  }

  private GlacierResponseMessage answerWith(long uid) {
    return new GlacierResponseMessage(uid, fragmentKey(), true, 0, true, holder, local.getId(), true, GlacierTags.LOOKUP);
  }

  private long requestId() {
    return pending.getMyUID();
  }

  private void deliver(Message message, NodeHandle from) {
    testObj.deliver(local.getId(), message, from);
  }

  @Test
  @DisplayName("the holder's answer of the right type resumes the request")
  void theHoldersAnswerResumesTheRequest() {
    queryTheHolder();

    deliver(answerWith(requestId()), holder);

    assertEquals(1, pending.resumedWith.size());
  }

  @Test
  @DisplayName("an insider that guesses request ids cannot answer")
  void guessedRequestIdsAreIgnored() {
    queryTheHolder();

    for (long guess = -GUESSES; guess < GUESSES; guess++) {
      deliver(answerWith(guess), insider);
    }

    assertEquals(List.of(), pending.resumedWith, "an insider answered a request by guessing its id");
  }

  @Test
  @DisplayName("request ids are not the counter of the first requests")
  void requestIdsAreRandom() {
    Recorder second = new Recorder();
    registry.addContinuation(second);

    assertNotEquals(pending.getMyUID() + 1, second.getMyUID(), "the request ids are consecutive");
  }

  @Test
  @DisplayName("a node other than the one the request was sent to cannot answer it")
  void anotherNodeCannotAnswerADirectRequest() {
    queryTheHolder();

    deliver(answerWith(requestId()), insider);

    assertEquals(List.of(), pending.resumedWith, "an insider answered a request sent to the holder");
  }

  @Test
  @DisplayName("a response of another type than the request is answered with does not resume it")
  void aResponseOfAnotherTypeIsIgnored() {
    queryTheHolder();

    deliver(new GlacierNeighborResponseMessage(requestId(), new Id[0], new long[0], holder, local.getId(), GlacierTags.LOOKUP), holder);

    assertEquals(List.of(), pending.resumedWith, "a neighbor response resumed a query");
  }

  @Test
  @DisplayName("a request that was never sent is not answered")
  void anUnsolicitedResponseIsIgnored() {
    deliver(answerWith(requestId()), holder);

    assertEquals(List.of(), pending.resumedWith, "a response resumed a continuation that sent no request");
  }

  @Test
  @DisplayName("a response whose sender the endpoint cannot tell is checked by id and type only")
  void aResponseFromAnUnknownSenderIsCheckedByIdAndType() {
    queryTheHolder();

    deliver(answerWith(requestId()), null);

    assertEquals(1, pending.resumedWith.size());
  }

  @Test
  @DisplayName("any node on the route may answer a routed request")
  void aRoutedRequestMayBeAnsweredByAnyNode() {
    router.sendMessage(holder.getId(), new GlacierQueryMessage(requestId(), new FragmentKey[] {fragmentKey()}, local, holder.getId(), GlacierTags.LOOKUP), null);

    deliver(answerWith(requestId()), insider);

    assertEquals(1, pending.resumedWith.size());
  }
}
