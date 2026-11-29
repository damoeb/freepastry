package rice.p2p.glacier.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import rice.environment.Environment;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.glacier.Fragment;
import rice.p2p.glacier.FragmentKey;
import rice.p2p.glacier.VersionKey;
import rice.p2p.glacier.v2.messaging.GlacierDataMessage;
import rice.p2p.util.HashUtils;
import rice.pastry.commonapi.PastryIdFactory;

/** The fragments a peer hands off to this node: only fragments the ring has are stored. */
class GlacierHandoffAcceptTest {
  private static final int NUM_FRAGMENTS = 4;
  private static final Logger LOGGER = LoggerFactory.getLogger(GlacierHandoffAcceptTest.class);

  private Environment env;
  private PastryIdFactory factory;
  private NodeHandle sender;
  private GlacierHandoffProtocol testObj;
  private final List<Object> storedKeys = new ArrayList<>();

  @BeforeEach
  void setUp() {
    env = Environment.directEnvironment(1);
    factory = new PastryIdFactory(env);
    GlacierConfig config = GlacierConfig.fromParameters(env.getParameters());
    Id localId = factory.buildId("local");
    NodeHandle local = GlacierFakes.nodeHandle(localId);
    sender = GlacierFakes.nodeHandle(factory.buildId("sender"));
    GlacierMessageSender router = GlacierFakes.router(local, GlacierFakes.messages(), env);
    GlacierNeighborhood neighborhood = new GlacierNeighborhood(
      GlacierFakes.storage((proxy, method, args) -> method.getName().equals("scan") ? factory.buildIdSet() : null),
      factory, localId, config.neighborTimeout(), env, LOGGER);
    neighborhood.determineResponsibleRange();
    GlacierPolicy policy = (GlacierPolicy) Proxy.newProxyInstance(GlacierPolicy.class.getClassLoader(), new Class<?>[] {GlacierPolicy.class},
      (proxy, method, args) -> method.getName().equals("checkSignature") ? Boolean.TRUE : null);
    var fragmentStorage = GlacierFakes.storage((proxy, method, args) -> switch (method.getName()) {
      case "exists" -> false;
      case "store" -> {
        storedKeys.add(args[0]);
        yield CompletableFuture.completedFuture(true);
      }
      default -> null;
    });
    testObj = new GlacierHandoffProtocol(config, "test", policy, router, new FragmentLocator(factory, NUM_FRAGMENTS), neighborhood, null, fragmentStorage, env, LOGGER);
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private void handOff(int fragmentId) {
    Fragment fragment = new Fragment(8);
    byte[][] hashes = new byte[2 * NUM_FRAGMENTS][];
    for (int i = 0; i < hashes.length; i++) {
      hashes[i] = HashUtils.hash(fragment.getPayload());
    }
    Manifest wide = new Manifest(new byte[0], hashes, env.getTimeSource().currentTimeMillis() + 1000000, new byte[0], new byte[0]);
    FragmentKey key = new FragmentKey(new VersionKey(factory.buildId("object"), 1), fragmentId);
    testObj.acceptFragments(new GlacierDataMessage(1, key, fragment, wide, sender, factory.buildId("local"), false, GlacierTags.HANDOFF));
  }

  @Test
  void aFragmentOfTheRingIsStored() {
    handOff(NUM_FRAGMENTS - 1);

    assertEquals(1, storedKeys.size());
  }

  @Test
  void aFragmentWithAnIdBeyondTheNumberOfFragmentsIsNotStored() {
    handOff(NUM_FRAGMENTS + 1);

    assertEquals(List.of(), storedKeys, "a handed-off fragment the ring does not have was stored");
  }

  @Test
  void aFragmentWithANegativeIdIsNotStored() {
    handOff(-1);

    assertEquals(List.of(), storedKeys);
  }
}
