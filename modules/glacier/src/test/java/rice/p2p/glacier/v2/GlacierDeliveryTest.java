package rice.p2p.glacier.v2;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import rice.Futures;
import rice.Outcome;
import rice.environment.Environment;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.p2p.glacier.ErasureCodec;
import rice.p2p.glacier.FragmentKeyFactory;
import rice.p2p.glacier.GlacierException;
import rice.p2p.multiring.MultiringIdFactory;
import rice.p2p.multiring.MultiringNode;
import rice.p2p.past.PastContent;
import rice.p2p.past.PastContentHandle;
import rice.pastry.PastryNode;
import rice.pastry.commonapi.PastryIdFactory;
import rice.pastry.direct.DirectNodeHandle;
import rice.pastry.direct.DirectPastryNodeFactory;
import rice.pastry.direct.EuclideanNetwork;
import rice.pastry.standard.RandomNodeIdFactory;
import rice.persistence.CachedStorage;
import rice.persistence.CachedStorageImpl;
import rice.persistence.MemoryStorage;
import rice.persistence.NoOpCache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins where and how a Glacier node delivers the outcome of its PAST and VersioningPast operations: on the
 * selector thread, under the direct simulator, with the exact exception class of a failure.
 */
class GlacierDeliveryTest {
  private static final long SECONDS = 30;
  private static final int NUM_FRAGMENTS = 16;
  private static final int NUM_SURVIVORS = 4;

  private Environment env;
  private GlacierImpl glacier;
  private MultiringIdFactory idFactory;

  /** The outcome of an operation, and whether it arrived on the selector thread. */
  record Delivery(Object outcome, boolean isOnSelector) {
  }

  /** Starts the operation on the selector thread and returns its value, or its failure unwrapped. */
  static Delivery deliver(Environment env, Supplier<CompletableFuture<?>> operation) throws Exception {
    CompletableFuture<Delivery> delivery = new CompletableFuture<Delivery>();
    env.getSelectorManager().invoke(() -> {
      var _ = operation.get().whenComplete((result, failure) ->
          delivery.complete(new Delivery(failure == null ? result : Futures.unwrap(failure), env.getSelectorManager().isSelectorThread())));
    });
    return delivery.get(SECONDS, TimeUnit.SECONDS);
  }

  /** A booted node of a one-node ring under the direct simulator. */
  static MultiringNode bootNode(Environment env) throws Exception {
    PastryNode pastryNode = new DirectPastryNodeFactory(new RandomNodeIdFactory(env), new EuclideanNetwork<DirectNodeHandle, RawMessage>(env), env).newNode();
    MultiringNode node = new MultiringNode(new PastryIdFactory(env).buildId("ring"), pastryNode);
    pastryNode.boot(Collections.emptyList());
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SECONDS);
    while (!pastryNode.isReady()) {
      if (System.nanoTime() > deadline) throw new IOException("node not ready");
      Thread.sleep(10);
    }
    return node;
  }

  /** A Glacier instance that stores {@link DebugContent}, with fragments in memory. */
  static GlacierImpl newGlacier(MultiringNode node, String instance) {
    Environment env = node.getEnvironment();
    MultiringIdFactory ringFactory = (MultiringIdFactory) node.getIdFactory();
    FragmentKeyFactory fragmentKeyFactory = new FragmentKeyFactory(ringFactory);
    CachedStorage fragmentStorage = new CachedStorageImpl(fragmentKeyFactory, new MemoryStorage(fragmentKeyFactory), new NoOpCache(fragmentKeyFactory));
    CachedStorage neighborStorage = new CachedStorageImpl(ringFactory, new MemoryStorage(ringFactory), new NoOpCache(ringFactory));
    GlacierPolicy policy = new InsecureGlacierPolicy(new ErasureCodec(NUM_FRAGMENTS, NUM_SURVIVORS, env));
    GlacierImpl glacier = new GlacierImpl(node, fragmentStorage, neighborStorage, NUM_FRAGMENTS, NUM_SURVIVORS, ringFactory, instance, policy);
    glacier.setContentDeserializer((buf, endpoint, type) -> new DebugContent(buf, endpoint));
    return glacier;
  }

  @BeforeEach
  void setUp() throws Exception {
    env = Environment.directEnvironment(1);
    MultiringNode node = bootNode(env);
    idFactory = (MultiringIdFactory) node.getIdFactory();
    glacier = newGlacier(node, "glacier-delivery");
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private DebugContent content(String name, long version) {
    return new DebugContent(idFactory.buildId(name), false, version, name.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  private long inOneHour() {
    return env.getTimeSource().currentTimeMillis() + 3600_000L;
  }

  @Test
  @DisplayName("insert, lookup, lookupHandles and fetch deliver on the selector thread")
  void pastOperationsDeliverOnTheSelectorThread() throws Exception {
    DebugContent stored = content("stored", 0);

    Delivery inserted = deliver(env, () -> glacier.insert(stored, inOneHour()));
    Delivery found = deliver(env, () -> glacier.lookup(stored.getId()));
    Delivery handles = deliver(env, () -> glacier.lookupHandles(stored.getId(), 1));

    assertEquals(new Delivery(true, true), new Delivery(((Boolean[]) inserted.outcome())[0], inserted.isOnSelector()));
    assertTrue(found.isOnSelector());
    assertArrayEquals(stored.getPayload(), ((DebugContent) found.outcome()).getPayload());
    assertTrue(handles.isOnSelector());
    PastContentHandle handle = ((PastContentHandle[]) handles.outcome())[0];
    assertNotNull(handle);
    Delivery fetched = deliver(env, () -> glacier.fetch(handle));
    assertTrue(fetched.isOnSelector());
    assertArrayEquals(stored.getPayload(), ((DebugContent) fetched.outcome()).getPayload());
  }

  @Test
  @DisplayName("the versioned lookup, lookupHandles and refresh deliver on the selector thread")
  void versioningOperationsDeliverOnTheSelectorThread() throws Exception {
    DebugContent stored = content("versioned", 3);
    deliver(env, () -> glacier.insert(stored, inOneHour()));

    Delivery found = deliver(env, () -> Futures.<PastContent>call(continuation -> glacier.lookup(stored.getId(), 3, continuation)));
    Delivery handles = deliver(env, () -> Futures.<PastContentHandle[]>call(continuation -> glacier.lookupHandles(stored.getId(), 3, 1, continuation)));
    Delivery refreshed = deliver(env, () -> Futures.<Object[]>call(continuation -> glacier.refresh(new Id[] {stored.getId()}, new long[] {3}, new long[] {inOneHour() + 1000}, continuation)));

    assertTrue(found.isOnSelector());
    assertArrayEquals(stored.getPayload(), ((DebugContent) found.outcome()).getPayload());
    assertTrue(handles.isOnSelector());
    assertInstanceOf(GlacierContentHandle.class, ((PastContentHandle[]) handles.outcome())[0]);
    assertEquals(new Delivery(List.of(true), true), new Delivery(List.of((Object[]) refreshed.outcome()), refreshed.isOnSelector()));
  }

  @Test
  @DisplayName("refresh delivers one outcome per id on the selector thread: a Success for a stored object, a Failure for a missing one")
  void refreshDeliversOneOutcomePerId() throws Exception {
    DebugContent stored = content("refreshed", 0);
    deliver(env, () -> glacier.insert(stored, inOneHour()));

    Delivery refreshed = deliver(env, () -> glacier.refresh(new Id[] {stored.getId(), idFactory.buildId("missing")}, new long[] {inOneHour() + 1000, inOneHour() + 1000}));

    assertTrue(refreshed.isOnSelector());
    @SuppressWarnings("unchecked")
    List<Outcome<Boolean>> outcomes = (List<Outcome<Boolean>>) refreshed.outcome();
    assertEquals(new Outcome.Success<Boolean>(true), outcomes.get(0));
    assertSame(GlacierException.class, ((Outcome.Failure<Boolean>) outcomes.get(1)).cause().getClass());
  }

  @Test
  @DisplayName("a lookup of an object nobody stored fails with GlacierNotEnoughFragmentsException, on the selector thread")
  void lookupOfAMissingObjectFails() throws Exception {
    Delivery missing = deliver(env, () -> glacier.lookup(idFactory.buildId("never stored")));

    assertTrue(missing.isOnSelector());
    assertSame(GlacierNotEnoughFragmentsException.class, missing.outcome().getClass(), String.valueOf(missing.outcome()));
  }

  @Test
  @DisplayName("lookupHandle is not supported, and a fetch of a foreign handle fails with a GlacierException")
  void unsupportedOperationsFail() throws Exception {
    Delivery handle = deliver(env, () -> glacier.lookupHandle(idFactory.buildId("any"), glacier.getLocalNodeHandle()));
    Delivery fetched = deliver(env, () -> glacier.fetch(new DebugContentHandle(idFactory.buildId("any"), 0, 0, glacier.getLocalNodeHandle())));

    assertSame(UnsupportedOperationException.class, handle.outcome().getClass());
    assertSame(GlacierException.class, fetched.outcome().getClass());
  }
}
