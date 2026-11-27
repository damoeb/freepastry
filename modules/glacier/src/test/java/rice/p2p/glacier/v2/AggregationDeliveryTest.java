package rice.p2p.glacier.v2;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import rice.Futures;
import rice.Outcome;
import rice.environment.Environment;
import rice.p2p.aggregation.AggregationImpl;
import rice.p2p.commonapi.Id;
import rice.p2p.glacier.VersionKeyFactory;
import rice.p2p.glacier.v2.GlacierDeliveryTest.Delivery;
import rice.p2p.multiring.MultiringIdFactory;
import rice.p2p.multiring.MultiringNode;
import rice.p2p.past.PastContent;
import rice.persistence.CachedStorage;
import rice.persistence.CachedStorageImpl;
import rice.persistence.MemoryStorage;
import rice.persistence.NoOpCache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static rice.p2p.glacier.v2.GlacierDeliveryTest.deliver;

/**
 * Pins where and how Aggregation delivers the outcome of its PAST and VersioningPast operations: on the selector
 * thread, under the direct simulator, on top of two Glacier instances (object store and aggregate store).
 */
class AggregationDeliveryTest {
  @TempDir
  Path dir;

  private Environment env;
  private AggregationImpl aggregation;
  private MultiringIdFactory idFactory;

  @BeforeEach
  void setUp() throws Exception {
    env = Environment.directEnvironment(1);
    MultiringNode node = GlacierDeliveryTest.bootNode(env);
    idFactory = (MultiringIdFactory) node.getIdFactory();
    GlacierImpl objectStore = GlacierDeliveryTest.newGlacier(node, "glacier-objects");
    GlacierImpl aggregateStore = GlacierDeliveryTest.newGlacier(node, "glacier-aggregates");
    VersionKeyFactory versionKeyFactory = new VersionKeyFactory(idFactory);
    CachedStorage waitingList = new CachedStorageImpl(versionKeyFactory, new MemoryStorage(versionKeyFactory), new NoOpCache(versionKeyFactory));
    aggregation = new AggregationImpl(node, aggregateStore, objectStore, waitingList, dir.resolve("aggregates").toString(), idFactory, "aggregation-delivery", null, null);
    aggregation.setContentDeserializer((buf, endpoint, type) -> new DebugContent(buf, endpoint));
  }

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private long inOneHour() {
    return env.getTimeSource().currentTimeMillis() + 3600_000L;
  }

  @Test
  @DisplayName("insert, lookup, flush, the versioned lookup and both refreshes deliver on the selector thread")
  void operationsDeliverOnTheSelectorThread() throws Exception {
    DebugContent stored = new DebugContent(idFactory.buildId("aggregated"), false, 0, "aggregated".getBytes(StandardCharsets.UTF_8));

    Delivery inserted = deliver(env, () -> aggregation.insert(stored, inOneHour()));
    Delivery found = deliver(env, () -> aggregation.lookup(stored.getId()));
    Delivery flushed = deliver(env, () -> Futures.<Boolean>call(continuation -> aggregation.flush(continuation)));
    Delivery foundInAggregate = deliver(env, () -> Futures.<PastContent>call(continuation -> aggregation.lookup(stored.getId(), 0, continuation)));
    Delivery refreshed = deliver(env, () -> aggregation.refresh(new Id[] {stored.getId()}, new long[] {inOneHour() + 1000}));
    Delivery versionRefreshed = deliver(env, () -> Futures.<Object[]>call(continuation -> aggregation.refresh(new Id[] {stored.getId()}, new long[] {0}, new long[] {inOneHour() + 2000}, continuation)));

    assertEquals(new Delivery(true, true), new Delivery(((Boolean[]) inserted.outcome())[0], inserted.isOnSelector()));
    assertTrue(found.isOnSelector());
    assertArrayEquals(stored.getPayload(), ((DebugContent) found.outcome()).getPayload());
    assertEquals(new Delivery(true, true), flushed);
    assertTrue(foundInAggregate.isOnSelector());
    assertArrayEquals(stored.getPayload(), ((DebugContent) foundInAggregate.outcome()).getPayload());
    assertEquals(new Delivery(List.of(new Outcome.Success<Boolean>(true)), true), refreshed);
    assertEquals(new Delivery(List.of(true), true), new Delivery(List.of((Object[]) versionRefreshed.outcome()), versionRefreshed.isOnSelector()));
  }

  @Test
  @DisplayName("lookupHandle is not supported")
  void lookupHandleFails() throws Exception {
    Delivery handle = deliver(env, () -> aggregation.lookupHandle(idFactory.buildId("any"), aggregation.getLocalNodeHandle()));

    assertTrue(handle.isOnSelector());
    assertSame(UnsupportedOperationException.class, handle.outcome().getClass());
  }
}
