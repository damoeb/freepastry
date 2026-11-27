package org.mpisws.p2p.transport.proximity;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mpisws.p2p.transport.liveness.PingListener;
import org.mpisws.p2p.transport.liveness.Pinger;
import rice.environment.Environment;
import rice.environment.time.simulated.DirectTimeSource;

/** The proximity a node reports for a peer, from the RTT samples of its pings (design 2a, "windowed RTT"). */
class MinRTTProximityProviderTest {

  private static final String PEER = "peer";
  private static final int HONEST_RTT = 100;
  private static final int FORGED_RTT = 1;
  private static final int WINDOW = 8;
  private static final long MAX_AGE_MILLIS = 600_000;

  private final Environment env = Environment.directEnvironment(1);
  private final DirectTimeSource clock = (DirectTimeSource) env.getTimeSource();
  private final MinRTTProximityProvider<String> provider = new MinRTTProximityProvider<>(new NoPinger(), env);

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  @Test
  @DisplayName("one forged low RTT sample leaves the median of the window: the proximity stays the honest RTT")
  void forgedLowSampleDoesNotStick() {
    for (int i = 0; i < 3; i++) provider.pingResponse(PEER, HONEST_RTT, null);
    provider.pingResponse(PEER, FORGED_RTT, null);
    for (int i = 0; i < 20; i++) provider.pingResponse(PEER, HONEST_RTT, null);

    assertEquals(HONEST_RTT, provider.proximity(PEER, null));
  }

  @Test
  @DisplayName("a lasting change of the RTT, up or down, becomes the proximity within half a window")
  void lastingChangeIsFollowed() {
    for (int i = 0; i < WINDOW; i++) provider.pingResponse(PEER, HONEST_RTT, null);
    for (int i = 0; i < WINDOW / 2 + 1; i++) provider.pingResponse(PEER, 2 * HONEST_RTT, null);

    assertEquals(2 * HONEST_RTT, provider.proximity(PEER, null));
  }

  @Test
  @DisplayName("samples older than the maximum age do not count")
  void oldSamplesAreForgotten() {
    for (int i = 0; i < WINDOW; i++) provider.pingResponse(PEER, FORGED_RTT, null);
    clock.setTime(clock.currentTimeMillis() + MAX_AGE_MILLIS + 1);
    provider.pingResponse(PEER, HONEST_RTT, null);

    assertEquals(HONEST_RTT, provider.proximity(PEER, null));
  }

  @Test
  @DisplayName("listeners hear of a rise of the proximity too")
  void listenersHearOfRise() {
    List<Integer> heard = new ArrayList<>();
    provider.addProximityListener((identifier, proximity, options) -> heard.add(proximity));
    provider.pingResponse(PEER, HONEST_RTT, null);
    clock.setTime(clock.currentTimeMillis() + MAX_AGE_MILLIS + 1);
    provider.pingResponse(PEER, 2 * HONEST_RTT, null);

    assertEquals(List.of(HONEST_RTT, 2 * HONEST_RTT), heard);
  }

  /** Sends no ping; the test feeds the pongs itself. */
  private static final class NoPinger implements Pinger<String> {
    @Override
    public boolean ping(String identifier, @Nullable Map<String, Object> options) {
      return false;
    }

    @Override
    public void addPingListener(PingListener<String> name) {}

    @Override
    public boolean removePingListener(PingListener<String> name) {
      return false;
    }
  }
}
