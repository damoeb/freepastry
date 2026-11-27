package org.mpisws.p2p.transport.proximity;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mpisws.p2p.transport.liveness.PingListener;
import org.mpisws.p2p.transport.liveness.Pinger;
import rice.environment.Environment;

/** The proximity a node reports for a peer, from the RTT samples of its pings (design 2a, "windowed RTT"). */
class MinRTTProximityProviderTest {

  private static final String PEER = "peer";
  private static final int HONEST_RTT = 100;
  private static final int FORGED_RTT = 1;

  private final Environment env = Environment.directEnvironment(1);
  private final MinRTTProximityProvider<String> provider = new MinRTTProximityProvider<>(new NoPinger(), env);

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  @Test
  @DisplayName("gap: one forged low RTT sample sticks for ever, whatever the peer measures afterwards")
  void forgedLowSampleSticks() {
    for (int i = 0; i < 3; i++) provider.pingResponse(PEER, HONEST_RTT, null);
    provider.pingResponse(PEER, FORGED_RTT, null);
    for (int i = 0; i < 20; i++) provider.pingResponse(PEER, HONEST_RTT, null);

    assertEquals(FORGED_RTT, provider.proximity(PEER, null));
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
