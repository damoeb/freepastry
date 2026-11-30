package rice.testing;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.Collections;
import java.util.Optional;

/**
 * Addresses a test may bind to on this machine. The host name is never consulted: it may resolve to an address that no
 * interface of the machine holds.
 */
public final class LocalAddresses {
  private LocalAddresses() {}

  /** The first up, non-loopback, non-link-local IPv4 address of an interface of this machine, if there is one. */
  public static Optional<InetAddress> findNonLoopbackIpv4() {
    try {
      for (NetworkInterface networkInterface : Collections.list(NetworkInterface.getNetworkInterfaces())) {
        if (!networkInterface.isUp() || networkInterface.isLoopback()) continue;
        for (InetAddress address : Collections.list(networkInterface.getInetAddresses())) {
          if (address instanceof Inet4Address && !address.isLoopbackAddress() && !address.isLinkLocalAddress()) {
            return Optional.of(address);
          }
        }
      }
    } catch (SocketException e) {
      return Optional.empty();
    }
    return Optional.empty();
  }

  /** Like {@link #findNonLoopbackIpv4()}, but skips the calling test when the machine has no such address. */
  public static InetAddress nonLoopbackIpv4OrSkip() {
    Optional<InetAddress> found = findNonLoopbackIpv4();
    assumeTrue(found.isPresent(), "no up, non-loopback, non-link-local IPv4 address on this machine");
    return found.get();
  }
}
