package rice.pastry.socket;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mpisws.p2p.transport.multiaddress.MultiInetSocketAddress;
import rice.environment.Environment;
import rice.p2p.util.rawserialization.SimpleOutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;
import rice.pastry.join.JoinRequest;
import rice.pastry.leafset.LeafSet;
import rice.pastry.routing.RouteSet;

/**
 * The size of the join answer with three handles per routing-table slot (design 2a, risk "rtMax 3 pushes join messages
 * over the 20 KB primary-socket limit"). The answer carries every row the hops pushed and the root's leaf set. A ring
 * of N nodes fills about log16(N) rows: 15 slots of 3 handles each per full row. Worst-case handles: two IPv6 addresses
 * each ({@code transport_epoch_max_num_addresses = 2}).
 */
class JoinRequestSizeTest {

  private static final int PRIMARY_SOCKET_LIMIT_BYTES = 20480;
  private static final int SLOT_CAPACITY = 3;
  private static final byte BASE_BITS = 4;
  private static final int COLUMNS = 1 << BASE_BITS;
  private static final int LEAF_SET_HALF = 12;
  private static final long EPOCH = 0x1234_5678_9ABC_DEF0L;

  private final Environment env = Environment.directEnvironment(1);
  /** Every proximity is known, so that a route set fills without pinging. */
  private final PastryNode local = new PastryNode(Id.build("0"), env) {
    @Override
    public int proximity(NodeHandle nodeHandle) {
      return 1;
    }
  };
  private int nextId = 1;

  @AfterEach
  void tearDown() {
    env.destroy();
  }

  private SocketNodeHandle handle(boolean isIpv6) throws IOException {
    int n = nextId++;
    byte[] outer = isIpv6 ? new byte[16] : new byte[4];
    byte[] inner = isIpv6 ? new byte[16] : new byte[4];
    outer[0] = (byte) 0x20;
    outer[outer.length - 1] = (byte) n;
    inner[0] = (byte) 0xfd;
    inner[inner.length - 1] = (byte) n;
    MultiInetSocketAddress address = new MultiInetSocketAddress(
        new InetSocketAddress(InetAddress.getByAddress(outer), 9001), new InetSocketAddress(InetAddress.getByAddress(inner), 9001));
    Id id = Id.build(String.format("%08X", n * 2654435761L & 0xFFFF_FFFFL));
    return new SocketNodeHandle(address, EPOCH + n, id, local) {
      @Override
      public boolean ping() {
        return true; // no transport under the test
      }

      @Override
      public int getLiveness() {
        return LIVENESS_ALIVE;
      }
    };
  }

  /** The serialized size of a join answer with {@code fullRows} full rows and one quarter-full row. */
  private int answerBytes(int fullRows, boolean isIpv6) throws IOException {
    SocketNodeHandle joiner = handle(isIpv6);
    JoinRequest request = new JoinRequest(joiner, BASE_BITS, 1L);
    int topRow = request.numRows() - 1;
    for (int row = topRow; row >= topRow - fullRows; row--) {
      int filledColumns = row > topRow - fullRows ? COLUMNS - 1 : COLUMNS / 4;
      RouteSet[] routeSets = new RouteSet[COLUMNS];
      for (int column = 0; column < filledColumns; column++) {
        RouteSet set = new RouteSet(SLOT_CAPACITY, row, column, local, handle(isIpv6));
        for (int k = 1; k < SLOT_CAPACITY; k++) set.put(handle(isIpv6));
        routeSets[column] = set;
      }
      request.pushRow(routeSets);
    }
    NodeHandle[] clockwise = new NodeHandle[LEAF_SET_HALF];
    NodeHandle[] counterClockwise = new NodeHandle[LEAF_SET_HALF];
    for (int i = 0; i < LEAF_SET_HALF; i++) {
      clockwise[i] = handle(isIpv6);
      counterClockwise[i] = handle(isIpv6);
    }
    SocketNodeHandle root = handle(isIpv6);
    request.acceptJoin(root, new LeafSet(root, 2 * LEAF_SET_HALF, false, clockwise, counterClockwise));
    SimpleOutputBuffer buffer = new SimpleOutputBuffer();
    request.serialize(buffer);
    return buffer.getWritten();
  }

  @Test
  @DisplayName("with 3 handles per slot, the join answer of a ring of up to 16^5 nodes fits the primary socket, also with IPv6")
  void joinAnswerFitsPrimarySocket() throws IOException {
    StringBuilder report = new StringBuilder();
    for (int fullRows = 2; fullRows <= 5; fullRows++) {
      int ipv4 = answerBytes(fullRows, false);
      int ipv6 = answerBytes(fullRows, true);
      report.append(String.format("full rows %d (N about 16^%d): IPv4 %d B, IPv6 %d B%n", fullRows, fullRows, ipv4, ipv6));
      assertTrue(ipv6 < PRIMARY_SOCKET_LIMIT_BYTES, report.toString());
    }
    System.out.print(report);
  }
}
