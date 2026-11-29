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
package rice.p2p.glacier.v2.messaging;

import java.io.IOException;

import rice.p2p.commonapi.Endpoint;
import rice.p2p.commonapi.Id;
import rice.p2p.commonapi.NodeHandle;
import rice.p2p.commonapi.rawserialization.InputBuffer;
import rice.p2p.commonapi.rawserialization.OutputBuffer;
import rice.p2p.glacier.VersionKey;
import rice.p2p.util.rawserialization.WireLengths;

public final class GlacierRefreshCompleteMessage extends GlacierMessage {
  private final VersionKey[] keys;
  private final int[] updates;

  public GlacierRefreshCompleteMessage(long uid, VersionKey[] keys, int[] updates, NodeHandle source, Id dest, char tag) {
    super(uid, source, dest, true, tag);

    this.keys = keys;
    this.updates = updates;
  }

  public int numKeys() {
    return keys.length;
  }

  public VersionKey getKey(int index) {
    return keys[index];
  }

  public long getUpdates(int index) {
    return updates[index];
  }

  @Override
  public String toString() {
    return "[GlacierRefreshComplete for " + keys[0] + " ("+(numKeys()-1)+" more keys)]";
  }

  /***************** Raw Serialization ***************************************/
  @Override
  public short getType() {
    return GlacierMessageType.REFRESH_COMPLETE.id();
  }

  @Override
  public void serialize(OutputBuffer buf) throws IOException {
    buf.writeByte((byte)1); // version
    super.serialize(buf);
    buf.writeInt(updates.length);
    for (int update : updates) {
      buf.writeInt(update);
    }

    buf.writeInt(keys.length);
    for (VersionKey key : keys) {
      key.serialize(buf);
    }
  }

  public static GlacierRefreshCompleteMessage build(InputBuffer buf, Endpoint endpoint) throws IOException {
    byte version = buf.readByte();
    switch(version) {
      case 1:
        return new GlacierRefreshCompleteMessage(buf, endpoint);
      default:
        throw new IOException("Unknown Version: "+version);
    }
  }

  private GlacierRefreshCompleteMessage(InputBuffer buf, Endpoint endpoint) throws IOException {
    super(buf, endpoint);
    updates = new int[WireLengths.readInt(buf, Integer.BYTES)];
    for (int i = 0; i < updates.length; i++) {
      updates[i] = buf.readInt();
    }
    keys = new VersionKey[WireLengths.readInt(buf, 1)];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = new VersionKey(buf, endpoint);
    }
  }
}
