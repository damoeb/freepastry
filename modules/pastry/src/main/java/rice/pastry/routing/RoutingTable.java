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
package rice.pastry.routing;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;

import org.slf4j.Logger;
import rice.pastry.Id;
import rice.pastry.IdDistance;
import rice.pastry.NodeHandle;
import rice.pastry.NodeSet;
import rice.pastry.NodeSetEventSource;
import rice.pastry.NodeSetListener;
import rice.pastry.PastryNode;

/**
 * The Pastry routing table.
 * <P>
 * The size of this table is determined by two constants:
 * <P>
 * <UL>
 * <LI>{@link rice.pastry.Id#IdBitLength IdBitLength} which
 * determines the number of bits in a node id (which we call <EM>n</EM>).
 * <LI>{@link RoutingTable#idBaseBitLength idBaseBitLength} which is the base
 * that table is stored in (which we call <EM>b</EM>).
 * </UL>
 * <P>
 * We write out node ids as numbers in base <EM>2 <SUP>b </SUP></EM>. They
 * will have length <EM>D = ceiling(log <SUB>2 <SUP>b </SUP> </SUB> 2 <SUP>n
 * </SUP>)</EM>. The table is stored from <EM>0...(D-1)</EM> by <EM>0...(2
 * <SUP>b </SUP>- 1)</EM>. The table stores a set of node handles at each
 * entry. At address <EM>[index][digit]</EM>, we store the set of handles
 * were the most significant (numerically) difference from the node id that the
 * table routes for at the <EM>index</EM> th digit and the differing digit is
 * <EM>digit</EM>. An <EM>index</EM> of <EM>0</EM> is the least
 * significant digit.
 *
 * @version $Id: RoutingTable.java 4654 2009-01-08 16:33:07Z jeffh $
 *
 * @author Andrew Ladd
 * @author Peter Druschel
 */

public class RoutingTable implements NodeSetEventSource {
  /**
   * The routing calculations will occur in base <EM>2 <SUP>idBaseBitLength
   * </SUP></EM>
   */

  private final byte idBaseBitLength;

  private Id myNodeId;

  /** certified mode: only handles it accepts enter the table; null admits every handle */
  private @Nullable Predicate<NodeHandle> admission;

  private final NodeHandle myNodeHandle;

  private final PastryNode pn;

  private RouteSet routingTable[][];

  private int maxEntries;

  /** when a full slot replaces a live entry */
  private final RouteSetPolicy routeSetPolicy;

  Logger logger;

  final int cols, rows;

  /**
   * Constructor.
   *
   * @param me the node id for this routing table.
   * @param max the maximum number of entries at each table slot.
   */

  public RoutingTable(NodeHandle me, int max, byte base, PastryNode pn) {
    this(me, max, base, pn, RouteSetPolicy.IMMEDIATE);
  }

  /**
   * @param policy when a full slot replaces a live entry by a closer handle
   */
  public RoutingTable(NodeHandle me, int max, byte base, PastryNode pn, RouteSetPolicy policy) {
    this.routeSetPolicy = policy;
    logger = pn.getEnvironment().getLogManager().getLogger(RoutingTable.class,null);
    this.pn = pn;
    idBaseBitLength = base;
    myNodeId = me.getNodeId();
    myNodeHandle = me;
    maxEntries = max;

    cols = 1 << idBaseBitLength;
    rows = Id.IdBitLength / idBaseBitLength;

    routingTable = new RouteSet[rows][cols];

    for (int i = 0; i < rows; i++) {
      int myCol = myNodeId.getDigit(i, idBaseBitLength);
      // insert this node at the appropriate column
      routingTable[i][myCol] = new RouteSet(maxEntries,i,myCol, pn, myNodeHandle, routeSetPolicy);
      routingTable[i][myCol].setRoutingTable(this);
    }
  }

  /**
   * return ths number of columns in the routing table
   *
   * @return number of columns
   */

  public int numColumns() {
    return routingTable[0].length;
  }

  /**
   * return the number of rows in the routing table
   *
   * @return number of rows
   */

  public short numRows() {
    return (short)routingTable.length;
  }

  /**
   * return the bit length of the base
   *
   * @return baseBitLength
   */

  public byte baseBitLength() {
    return idBaseBitLength;
  }

  /**
   * Determines an alternate hop numerically closer to the key than the one we
   * are at. This assumes that bestEntry did not produce a live nodeHandle that
   * matches the next digit of the key.
   *
   * @param key the key
   * @return a nodeHandle of a numerically closer node, relative to the key
   */

  public NodeHandle bestAlternateRoute(int minLiveness, Id key) {
    int diffDigit = myNodeId.indexOfMostSignificantDifferingDigit(key, idBaseBitLength);
    if (diffDigit < 0)
      return null;
    int keyDigit = key.getDigit(diffDigit, idBaseBitLength);
    int myDigit = myNodeId.getDigit(diffDigit, idBaseBitLength);
    IdDistance bestDistance = myNodeId.distance(key);
    NodeHandle alt = null;
    boolean finished = false;

    for (int i = 1; !finished; i++) {
      for (int j = 0; j < 2; j++) {
        int digit = (j == 0) ? (keyDigit + i) & (cols - 1)
            : (keyDigit + cols - i) & (cols - 1);

        RouteSet routeSet = getRouteSet(diffDigit, digit);
        for (int k = 0; routeSet != null && k < routeSet.size(); k++) {
          NodeHandle nodeHandle = routeSet.get(k);

          if (nodeHandle.getLiveness() <= minLiveness /* isAlive() */) {
            IdDistance nDist = nodeHandle.getNodeId().distance(key);

            if (bestDistance.compareTo(nDist) > 0) {
              bestDistance = nDist;
              alt = nodeHandle;
            }
          }
        }

        if (digit == myDigit)
          finished = true;
      }
    }

    return alt;
  }

  /**
   * Determines a set of alternate hops towards a given key.
   *
   * @param key the key
   * @param max the maximal number of alternate hops requested
   * @return a set of nodehandles, or null if no alternate hops exist
   */
  public NodeSet alternateRoutes(Id key, int max) {
    NodeSet set = new NodeSet();
    int diffDigit = myNodeId.indexOfMostSignificantDifferingDigit(key, idBaseBitLength);
    if (diffDigit < 0)
      return set;
    int keyDigit = key.getDigit(diffDigit, idBaseBitLength);
    int myDigit = myNodeId.getDigit(diffDigit, idBaseBitLength);
    IdDistance myDistance = myNodeId.distance(key);
    boolean finished = false;
    int count = 0;


    // this loop starts on the next hop's key, and moves out left and right until finished
    for (int i = 0; !finished; i++) {
      for (int j = 0; j < 2; j++) { // alternate left/right
        int digit = (j == 0) ?
              (keyDigit + i) & (cols - 1) // & (cols-1) effects the overflow, making cols => 0, so it makes the algorithm wrap around
            : (keyDigit + cols - i) & (cols - 1);

        RouteSet routeSet = getRouteSet(diffDigit, digit);
        for (int k = 0; routeSet != null && k < routeSet.size(); k++) {
          NodeHandle nodeHandle = routeSet.get(k);

          if (nodeHandle.getLiveness() < NodeHandle.LIVENESS_DEAD) {
            IdDistance nDist = nodeHandle.getNodeId().distance(key);

            if (myDistance.compareTo(nDist) > 0) {
              set.put(nodeHandle);
              count++;
            }

            if (count >= max) {
              return set;
            }
          }
        }

        if (digit == myDigit)
          finished = true;
      }
    }

    return set;
  }

  /**
   * More efficient implementation, but less accurate, doesn't include lower levels of rt.
   */
  public Iterator<NodeHandle> alternateRoutesIterator(final Id key) {
    final int diffDigit = myNodeId.indexOfMostSignificantDifferingDigit(key, idBaseBitLength);
    if (diffDigit < 0)
      return Collections.EMPTY_LIST.iterator(); // return an empty iterator
    final IdDistance myDistance = myNodeId.distance(key);

    return new Iterator<NodeHandle>() {
      int keyDigit = key.getDigit(diffDigit, idBaseBitLength);
      int myDigit = myNodeId.getDigit(diffDigit, idBaseBitLength);
      // the distance from keyDigit
      int i = 0;
      // alternates between 0 and 1
      int j = 1; // no need to alternate when i = 0
      int k = 0;
      NodeHandle next = null;
      RouteSet rs = null;
      int digit;
      {
        // initialize rs
        digit = (j == 0) ?
            (keyDigit + i) & (cols - 1) // & (cols-1) effects the overflow, making cols => 0, so it makes the algorithm wrap around
          : (keyDigit + cols - i) & (cols - 1);

        rs = getRouteSet(diffDigit, digit);
      }

      NodeHandle findNext() {

              // start, assume good initialized state
              if (rs != null && k < rs.size()) {
                NodeHandle nodeHandle = rs.get(k);

                if (nodeHandle.getLiveness() < NodeHandle.LIVENESS_DEAD) {
                  IdDistance nDist = nodeHandle.getNodeId().distance(key);

                  k++;
                  if (myDistance.compareTo(nDist) > 0) {
                    return nodeHandle;
                  } else {
                    return findNext();
                  }
                } else {
                  RoutingTable.this.remove(nodeHandle); // should only be called in the simulator, when liveness info isn't properly published
                }
              } else {
                k = 0;
                j++;
                if (j < 2) {
                  digit = (j == 0) ?
                      (keyDigit + i) & (cols - 1) // & (cols-1) effects the overflow, making cols => 0, so it makes the algorithm wrap around
                    : (keyDigit + cols - i) & (cols - 1);
                  if (digit == myDigit)
                    return null;
                  rs = getRouteSet(diffDigit, digit);
                  return findNext();
                } else {
                  i++;
                  j = 0;
                  int digit = (j == 0) ?
                      (keyDigit + i) & (cols - 1) // & (cols-1) effects the overflow, making cols => 0, so it makes the algorithm wrap around
                    : (keyDigit + cols - i) & (cols - 1);

                  rs = getRouteSet(diffDigit, digit);

                  k = 0;
                  return findNext();
                }
              }



        return null;
      }


      @Override
      public boolean hasNext() {
        if (next == null) next = findNext();
        return (next != null);
      }

      @Override
      public NodeHandle next() {
        if (hasNext()) { // make sure next != null
          NodeHandle temp = next;
          next = null;
          return temp;
        }
        return null; // is this what the iterator is supposed to do?  Maybe it's supposed to throw an exception
      }

      @Override
      public void remove() {
        throw new RuntimeException("Not implemented.");
      }
    };
  }


  /**
   * Gets the set of handles at a particular entry in the table.
   *
   * @param index the index of the digit in base <EM>2 <SUP>idBaseBitLength
   *          </SUP></EM>.<EM>0</EM> is the least significant.
   * @param digit ranges from <EM>0... 2 <SUP>idBaseBitLength - 1 </SUP></EM>.
   *          Selects which digit to use.
   *
   * @return a read-only set of possible handles located at that position in the
   *         routing table, or null if none are known
   */

  public RouteSet getRouteSet(int index, int digit) {
    RouteSet routeSet = routingTable[index][digit];

    return routeSet;
  }

  /**
   * Gets the set of handles that match at least one more digit of the key than
   * the local Id.
   *
   * @param key the key
   *
   * @return a read-only set of possible handles, or null if none are known
   */

  public RouteSet getBestEntry(Id key) {
    int diffDigit = myNodeId.indexOfMostSignificantDifferingDigit(key, idBaseBitLength);
    if (diffDigit < 0)
      return null;
    int digit = key.getDigit(diffDigit, idBaseBitLength);

    return routingTable[diffDigit][digit];
  }

  /**
   * Like getBestEntry, but creates an entry if none currently exists.
   *
   * @param key the key
   *
   * @return a read-only set of possible handles
   */

  private RouteSet makeBestEntry(Id key) {
    int diffDigit = myNodeId.indexOfMostSignificantDifferingDigit(key, idBaseBitLength);
    if (diffDigit < 0)
      return null;
    int digit = key.getDigit(diffDigit, idBaseBitLength);

    if (routingTable[diffDigit][digit] == null) {
      // allocate a RouteSet
      routingTable[diffDigit][digit] = new RouteSet(maxEntries,diffDigit,digit, pn, routeSetPolicy);
      routingTable[diffDigit][digit].setRoutingTable(this);
    }

    return routingTable[diffDigit][digit];
  }

  /**
   * @param admission decides which handles may enter the table; null admits every handle
   */
  public synchronized void setAdmission(@Nullable Predicate<NodeHandle> admission) {
    this.admission = admission;
  }

  /**
   * Puts a handle into the routing table.
   *
   * @param handle the handle to put.
   */

  public synchronized boolean put(NodeHandle handle) {
    assert pn.getEnvironment().getSelectorManager().isSelectorThread() : "the routing table is modified on the selector thread only";
    logger.trace("RT: put({})", handle);
    Id nodeId = handle.getNodeId();
    if (admission != null && !nodeId.equals(myNodeId) && !admission.test(handle)) return false;
    RouteSet routeSet = makeBestEntry(nodeId);

    if (routeSet != null) {
      return routeSet.put(handle);
    }

    return false;
  }

  public static final int TEST_FAIL_NO_PREFIX_MATCH = -1;
  public static final int TEST_FAIL_EXISTING_ARE_BETTER = 0;
  public static final int TEST_SUCCESS_BETTER_PROXIMITY = 1;
  public static final int TEST_SUCCESS_ENTRY_WAS_DEAD = 2;
  public static final int TEST_SUCCESS_AVAILABLE_SPACE = 3;
  public static final int TEST_SUCCESS_NO_ENTRIES = 4;

  public synchronized int test(NodeHandle handle) {
    // get the location in the RT
    Id key = handle.getNodeId();
    int diffDigit = myNodeId.indexOfMostSignificantDifferingDigit(key, idBaseBitLength);
    // it matches us
    if (diffDigit < 0) return TEST_FAIL_NO_PREFIX_MATCH;
    int digit = key.getDigit(diffDigit, idBaseBitLength);

    // there is no RouteSet for that entry
    if (routingTable[diffDigit][digit] == null) {
      return TEST_SUCCESS_NO_ENTRIES;
    }

    RouteSet routeSet = routingTable[diffDigit][digit];

    // the RouteSet for that entry is empty
    if (routeSet.size() == 0) return TEST_SUCCESS_NO_ENTRIES;

    // the RouteSet for that entry has room
    if (routeSet.size() < routeSet.capacity()) return TEST_SUCCESS_AVAILABLE_SPACE;

    int prox = pn.proximity(handle);
    if (prox == Integer.MAX_VALUE) return TEST_FAIL_EXISTING_ARE_BETTER;

    for (int i = 0; i < routeSet.size(); i++) {
      NodeHandle nodeHandle = routeSet.get(i);
      if (nodeHandle.getLiveness() >= NodeHandle.LIVENESS_DEAD) return TEST_SUCCESS_ENTRY_WAS_DEAD;
      if (pn.proximity(nodeHandle) > prox) return TEST_SUCCESS_BETTER_PROXIMITY;
    }
    return TEST_FAIL_EXISTING_ARE_BETTER;
  }

  /**
   * Get a row from the routing table.
   *
   * @param i which row
   * @return an array which is the ith row.
   */

  public RouteSet[] getRow(int i) {
    try {
      return routingTable[i];
    } catch (ArrayIndexOutOfBoundsException aioobe) {
      logger.atWarn().log(() -> "Warning, call to RoutingTable.getRow("+i+") max should be "+(routingTable.length-1));
      return null;
    }
  }

  /**
   * Removes a node id from the table.
   *
   * @param nodeHandle the node to remove.
   * @return the handle that was removed, or null if it did not exist.
   */

  public synchronized NodeHandle remove(NodeHandle nodeHandle) {
    assert pn.getEnvironment().getSelectorManager().isSelectorThread() : "the routing table is modified on the selector thread only";
    logger.trace("RT: remove({})", nodeHandle);
    RouteSet routeSet = getBestEntry(nodeHandle.getNodeId());

    if (routeSet == null)
      return null;

    return routeSet.remove(nodeHandle);
  }

  /**
   * Is called by each RouteSet in this table, as its NodeSetListener, whenever it has
   * changed.
   *
   * @param o the RouteSet
   * @param handle the handle that was added or removed
   * @param added true if the handle was added
   */

  public void nodeSetUpdate(Object o, NodeHandle handle, boolean added) {
    if (logger.isDebugEnabled()) {
      RouteSet routeSet = (RouteSet)o;
      if (added) {
        logger.debug("RT: added("+handle+")@("+routeSet.row+","+Id.tran[routeSet.col]+")");
      } else {
        logger.debug("RT: removed("+handle+")@("+routeSet.row+","+Id.tran[routeSet.col]+")");
      }
    }

    // pass the event to the listeners of this RoutingTable
    synchronized (listeners) {
      for (int i = 0; i < listeners.size(); i++) {
        ((NodeSetListener)listeners.get(i)).nodeSetUpdate(this,handle,added);
      }
    }
  }

  /**
   * produces a String representation of the routing table, showing the number
   * of node handles in each entry
   *
   */

  @Override
  public String toString() {
    String description = "routing table: \n";

    for (int i = routingTable.length - 1; i >= 0; i--) {
      for (int j = 0; j < routingTable[i].length; j++) {
        if (routingTable[i][j] != null)
          description += ("" + routingTable[i][j].size() + "\t");
        else
          description += ("" + 0 + "\t");
      }
      description += "\n";
    }

    return description;
  }

  public String printSelf() {
    String description = "routing table for "+this.myNodeId+"\n";

    // don't print the bottom rows, they are uninteresting

    // find depth to print
    int depthToPrint = 0;
    for (int i = 0; i < routingTable.length; i++) {
      int sum = 0;
      for (int j = 0; j < routingTable[i].length; j++) {
        if (routingTable[i][j] != null) sum++;
      }
      if (sum > 1) {
        depthToPrint = i;
        break;
      }
    }

    for (int i = routingTable.length - 1; i >= depthToPrint; i--) {
      for (int j = 0; j < routingTable[i].length; j++) {
        RouteSet routeSet = routingTable[i][j];
        NodeHandle nodeHandle = null;
        if (routingTable[i][j] != null) {
          nodeHandle = routeSet.get(0);
        }
        if (nodeHandle != null) {
          description += ("" + nodeHandle.getNodeId().toStringBare());
          if (nodeHandle.equals(myNodeHandle)) {
            description += "*";
          }
        } else {
          description += ("" + 0);
        }
        description+="\t";
      }
      description += "\n";
    }

    return description;
  }


  public int numEntries() {
    int count = 0;
    int maxr = numRows();
    int maxc = numColumns();
    for (int r = 0; r < maxr; r++) {
      for (int c = 0; c < maxc; c++) {
        RouteSet routeSet = routingTable[r][c];
        if (routeSet != null) {
          count+=routeSet.size();
        }
      }
    }
    return count;
  }

  public int numUniqueEntries() {
    HashSet<NodeHandle> set = new HashSet<NodeHandle>();
    int maxr = numRows();
    int maxc = numColumns();
    for (int r = 0; r < maxr; r++) {
      for (int c = 0; c < maxc; c++) {
        RouteSet routeSet = routingTable[r][c];
        if (routeSet != null) {
          for (int i = 0; i < routeSet.size(); i++) {
            set.add(routeSet.get(i));
          }
        }
      }
    }
    return set.size();
  }

  final ArrayList<NodeSetListener> listeners = new ArrayList<NodeSetListener>();

  @Override
  public void addNodeSetListener(NodeSetListener listener) {
    synchronized (listeners) {
      listeners.add(listener);
    }
  }

  @Override
  public void removeNodeSetListener(NodeSetListener listener) {
    synchronized (listeners) {
      listeners.remove(listener);
    }
  }

  /**
   *
   * Does not return self
   *
   * @return list of NodeHandle
   */
  public synchronized List<NodeHandle> asList() {
    List<NodeHandle> rtHandles = new ArrayList<NodeHandle>(numEntries());

    for (int r = 0; r < numRows(); r++) {
      RouteSet[] row = getRow(r);
      for (int c = 0; c < numColumns(); c++) {
        RouteSet entry = row[c];
        if (entry != null) {
          for (int i = 0; i < entry.size(); i++) {
            NodeHandle nodeHandle = entry.get(i);
            if (!nodeHandle.equals(pn.getLocalHandle())) {
              rtHandles.add(nodeHandle);
            }
          }
        }
      }
    }

    return rtHandles;
  }
}
