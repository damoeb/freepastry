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
/**
 * Root of the FreePastry API: the asynchronous types used throughout the code base.
 * <p>
 * The data path (processing, persistence, PAST, Glacier, Aggregation) returns
 * {@link java.util.concurrent.CompletableFuture}s, completed on the selector thread; {@link rice.Futures} holds the
 * rules that keep them there and the helpers (fan-out with {@link rice.Futures#collect} and
 * {@link rice.Futures#quorum}, one {@link rice.Outcome} per operation; selector timeouts; waiting off the
 * selector). The network APIs of pastry, transport, peerreview and filetransfer still take a
 * {@link rice.Continuation} and return a {@code Cancellable}; {@link rice.Futures#call} and
 * {@link rice.Futures#forward} cross between the two. {@link rice.Executable} is a task with a result that is run
 * off the selector thread by the {@link rice.environment.processing.Processor}, and {@link rice.Destructible} is
 * implemented by everything that must be released when a node or environment is destroyed.
 * <p>
 * Threading: futures and continuations are completed on the selector thread; never block inside their
 * callbacks.
 */
@NullMarked
package rice;

import org.jspecify.annotations.NullMarked;
