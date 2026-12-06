# Live streaming and text chat over SplitStream — design

Date: 2026-12-06. Status: draft for review, revision 2 (after an adversarial review of revision 1).

## Goal

A broadcaster streams live video and audio to many FreePastry peers with 2–5 s glass-to-glass latency, and everyone on the channel can talk in a real-time text chat (sub-second delivery over a wide-area network). Viewers watch through a server on localhost that their own peer runs: hls.js and Safari play it as LL-HLS, other HLS players (VLC) play it at ordinary HLS latency.

## Decisions

| Topic | Decision | Reason |
|---|---|---|
| Media format | CMAF (fragmented MP4) chunks of 0.5 s, fixed 2 s GOP; H.264 video, AAC-LC or Opus audio; AV1 possible later without changes here | the shared container of HLS, LL-HLS and DASH; a chunk is a natural publish unit |
| Latency target | 2–5 s | see the latency budget; RTP-style below 1 s does not fit a tree with no back-channel |
| Ingest | ffmpeg (or OBS feeding ffmpeg) pushes CMAF chunks to the source peer by HTTP PUT | FreePastry never decodes or remuxes media |
| Playback | each viewer peer serves LL-HLS on localhost | no player code to write |
| Chat | real-time text chat now; the envelope reserves kinds for voice and video calls later | |
| Chat history | none: members see messages from the moment they join | simplest; can be added later as a new envelope kind |
| Trust | the broadcaster owns the channel (channel id is the hash of the broadcaster's key); media is signed by the broadcaster, chat by its author; the broadcaster can mute and ban | no node can forge or alter media or chat; ordering of chat and protection against floods are not guaranteed (see Known limitations) |
| Placement | new Maven module `modules/live`, package `rice.p2p.live`, built on the public SplitStream and Scribe APIs | SplitStream and Scribe stay content-agnostic and unchanged |

## Background

Pastry, Scribe and SplitStream never look inside the payload. `Stripe.publish(byte[])` multicasts the bytes along one stripe's Scribe tree, and `SplitStreamClient.deliver(stripe, byte[])` gives them back. They provide no sequence numbers, timestamps, ordering, loss detection or content authenticity. The live layer adds what is missing as an envelope inside that payload.

Facts about the existing code this design relies on:

- A Scribe publish is routed to the topic's root. There, `Publisher.publishRequestReceived` asks `ScribePolicy.acceptPublishRequest(topic, claimedPublisher, content)` and, if it returns true, multicasts the same content unchanged down the tree (`Publisher.java:89-104`, `deliverAndPushDown`). The root cannot rewrite content through the API; it can only accept or refuse it. The root drops a publish for a topic it holds no state for, so the root must be subscribed.
- Any node may publish to any topic. Nodes forward a publish down the tree before the application sees it.
- `SplitStreamImpl` installs `SplitStreamScribePolicy` on the Scribe instance it owns, and a Scribe instance has one content deserializer. Chat therefore needs its own Scribe instance.
- Messages up to `pastry_socket_writer_max_msg_size` (20480 bytes) travel on the shared, prioritized connection. Larger messages, up to `pastry_socket_writer_max_big_msg_size` (4 MiB), are sent over a separate socket (`BigMessageSender`), with connection setup and different queueing. 20480 is a latency class, not a hard limit; this design keeps every message in the shared class.
- `rice.p2p.util.SecurityUtils` signs only with `SHA256withRSA`. This design uses the JDK's Ed25519 (`Signature.getInstance("Ed25519")`) directly.
- `p2p_splitStream_stripeBaseBitLength = 4` gives 16 stripes; `p2p_splitStream_policy_default_maximum_children = 24` caps the children a node takes across all stripes.

## Architecture

```
ffmpeg ──HTTP PUT CMAF──▶ IngestServer ─▶ LiveBroadcaster ─▶ SplitStream channel (16 stripes)
                                          rounds + erasure-code + sign

viewer peer: SplitStream deliver ─▶ ChunkAssembler ─▶ ChunkBuffer ─▶ LlHlsServer ─▶ player

chat: member ─publish─▶ chat-in root: ChatPolicy (verify, moderate, number) ─publish─▶ chat-out root ─▶ tree ─▶ ChatFeed ─▶ LlHlsServer /chat (SSE)
```

### Module

- `modules/live` depends on `modules/scribe` (Scribe and SplitStream) and `modules/core` (environment, parameters). Nothing outside `live` depends on it.
- Added to the root `pom.xml` `<modules>` list and to the `modules/all` aggregate. Test dependencies (JUnit 5, jqwik, Jazzer, ArchUnit) come from the root `dependencyManagement`.
- HTTP uses the JDK's `com.sun.net.httpserver`; signatures use the JDK's Ed25519; hashes the JDK's SHA-256. The module adds no third-party dependencies.
- HTTP code lives in `rice.p2p.live.http`. Everything else lives in `rice.p2p.live`.
- A runnable example goes in `modules/tutorials`, package `rice.tutorial.live`, with an HTML page in `html/rawtutorial/`.

### Units

| Unit | Responsibility | Depends on |
|---|---|---|
| `LiveEnvelope` | wire format, serialization, Ed25519 signing and verification | JDK |
| `ChannelKey` | derives the channel id (SHA-256 of the broadcaster's public key) and from it the SplitStream `ChannelId` and the chat topics `chat-in` and `chat-out` | core |
| `LiveConfig` | record read from `freepastry.params`, validated like `SplitStreamConfig` | core |
| `FreshnessGuard` | rejects envelopes whose wall clock is outside the freshness window and remembers (author, nonce) pairs inside it | none |
| `CmafBoxReader` | reads top-level box headers only: splits init segment (`ftyp`+`moov`) from chunks (`moof`+`mdat`), reads the `tfdt` base media decode time and whether the first sample is a sync sample | none |
| `IngestServer` | HTTP PUT endpoint on 127.0.0.1 for ffmpeg's output; hands init segment and chunks to `LiveBroadcaster` | `CmafBoxReader` |
| `ErasureCoder` | systematic Reed–Solomon over GF(2^8), k data pieces and n total; encodes one round into n pieces, decodes from any k | none |
| `LiveBroadcaster` | owns the broadcast session; splits a chunk into rounds, encodes, signs, publishes piece i of each round on stripe i | SplitStream, `ErasureCoder`, `LiveEnvelope` |
| `ChunkAssembler` | `SplitStreamClient` on the viewer, subscribed to all n stripes: verifies, groups pieces by (session, sequence, round), decodes each round after k pieces, abandons a chunk after the deadline | `ErasureCoder`, `LiveEnvelope`, `FreshnessGuard` |
| `ChunkBuffer` | sliding window of rebuilt chunks, the current init segment, and gaps | none |
| `LlHlsServer` | HTTP on 127.0.0.1: LL-HLS playlist, init segment, parts, segments, `/chat` Server-Sent Events, `POST /chat` | `ChunkBuffer`, `ChatFeed` |
| `ChatScribe` | a separate `ScribeImpl` with instance name `live-chat`, its own content type and deserializer, and `ChatPolicy` installed | Scribe |
| `ChatPolicy` | `ScribePolicy` of `ChatScribe`; at the `chat-in` root: verifies, applies moderation and rate limits, numbers the message, publishes it on `chat-out`, returns false; on `chat-out` accepts only `CHAT_SEQUENCED` and `MODERATION_LIST` | `ChatScribe`, `LiveEnvelope`, `FreshnessGuard` |
| `ChatFeed` | member side, subscribed to `chat-out`: verifies, orders, drops duplicates, applies moderation, delivers to listeners | `ChatScribe` |
| `LiveChannel` | public entry point: `broadcast(...)` for the source, `watch(...)` for viewers, `chat()` for sending and listening | all of the above |

## Media path

1. ffmpeg PUTs the init segment once and then each CMAF chunk as it is produced, to `http://127.0.0.1:<ingest port>/<ingest token>/…` (`-f hls -hls_segment_type fmp4 -method PUT`, or `-f dash -ldash 1 -streaming 1`), with a fixed GOP of 2 s and a 0.5 s fragment duration. The tutorial gives one tested command line.
2. `IngestServer` passes each body to `CmafBoxReader`, which identifies init segment or chunk, and for a chunk its `tfdt` time and keyframe flag. A body that is neither is answered with HTTP 400 and dropped.
3. On start, `LiveBroadcaster` creates a broadcast session: a random 16-byte session id and the session start time. Each chunk gets the next sequence number within the session, starting at 0. A keyframe chunk carries the current init segment in front of its media bytes (flag in the piece body), so a late joiner can start from any keyframe chunk.
4. The chunk (with any init segment) is cut into rounds of at most k × `p2p_live_max_piece_bytes` bytes. Each round is padded with zeros to a multiple of k and erasure-coded into k data pieces and n − k parity pieces. A typical 0.5 s chunk at 3 Mbit/s is one round; a keyframe chunk, often 3–8 times the average, takes several rounds. No chunk is ever rejected for its size; a chunk above `p2p_live_max_chunk_bytes` (a safety bound, 8 MiB) is rejected with HTTP 413.
5. Piece i of every round becomes a signed `MEDIA_PIECE` envelope and is published on stripe i. Every message stays below `pastry_socket_writer_max_msg_size`.
6. A viewer subscribes to all n stripes. Its `ChunkAssembler` checks each envelope: the channel id matches the hash of the author key, the author key is the channel owner, the signature is valid, `FreshnessGuard` accepts its wall clock, and the session is the current one (see Sessions). Anything else is dropped and counted.
7. Once k valid pieces of a round have arrived, the round is decoded. When every round of a chunk is decoded, the padding is removed using the chunk length and the chunk goes into `ChunkBuffer`. Later pieces of a complete round are ignored.
8. `LlHlsServer` publishes the chunk as an LL-HLS part (see Playlist).

### Sessions and sequence numbers

- A viewer adopts the first session whose pieces pass verification.
- It switches to a different session only if that session's signed start time is later than the current one's. A broadcaster restart therefore always produces a new session, and an attacker who replays pieces of an old session cannot make viewers switch back.
- Within a session, a piece whose sequence is older than the buffer window, or whose round is already complete, is dropped. A piece ahead of the expected sequence is accepted, because only the broadcaster can sign it. The skipped sequences become gaps once their deadline passes.
- A session switch clears the buffer, adds `#EXT-X-DISCONTINUITY` to the playlist, and waits for the first keyframe chunk with an init segment.

### Playlist

`LlHlsServer` writes one LL-HLS media playlist (RFC 8216bis):

- `#EXT-X-VERSION:9`, `#EXT-X-TARGETDURATION:2` (segment length equals the GOP), `#EXT-X-PART-INF:PART-TARGET=0.5`, `#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK=1.5,HOLD-BACK=6`.
- `#EXT-X-MAP` points to the current init segment; a new init segment gets a new `#EXT-X-MAP`.
- Each chunk is a part (`#EXT-X-PART:DURATION=…,URI=…`, `INDEPENDENT=YES` on keyframe chunks) with its own URI. Parts are grouped into segments at keyframe boundaries; each segment also has its own URI that serves the concatenated parts.
- `#EXT-X-PROGRAM-DATE-TIME` before each segment, from the broadcaster's signed wall clock of its first chunk. Chat clients use it to map media timestamps to the picture.
- `#EXT-X-PRELOAD-HINT:TYPE=PART,URI=…` names the next part. A request for it, or a playlist request with `_HLS_msn` and `_HLS_part` ahead of the live edge, blocks until the part exists or `p2p_live_chunk_deadline_ms` plus one part duration passes, then answers.
- A chunk abandoned at its deadline is listed as a part with `GAP=YES`; its URI answers 404. A segment containing any gap part gets `#EXT-X-GAP` and its URI answers 404.
- The playlist keeps `p2p_live_buffer_seconds` of segments. After `p2p_live_end_after_ms` without a new chunk, it gets `#EXT-X-ENDLIST`.

### Media failure handling

| Case | Handling |
|---|---|
| Parents fail in up to n − k (4) stripes | the chunk is still rebuilt from k pieces while Scribe repairs the affected trees. SplitStream makes it likely, not certain, that one node failure hits few stripes: a node is interior mainly in its primary stripe, but the children cap can push it into others. |
| Fewer than k pieces of some round of a chunk by the deadline (`p2p_live_chunk_deadline_ms` after the first piece of the chunk) | the chunk is abandoned and becomes a gap part |
| Late joiner | ignores chunks until the first keyframe chunk carrying an init segment, then starts at the live edge |
| Forged or altered piece | dropped by every receiver; Scribe forwards before the application checks, so each child checks again |
| Replayed piece of the current session | dropped as old or as a duplicate round |
| Replayed piece of an older session | dropped: older session start time, or outside the freshness window |
| Ingest stops | `#EXT-X-ENDLIST` after `p2p_live_end_after_ms` |

### Bandwidth

With bitrate b, erasure coding adds the factor n / k, so each stripe carries b / k and a viewer downloads b × n / k. At b = 3 Mbit/s, k = 12, n = 16, each stripe carries 0.25 Mbit/s and a viewer downloads 4 Mbit/s. A node forwards to at most `p2p_splitStream_policy_default_maximum_children` children in total, 24 by default, so its upload is at most 24 × 0.25 = 6 Mbit/s and on average about equal to its download. A peer with less upload must lower that parameter; this design does not adjust it automatically.

## Chat path

`ChatScribe` is a separate Scribe instance (`live-chat`) with two topics per channel, both derived by `ChannelKey`:

- `chat-in`: every member subscribes, so that whichever node is its root holds the topic state. Nothing is ever multicast on it.
- `chat-out`: every member subscribes and receives the numbered messages.

Steps:

1. A member creates a `CHAT` envelope: its text, the media time it is currently playing (0 if not watching), its wall clock and a random nonce, signed with its own key. It publishes it on `chat-in`. Scribe routes it to the `chat-in` root.
2. At the root, `ChatPolicy.acceptPublishRequest` checks the signature, `FreshnessGuard`, the moderation list and the per-author rate limit. If the message passes, the policy wraps it in a `CHAT_SEQUENCED` envelope (the root's epoch, the root's key, the next sequence number, the author's envelope as body), signs it with the root's node key, and publishes it on `chat-out`. It returns false in every case, so `chat-in` never multicasts. The `chat-out` publish runs from the policy callback; if Scribe holds a lock there, the policy hands the publish to the node's selector thread instead (the implementation plan verifies which).
3. The `chat-out` root accepts only `CHAT_SEQUENCED` and `MODERATION_LIST` envelopes with a valid outer signature and multicasts them.
4. A member's `ChatFeed` verifies the outer and the inner signature and the freshness of the inner envelope, drops duplicates by (author key, nonce), and delivers messages to listeners, among them the `/chat` SSE stream. The author's signature is the only proof of authorship; the root's signature only shows which node set the order.
5. A client chooses whether to show a message immediately or when its playback reaches the message's media time (mapped through `#EXT-X-PROGRAM-DATE-TIME`).

There is no history: a member sees messages numbered after it subscribed.

### Ordering

- Each sequencer term has an epoch. A node that becomes `chat-in` root (it receives a publish request and `ChatScribe.isRoot(chat-in)` is true) starts a term with epoch = highest epoch it has seen on `chat-out` + 1 and sequence 0.
- Members order messages by (epoch, root key, sequence) and deliver as soon as the next expected message is there, or after `p2p_live_chat_gap_wait_ms` if one is missing.
- A member drops messages of an epoch lower than the highest it has delivered.
- During a root change, two nodes can both believe they are `chat-in` root (`isRoot` is a local view of the leaf set) and number messages in the same epoch. Members then order both terms by root key; because each member delivers in real time, members may see the messages of the overlap in different orders. Outside such overlaps, all members see the same order. A member that sees two root keys in one epoch counts it in a metric.

### Moderation

- The broadcaster keeps a moderation list: entries of (target author key, action mute or ban, expiry wall clock).
- It publishes the complete list as a signed `MODERATION_LIST` envelope on `chat-in` whenever it changes and every `p2p_live_moderation_announce_ms` (30 s). The `chat-in` root forwards it on `chat-out` like a chat message.
- Every member and every root replaces its list with the newest valid list (by the list's wall clock). A new member or a new root therefore enforces bans within one announce interval; until then, messages from a banned author can get through.
- The root refuses messages from listed authors; members also hide them.

### Chat failure handling

| Case | Handling |
|---|---|
| Root of `chat-in` fails | Scribe makes another node root; it starts a new epoch (see Ordering) |
| Message lost during a root change | the sender's `ChatFeed` waits for its own message on `chat-out`; if it has not arrived within `p2p_live_chat_resend_ms`, it publishes the same signed envelope once more. Members drop the duplicate by (author key, nonce). |
| Replayed chat message | dropped by `FreshnessGuard`: outside the window, or (author, nonce) already seen |
| Missing sequence number | delivery continues after `p2p_live_chat_gap_wait_ms`; real-time beats completeness |
| Spam | per-author rate limit at the root (`p2p_live_chat_rate_per_author_per_s`); the broadcaster can mute and ban |

## Wire format

`LiveEnvelope` version 0, big-endian, carried as the SplitStream or Scribe payload:

| Field | Bytes | Notes |
|---|---|---|
| version | 1 | 0; an unknown version throws `IOException` |
| kind | 1 | 0 MEDIA_PIECE, 1 CHAT, 2 CHAT_SEQUENCED, 3 MODERATION_LIST; 4–15 reserved (voice and video calls, presence); an unknown kind is dropped, not an error |
| channel | 32 | SHA-256 of the broadcaster's Ed25519 public key |
| wall clock | 8 | signer's time in ms since the epoch; checked by `FreshnessGuard` |
| nonce | 8 | random per envelope |
| author key | 32 | Ed25519 public key of the signer |
| body length | 4 | checked against the kind's maximum before allocating |
| body | n | per kind, below |
| signature | 64 | Ed25519 over every preceding byte |

Fixed overhead: 150 bytes plus the body.

Bodies:

- `MEDIA_PIECE`: session id (16), session start in ms (8), sequence (8), media time in µs from `tfdt` (8), round (2), round count (2), piece index (1), k (1), n (1), chunk length before padding (4), flags (1: bit 0 keyframe, bit 1 init segment prepended), init segment length (4, 0 if none), piece bytes (at most `p2p_live_max_piece_bytes`).
- `CHAT`: author's media time in µs (8), UTF-8 text length (2), text (at most `p2p_live_chat_max_text_bytes`).
- `CHAT_SEQUENCED`: epoch (4), sequence (8), the complete signed `CHAT` envelope. The outer author key is the root's node key.
- `MODERATION_LIST`: entry count (2), entries of target key (32), action (1: 0 mute, 1 ban), expiry in ms (8). Signed by the broadcaster.

The receiver checks k ≤ n = stripe count, piece index < n, round < round count, and every length against the body size before using it.

### Erasure code

Systematic Reed–Solomon over GF(2^8) with the field polynomial 0x11D. The encoding matrix is a k × k identity on top of an (n − k) × k Cauchy matrix, so any k rows are invertible. Pieces 0 … k − 1 are the data; k … n − 1 the parity. n ≤ 255 holds for any stripe count SplitStream supports.

## Localhost HTTP

Both servers bind to 127.0.0.1 only and are off unless their port is set.

- Every request's `Host` header must be `127.0.0.1:<port>`, `localhost:<port>` or `[::1]:<port>`; otherwise the answer is 403. This blocks DNS rebinding.
- Every URL starts with a random 128-bit token: `/<ingest token>/…` for ingest, `/<viewer token>/…` for playback and chat. `LiveChannel` creates the tokens at start and returns the full URLs; the tutorial prints them. Tokens are compared in constant time. A wrong token answers 404.
- `IngestServer` accepts only PUT. `LlHlsServer` accepts GET and `POST /<viewer token>/chat` (body: UTF-8 text) for sending chat from a browser page.
- No CORS headers by default. `p2p_live_hls_cors_origin` allows exactly one origin, for a player page served elsewhere.

## Latency budget

Assumptions: 4,000 peers (about 3 hops per tree), 50 ms mean per overlay hop.

| Step | Media | Chat |
|---|---|---|
| encoder fragment | 0.5 s | — |
| publisher to stripe root (Pastry route) | ~0.15 s | to `chat-in` root ~0.15 s |
| root to viewer (tree) | ~0.15 s | `chat-in` root to `chat-out` root ~0.15 s, then tree ~0.15 s |
| wait for the slowest of k pieces | ~0.1–0.3 s | — |
| player hold-back (`PART-HOLD-BACK`) | 1.5 s | — |
| browser fetch from localhost | ~0.05 s | SSE push ~0 |
| **total, typical** | **~2.5–2.7 s** | **~0.45 s (0.3–0.75 s with 30–80 ms hops)** |

A late piece can add up to `p2p_live_chunk_deadline_ms` (1.5 s) to media, giving a worst case of about 4.2 s, within the 5 s target.

## Configuration

New entries in `modules/core/src/main/resources/freepastry.params`, read by `LiveConfig.fromParameters`:

| Parameter | Default | Validation |
|---|---|---|
| `p2p_live_erasure_k` | 12 | 1 ≤ k ≤ n |
| `p2p_live_erasure_n` | 16 | must equal 2^`p2p_splitStream_stripeBaseBitLength` |
| `p2p_live_max_piece_bytes` | 18000 | positive; a test checks that the largest piece serializes through Scribe and Pastry below `pastry_socket_writer_max_msg_size` |
| `p2p_live_max_chunk_bytes` | 8388608 | positive |
| `p2p_live_chunk_deadline_ms` | 1500 | positive |
| `p2p_live_buffer_seconds` | 30 | positive |
| `p2p_live_end_after_ms` | 10000 | positive |
| `p2p_live_freshness_ms` | 30000 | positive; peers' clocks must agree within this (NTP) |
| `p2p_live_ingest_port` | 0 | 0 means off |
| `p2p_live_hls_port` | 0 | 0 means off |
| `p2p_live_hls_cors_origin` | empty | empty, or one origin |
| `p2p_live_chat_max_text_bytes` | 1000 | positive |
| `p2p_live_chat_rate_per_author_per_s` | 1 | positive |
| `p2p_live_chat_resend_ms` | 2000 | positive |
| `p2p_live_chat_gap_wait_ms` | 500 | non-negative |
| `p2p_live_moderation_announce_ms` | 30000 | positive |

## Testing

| Level | Covers |
|---|---|
| Unit (JUnit 5) | envelope round-trip and rejection of each malformed field; Reed–Solomon decodes from every 12-of-16 subset (1820 cases) and across several rounds; signature rejection for wrong key, wrong channel, altered byte; `FreshnessGuard` window and nonce; session switching and replay of an older session; `CmafBoxReader` on fixtures produced by ffmpeg, including VBR keyframe chunks several times the average size; `LiveConfig` validation; playlist text for normal, gap, new init segment, discontinuity and end; Host header, token and CORS checks |
| Size (JUnit 5) | a `MEDIA_PIECE` with the largest piece, wrapped in a real Scribe publish message and Pastry route message, serializes below `pastry_socket_writer_max_msg_size` |
| Property (jqwik) | any loss of at most n − k pieces per round rebuilds the chunk byte for byte; with a single sequencer, every member delivers the same chat order for any interleaving of arrivals |
| Fuzz (Jazzer) | `LiveEnvelope` and `CmafBoxReader` never crash or allocate beyond the configured limits on arbitrary input |
| Simulation (DirectPastry, as in `StripeTest`) | fixed seed; `EuclideanNetwork` with distances scaled to a mean of 50 ms per hop; 200 nodes, one broadcaster at 3 Mbit/s, 60 s warm-up. Churn: 10 % of the other nodes killed at random times over 30 s. Pass: at every surviving viewer, at least 99 % of chunks published from 10 s after the last kill onward are rebuilt within the deadline, and the median end-to-end delay up to the buffer is below 1.5 s. Chat: killing the `chat-in` root loses no message that was resent, delivers no duplicate, and gives all members the same order outside the overlap. A forging node's pieces and chat messages are never delivered. |
| Architecture (ArchUnit) | `rice.p2p.live` does not depend on `rice.p2p.live.http` |
| Conformance | the playlist from a 60 s run passes Apple's `mediastreamvalidator`; a headless browser test plays it with hls.js |
| Manual end to end | ffmpeg test pattern to a source peer, three viewer peers on one machine; hls.js and Safari play with under 5 s delay, VLC plays; chat round-trip visible; steps in the tutorial |

## Known limitations

- **Malicious chat sequencer:** the `chat-in` root is whichever node is closest to the topic id. It can drop, delay or reorder chat messages, or start fake epochs. It cannot forge or alter them.
- **Floods:** any node can publish junk to a stripe or to `chat-out`. Nodes forward before verifying, so junk costs bandwidth along the tree until receivers drop it. Rate limiting at a stripe root would need a change to `SplitStreamScribePolicy`, which is out of scope.
- **Clocks:** freshness checks assume peers' clocks agree within `p2p_live_freshness_ms`.
- **Keys:** the channel id is the broadcaster's key. There is no key rotation or revocation; a new key is a new channel.
- **Upload:** a peer's forwarding load is bounded only by the children cap, which the operator sets.

## Out of scope

- Voice and video group calls (envelope kinds reserved).
- Chat history and presence or typing indicators (envelope kinds reserved).
- Transcoding to several quality levels (adaptive bitrate) and remuxing SRT or RTMP.
- DRM, encryption, and access control for private channels.
- Changes to Pastry, Scribe or SplitStream.
