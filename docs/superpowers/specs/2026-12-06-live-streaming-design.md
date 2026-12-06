# Live streaming and text chat over SplitStream — design

Date: 2026-12-06. Status: draft for review.

## Goal

A broadcaster streams live video and audio to many FreePastry peers with 2–5 s glass-to-glass latency, and everyone on the channel can talk in a real-time text chat (about 200–500 ms over a wide-area network). Viewers watch in any standard player (hls.js, Safari, VLC) through a server on localhost that their own peer runs.

## Decisions

| Topic | Decision | Reason |
|---|---|---|
| Media format | CMAF (fragmented MP4) chunks of about 0.5 s; H.264 video, AAC-LC or Opus audio; AV1 possible later without changes here | the shared container of HLS, LL-HLS and DASH; a chunk is a natural publish unit |
| Latency target | 2–5 s | reachable with chunked CMAF over a 16-way tree about 3 hops deep; RTP-style below 1 s does not fit a tree with no back-channel |
| Ingest | ffmpeg (or OBS feeding ffmpeg) pushes CMAF chunks to the source peer by HTTP PUT | FreePastry never decodes or remuxes media |
| Playback | each viewer peer serves LL-HLS on localhost | no player code to write |
| Chat | real-time text chat now; the envelope reserves kinds for voice and video calls later | |
| Chat history | none: members see messages from the moment they join | simplest; can be added later as a new envelope kind |
| Trust | the broadcaster owns the channel (channel id is the hash of the broadcaster's key); media is signed by the broadcaster, chat by its author; the broadcaster can mute and ban | safe on an open overlay |
| Placement | new Maven module `modules/live`, package `rice.p2p.live`, built on the public SplitStream and Scribe APIs | SplitStream stays content-agnostic and its wire format stays unchanged |

## Background

Pastry, Scribe and SplitStream never look inside the payload. `Stripe.publish(byte[])` multicasts the bytes along one stripe's Scribe tree, and `SplitStreamClient.deliver(stripe, byte[])` gives them back. They provide no sequence numbers, timestamps, ordering, loss detection or content authenticity. A normal message holds at most 20 KB (`pastry_socket_writer_max_msg_size`). The live layer adds what is missing as an envelope inside that payload.

## Architecture

```
ffmpeg ──HTTP PUT CMAF──▶ IngestServer ─▶ LiveBroadcaster ─▶ SplitStream channel (16 stripes)
                                              sign + erasure-code

viewer peer: SplitStream deliver ─▶ ChunkAssembler ─▶ ChunkBuffer ─▶ LlHlsServer ─▶ player

chat: member ─▶ Scribe topic chat:<channel> ─▶ root ChatSequencer ─▶ tree ─▶ ChatFeed ─▶ LlHlsServer /chat (SSE)
```

### Module

- `modules/live` depends on `modules/scribe` (Scribe and SplitStream) and `modules/core` (`SecurityUtils`, parameters). Nothing outside `live` depends on it.
- Added to the root `pom.xml` `<modules>` list and to the `modules/all` aggregate.
- HTTP uses the JDK's `com.sun.net.httpserver`, so the module adds no third-party dependencies. Signatures use the JDK's Ed25519.
- HTTP code lives in `rice.p2p.live.http`. Everything else lives in `rice.p2p.live`.
- A runnable example goes in `modules/tutorials`, package `rice.tutorial.live`, with an HTML page in `html/rawtutorial/`.

### Units

| Unit | Responsibility | Depends on |
|---|---|---|
| `LiveEnvelope` | wire format, serialization, signing and verification | JDK Ed25519 |
| `ChannelKey` | derives the channel id (SHA-256 of the broadcaster's public key) and the SplitStream `ChannelId` and chat `Topic` from it | core |
| `LiveConfig` | record read from `freepastry.params`, validated like `SplitStreamConfig` | core |
| `CmafBoxReader` | reads top-level box headers only: splits init segment (`ftyp`+`moov`) from chunks (`moof`+`mdat`), reads `tfdt` base media decode time and the sample flags of the first sample (keyframe or not) | none |
| `IngestServer` | HTTP PUT endpoint on 127.0.0.1 for ffmpeg's output; hands init segment and chunks to `LiveBroadcaster` | `CmafBoxReader` |
| `ErasureCoder` | systematic Reed–Solomon over GF(256), k data pieces and n total; encodes a chunk into n pieces, decodes from any k | none |
| `LiveBroadcaster` | assigns sequence numbers, encodes, signs, publishes piece i on stripe i | SplitStream, `ErasureCoder`, `LiveEnvelope` |
| `ChunkAssembler` | `SplitStreamClient` on the viewer: verifies, groups pieces by sequence, decodes after k, abandons a sequence after the deadline | `ErasureCoder`, `LiveEnvelope` |
| `ChunkBuffer` | sliding window of rebuilt chunks and the current init segment | none |
| `LlHlsServer` | HTTP on 127.0.0.1: LL-HLS media playlist, init segment, chunk bytes, `/chat` Server-Sent Events | `ChunkBuffer`, `ChatFeed` |
| `ChatSequencer` | runs at whichever node is the chat topic's Scribe root: verifies, applies moderation and rate limits, assigns (epoch, sequence), multicasts | Scribe |
| `ChatFeed` | member side: verifies, orders by (epoch, sequence), drops duplicates, applies moderation, delivers to listeners | Scribe |
| `LiveChannel` | public entry point: `broadcast(...)` for the source, `watch(...)` for viewers, `chat()` for sending and listening | all of the above |

## Media path

1. ffmpeg PUTs the init segment once and then each CMAF chunk as it is produced (`-f hls -hls_segment_type fmp4 -method PUT`, or `-f dash -ldash 1 -streaming 1`). The tutorial gives one tested command line.
2. `IngestServer` passes each body to `CmafBoxReader`, which identifies init segment or chunk, and for a chunk its `tfdt` time and keyframe flag. A body that is neither is answered with HTTP 400 and dropped.
3. `LiveBroadcaster` gives each chunk the next sequence number. For a keyframe chunk it prepends the current init segment (flag set in the piece body), so a late joiner can start from any keyframe chunk.
4. `ErasureCoder` splits the chunk into k=12 data pieces, padded to equal length, and adds 4 parity pieces. If one piece would exceed `p2p_live_max_body_size`, the chunk is rejected and logged; the operator must lower ffmpeg's chunk duration or bitrate.
5. Each piece becomes a signed `MEDIA_PIECE` envelope and is published on stripe i (piece index = stripe index).
6. A viewer's `ChunkAssembler` verifies each envelope: channel id matches the author key's hash, author key is the channel owner, signature valid. Invalid envelopes are dropped and counted.
7. Once k valid pieces of one sequence have arrived, the chunk is decoded and put into `ChunkBuffer`. Later pieces of that sequence are ignored.
8. `LlHlsServer` lists each chunk as an LL-HLS partial segment (`#EXT-X-PART`), groups parts into segments at keyframe boundaries, and supports blocking playlist reload (`_HLS_msn`, `_HLS_part`) so the player waits for the next part instead of polling.

### Media failure handling

| Case | Handling |
|---|---|
| Parent fails in up to n−k (4) stripes | no visible effect: k pieces still arrive while Scribe repairs the affected trees |
| Fewer than k pieces of a sequence by the deadline (`p2p_live_chunk_deadline_ms` after the first piece) | the sequence is abandoned; the playlist marks that part as a gap (`#EXT-X-GAP` on the segment, `GAP=YES` on the part) and the player continues |
| Late joiner | ignores chunks until the first keyframe chunk carrying an init segment, then starts at the live edge |
| Forged or altered piece | dropped by every receiver that checks it; Scribe forwards before the application sees the message, so children check again |
| Ingest stops | after `p2p_live_end_after_ms` without a new chunk, the playlist gets `#EXT-X-ENDLIST` |
| Sequence numbers far ahead of the buffer (more than `buffer_seconds` worth) | treated as a broadcaster restart: buffer cleared, wait for the next keyframe chunk |

## Chat path

1. A member creates a `CHAT` envelope with its text and the media timestamp it is currently playing (0 if not watching), signs it with its own key, and calls Scribe `publish` on the topic `chat:<channel>`. Scribe routes it to the topic's root.
2. The root's `ChatSequencer` verifies the signature, drops messages from muted or banned authors, applies the per-author rate limit, and wraps the message in an outer `CHAT` envelope that carries the current epoch and next sequence number, signed by the root's own key. It multicasts that down the tree.
3. A member's `ChatFeed` verifies the outer and inner signatures, delivers messages in (epoch, sequence) order, drops duplicates, and passes them to listeners, among them the `/chat` SSE stream. The author's signature is the only proof of authorship. The root's signature only shows which node assigned the order.
4. `MODERATION` envelopes (mute or ban an author key for a duration) are signed by the broadcaster and sequenced like chat. Every member keeps the moderation list for the session and applies it as well. A root that has just taken over learns the list from the moderation messages it has received as a member.
5. A client chooses whether to show a message immediately or when its own playback reaches the message's media timestamp.

There is no history: a member that subscribes sees messages sequenced after it joined.

### Chat failure handling

| Case | Handling |
|---|---|
| Root fails | Scribe makes another node root. The new root starts a new epoch: the highest epoch it has seen plus one, sequence from 0. Members order by (epoch, sequence). |
| Message lost during root change | the sender's `ChatFeed` waits for its own message to come back down the tree; if it has not within `p2p_live_chat_resend_ms`, it resends once with the same signed inner envelope, and members drop the duplicate by (author key, author wall-clock time) |
| Delivery gap within an epoch (sequence jumps) | delivered anyway after `p2p_live_chat_gap_wait_ms`; real-time beats completeness |
| Spam | per-author rate limit at the root (`p2p_live_chat_rate_per_author_per_s`); the broadcaster can mute and ban |
| Malicious root (drops, reorders, or sends different orders to different subtrees) | not handled; Scribe has no defence against a malicious root. Forgery is still impossible because of author signatures. Listed as a known limitation. |

## Wire format

`LiveEnvelope` version 0, big-endian, carried as the SplitStream or Scribe payload:

| Field | Bytes | Notes |
|---|---|---|
| version | 1 | 0; an unknown version throws `IOException` |
| kind | 1 | 0 MEDIA_PIECE, 1 CHAT, 2 MODERATION; 3–15 reserved (voice and video calls, presence); an unknown kind is dropped, not an error |
| channel | 32 | SHA-256 of the broadcaster's Ed25519 public key |
| epoch | 4 | chat epoch; 0 for media and for an unsequenced chat message |
| sequence | 8 | chunk number or chat sequence; 0 for an unsequenced chat message |
| timestamp | 8 | media: `tfdt` time in microseconds; chat: author's media timestamp in microseconds |
| author key | 32 | Ed25519 public key of the signer |
| body length | 4 | checked against `p2p_live_max_body_size` before allocating |
| body | n | per kind, below |
| signature | 64 | Ed25519 over every preceding byte |

Bodies:

- `MEDIA_PIECE`: piece index (1), k (1), n (1), chunk length before padding (4), flags (1: bit 0 keyframe, bit 1 init segment prepended), init segment length (4, 0 if none), piece bytes.
- `CHAT`, unsequenced (from the author): author wall-clock time in ms (8), UTF-8 text length (2), text (at most `p2p_live_chat_max_text_bytes`).
- `CHAT`, sequenced (from the root): the complete signed unsequenced envelope.
- `MODERATION`: action (1: 0 mute, 1 ban, 2 lift), target key (32), duration in seconds (4, 0 for the session).

The receiver checks k ≤ n ≤ stripe count, piece index < n, and lengths against the body size before using any of them.

## Configuration

New entries in `modules/core/src/main/resources/freepastry.params`, read by `LiveConfig.fromParameters`:

| Parameter | Default | Validation |
|---|---|---|
| `p2p_live_erasure_k` | 12 | 1 ≤ k ≤ n |
| `p2p_live_erasure_n` | 16 | must equal 2^`p2p_splitStream_stripeBaseBitLength` |
| `p2p_live_max_body_size` | 18432 | positive, below `pastry_socket_writer_max_msg_size` minus envelope overhead |
| `p2p_live_chunk_deadline_ms` | 1500 | positive |
| `p2p_live_buffer_seconds` | 30 | positive |
| `p2p_live_end_after_ms` | 10000 | positive |
| `p2p_live_ingest_port` | 0 | 0 means off; binds to 127.0.0.1 only |
| `p2p_live_hls_port` | 0 | 0 means off; binds to 127.0.0.1 only |
| `p2p_live_chat_max_text_bytes` | 1000 | positive |
| `p2p_live_chat_rate_per_author_per_s` | 1 | positive |
| `p2p_live_chat_resend_ms` | 2000 | positive |
| `p2p_live_chat_gap_wait_ms` | 500 | non-negative |

Sizing check: 3 Mbit/s at 0.5 s chunks is about 190 KB per chunk, so about 16 KB per piece at k=12, under the 18 KB body limit. Higher bitrates need shorter chunks.

## Testing

| Level | Covers |
|---|---|
| Unit (JUnit 5) | envelope round-trip and rejection of each malformed field; Reed–Solomon decodes from every 12-of-16 subset; signature rejection for wrong key, wrong channel, altered byte; `CmafBoxReader` on fixtures produced by ffmpeg; `LiveConfig` validation; LL-HLS playlist text for normal, gap and end cases |
| Property (jqwik) | any loss of at most n−k pieces rebuilds the chunk byte for byte; for any interleaving of delivered chat messages, every member delivers the same order |
| Fuzz (Jazzer) | `LiveEnvelope` and `CmafBoxReader` never crash or allocate beyond the configured limits on arbitrary input |
| Simulation (DirectPastry, as in `StripeTest`) | 200 nodes, one broadcaster: killing 10 % of nodes during the broadcast still rebuilds at least 99 % of chunks at every surviving viewer; killing the chat root keeps one order with no duplicates on all members; a forging node's pieces and chat messages are never delivered |
| Architecture (ArchUnit) | `rice.p2p.splitstream` and `rice.p2p.scribe` do not depend on `rice.p2p.live`; `rice.p2p.live` does not depend on `rice.p2p.live.http` |
| Manual end to end | ffmpeg test pattern to a source peer, three viewer peers on one machine, hls.js plays with under 5 s delay, chat round-trip visible; steps in the tutorial |

## Out of scope

- Voice and video group calls (envelope kinds reserved).
- Chat history and presence or typing indicators (envelope kinds reserved).
- Defence against a malicious chat root.
- Transcoding to several quality levels (adaptive bitrate) and remuxing SRT or RTMP.
- DRM, encryption, and access control for private channels.
- Changes to Pastry, Scribe or SplitStream.
