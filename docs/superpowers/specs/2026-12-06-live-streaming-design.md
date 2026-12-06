# Live streaming and text chat over SplitStream — design

Date: 2026-12-06. Status: draft for review, revision 3 (after two adversarial reviews).

## Goal

Two kinds of channel on a FreePastry overlay:

- **Hosted channel:** a host streams live video and audio to many peers with 2–5 s glass-to-glass latency, and everyone on the channel can chat in real time (sub-second over a wide-area network). The host has authority: it orders the chat and can mute and ban. Viewers watch through a server on localhost that their own peer runs: hls.js and Safari play it as LL-HLS, other HLS players (VLC) at ordinary HLS latency.
- **Room:** a chat-only group with no authority. Anyone who knows the room name can join and post. Order is agreed without a coordinator, moderation is each member's own.

## Decisions

| Topic | Decision | Reason |
|---|---|---|
| Channel types | hosted channel (media and chat, host has authority) and room (chat only, no authority) | a broadcast needs an authority; a group chat must work without one |
| Media format | CMAF (fragmented MP4) with muxed audio and video, fragments of about 0.5 s, fixed 2 s GOP; H.264 video, AAC-LC or Opus audio; AV1 possible later | the shared container of HLS, LL-HLS and DASH; a fragment is a natural publish unit |
| Latency target | 2–5 s | see the latency budget |
| Ingest | ffmpeg streams one fragmented MP4 to the host's peer in a single chunked HTTP PUT | FreePastry never decodes or remuxes media |
| Playback | each viewer peer serves LL-HLS on localhost | no player code to write |
| Hosted chat | members send chat to the host's peer; the host checks, numbers, signs and multicasts it | one order for everyone; nobody but the host can inject or reorder |
| Room chat | each author signs and multicasts; members order by Lamport clock; proof-of-work stamps against floods; blocking is local | no authority exists to order or moderate |
| Chat history | none: members see messages from the moment they join | simplest; can be added later as a new envelope kind |
| Trust | a hosted channel's id is the hash of the host's key; media and the chat order are signed by the host, each chat text by its author | no node can forge or alter media or chat; see Known limitations for what remains |
| Placement | new Maven module `modules/live`, package `rice.p2p.live`, built on the public SplitStream, Scribe and Pastry endpoint APIs | SplitStream and Scribe stay content-agnostic and unchanged |
| Calls, presence | envelope kinds reserved; not specified here | |

## Background

Pastry, Scribe and SplitStream never look inside the payload. `Stripe.publish(byte[])` multicasts the bytes along one stripe's Scribe tree, and `SplitStreamClient.deliver(stripe, byte[])` gives them back. They provide no sequence numbers, timestamps, ordering, loss detection or content authenticity. The live layer adds what is missing as an envelope inside that payload.

Facts about the existing code this design relies on (verified in two reviews):

- A Scribe publish is routed to the topic's root. Intermediate nodes pass it on (`ScribeImpl.forward` intercepts only anycasts; `ScribePolicy.intermediateNode` returns void and cannot drop). At the root, `Publisher.publishRequestReceived` asks `ScribePolicy.acceptPublishRequest(topic, claimedPublisher, content)` and, if it returns true, multicasts the same content unchanged down the tree (`Publisher.java:89-104`). The root cannot rewrite content, only accept or refuse it, and it drops a publish for a topic it holds no state for. The policy call runs on the selector thread without a lock.
- So a policy that verifies content at the root keeps invalid content out of a tree entirely. Nodes below the root forward before their application sees a message.
- Any node may publish to any topic.
- `SplitStreamImpl` installs `SplitStreamScribePolicy` on the Scribe instance it owns, and a Scribe instance has one content deserializer. Chat uses its own `ScribeImpl` instance, whose policy receives the topic and can treat topics differently. Media stripes cannot get a verifying policy without changing SplitStream.
- Messages up to `pastry_socket_writer_max_msg_size` (20480 bytes) travel on the shared, prioritized connection, queued up to `pastry_socket_writer_max_queue_length` (30) per socket. Larger messages, up to 4 MiB, go over a separate socket (`BigMessageSender`). 20480 is a latency class, not a hard limit; this design keeps every message in the shared class.
- `rice.p2p.util.SecurityUtils` signs only with `SHA256withRSA`. This design uses the JDK's Ed25519 directly.
- `p2p_splitStream_stripeBaseBitLength = 4` gives 16 stripes. `SplitStreamConfig` only requires it to be positive. `p2p_splitStream_policy_default_maximum_children = 24` caps the children a node takes across all stripes.
- A Pastry `Id` has 160 bits.

## Architecture

```
HOSTED CHANNEL
ffmpeg ──chunked PUT, fMP4──▶ IngestServer ─▶ LiveBroadcaster ─▶ SplitStream channel (16 stripes)
                                              rounds, erasure code, sign, pace

viewer: SplitStream deliver ─▶ ChunkAssembler ─▶ ChunkBuffer ─▶ LlHlsServer ─▶ player

chat:   member ──Pastry route to host node id──▶ HostChatDesk (verify, moderate, number, sign)
          ──publish──▶ chat-out root (policy: owner signature only) ─▶ tree ─▶ ChatFeed ─▶ /chat (SSE)

ROOM
member ──publish──▶ room root (policy: signature, stamp, freshness) ─▶ tree ─▶ RoomFeed (Lamport order) ─▶ /chat (SSE)
```

### Module

- `modules/live` depends on `modules/scribe` (Scribe and SplitStream) and `modules/core` (environment, parameters, Pastry common API). Nothing outside `live` depends on it.
- Added to the root `pom.xml` `<modules>` list and to the `modules/all` aggregate. Test dependencies (JUnit 5, jqwik, Jazzer, ArchUnit) come from the root `dependencyManagement`.
- HTTP uses the JDK's `com.sun.net.httpserver` with a virtual-thread executor (`Executors.newVirtualThreadPerTaskExecutor()`), so blocking playlist reloads do not stall other requests. Signatures use the JDK's Ed25519, hashes the JDK's SHA-256. No third-party dependencies.
- HTTP code lives in `rice.p2p.live.http`. Everything else lives in `rice.p2p.live`.
- A runnable example goes in `modules/tutorials`, package `rice.tutorial.live`, with an HTML page in `html/rawtutorial/`.

### Units

| Unit | Responsibility | Depends on |
|---|---|---|
| `LiveEnvelope` | wire format, serialization, Ed25519 signing and verification | JDK |
| `ChannelKey` | hosted: channel id = SHA-256 of the host's public key; room: room id = SHA-256 of `"room:"` + UTF-8 room name. Derives Pastry ids by taking the first 160 bits: the SplitStream `ChannelId`, and the chat topic = first 160 bits of SHA-256(`"chat:"` + channel or room id) | core |
| `LiveConfig` | record read from `freepastry.params`, validated like `SplitStreamConfig` | core |
| `FreshnessGuard` | rejects envelopes whose wall clock is outside the freshness window and remembers (author, nonce) pairs inside it; reads time from the environment's `TimeSource`, so simulations with virtual time work | core |
| `WorkStamp` | creates and checks proof-of-work stamps | JDK |
| `CmafBoxReader` | streaming parser over the ingest body: reads `ftyp` and `moov` (track ids, handler types, timescales from `trak/mdia/{hdlr,mdhd}`) as the init segment, then each `moof`+`mdat` pair as one fragment, reading `moof/traf/{tfhd,tfdt,trun}` for the video track's decode time and first-sample sync flag. Nesting depth at most 4, every box size checked against the bytes left and against `p2p_live_max_chunk_bytes` | none |
| `IngestServer` | HTTP PUT endpoint on 127.0.0.1; feeds the request body to `CmafBoxReader` as it arrives and hands init segment and fragments to `LiveBroadcaster` | `CmafBoxReader` |
| `ErasureCoder` | systematic Reed–Solomon over GF(2^8), k data pieces and n total; encodes one round into n pieces, decodes from any k | none |
| `LiveBroadcaster` | owns the broadcast session; splits a chunk into rounds, encodes, signs, publishes piece i of each round on stripe i, paces rounds | SplitStream, `ErasureCoder`, `LiveEnvelope` |
| `ChunkAssembler` | `SplitStreamClient` on the viewer, subscribed to all n stripes: verifies, groups pieces by (session, sequence, round), decodes each round after k pieces, abandons a chunk after the deadline | `ErasureCoder`, `LiveEnvelope`, `FreshnessGuard` |
| `ChunkBuffer` | sliding window of rebuilt chunks, the current init segment, and gaps | none |
| `LlHlsServer` | HTTP on 127.0.0.1: LL-HLS playlist, init segment, parts, segments, `/chat` Server-Sent Events, `POST /chat` | `ChunkBuffer`, `ChatFeed`, `RoomFeed` |
| `ChatScribe` | a separate `ScribeImpl` with instance name `live-chat`, its own content type and deserializer, and `ChatPolicy` installed | Scribe |
| `ChatPolicy` | `ScribePolicy` of `ChatScribe`, applied at the root of a chat topic: for a hosted channel, accepts only `CHAT_SEQUENCED` signed by the channel owner; for a room, accepts only `ROOM_MESSAGE` with a valid signature, stamp and freshness | `LiveEnvelope`, `WorkStamp`, `FreshnessGuard` |
| `HostChatDesk` | Pastry `Application` (endpoint instance `live-chat-desk`) on every node; on the host it takes routed `CHAT` envelopes, checks and numbers them, and publishes `CHAT_SEQUENCED` on the chat topic; on any other node it drops them | Pastry endpoint, `ChatScribe` |
| `ChatFeed` | hosted-channel member: subscribed to the chat topic, verifies, delivers in sequence order, sends own messages to the host and resends once | `ChatScribe`, Pastry endpoint |
| `RoomFeed` | room member: subscribed to the room topic, verifies, orders by Lamport clock, applies the local block list | `ChatScribe` |
| `LiveChannel` | public entry point: `host(...)` and `watch(...)` for hosted channels, `joinRoom(name)` for rooms, `chat()` for sending and listening | all of the above |

## Media path (hosted channels)

1. ffmpeg writes one fragmented MP4 stream with audio and video muxed, and uploads it in a single chunked PUT to `http://127.0.0.1:<ingest port>/<ingest token>/live`. Shape of the command (the first task of the implementation plan verifies and fixes the exact flags): `ffmpeg … -g <2 s of frames> -f mp4 -movflags cmaf+empty_moov+default_base_moof+frag_keyframe -frag_duration 500000 - | curl -T - http://…`.
2. `IngestServer` feeds the body to `CmafBoxReader` as it arrives. The first `ftyp`+`moov` is the init segment; each following `moof`+`mdat` pair is a chunk with the video track's `tfdt` time, its duration and its keyframe flag. A stream that does not parse, or has no video track, is answered with HTTP 400 and closed. Exactly one ingest stream per channel; a second PUT while one is open gets 409.
3. On start, `LiveBroadcaster` creates a broadcast session: a random 16-byte session id and the session start time. Each chunk gets the next sequence number within the session, starting at 0. A keyframe chunk carries the current init segment in front of its media bytes, so a late joiner can start from any keyframe chunk.
4. The chunk (with any init segment) is cut into rounds of at most k × `p2p_live_max_piece_bytes` bytes. Each round is padded with zeros to a multiple of k and erasure-coded into k data pieces and n − k parity pieces. A typical 0.5 s chunk at 3 Mbit/s is one round; a keyframe chunk, often 3–8 times the average, takes several rounds. A chunk above `p2p_live_max_chunk_bytes` (8 MiB) ends the ingest stream with an error.
5. Piece i of every round becomes a signed `MEDIA_PIECE` envelope and is published on stripe i. Successive rounds of one chunk are sent `p2p_live_round_pacing_ms` (40 ms) apart, so a keyframe burst does not overrun the 30-message socket queues; a 7-round keyframe chunk takes 240 ms to send.
6. A viewer subscribes to all n stripes. Its `ChunkAssembler` checks each envelope: the channel id matches the hash of the author key, the signature is valid, `FreshnessGuard` accepts its wall clock, and the session is the current one (see Sessions). Anything else is dropped and counted.
7. Once k valid pieces of a round have arrived, the round is decoded. When every round of a chunk is decoded, the padding is removed using the chunk length and the chunk goes into `ChunkBuffer`. Later pieces of a complete round are ignored.
8. `LlHlsServer` publishes the chunk as an LL-HLS part (see Playlist).

### Sessions and sequence numbers

- A viewer adopts the first session whose pieces pass verification.
- It switches to a different session only if that session's signed start time is later than the current one's. A host restart therefore always produces a new session, and replayed pieces of an old session cannot make viewers switch back.
- Within a session, a piece whose sequence is older than the buffer window, or whose round is already complete, is dropped. A piece ahead of the expected sequence is accepted, because only the host can sign it. The skipped sequences become gaps once their deadline passes.
- A session switch clears the buffer, adds `#EXT-X-DISCONTINUITY`, and waits for the first keyframe chunk with an init segment.

### Playlist

`LlHlsServer` writes one LL-HLS media playlist (RFC 8216bis):

- `#EXT-X-VERSION:9`.
- `#EXT-X-TARGETDURATION` = `p2p_live_gop_ms` rounded up to whole seconds (2). A segment longer than that is logged as an ingest fault.
- `#EXT-X-PART-INF:PART-TARGET` = `p2p_live_part_target_ms` (600 ms). ffmpeg cuts fragments at frame boundaries, so a 0.5 s fragment at 25 fps lasts 0.52 s; the target leaves room for that. A chunk longer than the target is logged as an ingest fault.
- `#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK=<3 × part target>,HOLD-BACK=<3 × target duration>` (1.8 s and 6 s).
- `#EXT-X-MEDIA-SEQUENCE` and `#EXT-X-DISCONTINUITY-SEQUENCE` advance as segments leave the window.
- `#EXT-X-MAP` points to the current init segment; a new init segment gets a new `#EXT-X-MAP`.
- Each chunk is a part (`#EXT-X-PART:DURATION=…,URI=…`, `INDEPENDENT=YES` on keyframe chunks) with its own URI. Parts are grouped into segments at keyframe boundaries; each segment also has its own URI that serves the concatenated parts.
- `#EXT-X-PROGRAM-DATE-TIME` before each segment, from the host's signed wall clock of its first chunk. Chat clients use it to map media times to the picture.
- `#EXT-X-PRELOAD-HINT:TYPE=PART,URI=…` names the next part. A request for it, or a playlist request with `_HLS_msn` and `_HLS_part` ahead of the live edge, blocks until the part exists or `p2p_live_chunk_deadline_ms` plus one part target passes.
- A chunk abandoned at its deadline cannot be decoded, and neither can the chunks after it up to the next keyframe, because they reference it. All of them are listed as parts with `GAP=YES`, and their URIs answer 404. A segment containing any gap part gets `#EXT-X-GAP` and its URI answers 404.
- The playlist keeps `p2p_live_buffer_seconds` of segments. After `p2p_live_end_after_ms` without a new chunk, it gets `#EXT-X-ENDLIST`.

### Media failure handling

| Case | Handling |
|---|---|
| Parents fail in up to n − k (4) stripes | the chunk is still rebuilt from k pieces while Scribe repairs the affected trees. SplitStream makes it likely, not certain, that one node failure hits few stripes: a node is interior mainly in its primary stripe, but the children cap can push it into others. |
| Fewer than k pieces of some round by the deadline (`p2p_live_chunk_deadline_ms` after the first piece of the chunk) | the chunk is abandoned; it and the rest of its GOP become gap parts |
| Late joiner | ignores chunks until the first keyframe chunk carrying an init segment, then starts at the live edge |
| Forged or altered piece | dropped by every receiver; stripes have no verifying policy, so a forged piece crosses the tree before it is dropped (see Known limitations) |
| Replayed piece of the current session | dropped as old or as a duplicate round |
| Replayed piece of an older session | dropped: older session start time, or outside the freshness window |
| Ingest stops | `#EXT-X-ENDLIST` after `p2p_live_end_after_ms` |

### Bandwidth

With bitrate b, erasure coding adds the factor n / k, so each stripe carries b / k and a viewer downloads b × n / k. At b = 3 Mbit/s, k = 12, n = 16, each stripe carries 0.25 Mbit/s and a viewer downloads 4 Mbit/s. A node forwards to at most `p2p_splitStream_policy_default_maximum_children` children in total, 24 by default, so its upload is at most 24 × 0.25 = 6 Mbit/s and on average about equal to its download. A peer with less upload must lower that parameter; this design does not adjust it automatically.

## Hosted chat

The host's node id is announced in every `MEDIA_PIECE`, so every viewer knows where to send chat. Chat starts working for a member once it has received one valid piece.

1. A member creates a `CHAT` envelope: its text, the media time it is currently playing, its wall clock, a random nonce and, if the host requires one, a work stamp; signed with the member's own key. `ChatFeed` routes it through the `live-chat-desk` endpoint to the host's node id.
2. Pastry delivers it at the node closest to that id. If that node is not the host (the host has left), `HostChatDesk` drops it.
3. The host's `HostChatDesk` checks the signature, `FreshnessGuard`, the work stamp if required, its ban and mute list, the per-author rate limit and the channel-wide rate limit. It drops duplicates by (author key, nonce). A message that passes gets the next chat sequence number of the current session and is wrapped in a `CHAT_SEQUENCED` envelope signed with the host key, then published on the channel's chat topic.
4. The chat topic's root (`ChatPolicy`) multicasts only `CHAT_SEQUENCED` envelopes whose author key hashes to the channel id and whose signature is valid. Forged chat never enters the tree.
5. A member's `ChatFeed` verifies the outer and inner signatures, drops sequences it has seen, and delivers in sequence order. If a sequence number is missing, it waits `p2p_live_chat_gap_wait_ms` and then delivers on; real-time beats completeness. The text goes to listeners, among them the `/chat` SSE stream.
6. If a member's own message has not come back within `p2p_live_chat_resend_ms`, it sends the same signed envelope once more; the host drops it if it was already sequenced.
7. A client chooses whether to show a message immediately or when its playback reaches the message's media time (mapped through `#EXT-X-PROGRAM-DATE-TIME`).

Moderation happens only at the host: it keeps a ban and mute list of author keys with expiry times and refuses their messages. Members need no moderation state. A banned user can come back with a new key (see Known limitations); the host can raise the cost of that by requiring work stamps (`p2p_live_host_chat_stamp_bits`), and caps total chat volume with `p2p_live_host_chat_rate_per_s`.

## Rooms

A room has no host and no media. Its id is the hash of its name, so anyone who knows the name can join.

1. A member creates a `ROOM_MESSAGE` envelope: room id, its own message counter (1, 2, 3, … per author key), a Lamport clock (the highest clock it has seen in the room plus one), a work stamp, its wall clock, a random nonce and the text; signed with its own key. It publishes it on the room's chat topic.
2. The topic's root (`ChatPolicy`) multicasts it only if the signature, the work stamp (`p2p_live_room_stamp_bits` leading zero bits) and the freshness check pass. Junk without valid work never enters the tree.
3. A member's `RoomFeed` verifies again, drops duplicates by (author key, counter), and inserts the message in the order (Lamport clock, author key). A late message is placed where it belongs, so replies always follow what they answer and all members reach the same order once every message has arrived. In the first few hundred milliseconds two members can briefly see different orders.
4. A gap in an author's counter tells the member that a message of that author is missing; the client may show a marker.
5. Each member keeps a local block list of author keys and hides their messages. Shared, signed block lists are reserved for later.

## Wire format

`LiveEnvelope` version 0, big-endian, carried as the SplitStream, Scribe or Pastry payload:

| Field | Bytes | Notes |
|---|---|---|
| version | 1 | 0; an unknown version throws `IOException` |
| kind | 1 | 0 MEDIA_PIECE, 1 CHAT, 2 CHAT_SEQUENCED, 3 ROOM_MESSAGE; 4–15 reserved (calls, presence, history, shared block lists); an unknown kind is dropped, not an error |
| channel | 32 | hosted: SHA-256 of the host's public key; room: room id |
| wall clock | 8 | signer's time in ms since the epoch; checked by `FreshnessGuard` |
| nonce | 8 | random per envelope |
| author key | 32 | Ed25519 public key of the signer |
| body length | 4 | checked against the kind's maximum before allocating |
| body | n | per kind, below |
| signature | 64 | Ed25519 over every preceding byte |

Fixed overhead: 150 bytes plus the body.

Bodies:

- `MEDIA_PIECE` (76 bytes plus piece): session id (16), session start in ms (8), host node id (20), sequence (8), media time in µs (8), duration in µs (4), round (2), round count (2), piece index (1), k (1), n (1), chunk length before padding (4), flags (1: bit 0 keyframe, bit 1 init segment prepended), piece bytes (at most `p2p_live_max_piece_bytes`). The init segment length is the first 4 bytes of the decoded chunk when bit 1 is set.
- `CHAT`: author's media time in µs (8), work stamp (8, 0 if not required), UTF-8 text length (2), text (at most `p2p_live_chat_max_text_bytes`).
- `CHAT_SEQUENCED`: session id (16), sequence (8), the complete signed `CHAT` envelope. Signed by the host key.
- `ROOM_MESSAGE`: author counter (8), Lamport clock (8), work stamp (8), UTF-8 text length (2), text.

The receiver checks k ≤ n = stripe count, piece index < n, round < round count, and every length against the body size before using it.

### Work stamp

The stamp is an 8-byte value chosen by the author so that SHA-256 over the envelope bytes before the signature (with the stamp in place) starts with at least the required number of zero bits. 20 bits take about a million hashes, a fraction of a second on a laptop; checking takes one hash. The signature is made after the stamp is found.

### Erasure code

Systematic Reed–Solomon over GF(2^8) with the field polynomial 0x11D. The encoding matrix is a k × k identity on top of an (n − k) × k Cauchy matrix, so any k rows are invertible. Pieces 0 … k − 1 are the data; k … n − 1 the parity. The 1-byte n and piece index and GF(2^8) need n ≤ 255; `LiveConfig` therefore refuses a stripe count above 128 (`p2p_splitStream_stripeBaseBitLength` ≤ 7).

## Localhost HTTP

Both servers bind to 127.0.0.1 only and are off unless their port is set.

- Every request's `Host` header must be `127.0.0.1:<port>`, `localhost:<port>` or `[::1]:<port>`; otherwise the answer is 403. This blocks DNS rebinding.
- Every URL starts with a random 128-bit token: `/<ingest token>/…` for ingest, `/<viewer token>/…` for playback and chat. `LiveChannel` creates the tokens at start and returns the full URLs; the tutorial prints them. Tokens are compared in constant time. A wrong token answers 404.
- `IngestServer` accepts only PUT. `LlHlsServer` accepts GET and `POST /<viewer token>/chat` (body: UTF-8 text) for sending chat from a browser page.
- `/chat` sends each message as one SSE event whose `data` line is a JSON object (author key, text, times); JSON escaping removes newlines from the text. A page must insert the text as text (`textContent`), never as HTML.
- No CORS headers by default. `p2p_live_hls_cors_origin` allows exactly one origin, for a player page served elsewhere.
- A browser opens at most 6 HTTP/1.1 connections per origin; the player needs about 3 (blocking playlist, part, chat stream), which fits.

## Latency budget

Assumptions: 4,000 peers (about 3 hops per tree or route), 50 ms mean per overlay hop.

| Step | Media | Hosted chat | Room chat |
|---|---|---|---|
| encoder fragment | 0.5 s | — | — |
| author or publisher to the next stage (Pastry route) | to stripe root ~0.15 s | to host ~0.15 s | to topic root ~0.15 s |
| next stage to the chat topic root | — | ~0.15 s | — |
| root to member (tree) | ~0.15 s | ~0.15 s | ~0.15 s |
| wait for the slowest of k pieces | ~0.1–0.3 s | — | — |
| player hold-back (`PART-HOLD-BACK`) | 1.8 s | — | — |
| browser fetch from localhost | ~0.05 s | SSE push ~0 | SSE push ~0 |
| **total, typical** | **~2.8–3.0 s** | **~0.45 s (0.3–0.75 s at 30–80 ms per hop)** | **~0.3 s (0.2–0.5 s)** |

A late piece can add up to `p2p_live_chunk_deadline_ms` (1.5 s) to media, and pacing adds up to about 0.25 s to a keyframe chunk, giving a worst case of about 4.7 s, within the 5 s target. Creating a room work stamp adds its compute time on the sender.

## Configuration

New entries in `modules/core/src/main/resources/freepastry.params`, read by `LiveConfig.fromParameters`:

| Parameter | Default | Validation |
|---|---|---|
| `p2p_live_erasure_k` | 12 | 1 ≤ k ≤ n |
| `p2p_live_erasure_n` | 16 | must equal 2^`p2p_splitStream_stripeBaseBitLength`, at most 128 |
| `p2p_live_max_piece_bytes` | 18000 | positive; a test checks that the largest piece serializes through Scribe and Pastry below `pastry_socket_writer_max_msg_size` |
| `p2p_live_max_chunk_bytes` | 8388608 | positive |
| `p2p_live_round_pacing_ms` | 40 | non-negative |
| `p2p_live_gop_ms` | 2000 | positive |
| `p2p_live_part_target_ms` | 600 | positive, at most `p2p_live_gop_ms` |
| `p2p_live_chunk_deadline_ms` | 1500 | positive |
| `p2p_live_buffer_seconds` | 30 | positive |
| `p2p_live_end_after_ms` | 10000 | positive |
| `p2p_live_freshness_ms` | 30000 | positive; peers' clocks must agree within this (NTP) |
| `p2p_live_ingest_port` | 0 | 0 means off |
| `p2p_live_hls_port` | 0 | 0 means off |
| `p2p_live_hls_cors_origin` | empty | empty, or one origin |
| `p2p_live_chat_max_text_bytes` | 1000 | positive |
| `p2p_live_chat_resend_ms` | 2000 | positive |
| `p2p_live_chat_gap_wait_ms` | 500 | non-negative |
| `p2p_live_host_chat_rate_per_author_per_s` | 1 | positive |
| `p2p_live_host_chat_rate_per_s` | 50 | positive |
| `p2p_live_host_chat_stamp_bits` | 0 | 0 (off) to 32 |
| `p2p_live_room_stamp_bits` | 20 | 0 to 32 |

## Testing

| Level | Covers |
|---|---|
| Spike (first plan task) | run the ingest ffmpeg command against a capture server; record the real box sequence, fragment durations at 25 and 30 fps and keyframe chunk sizes; keep the capture as a test fixture |
| Unit (JUnit 5) | envelope round-trip and rejection of each malformed field; Reed–Solomon decodes from every 12-of-16 subset (1820 cases) and across several rounds; signature rejection for wrong key, wrong channel, altered byte; `FreshnessGuard` with a virtual clock; work stamp creation and rejection; session switching and replay of an older session; `CmafBoxReader` on the captured fixture fed in arbitrary slices, including keyframe chunks several times the average size; `LiveConfig` validation; playlist text for normal, gap to the next keyframe, new init segment, discontinuity, window sliding and end; Host header, token, CORS and SSE escaping |
| Size (JUnit 5) | a `MEDIA_PIECE` with the largest piece, wrapped in a real Scribe publish message and Pastry route message, serializes below `pastry_socket_writer_max_msg_size` |
| Property (jqwik) | any loss of at most n − k pieces per round rebuilds the chunk byte for byte; hosted chat: every member delivers the same order for any interleaving of arrivals; rooms: once all messages have arrived, every member has the same order whatever the arrival order |
| Fuzz (Jazzer) | `LiveEnvelope` and `CmafBoxReader` never crash or allocate beyond the configured limits on arbitrary input |
| Simulation (DirectPastry, as in `StripeTest`) | fixed seed; `EuclideanNetwork` with distances scaled to a mean of 50 ms per hop; 200 nodes, one host at 3 Mbit/s, 60 s warm-up; churn: 10 % of the other nodes killed at random times over 30 s. Measures: share of chunks rebuilt within the deadline at each surviving viewer from 10 s after the last kill; chat delivery and order; forged pieces and chat never delivered; a forged `CHAT_SEQUENCED` and an unstamped `ROOM_MESSAGE` refused at the root. A calibration run without churn sets the pass thresholds, with slack, before they are fixed in the test; the target is at least 99 % of chunks. |
| Integration (real sockets) | 20 nodes over loopback sockets in one JVM, a recorded 3 Mbit/s stream with large keyframe chunks: no message dropped for a full socket queue, all chunks rebuilt. DirectPastry models neither bandwidth nor queues, so only this test covers bursts. |
| Architecture (ArchUnit) | `rice.p2p.live` does not depend on `rice.p2p.live.http` |
| Conformance | the playlist from a 60 s run passes Apple's `mediastreamvalidator` without part or segment duration errors; a headless browser test plays it with hls.js |
| Manual end to end | ffmpeg test pattern to a host peer, three viewer peers on one machine; hls.js and Safari play with under 5 s delay, VLC plays; hosted chat and a room round-trip visibly; steps in the tutorial |

## Known limitations

- **Media floods:** any node can publish junk on a stripe. Stripes have no verifying policy, so junk crosses the stripe tree before viewers drop it. A verifying policy on stripes needs a change to `SplitStreamScribePolicy`, which is out of scope.
- **Host keys and bans:** keys are free, so a banned or muted member can return under a new key. Work stamps and the channel-wide rate limit raise the cost; real admission control (for example host-signed membership tokens) is out of scope.
- **Room roots:** the root of a room's topic can drop or delay messages. It cannot forge or alter them. Publishing on two topics with different roots would remove this and is left for later.
- **Room floods:** a determined attacker with enough compute can still post, at the stamp's cost per message.
- **Host availability:** hosted chat works only while the host is online, which is also when the stream runs.
- **Clocks:** freshness checks assume peers' clocks agree within `p2p_live_freshness_ms`.
- **Keys:** a hosted channel's id is the host's key. There is no key rotation or revocation; a new key is a new channel.
- **Upload:** a peer's forwarding load is bounded only by the children cap, which the operator sets.

## Out of scope

- Voice and video group calls, presence, chat history, shared block lists (envelope kinds reserved).
- Streams in rooms.
- Transcoding to several quality levels (adaptive bitrate) and remuxing SRT or RTMP.
- Browser peers (a separate spec: browsers as leaves served by Java peers).
- DRM, encryption, and access control for private channels.
- Changes to Pastry, Scribe or SplitStream.
