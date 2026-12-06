# FreePastry security: measures taken and planned

Status 2026-12-06, `master` at `c847ca40` (default and `-Pintegration` builds green).

Every change in this modernization of FreePastry is made by Claude, Anthropic's coding agent, working from written specifications and design documents ([SECURE-DESIGN.md](security/SECURE-DESIGN.md), the resilience roadmap, the 2026-11-05 security review). The aim is state-of-the-art dependencies, a current runtime and maximum security. Every fix comes with a test that fails on the code before it and passes after.

This page is the overview. The details, with commits, are in [SECURITY-HANDOFF.md](SECURITY-HANDOFF.md); the attack-by-attack status is in [security/ATTACK-COVERAGE.md](security/ATTACK-COVERAGE.md); the design and measured results of secure routing are in [security/SECURE-DESIGN.md](security/SECURE-DESIGN.md). A visual explanation of routing on the ring is in [pastry-ring.html](pastry-ring.html).

## Threat model

- **Plain mode** (`SocketPastryNodeFactory`) has no authentication or encryption and is for trusted networks only. It must not crash or exhaust memory on hostile input, but it trusts join answers and senders.
- **Certified mode** (`CertifiedSocketPastryNodeFactory`) is for untrusted networks: mutual TLS 1.3 on every socket and node ids bound to X.509 certificates issued by a CA. It is designed to keep working with a colluding minority of insiders (`f` = 0.2 as the measured target) and against outsiders who can reach any port.

## Measures taken

### Runtime, dependencies and build

- Java 25 LTS; Maven 3.10.0 through a wrapper with a pinned SHA-256 checksum; dependencies from Maven Central only.
- Current libraries: Bouncy Castle 1.86, SLF4J 2.0.20, JSpecify 1.0.1; tests on JUnit 6.1.3, jqwik 1.10.2, ArchUnit 1.5.1, Jazzer 0.30.0.
- Every build writes a CycloneDX SBOM per module; OSV-Scanner found no known vulnerabilities; `-Psecurity-scan` runs OWASP dependency-check.
- The compiler runs with `-Werror`: raw types, deprecated APIs, every Error Prone finding and, in `core` and `transport`, every NullAway finding fail the build.
- Java serialization is gone from the wire and from disk: every message has a typed raw serializer with bounds on the read side.

### Parsing and wire

- 63 Jazzer fuzz targets for the raw deserializers; every crash they found is fixed and kept as a regression seed.
- About 150 wire types are round-trip tested, including re-serialization after reading; socket-ring tests cover what the simulator cannot see.
- No remote input reaches an `Error` (a source-scan test forbids `new Error(` in main code); an exception on the selector thread drops the datagram or closes the socket instead of destroying the environment.
- Buffers grow with the bytes received instead of the size a peer announces; counts, offsets and fragment ids are bounded when read.

### Cryptography, transport and identity (certified mode)

- AES-256-GCM, SHA-256, HMAC-SHA256, RSA-OAEP with SHA-256, SHA256withRSA, PBKDF2-HMAC-SHA256 for password-encrypted key files; Bouncy Castle is not registered as a JVM-wide provider. The old RC4 transport is gone.
- TLS 1.3 only, client authentication required; the trust store holds only the CA. Node certificates carry basicConstraints, keyUsage and extendedKeyUsage and random 128-bit serials.
- The CA picks node ids with SecureRandom; a requester-chosen id needs an explicit operator flag. The CA tool keeps a 0600 issuance log and takes passwords from the console or the environment, never from the command line.
- A handle enters the routing table or leaf set only after that exact id, address and epoch presented the id's certificate over TLS; other handles are probed at their own address first. Probes are rate limited.
- Messages reach Pastry and applications only over a TLS connection from the authenticated previous hop; datagrams never do. Messages from a peer not yet verified wait in a small bounded queue.
- A joining node accepts a join answer only from an authenticated node, and every handle in it passes admission. Only a connection this node dialled proves an address; a claim never marks another node dead.
- PING and PONG carry a random nonce; leaf-set broadcasts and join messages that name another sender are refused.

### Routing (secure design P1, P4, P5)

- Hardened routing table: 3 handles per slot in certified mode, a random near-best next hop, replacement only with a margin and after a tenure, proximity as the median of the last 8 RTTs, unsolicited rows put only their sender.
- Secure lookups: the root signs a `RootReceipt` with its leaf set; the originator checks the signature, that the root is the closest id, and the leaf set's density. Dropped and misrouted lookups are detected in 99.4 % or more of the cases, with at most 0.7 % false alarms.
- A constrained routing table (Castro et al.) holds the malicious share at the share of malicious nodes; redundant routing over it brings secure lookups with an honest root to 0.99 or more at `f` = 0.2. A timed-out redundant lookup finishes with the verified receipts that arrived.

### Resource exhaustion (P2, P3)

- Accept, handshake and datagram token buckets per /24 or /64 prefix and global; a 10 s handshake deadline; a bounded TLS handshake executor.
- Separate pools for unauthenticated and established sockets; leaf-set and routing-table peers are pinned and never evicted.
- Per-peer and per-prefix message budgets with read pausing (TCP backpressure), per-peer memory shares and deadlines, a 64 MB big-message budget, bounded maintenance requests and receipt budgets.
- Identity, liveness and handle tables are bounded (LRU or weak maps); security log lines are rate limited.

### Applications

- **Past:** content-hash objects are verified on insert, cache and lookup; a response completes only the request sent to that node; nodes store only as a replica; leases are capped at 365 days and a refresh never restores from the trash.
- **Glacier:** owner-signed manifests (storage id derived from the owner's key and the name), random 64-bit request ids bound to the node asked, checked fragment ids, RSA owner keys of 2048 to 4096 bits, expiry at most 5 years ahead.
- **Scribe:** the source must be the authenticated previous hop; acknowledgements only for open subscribes; topics, children and pending subscribes are bounded.
- **PeerReview:** certificates are checked against the CA and the subject, a valid one is never replaced, stores are bounded.
- **File transfer:** sizes bounded by parameters, read timeouts, protocol errors close the socket.
- **Files on disk:** storage, parameters, histories and key stores are written 0600 in 0700 directories; a parameter file is read only when the caller names it.

### Message integrity and replay (P8)

- Opt-in end-to-end signatures (`SendOptions.signed()`, `SignedEnvelope`) with replay windows: an altered payload is dropped instead of delivered (0 of 600 altered lookups reached the application in the harness, against 99 without the envelope).

### How each measure is verified

- Red/green: the test fails on the code before the fix, for the right reason, then passes.
- An adversarial simulator harness (`rice.pastry.adversary`) measures lookup success, table capture and cost under dropping, misrouting, row poisoning, fast-ping and payload-modifying colluders, with and without churn.
- Property-based tests for protocol state machines (`JoinStateMachine`), ArchUnit rules for threading, and two full builds (default and `-Pintegration`) on the exact commit before it is pushed.

## Known limits (accepted for now)

- Plain mode trusts its network: use certified mode on untrusted networks.
- Liveness pings and network-info probes go over UDP in clear; an on-path observer can echo a ping.
- Authentication is of the previous hop, not of the originator of a routed message; applications that need the sender sign (P8).
- Anyone can refresh an object up to the lease cap; restricting refreshes to the owner needs signed content.
- A lookup whose root is itself a colluder cannot reach an honest root; the caller has to ask the replica set.
- There is no certificate revocation yet.
- The density test misses a colluder leaf set 5 times too sparse in about 1 to 2 % of cases.

## Planned

| Item | What it adds | State |
| --- | --- | --- |
| P6 Secure join and authenticated liveness | Join nonce, answers merged from several bootstraps, root-closeness and density checks, a secure lookup of the node's own id; liveness key exchange and HMAC pongs | Next on the critical path; `JoinStateMachine` is extracted for it |
| P7 Diversity and churn | Failure domains (certificate extension, config, IP prefix), domain-aware selection, id-space anomaly flags, partition detection and healing through the secure join, availability history | After P6 |
| P9 State machines | Lease state machine and property tests for route-set policy and budgets (the join machine is done) | After P6 |
| C6 Quorum lookups | Mutable Past lookups answered by a quorum instead of one node | Wave C, not yet designed |
| C7 Revocation | Certificate revocation, possibly short-lived certificates | Wave C, not yet designed |
| Wave E Privacy and metadata | Lookup-pattern inference, peer fingerprinting, cross-layer correlation | After wave D |
| P5 and P8 follow-ups | Neighbouring slots from receipt leaf sets, `f` = 0.4 and outage cells, N > 1000, a latency model; Past and Scribe adopting signed envelopes | Open |
| Test gaps | Certified-ring test of Past response binding, socket-ring test of Glacier's previous-hop check, Past answers to the source a message names | Open |
| Flaky tests | `JoinStateMachinePropertyTest` generator exhaustion, `ConstrainedRingTest.redundantCopiesReachTheRoot` timeout under load | Open |
