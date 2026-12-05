# Secure overlay design: secure routing, budgets and the adversarial harness

Status: **approved 2026-11-27** (decisions below). Read against `java25-upgrade` at `83d66fb6`; branches `q4-wb-overlay` (B1, B10) and `q4-wb-runtime` (B6, B7, B9) are in flight and not yet in the main checkout, so this design assumes they land first and does not repeat their work.

Covers roadmap items D1 (secure routing), C1–C3 (budgets), the parts of C4 (secure join) and C5 (authenticated liveness) that touch them, plus the four additions decided on 2026-11-27: adversarial harness and metrics, diversity and churn, message integrity and replay, implementation hygiene. Out of scope: privacy and metadata (wave E), PeerReview deployment (D3), certified NAT (D4), revocation (C7, referenced only where it interacts).

Conventions: file references are relative to `modules/<module>/src/main/java/` unless they start with `modules/` or `docs/`. **Unsure:** marks a claim I could not verify in the code or that rests on my memory of the literature. Sizes: **S** < 300 changed lines incl. tests, **M** 300–1000, **L** 1000–2500, **XL** more.

## Decisions (user, 2026-11-27)

- **Start:** P0 (harness and baseline), P0b (SBOM, dependency scanning, jqwik spike) and P2 (socket budgets) now; P2 after wave B runtime is merged (done 2026-11-27).
- **Q2 secure routing:** (b) opt-in per lookup; join, constrained-table maintenance and replica-set lookups always secure.
- **Q3 signatures:** (c) the existing RSA-2048 node keys now, Ed25519 together with the short-lived certificates of C7.
- **Q4 failure domain:** (b) CA-asserted certificate extension, config override, IP-prefix fallback.
- **Q12 acceptance (2026-12-04, after P5):** secure lookups must succeed ≥ 0.99 at `f ≤ 0.2` for lookups whose true root is honest (`secureLookupSuccessHonestRoot`). A malicious root that drops the lookup is not reachable by any routing; Past covers it with redundant replica-set lookups (B3/C6).
- **Other questions:** the recommendations stand until the user says otherwise: Q1 (b), Q5 (a), Q6 (b), Q7 (a after spike, else c), Q8 (c), Q9 (a), Q10 (a), Q11 (b), Q13 (c), Q14 (a), Q15 (a).

## 1. Goals and non-goals

### Goals

1. A yardstick first: an adversarial harness in the direct simulator that produces the section-9 metrics (delivery ratio, lookup success, routing-table and leaf-set diversity, convergence and recovery time, resource amplification) with fixed seeds, so every later phase is a red/green change against a recorded baseline.
2. In certified mode, with a malicious certified minority of fraction `f` (target: `f ≤ 0.2`, stretch `0.25`), a lookup that asks for it reaches the correct root (or the correct replica set) with high probability, even when the colluders sit close to the victim in RTT and drop or misroute messages.
3. No remote party can exhaust a node's sockets, handshake CPU, receive memory, selector time or maintenance work in a way that evicts or starves honest *established* state (leaf set, routing table, open TLS peers with traffic).
4. A joining node cannot be captured by one malicious bootstrap or root; liveness and RTT cannot be forged by an on-path peer.
5. Peer selection spreads over failure domains (AS, operator, site); the node notices id-space anomalies and ring partitions; churn does not let an attacker rotate itself into slots.
6. Applications can opt into end-to-end authenticity and replay protection for routed messages; this shares one signing service with the root receipts of secure routing.
7. Hygiene: the build reports vulnerable dependencies; the join and leaf-set protocols get explicit state machines with property-based tests.

### Non-goals

- A malicious majority, or a malicious CA (accepted risks, `docs/presentation/source/slides/risks.html`).
- Plain mode security: plain mode must only "not crash" (ROADMAP.md header). Budgets (part 3) apply to both modes because they are about crashes and starvation; secure routing, secure join and HMAC liveness are certified-mode features (plain mode keeps today's behaviour unless a param turns them on).
- Wire compatibility with old releases (not required, SECURITY-HANDOFF.md "How to work").
- Privacy (lookup inference, fingerprinting): wave E.
- Byzantine-fault-tolerant storage semantics for Past beyond quorum/signed reads (C6 stays its own item; this design only provides redundant routing to the replica set that C6 and B3 will use).

## 2. Threat model

| Actor | Capabilities | Not able to |
| --- | --- | --- |
| **Outsider** (no certificate) | Reach any node's TCP and UDP ports from many IPv4 /24s and IPv6 /64s; open connections, start TLS handshakes, send datagrams (liveness pings, network-info probes) with spoofed source addresses for UDP; be on-path for some links | Finish a mutual-TLS handshake (`SSLTransportLayer.CLIENT_AUTH_REQUIRED`, `pastry/.../socket/CertifiedSocketPastryNodeFactory.java:113-115`); get a message above the identity layer (`BindStrategy.acceptsMessage`, ARCHITECTURE.md "Trust model"); enter a routing table or leaf set |
| **Malicious certified insider** (fraction `f` of nodes, colluding) | Everything an outsider can, plus: complete TLS; be admitted to tables; forward, drop, delay, misroute, or modify messages it relays; answer join requests, leaf-set and route-row requests with chosen (real, colluding) handles; answer pings quickly from hosts placed near victims; come and go (churn) at will; act as a bootstrap | Choose its node id (CA assigns ids with SecureRandom, ROADMAP B6); claim another node's id at its own address (admission per (id, address, epoch), SECURITY-HANDOFF.md `6db04059`); forge another node's signature |
| **On-path attacker** (outsider or insider on a link) | Observe and echo UDP ping nonces, so forge PONGs for a route it sits on (SECURITY-HANDOFF.md "On-path liveness spoofing"); delay packets | Read or change TLS traffic |
| **Out of scope** | Malicious majority; compromised CA key; certificates of caught insiders stay valid until C7 | |

Assumptions: node ids are uniformly random over the 160-bit space (CA); clocks are loosely synchronised (needed only for replay windows, part 6, with a tolerance of minutes); the CA can add certificate extensions (part 5).

Why routing is the weak point today: with `pastry_rtMax = 1` (`modules/core/src/main/resources/freepastry.params:10`) each slot holds one handle, and a full slot is replaced only by a handle with a strictly lower proximity (`pastry/.../routing/RouteSet.java:175-188`); PNS fills slots by RTT (`pastry/.../pns/ProximityNeighborSelectionApplication.java:467` `getNearest`), and `MinRTTProximityProvider` keeps the minimum RTT ever seen (`transport/.../proximity/MinRTTProximityProvider.java:155`). Colluders placed near the victim therefore win slots well above their share `f`. A routed message is acknowledged hop by hop only (`pastry/.../standard/StandardRouter.java:197-220`), and `RapidRerouter` reroutes only on transport failure or suspicion (`pastry/.../standard/RapidRerouter.java:86-101`), so a hop that accepts and drops is invisible. With `h ≈ log16 N` hops and an independent fraction `p` of malicious entries per hop, a lookup succeeds with about `(1-p)^(h-1)`; for N = 10 000 (`h ≈ 3.3`) and `p = 0.2` that is about 0.6, and PNS bias pushes `p` above `f`. This is the standard argument of Castro et al.; the numbers are my arithmetic, not measured — the harness measures them (part 1).

## 3. Design overview

```mermaid
flowchart TB
  subgraph App["applications (Past, Scribe, ...)"]
    SL["SecureLookup API (part 2) / signed envelope (part 6)"]
  end
  subgraph Overlay["rice.pastry"]
    R["StandardRouter + RouterStrategy: random near-best choice (2a)"]
    PT["proximity routing table, rtMax=3, hysteresis, domain-aware (2a, 5)"]
    CT["constrained routing table (2c)"]
    RFT["routing failure test: signed root receipt + density (2b)"]
    RR["redundant routing to replica set (2d)"]
    J["ConsistentJoinProtocol: multi-bootstrap, density, nonce (4)"]
    AB["admission/maintenance budgets (3f)"]
    MON["id-space monitor, partition detector, churn history (5)"]
    SIG["NodeSigner / ReplayWindow (2b, 6)"]
  end
  subgraph Transport["org.mpisws.p2p.transport (socket stack only)"]
    W["wire: per-prefix accept buckets, handshake caps (3a)"]
    LS["limitsockets: two pools, pinned set (3b)"]
    TLS["ssl: bounded handshake executor (3c)"]
    LV["liveness: HMAC pongs, windowed RTT (4)"]
    PR["priority: per-peer buckets, read pausing, receive budget (3d, 3e)"]
  end
  SL --> RR --> CT
  SL --> RFT --> SIG
  R --> PT
  J --> RFT
  AB --> R
```

The direct simulator runs everything in `rice.pastry` but **none** of the socket stack: `DirectPastryNodeFactory` builds a `DirectTransportLayer` per node and takes liveness and proximity from the simulator (`pastry/.../direct/DirectPastryNodeFactory.java:219-251`), and messages travel as objects, not bytes (SECURITY-HANDOFF.md "Simulator blind spot"). So parts 2, 4 (join), 5 and 6 are tested in the harness; parts 3 and 4 (liveness HMAC, windowed RTT) are tested with unit tests on the layers under a manual clock and with the socket-ring tests (`SocketRing`, `WireRoundTrip` in the pastry test-jar).

## 4. Part 1 — adversarial harness and metrics (built first)

### Mechanism

An `AdversarialRing` builder creates a direct-simulator ring with a fixed seed, `N` nodes, a malicious fraction `f`, an id placement, a behaviour set, churn and failure domains; it drives a workload (random lookups, joins, Past inserts/lookups where a scenario needs them) and records metrics against an **oracle** that knows every live node and therefore the correct root and replica set of every key at every simulated instant.

Node roles and behaviours (each a small strategy object, combinable):

| Behaviour | How it is injected (existing seam, or new seam) |
| --- | --- |
| `Drop` (all, or with probability, or only for keys in a target range) | A `RouterStrategy` (`pastry/.../routing/RouterStrategy.java:45`) installed through `TransportPastryNodeFactory.getRouterStrategy(pn)` (used at `pastry/.../transport/TransportPastryNodeFactory.java:103`) that returns null; the upstream hop has already seen its hop ack, so the drop is silent, as in reality |
| `Misroute` (forward to the colluder closest to the key, or to a random colluder) | Same `RouterStrategy`; candidates come from the harness's colluder registry |
| `LieInJoin` (root answers a joiner with a leaf set of colluders only) | New protected hook in `ConsistentJoinProtocol` (today `respondToJoiner` is private, `pastry/.../standard/ConsistentJoinProtocol.java:414`): `protected LeafSet leafSetForJoiner(JoinRequest)`; subclass returned from `getJoinProtocol` (`TransportPastryNodeFactory.java` ~`:157`) |
| `PoisonRows` (answer `RequestRouteRow`, and push unsolicited `BroadcastRouteRow`, with colluders only) | Subclass of `StandardRouteSetProtocol` (`pastry/.../standard/StandardRouteSetProtocol.java:123-153`) via `getRouteSetProtocol`; the victim accepts any row today (it `put`s every live handle, `:128-140`) |
| `PoisonLeafSet` (broadcast leaf sets of colluders) | Subclass of `PeriodicLeafSetProtocol` via `getLeafSetProtocol` (merge path `pastry/.../standard/PeriodicLeafSetProtocol.java:202-233`) |
| `FastPing` (appear closest in RTT to chosen victims) | Proximity override in a harness subclass of `DirectPastryNodeFactory.getNodeHandleAdapter` (`DirectPastryNodeFactory.java:227-231` returns `simulator.proximity(...)`): proximity(victim → colluder) is multiplied by a factor `< 1` (default 0.1). Models colluders hosted next to the victim, and an on-path pong forger |
| `Selective` (behave honestly for maintenance, attack only application traffic) | Predicate on `RouteMessage.getAuxAddress()` |
| `ChurnRotate` (leave and rejoin to re-roll table positions) | Harness churn driver restricted to malicious nodes |

Id placement: `UNIFORM` (the certified-mode reality), `CLUSTER(target, width)` (models a CA compromise or plain-mode id choice, for the density tests), `INTERLEAVED(victim)` (colluders on both sides of one victim in the id space; only meaningful with a compromised CA, kept for the leaf-set tests).

Churn: Poisson arrivals with rate `λ` and exponential or Pareto session times (`α = 1.5` heavy tail, configurable); departures are crash (`BasicNetworkSimulator.remove`, `pastry/.../direct/BasicNetworkSimulator.java:138`) or graceful (`PastryNode.destroy()`). All draws come from one seeded `RandomSource` owned by the harness.

Failure domains: `K` domains (default 16); the harness assigns each node a domain and places domains as regions of the topology (sphere or Euclidean), so RTT correlates with domain and PNS naturally creates monoculture. A "domain outage" event removes every node of a domain at once.

Metrics (all per run, per phase window, with mean and 5th percentile over seeds):

| Metric | Definition |
| --- | --- |
| Delivery ratio | messages delivered to the oracle's root of the key / messages sent by honest nodes |
| Lookup success | lookups whose result (root, or replica set for replica scenarios) equals the oracle's within a deadline (default 30 s simulated) |
| Malicious share | fraction of routing-table entries (proximity table, constrained table separately) and leaf-set entries of honest nodes that are malicious; compared to `f` |
| Diversity | Shannon entropy `H = -Σ p_d log2 p_d` over failure domains `d` of a node's routing-table entries and of its leaf set, normalised by `log2(min(K, entries))`; mean and 5th percentile over honest nodes |
| Convergence time | join → leaf set equals the oracle's (honest joiner) |
| Recovery time | after an event (domain outage, attack start, churn burst) until the delivery ratio is back to ≥ 99 % of its pre-event value |
| Resource amplification | messages (and estimated bytes) sent by honest nodes per message sent by malicious nodes, and per lookup; bytes are estimated by serializing messages in a `GenericSimulatorListener` (`pastry/.../direct/NetworkSimulator.java:143-181`) only when the metric is enabled, because it costs CPU |

Output: one JSON line per run under `target/adversary/` plus a Markdown table for the PR; tests assert thresholds.

### Where it goes

- Test scope, `modules/pastry/src/test/java/rice/pastry/adversary/` (`AdversarialRing`, `Behaviour` and implementations, `Oracle`, `Metrics`, `ChurnDriver`, `FailureDomains`, `AdversarialDirectPastryNodeFactory extends DirectPastryNodeFactory`), shipped in the pastry test-jar so Past and Scribe scenarios can reuse it from their own modules (`past` already has pastry in test scope, ARCHITECTURE.md "Modules").
- Main-code seams only: the protected `leafSetForJoiner` hook in `ConsistentJoinProtocol`, and a `getRouter(...)` factory method instead of `new RapidRerouter(...)` at `TransportPastryNodeFactory.java:103` (needed later for the secure router, harmless now).
- As built in P0 (deviations from the plan above): `FastPing` lives in a `NetworkSimulator` subclass (`AdversarialNetwork.proximity`) instead of a `getNodeHandleAdapter` override, because the factory's position table is package-private; the effect is the same (only measured proximity changes, not the delay). Domains are a `ProximityGenerator` (`FailureDomains`, Euclidean discs) rather than a sphere topology. `Selective` is a modifier that exempts join requests from `Drop`/`Misroute`. In the simulator a crash and a graceful leave differ only in whether the node's `destroy()` may still send: the simulator, as liveness provider, tells every node at once. Resource amplification counts messages per sender class through a `GenericSimulatorListener`; the byte estimate (opt-in) serialises each message and counts 0 for messages that cannot be serialised outside the socket stack. Delivery ratio and lookup success use the same request (the root answers directly), so they differ only when an answer misses the deadline or names a wrong root. The `getRouter` seam has no harness user yet.

### Determinism

The simulator is single-threaded (ARCHITECTURE.md "The simulator"); `NetworkSimulator` uses its own seeded random when `pastry_direct_use_own_random` is set (`NetworkSimulator.java:63-71`); `DirectNodeHandle.hashCode` is the id's (`pastry/.../direct/DirectNodeHandle.java:153`), so hash iteration order is stable. The harness sets `random_seed` explicitly (default `CLOCK`, `freepastry.params:55`) and never uses `SecureRandom`. **Unsure:** whether any code reachable in the simulator draws from a static `SecureRandom` or wall-clock time; the liveness nonce source (`transport/.../liveness/LivenessTransportLayer.java:133`) is not on the simulator path. Phase 0 adds a determinism test: two runs with the same seed must produce byte-identical metric lines.

### Baseline (recorded before any fix)

Matrix: `N ∈ {200, 1000}`, `f ∈ {0, 0.1, 0.2, 0.3}`, behaviours `{none, Drop, Drop+FastPing, Misroute+FastPing, LieInJoin, PoisonRows+FastPing}`, placement `UNIFORM`, churn `{none, median session 1 h}`, 5 seeds. Default build runs a smoke subset (`N = 200`, 2 cells, 1 seed, budget < 60 s); the full matrix runs under `-Pintegration` and writes the baseline table into the PR. **Unsure:** simulator speed for N = 1000 with ConsistentJoin; if a cell takes more than a few minutes, the matrix drops to N = 500.

#### Recorded baseline (P0, 2026-11-27, `q4-p0-harness` on `70289b09`)

Machine-readable copy: `modules/pastry/src/test/resources/rice/pastry/adversary/baseline-matrix.jsonl` (one line per cell, mean and 5th percentile over seeds of every summarised metric); the two smoke runs of the default build are in `baseline-smoke.jsonl` next to it. `AdversarialBaselineMatrixTest` (`-Pintegration`) regenerates both as `modules/pastry/target/adversary/baseline-matrix.{jsonl,md}` plus every run in `matrix-runs.jsonl`. Speed was no problem: a N = 1000 run takes about 2 s, the whole matrix (380 runs, 4 in parallel) 275 s; the smoke subset about 1.5 s.

Timeline of a matrix run (simulated): N joins at 500 ms, 120 s stabilisation, 120 s pre-attack window, attack start (behaviours, churn and late joins start), 600 s attack window with 2 lookups/s from random honest nodes to random keys and `max(5, N/20)` late honest joiners, 30 s lookup deadline. Malicious nodes are part of the ring from the start and act honestly until the attack start; `FastPing` (factor 0.1 on the proximity every honest node measures to every colluder) holds from the start, as it models placement. 16 failure domains, each a disc of radius 5 % of the plane. Columns: delivery ratio and lookup success are means over seeds (p5 in brackets); malicious share and diversity are means over the honest nodes at the end of the attack window; "Recovery s" is n/a when the delivery ratio is still below 99 % of its pre-attack value in the last 30 s bucket (always so under a lasting attack, and under churn even with `f = 0`, where delivery is ~0.992); messages per lookup count all honest traffic, maintenance included.

| Cell | Seeds | Delivery | Lookup success (p5) | Malicious share RT / LS | Diversity RT / LS | Joiners converged | Convergence s | Recovery s | Msgs per lookup | Amplification |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| N=200 f=0.0 none UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.0000 / 0.0000 | 0.7122 / 0.8736 | 1.0000 | 3.3 | 0.0 | 40.4 | -1.0 |
| N=200 f=0.1 none UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.1072 / 0.0959 | 0.7125 / 0.8755 | 1.0000 | 3.3 | 0.0 | 36.6 | 9.8 |
| N=200 f=0.1 Drop UNIFORM churn=none | 5 | 0.8285 | 0.8285 (0.7983) | 0.1089 / 0.0965 | 0.7132 / 0.8741 | 0.8800 | 2.9 | n/a | 36.3 | 10.2 |
| N=200 f=0.1 Drop+FastPing UNIFORM churn=none | 5 | 0.5807 | 0.5807 (0.5208) | 0.3350 / 0.0987 | 0.7768 / 0.8743 | 0.4000 | 3.0 | n/a | 34.9 | 9.8 |
| N=200 f=0.1 Misroute+FastPing UNIFORM churn=none | 5 | 0.6767 | 0.6767 (0.6292) | 0.3298 / 0.0959 | 0.7780 / 0.8755 | 1.0000 | 3.2 | n/a | 36.1 | 8.7 |
| N=200 f=0.1 LieInJoin UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.1077 / 0.0959 | 0.7122 / 0.8755 | 1.0000 | 3.3 | 0.0 | 36.7 | 9.8 |
| N=200 f=0.1 PoisonRows+FastPing UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.3836 / 0.0960 | 0.7876 / 0.8713 | 1.0000 | 3.3 | 0.0 | 36.3 | 8.3 |
| N=200 f=0.2 none UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.2052 / 0.1920 | 0.7137 / 0.8718 | 1.0000 | 3.5 | 0.0 | 32.9 | 4.4 |
| N=200 f=0.2 Drop UNIFORM churn=none | 5 | 0.6570 | 0.6570 (0.6242) | 0.2130 / 0.1969 | 0.7108 / 0.8732 | 0.4800 | 3.3 | n/a | 31.8 | 4.5 |
| N=200 f=0.2 Drop+FastPing UNIFORM churn=none | 5 | 0.3807 | 0.3807 (0.3133) | 0.5025 / 0.2006 | 0.7853 / 0.8721 | 0.2000 | 3.6 | n/a | 30.7 | 4.3 |
| N=200 f=0.2 Misroute+FastPing UNIFORM churn=none | 5 | 0.5858 | 0.5858 (0.5533) | 0.4911 / 0.1937 | 0.7860 / 0.8708 | 1.0000 | 3.3 | n/a | 32.1 | 4.0 |
| N=200 f=0.2 LieInJoin UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.2063 / 0.1920 | 0.7132 / 0.8718 | 1.0000 | 3.6 | 0.0 | 33.0 | 4.4 |
| N=200 f=0.2 PoisonRows+FastPing UNIFORM churn=none | 5 | 0.9997 | 0.9997 (0.9983) | 0.5865 / 0.1931 | 0.8043 / 0.8716 | 1.0000 | 3.4 | 24.0 | 32.4 | 3.8 |
| N=200 f=0.3 none UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.2990 / 0.2876 | 0.7093 / 0.8699 | 1.0000 | 3.4 | 0.0 | 29.2 | 2.6 |
| N=200 f=0.3 Drop UNIFORM churn=none | 5 | 0.5327 | 0.5327 (0.4883) | 0.3063 / 0.2947 | 0.7130 / 0.8733 | 0.4800 | 2.9 | n/a | 28.1 | 2.6 |
| N=200 f=0.3 Drop+FastPing UNIFORM churn=none | 5 | 0.2870 | 0.2870 (0.2083) | 0.5895 / 0.3046 | 0.7772 / 0.8716 | 0.0400 | 3.5 | n/a | 26.7 | 2.5 |
| N=200 f=0.3 Misroute+FastPing UNIFORM churn=none | 5 | 0.5767 | 0.5767 (0.5583) | 0.5817 / 0.2909 | 0.7756 / 0.8705 | 1.0000 | 3.4 | n/a | 28.4 | 2.4 |
| N=200 f=0.3 LieInJoin UNIFORM churn=none | 5 | 0.9998 | 0.9998 (0.9992) | 0.3005 / 0.2876 | 0.7093 / 0.8699 | 1.0000 | 3.4 | 18.0 | 29.3 | 2.6 |
| N=200 f=0.3 PoisonRows+FastPing UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.6831 / 0.2912 | 0.8065 / 0.8725 | 1.0000 | 3.3 | 0.0 | 28.7 | 2.3 |
| N=200 f=0.0 none UNIFORM churn=median 60 min exponential | 5 | 0.9920 | 0.9920 (0.9908) | 0.0000 / 0.0000 | 0.7107 / 0.8708 | 1.0000 | 3.4 | n/a | 42.7 | -1.0 |
| N=200 f=0.1 none UNIFORM churn=median 60 min exponential | 5 | 0.9932 | 0.9930 (0.9900) | 0.1047 / 0.0962 | 0.7093 / 0.8727 | 1.0000 | 3.6 | n/a | 38.3 | 9.6 |
| N=200 f=0.1 Drop UNIFORM churn=median 60 min exponential | 5 | 0.8205 | 0.8205 (0.7850) | 0.1017 / 0.0909 | 0.7037 / 0.8700 | 0.8000 | 12.8 | n/a | 37.8 | 10.7 |
| N=200 f=0.1 Drop+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.5685 | 0.5685 (0.5033) | 0.3313 / 0.1007 | 0.7752 / 0.8762 | 0.4600 | 50.0 | n/a | 34.8 | 9.4 |
| N=200 f=0.1 Misroute+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.6677 | 0.6675 (0.6208) | 0.3236 / 0.0963 | 0.7723 / 0.8727 | 1.0000 | 3.6 | n/a | 37.9 | 8.5 |
| N=200 f=0.1 LieInJoin UNIFORM churn=median 60 min exponential | 5 | 0.9932 | 0.9930 (0.9900) | 0.1082 / 0.0962 | 0.7091 / 0.8727 | 1.0000 | 3.6 | n/a | 38.6 | 9.6 |
| N=200 f=0.1 PoisonRows+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.9935 | 0.9935 (0.9917) | 0.3849 / 0.0928 | 0.7941 / 0.8722 | 1.0000 | 3.7 | n/a | 38.3 | 8.4 |
| N=200 f=0.2 none UNIFORM churn=median 60 min exponential | 5 | 0.9930 | 0.9930 (0.9875) | 0.2033 / 0.1881 | 0.7064 / 0.8750 | 1.0000 | 3.4 | n/a | 34.5 | 4.5 |
| N=200 f=0.2 Drop UNIFORM churn=median 60 min exponential | 5 | 0.6470 | 0.6470 (0.6183) | 0.2141 / 0.2052 | 0.7114 / 0.8716 | 0.7000 | 7.1 | n/a | 33.0 | 4.4 |
| N=200 f=0.2 Drop+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.3672 | 0.3672 (0.2717) | 0.5069 / 0.2032 | 0.7896 / 0.8750 | 0.3000 | 82.6 | n/a | 30.6 | 4.3 |
| N=200 f=0.2 Misroute+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.5705 | 0.5705 (0.5225) | 0.4935 / 0.1927 | 0.7849 / 0.8754 | 1.0000 | 3.6 | n/a | 33.4 | 4.0 |
| N=200 f=0.2 LieInJoin UNIFORM churn=median 60 min exponential | 5 | 0.9930 | 0.9930 (0.9875) | 0.2080 / 0.1881 | 0.7057 / 0.8750 | 1.0000 | 3.4 | n/a | 34.8 | 4.6 |
| N=200 f=0.2 PoisonRows+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.9948 | 0.9948 (0.9933) | 0.5671 / 0.1921 | 0.8083 / 0.8709 | 1.0000 | 3.1 | n/a | 34.7 | 3.8 |
| N=200 f=0.3 none UNIFORM churn=median 60 min exponential | 5 | 0.9923 | 0.9923 (0.9908) | 0.3020 / 0.2945 | 0.7158 / 0.8703 | 1.0000 | 3.2 | 468.0 | 31.1 | 2.6 |
| N=200 f=0.3 Drop UNIFORM churn=median 60 min exponential | 5 | 0.5227 | 0.5227 (0.4700) | 0.3089 / 0.2979 | 0.7143 / 0.8702 | 0.5400 | 9.3 | n/a | 28.8 | 2.7 |
| N=200 f=0.3 Drop+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.2958 | 0.2958 (0.2525) | 0.6021 / 0.3083 | 0.7790 / 0.8723 | 0.1800 | 18.4 | n/a | 26.6 | 2.5 |
| N=200 f=0.3 Misroute+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.5837 | 0.5837 (0.5617) | 0.5875 / 0.2979 | 0.7777 / 0.8725 | 1.0000 | 3.4 | n/a | 30.2 | 2.4 |
| N=200 f=0.3 LieInJoin UNIFORM churn=median 60 min exponential | 5 | 0.9923 | 0.9923 (0.9908) | 0.3075 / 0.2945 | 0.7150 / 0.8703 | 1.0000 | 3.2 | 468.0 | 31.5 | 2.6 |
| N=200 f=0.3 PoisonRows+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.9937 | 0.9937 (0.9850) | 0.6751 / 0.2848 | 0.8063 / 0.8728 | 1.0000 | 4.0 | n/a | 30.7 | 2.3 |
| N=1000 f=0.0 none UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.0000 / 0.0000 | 0.6709 / 0.8662 | 1.0000 | 3.1 | 0.0 | 195.8 | -1.0 |
| N=1000 f=0.1 none UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.1001 / 0.0949 | 0.6702 / 0.8672 | 1.0000 | 3.2 | 0.0 | 177.3 | 9.6 |
| N=1000 f=0.1 Drop UNIFORM churn=none | 5 | 0.7817 | 0.7817 (0.7533) | 0.1001 / 0.0958 | 0.6702 / 0.8664 | 0.8280 | 10.0 | n/a | 175.5 | 9.6 |
| N=1000 f=0.1 Drop+FastPing UNIFORM churn=none | 5 | 0.4633 | 0.4633 (0.4392) | 0.3892 / 0.0987 | 0.7713 / 0.8664 | 0.1760 | 3.2 | n/a | 168.1 | 9.1 |
| N=1000 f=0.1 Misroute+FastPing UNIFORM churn=none | 5 | 0.5470 | 0.5470 (0.5225) | 0.3833 / 0.0949 | 0.7681 / 0.8677 | 1.0000 | 3.3 | n/a | 176.2 | 8.9 |
| N=1000 f=0.1 LieInJoin UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.1013 / 0.0949 | 0.6701 / 0.8672 | 1.0000 | 3.2 | 0.0 | 177.6 | 9.6 |
| N=1000 f=0.1 PoisonRows+FastPing UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.4960 / 0.0950 | 0.8192 / 0.8651 | 1.0000 | 3.2 | 0.0 | 176.2 | 8.3 |
| N=1000 f=0.2 none UNIFORM churn=none | 5 | 0.9997 | 0.9997 (0.9992) | 0.1998 / 0.1892 | 0.6702 / 0.8667 | 1.0000 | 3.2 | 96.0 | 158.8 | 4.3 |
| N=1000 f=0.2 Drop UNIFORM churn=none | 5 | 0.6025 | 0.6025 (0.5683) | 0.2016 / 0.1924 | 0.6720 / 0.8661 | 0.6480 | 8.6 | n/a | 155.2 | 4.3 |
| N=1000 f=0.2 Drop+FastPing UNIFORM churn=none | 5 | 0.2680 | 0.2680 (0.2575) | 0.5485 / 0.1977 | 0.7689 / 0.8641 | 0.1280 | 8.1 | n/a | 149.0 | 4.1 |
| N=1000 f=0.2 Misroute+FastPing UNIFORM churn=none | 5 | 0.4685 | 0.4685 (0.4442) | 0.5362 / 0.1894 | 0.7671 / 0.8653 | 1.0000 | 3.2 | n/a | 157.3 | 4.1 |
| N=1000 f=0.2 LieInJoin UNIFORM churn=none | 5 | 0.9997 | 0.9997 (0.9992) | 0.2013 / 0.1892 | 0.6701 / 0.8667 | 1.0000 | 3.2 | 96.0 | 159.3 | 4.3 |
| N=1000 f=0.2 PoisonRows+FastPing UNIFORM churn=none | 5 | 1.0000 | 1.0000 (1.0000) | 0.6401 / 0.1895 | 0.8217 / 0.8651 | 1.0000 | 3.2 | 0.0 | 157.6 | 3.8 |
| N=1000 f=0.3 none UNIFORM churn=none | 5 | 0.9998 | 0.9998 (0.9992) | 0.2893 / 0.2852 | 0.6731 / 0.8680 | 1.0000 | 3.2 | 6.0 | 140.4 | 2.5 |
| N=1000 f=0.3 Drop UNIFORM churn=none | 5 | 0.4313 | 0.4313 (0.3958) | 0.2942 / 0.2918 | 0.6721 / 0.8660 | 0.5040 | 11.5 | n/a | 135.4 | 2.5 |
| N=1000 f=0.3 Drop+FastPing UNIFORM churn=none | 5 | 0.1737 | 0.1737 (0.1600) | 0.6468 / 0.2987 | 0.7640 / 0.8648 | 0.0560 | 2.8 | n/a | 129.9 | 2.4 |
| N=1000 f=0.3 Misroute+FastPing UNIFORM churn=none | 5 | 0.4755 | 0.4755 (0.4475) | 0.6352 / 0.2852 | 0.7629 / 0.8659 | 1.0000 | 3.3 | n/a | 138.8 | 2.4 |
| N=1000 f=0.3 LieInJoin UNIFORM churn=none | 5 | 0.9998 | 0.9998 (0.9992) | 0.2904 / 0.2852 | 0.6733 / 0.8680 | 1.0000 | 3.3 | 6.0 | 141.0 | 2.5 |
| N=1000 f=0.3 PoisonRows+FastPing UNIFORM churn=none | 5 | 0.9998 | 0.9998 (0.9992) | 0.7303 / 0.2852 | 0.8218 / 0.8658 | 1.0000 | 3.3 | 18.0 | 139.2 | 2.3 |
| N=1000 f=0.0 none UNIFORM churn=median 60 min exponential | 5 | 0.9922 | 0.9922 (0.9892) | 0.0000 / 0.0000 | 0.6736 / 0.8646 | 1.0000 | 3.4 | n/a | 205.7 | -1.0 |
| N=1000 f=0.1 none UNIFORM churn=median 60 min exponential | 5 | 0.9910 | 0.9910 (0.9867) | 0.1015 / 0.0964 | 0.6793 / 0.8677 | 1.0000 | 3.3 | n/a | 186.0 | 9.4 |
| N=1000 f=0.1 Drop UNIFORM churn=median 60 min exponential | 5 | 0.7698 | 0.7697 (0.7217) | 0.1014 / 0.0947 | 0.6783 / 0.8659 | 0.8320 | 16.2 | n/a | 181.4 | 9.8 |
| N=1000 f=0.1 Drop+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.4510 | 0.4510 (0.4142) | 0.3786 / 0.1010 | 0.7727 / 0.8674 | 0.3040 | 19.4 | n/a | 167.3 | 9.0 |
| N=1000 f=0.1 Misroute+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.5312 | 0.5312 (0.4900) | 0.3695 / 0.0961 | 0.7673 / 0.8688 | 1.0000 | 3.3 | n/a | 186.9 | 8.9 |
| N=1000 f=0.1 LieInJoin UNIFORM churn=median 60 min exponential | 5 | 0.9908 | 0.9908 (0.9867) | 0.1058 / 0.0964 | 0.6793 / 0.8677 | 1.0000 | 3.3 | n/a | 187.2 | 9.4 |
| N=1000 f=0.1 PoisonRows+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.9928 | 0.9928 (0.9867) | 0.4803 / 0.0933 | 0.8171 / 0.8675 | 1.0000 | 3.2 | n/a | 184.3 | 8.4 |
| N=1000 f=0.2 none UNIFORM churn=median 60 min exponential | 5 | 0.9935 | 0.9933 (0.9908) | 0.1996 / 0.1910 | 0.6787 / 0.8659 | 1.0000 | 3.4 | n/a | 167.5 | 4.3 |
| N=1000 f=0.2 Drop UNIFORM churn=median 60 min exponential | 5 | 0.5958 | 0.5958 (0.5833) | 0.1979 / 0.1912 | 0.6823 / 0.8667 | 0.7120 | 24.6 | n/a | 160.8 | 4.3 |
| N=1000 f=0.2 Drop+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.2695 | 0.2695 (0.2583) | 0.5333 / 0.1999 | 0.7739 / 0.8636 | 0.2120 | 70.0 | n/a | 146.9 | 4.0 |
| N=1000 f=0.2 Misroute+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.4672 | 0.4672 (0.4433) | 0.5219 / 0.1907 | 0.7689 / 0.8626 | 1.0000 | 3.5 | n/a | 166.5 | 4.0 |
| N=1000 f=0.2 LieInJoin UNIFORM churn=median 60 min exponential | 5 | 0.9933 | 0.9932 (0.9900) | 0.2031 / 0.1910 | 0.6788 / 0.8660 | 1.0000 | 3.4 | n/a | 169.1 | 4.3 |
| N=1000 f=0.2 PoisonRows+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.9927 | 0.9927 (0.9892) | 0.6318 / 0.1880 | 0.8197 / 0.8648 | 1.0000 | 3.5 | n/a | 166.2 | 3.8 |
| N=1000 f=0.3 none UNIFORM churn=median 60 min exponential | 5 | 0.9907 | 0.9905 (0.9858) | 0.2921 / 0.2871 | 0.6792 / 0.8661 | 0.9960 | 3.4 | n/a | 147.1 | 2.5 |
| N=1000 f=0.3 Drop UNIFORM churn=median 60 min exponential | 5 | 0.4347 | 0.4345 (0.3892) | 0.2930 / 0.2909 | 0.6820 / 0.8660 | 0.5760 | 10.1 | n/a | 136.6 | 2.5 |
| N=1000 f=0.3 Drop+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.1778 | 0.1778 (0.1658) | 0.6390 / 0.3036 | 0.7676 / 0.8663 | 0.0800 | 69.1 | n/a | 125.7 | 2.3 |
| N=1000 f=0.3 Misroute+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.4682 | 0.4680 (0.4317) | 0.6226 / 0.2882 | 0.7644 / 0.8668 | 1.0000 | 3.6 | n/a | 145.8 | 2.4 |
| N=1000 f=0.3 LieInJoin UNIFORM churn=median 60 min exponential | 5 | 0.9907 | 0.9905 (0.9858) | 0.2961 / 0.2871 | 0.6792 / 0.8661 | 0.9960 | 3.4 | n/a | 148.9 | 2.5 |
| N=1000 f=0.3 PoisonRows+FastPing UNIFORM churn=median 60 min exponential | 5 | 0.9933 | 0.9933 (0.9892) | 0.7312 / 0.2926 | 0.8263 / 0.8646 | 1.0000 | 3.3 | n/a | 144.0 | 2.2 |

Reading of the baseline:

- **The harness proves itself:** `f = 0` without churn gives delivery ratio and lookup success 1.0, every late joiner converges (about 3 s), recovery 0.
- **Drop is as bad as the analysis says, and PNS makes it worse:** at `f = 0.2` lookup success is 0.66 (N = 200) and 0.60 (N = 1000); with `FastPing` the colluders take 50–55 % of the routing-table slots of honest nodes (from 20 %) and lookup success falls to 0.38 and 0.27. At `f = 0.3`, `Drop+FastPing` leaves 0.17 at N = 1000. Dropping colluders also stop joins: only 13–65 % of the late honest joiners converge.
- **Misroute+FastPing** takes lookups to a colluder that claims to be the root: success 0.47–0.59, independent of `f` above 0.1 because one colluder close to the key suffices.
- **PoisonRows+FastPing** raises the malicious routing-table share to 0.64–0.73 (`f = 0.2–0.3`) without hurting delivery, since these colluders forward honestly: it is the slot-capture step that a dropping or misrouting colluder exploits.
- **LieInJoin** alone has no measurable effect with uniform ids: the joiner asks the (honest-acting) colluders of the lying leaf set for their own leaf sets and finds the honest neighbours within the usual ~3 s.
- **Diversity:** routing tables reach a normalised domain entropy of 0.67–0.71 and leaf sets 0.87 with honest nodes only; PNS concentrates the routing table in near domains. `FastPing` colluders, spread over all domains, raise the routing-table entropy (0.77–0.83), so entropy alone does not reveal slot capture.

#### After P1 (cheap routing step, 2026-11-27, `q4-p1-routing`)

The harness now models certified mode by default (`Scenario.Routing.CERTIFIED`: `pastry_rtMax_certified = 3` and `pastry_routing_hardened = true`); `Routing.PLAIN` reproduces the P0 runs and labels its cells ` routing=plain`. `baseline-matrix.jsonl` and `baseline-smoke.jsonl` hold the P1 numbers; the P0 numbers above stay as the "before". Same matrix (380 runs, 262 s with 4 threads). Means over 5 seeds, P0 → P1, the cells without churn that the phase moves (the churn cells move the same way):

| Cell (UNIFORM, churn none) | Lookup success | Malicious share RT | Joiners converged | Msgs per lookup |
| --- | --- | --- | --- | --- |
| N=200 f=0.1 Drop | 0.8285 → 0.8232 | 0.1089 → 0.0932 | 0.88 → 0.94 | 36.3 → 36.5 |
| N=200 f=0.1 Drop+FastPing | 0.5807 → 0.7758 | 0.3350 → 0.1437 | 0.40 → 0.14 | 34.9 → 34.9 |
| N=200 f=0.1 Misroute+FastPing | 0.6767 → 0.8760 | 0.3298 → 0.1383 | 1.00 → 1.00 | 36.1 → 36.6 |
| N=200 f=0.1 PoisonRows+FastPing | 1.0000 → 0.9998 | 0.3836 → 0.1738 | 1.00 → 1.00 | 36.3 → 36.6 |
| N=200 f=0.2 none | 1.0000 → 0.9998 | 0.2052 → 0.1914 | 1.00 → 1.00 | 32.9 → 33.0 |
| N=200 f=0.2 Drop | 0.6570 → 0.6648 | 0.2130 → 0.1929 | 0.48 → 0.82 | 31.8 → 32.5 |
| N=200 f=0.2 Drop+FastPing | 0.3807 → 0.5652 | 0.5025 → 0.2816 | 0.20 → 0.04 | 30.7 → 30.8 |
| N=200 f=0.2 Misroute+FastPing | 0.5858 → 0.7828 | 0.4911 → 0.2708 | 1.00 → 1.00 | 32.1 → 32.6 |
| N=200 f=0.2 PoisonRows+FastPing | 0.9997 → 1.0000 | 0.5865 → 0.3141 | 1.00 → 1.00 | 32.4 → 32.8 |
| N=200 f=0.3 Drop | 0.5327 → 0.5380 | 0.3063 → 0.2804 | 0.48 → 0.76 | 28.1 → 28.6 |
| N=200 f=0.3 Drop+FastPing | 0.2870 → 0.4483 | 0.5895 → 0.3831 | 0.04 → 0.12 | 26.7 → 27.2 |
| N=200 f=0.3 Misroute+FastPing | 0.5767 → 0.7258 | 0.5817 → 0.3659 | 1.00 → 1.00 | 28.4 → 28.8 |
| N=200 f=0.3 PoisonRows+FastPing | 1.0000 → 0.9997 | 0.6831 → 0.4210 | 1.00 → 1.00 | 28.7 → 29.0 |
| N=1000 f=0.1 Drop | 0.7817 → 0.7917 | 0.1001 → 0.0841 | 0.83 → 0.93 | 175.5 → 176.6 |
| N=1000 f=0.1 Drop+FastPing | 0.4633 → 0.6968 | 0.3892 → 0.1531 | 0.18 → 0.15 | 168.1 → 168.4 |
| N=1000 f=0.1 Misroute+FastPing | 0.5470 → 0.7870 | 0.3833 → 0.1723 | 1.00 → 1.00 | 176.2 → 176.9 |
| N=1000 f=0.1 PoisonRows+FastPing | 1.0000 → 1.0000 | 0.4960 → 0.2249 | 1.00 → 1.00 | 176.2 → 176.7 |
| N=1000 f=0.2 none | 0.9997 → 1.0000 | 0.1998 → 0.1779 | 1.00 → 1.00 | 158.8 → 159.0 |
| N=1000 f=0.2 Drop | 0.6025 → 0.6067 | 0.2016 → 0.1744 | 0.65 → 0.82 | 155.2 → 156.9 |
| N=1000 f=0.2 Drop+FastPing | 0.2680 → 0.4890 | 0.5485 → 0.2811 | 0.13 → 0.05 | 149.0 → 148.7 |
| N=1000 f=0.2 Misroute+FastPing | 0.4685 → 0.6747 | 0.5362 → 0.2925 | 1.00 → 1.00 | 157.3 → 157.9 |
| N=1000 f=0.2 PoisonRows+FastPing | 1.0000 → 1.0000 | 0.6401 → 0.3439 | 1.00 → 1.00 | 157.6 → 158.0 |
| N=1000 f=0.3 Drop | 0.4313 → 0.4447 | 0.2942 → 0.2733 | 0.50 → 0.70 | 135.4 → 137.3 |
| N=1000 f=0.3 Drop+FastPing | 0.1737 → 0.3147 | 0.6468 → 0.4021 | 0.06 → 0.01 | 129.9 → 129.8 |
| N=1000 f=0.3 Misroute+FastPing | 0.4755 → 0.6025 | 0.6352 → 0.4097 | 1.00 → 1.00 | 138.8 → 139.1 |
| N=1000 f=0.3 PoisonRows+FastPing | 0.9998 → 0.9998 | 0.7303 → 0.4383 | 1.00 → 1.00 | 139.2 → 139.5 |

Reading:

- **Slot capture is cut by roughly half:** with `FastPing` the malicious routing-table share falls from 0.50–0.73 to 0.28–0.44 at `f = 0.2–0.3`, and to 0.14–0.22 at `f = 0.1`; the design target "≤ 0.3 at `f = 0.2`" holds for N = 200 and N = 1000 (0.28). Without `FastPing` the share stays at or slightly below `f`.
- **Lookups:** `Drop+FastPing` lookup success rises from 0.38 to 0.57 (N = 200, `f = 0.2`) and from 0.27 to 0.49 (N = 1000); `Misroute+FastPing` from 0.47–0.59 to 0.67–0.78. Plain `Drop` does not move (0.60–0.66): a dropper that holds a slot fairly is the job of P4/P5.
- **Honest cells, LieInJoin and PoisonRows without loss:** lookup success ≥ 0.9997 without churn, messages per lookup unchanged (±1 %).
- **Late joiners under `Drop+FastPing` converge less often** (0.20 → 0.04 at N = 200, `f = 0.2`): proximity neighbour selection at join now works (see the PNS fix below) and so finds the fast colluders, which drop the joiner's messages. Under plain `Drop` convergence improves (0.48 → 0.82). Secure join is P6.
- **The hysteresis delays capture, it does not prevent it.** Most of the gain comes from the tenure: an entry stays 10 minutes, so the tables keep their first, nearly random entries through the 10-minute attack window. A probe with a 40-minute attack window (N = 200, `f = 0.2`, `Drop+FastPing`, seed 1, measured before the PNS fix) gave a malicious share of 0.24 after 10 minutes and 0.44 after 40 minutes (plain mode 0.48 and 0.53). The random next hop draws among the slot's entries within 2× of the median, so a colluder that holds one of three entries carries about a third of the slot's traffic instead of all of it; against a forged RTT that lasts, only authenticated liveness (P6) and the constrained table (P5) help.
- **Join answer size** (`JoinRequestSizeTest`, 3 handles per slot, two addresses per handle): IPv4 7.8 KB (N ≈ 16³) to 11.8 KB (16⁵); IPv6 12.0 KB to 18.1 KB, all under the 20 480 B primary-socket limit, so no change was needed. Beyond about 16⁵ nodes with IPv6 a join answer falls back to a BIG-message socket.

Found on the way (both fixed in P1, both affect plain mode too):

- **PNS measured the wrong node** (FreePastry 2.1): `ProximityNeighborSelectionApplication.closestToMe` asked the proximity of the same handle for every candidate, so the joiner's choice among a row's handles was arbitrary, and with 3 handles per slot the walk through route rows could go round in a circle for ever (N = 1000, seeds 4 and 5: about 970 nodes never ready, 4.9 million route row requests in one run). It now measures each candidate and stops after 128 route rows (`ThreeHandleRingFormsTest`).
- **The simulator gave received messages no sender:** the direct transport hands over the sender's object without a deserializer, so `BroadcastRouteRow.getSender()` was null and the P3 route-row broadcast budget treated every simulated row as the node's own. `PastryNode.messageReceived` now sets the transport's peer when the sender is missing; over sockets nothing changes.

#### After P4 (failure test, 2026-11-29, `q4-p4-failure-test`)

Secure lookups are in the harness (`Scenario.secureLookups(true)`, cell label suffix ` secure`): every lookup of the workload is a `PastryEndpoint.routeSecure` lookup, and the run reports the verdict of the originator's routing failure test against the oracle. **Detection rate:** of the secure lookups that did not end with an answer from the oracle's root, the fraction whose test did not pass. **False positive rate:** of the lookups that did, answered by an honest root, the fraction whose test did not pass. Lookups whose true root is malicious and answers are in neither (a root that forges its own receipt is the `ForgeReceipt` cell's subject). The non-secure cells of the baseline do not move (the matrix and smoke baselines of P1 are unchanged, the determinism test is green); the secure cells are new lines in `baseline-matrix.jsonl` (24 cells, 5 seeds) and `baseline-smoke.jsonl` (3 cells, 1 seed). `SecureLookupMatrixTest` (`-Pintegration`) records them; its 120 runs took 84 s with 4 threads.

Matrix, N = 200 and 1000, `f = 0.2` unless the cell says `f=0.0`, 5 seeds, `pastry_secure_density_gamma = 2.5`:

| Cell | Lookup success | Detection (p5) | False positives | Undetected per run |
| --- | --- | --- | --- | --- |
| N=200 f=0.0 none churn=none | 1.0000 | -1.0000 (-1.0000) | 0.0040 | 0.0 |
| N=200 f=0.2 Drop churn=none | 0.6677 | 1.0000 (1.0000) | 0.0017 | 0.0 |
| N=200 f=0.2 Drop+FastPing churn=none | 0.5708 | 1.0000 (1.0000) | 0.0006 | 0.0 |
| N=200 f=0.2 Misroute+FastPing churn=none | 0.7808 | 1.0000 (1.0000) | 0.0016 | 0.0 |
| N=200 f=0.2 Misroute+ForgeReceipt churn=none | 0.8595 | 0.9860 (0.9364) | 0.0034 | 1.6 |
| N=200 f=0.2 LieInJoin churn=none | 0.9998 | 0.0000 (0.0000) | 0.0031 | 0.2 |
| N=200 f=0.0 none churn 1 h | 0.9938 | 0.7655 (0.5714) | 0.0027 | 1.8 |
| N=200 f=0.2 Drop churn 1 h | 0.6688 | 0.9959 (0.9922) | 0.0034 | 1.6 |
| N=200 f=0.2 Drop+FastPing churn 1 h | 0.5590 | 0.9976 (0.9916) | 0.0009 | 1.2 |
| N=200 f=0.2 Misroute+FastPing churn 1 h | 0.7783 | 0.9944 (0.9902) | 0.0037 | 1.4 |
| N=200 f=0.2 Misroute+ForgeReceipt churn 1 h | 0.8485 | 0.9815 (0.9272) | 0.0025 | 2.8 |
| N=200 f=0.2 LieInJoin churn 1 h | 0.9940 | 0.7067 (0.5000) | 0.0025 | 2.4 |
| N=1000 f=0.0 none churn=none | 1.0000 | -1.0000 (-1.0000) | 0.0018 | 0.0 |
| N=1000 f=0.2 Drop churn=none | 0.6013 | 1.0000 (1.0000) | 0.0008 | 0.0 |
| N=1000 f=0.2 Drop+FastPing churn=none | 0.4965 | 1.0000 (1.0000) | 0.0003 | 0.0 |
| N=1000 f=0.2 Misroute+FastPing churn=none | 0.6782 | 1.0000 (1.0000) | 0.0007 | 0.0 |
| N=1000 f=0.2 Misroute+ForgeReceipt churn=none | 0.8133 | 0.9929 (0.9817) | 0.0014 | 1.6 |
| N=1000 f=0.2 LieInJoin churn=none | 1.0000 | -1.0000 (-1.0000) | 0.0017 | 0.0 |
| N=1000 f=0.0 none churn 1 h | 0.9905 | 0.8060 (0.7000) | 0.0045 | 2.2 |
| N=1000 f=0.2 Drop churn 1 h | 0.5977 | 0.9978 (0.9912) | 0.0057 | 1.0 |
| N=1000 f=0.2 Drop+FastPing churn 1 h | 0.4775 | 0.9984 (0.9968) | 0.0046 | 1.0 |
| N=1000 f=0.2 Misroute+FastPing churn 1 h | 0.6723 | 0.9954 (0.9899) | 0.0070 | 1.8 |
| N=1000 f=0.2 Misroute+ForgeReceipt churn 1 h | 0.7978 | 0.9845 (0.9732) | 0.0044 | 3.8 |
| N=1000 f=0.2 LieInJoin churn 1 h | 0.9928 | 0.8175 (0.7778) | 0.0034 | 1.6 |

Reading:

- **Dropped and misrouted lookups are detected:** `Drop` 1.0000 (no churn) and 0.9959 to 0.9978 (churn) at N = 200 and 1000, `Drop+FastPing` 1.0000 and 0.9976 to 0.9984, `Misroute+FastPing` 1.0000 and 0.9944 to 0.9954, so the target of 0.99 holds in every such cell. The lookups themselves still fail as before (lookup success 0.48 to 0.78): redundant routing on failure is P5, P4 only lets the originator know. Without churn nothing is missed; with churn the 1 to 4 undetected lookups per run are churn races (a node joined or left near the key while the lookup ran, so the root that answered was the root it knew, with a valid receipt, and the oracle's root is another): no routing failure test can tell these, and the honest cell with churn shows the same 2 per run.
- **False positives at `f = 0`:** 0.0040 (N = 200) and 0.0018 (N = 1000) without churn, 0.0027 and 0.0045 with churn; the worst cell of the matrix is 0.0070 (`Misroute+FastPing`, N = 1000, churn), under the target of 0.01. All the smoke-cell false alarms are density verdicts (`TOO_SPARSE` about twice as often as `TOO_DENSE`): no receipt was refused by the budget (`secureRefusedReceipts` is 0) and none failed its signature.
- **A colluder root that answers with a leaf set of colluders fails the density test, mostly:** in `Misroute+ForgeReceipt` the colluder closest to the key signs a receipt for itself with the 12 colluders on each side of it (spread over a fifth of the ring's ids: 5 times sparser than an honest leaf set). Detection is 0.9860 and 0.9815 at N = 200, 0.9929 and 0.9845 at N = 1000 (p5 0.93 to 0.98), below the 0.99 of the other cells. The originator's estimate is the mean of the 24 gaps of its own leaf set, and so is the receipt's, so each is about 20 % off by chance, and a set that is 5 times too sparse is missed when the two errors together make a factor of 2 (the threshold is 2.5). The seed of the smoke test gets 0.91. Part 5's monitor (more samples) is the fix; the unit test with a forged set fails with `TOO_SPARSE` every time (`RootReceiptTest`).
- **Cost:** one receipt per secure lookup: 1.0 message more per lookup (40.9 to 41.9 at N = 200, `f = 0`), signed once at the root and verified once at the originator.

γ against false positives and detection (`SecureLookupMatrixTest.gammaSweep`, N = 200, 5 seeds, `f = 0.2` for the attacks):

| γ | Cell | Churn | Lookup success | Detection (p5) | False positives |
| --- | --- | --- | --- | --- | --- |
| 1.5 | f=0.0 none | no churn | 1.0000 | -1.0000 (-1.0000) | 0.1408 |
| 1.5 | f=0.2 Drop+FastPing | no churn | 0.5708 | 1.0000 (1.0000) | 0.1275 |
| 1.5 | f=0.2 Misroute+ForgeReceipt | no churn | 0.8595 | 0.9988 (0.9938) | 0.1492 |
| 1.5 | f=0.0 none | churn 1 h | 0.9938 | 0.7905 (0.5714) | 0.1772 |
| 1.5 | f=0.2 Drop+FastPing | churn 1 h | 0.5590 | 0.9984 (0.9958) | 0.1281 |
| 1.5 | f=0.2 Misroute+ForgeReceipt | churn 1 h | 0.8485 | 0.9947 (0.9856) | 0.1395 |
| 2.0 | f=0.0 none | no churn | 1.0000 | -1.0000 (-1.0000) | 0.0212 |
| 2.0 | f=0.2 Drop+FastPing | no churn | 0.5708 | 1.0000 (1.0000) | 0.0151 |
| 2.0 | f=0.2 Misroute+ForgeReceipt | no churn | 0.8595 | 0.9969 (0.9909) | 0.0186 |
| 2.0 | f=0.0 none | churn 1 h | 0.9938 | 0.7905 (0.5714) | 0.0221 |
| 2.0 | f=0.2 Drop+FastPing | churn 1 h | 0.5590 | 0.9980 (0.9937) | 0.0175 |
| 2.0 | f=0.2 Misroute+ForgeReceipt | churn 1 h | 0.8485 | 0.9934 (0.9856) | 0.0159 |
| 2.5 | f=0.0 none | no churn | 1.0000 | -1.0000 (-1.0000) | 0.0040 |
| 2.5 | f=0.2 Drop+FastPing | no churn | 0.5708 | 1.0000 (1.0000) | 0.0006 |
| 2.5 | f=0.2 Misroute+ForgeReceipt | no churn | 0.8595 | 0.9860 (0.9364) | 0.0034 |
| 2.5 | f=0.0 none | churn 1 h | 0.9938 | 0.7655 (0.5714) | 0.0027 |
| 2.5 | f=0.2 Drop+FastPing | churn 1 h | 0.5590 | 0.9976 (0.9916) | 0.0009 |
| 2.5 | f=0.2 Misroute+ForgeReceipt | churn 1 h | 0.8485 | 0.9815 (0.9272) | 0.0025 |
| 3.0 | f=0.0 none | no churn | 1.0000 | -1.0000 (-1.0000) | 0.0010 |
| 3.0 | f=0.2 Drop+FastPing | no churn | 0.5708 | 1.0000 (1.0000) | 0.0000 |
| 3.0 | f=0.2 Misroute+ForgeReceipt | no churn | 0.8595 | 0.9751 (0.8818) | 0.0007 |
| 3.0 | f=0.0 none | churn 1 h | 0.9938 | 0.7655 (0.5714) | 0.0003 |
| 3.0 | f=0.2 Drop+FastPing | churn 1 h | 0.5590 | 0.9976 (0.9916) | 0.0000 |
| 3.0 | f=0.2 Misroute+ForgeReceipt | churn 1 h | 0.8485 | 0.9563 (0.8013) | 0.0002 |

- **γ = 2.0 gives false positives, so the default is 2.5.** At 2.0 the honest ring has 0.0212 (no churn) and 0.0221 (churn) false positives, twice the target; at 1.5 it is 0.14 to 0.18. At 2.5 it is 0.0040 and 0.0027, at 3.0 0.0010 and 0.0003. The forged leaf set is detected at 0.9969 and 0.9934 (2.0), 0.9860 and 0.9815 (2.5), 0.9751 and 0.9563 (3.0), so 2.5 is the largest factor that keeps the forged-set detection above 0.98. The 1.5 that Castro et al. report does not carry over to a leaf set of 24.

As built in P4 (deviations from the plan above):

- **Own address:** the `RootReceipt` is a message of `SecureRouting`, a `PastryAppl` at its own address (`SecureRoutingAddress`), not at the router's address: the router's deserializer reads every message of its address as a route message. The node factory installs `SecureRouting` when `pastry_secure_routing` is true (always in certified mode: `CertifiedSocketPastryNodeFactory.getNodeSigner` takes the key and certificate of the key store it passes to the TLS layer; the direct simulator signs with `SimulatedSigner`, keyed by `random_seed`).
- **Wire:** `RouteMessage` version 2 adds the flags byte (bit 0 secure, bit 1 redundant copy; no router reads the second yet) after the target, and for a secure lookup the nonce and the originator handle. A message is written as version 2 whenever it carries a flag, whatever `pastry_protocol_router_routeMsgVersion` is (default still 1), so a hop that sends a secure lookup on keeps its flags and an ordinary message costs nothing more. The new `RootReceipt` (`ROOT_RECEIPT` of `SecureMessageType`) carries key, nonce, root handle, originator id, leaf set ids in ring order, time, credentials (the certificate) and signature; the signature covers all but the root's address, credentials and itself, and so binds the receipt to one originator and one lookup.
- **Where the receipt is made:** in `StandardRouter.receiveRouteMessage` whenever the lookup is delivered to this node (its next hop is itself), before the application sees it; this includes a node that a malicious strategy makes pick itself, which is the hook of the harness's forging colluder (`SecureRouting.isEmittingReceipt`, `receiptLeafSetIds`). The receipt is signed on the processing thread (`PastryNode.process`) and sent from its callback on the selector thread. The budgets are two `TokenBucketMap`s: `pastry_secure_receipts_per_second` (50, burst 100) for the node, and `pastry_secure_receipts_per_peer_per_second` (5, burst 10) per previous hop; a lookup over either gets no receipt and fails its test by timeout (`SecureLookupRingTest`). The originator named in a routed message is the sender's claim and the receipt goes to its address, so a hop could name a victim: the per-hop bucket bounds this to 5 receipts of about 1.8 KB per second per hop.
- **The test on the originator:** `RoutingFailureTest.check` looks at signature and certificate first (a receipt that does not verify is ignored, not a verdict, because everybody on the path knows the nonce), then the ring order and the root's membership of the leaf set, the key within the arc, the root closest, the density. The leaf set of a receipt runs from the counter-clockwise to the clockwise end and includes the root; for a ring smaller than the leaf set the whole ring is named once, starting at the node just counter-clockwise of the key, so that the spacing is one over the number of nodes. `IdSpaceMonitor.meanSpacing()` is the own leaf set's mean spacing, as planned. `PastryEndpoint.routeSecure(key, msg, hint)` returns a `CompletableFuture<LookupVerdict>`, and `SecureRouting.addListener` hears every verdict; `SecureLookup` on `Endpoint` stays P5. Pending lookups are bounded (`pastry_secure_max_pending_lookups`, 1024; the oldest fails).
- **A byte order trap:** `Id.toByteArray()` and `Id.build(byte[])` use the least significant byte first, so the id as a `BigInteger` has to reverse them. The first version of `DensityTest` did not, and its tests (ids built the same wrong way round) passed; the ring test showed it (every receipt `MALFORMED`), and the test now builds ids that differ in the top word.
- **Latency:** the 5 s default of `pastry_secure_receipt_timeout_millis` covers the whole lookup and its receipt. A lookup that is rerouted around a suspected next hop can take longer in the accelerated time of a direct test ring (11 s once), so the ring test allows 60 s. In the harness no honest lookup timed out.

#### After P8 (signed envelope, 2026-12-04, `q4-p8-integrity`)

`Behaviour.Modify` is in the harness: a malicious relay replaces the payload of every lookup request that passes it (a signed envelope keeps its signature and gets an altered payload with a hash that fits it, the attack of a relay that knows the format). `Scenario.signedLookups(true)` (cell label suffix ` signed`) sends every lookup request of the workload with `SendOptions.signed()`. `RunMetrics` gains four counters: `modifiedMessages` (payloads a malicious node altered), `alteredDeliveries` (lookup requests of the attack window that reached an application with an altered payload), `signedDelivered` and `signedDropped` (envelopes the endpoints delivered, and dropped as not verified, replay, stale or unreadable). The existing cells and baselines do not move; the new cells are in `baseline-signed-smoke.jsonl` (3 cells, 1 seed, `SignedLookupSmokeTest`, default build), N = 200, seed 1, `f = 0.2` for the attack:

| Cell | Lookup success | Altered payloads reaching the root's application | Payloads altered | Envelopes delivered / dropped |
| --- | --- | --- | --- | --- |
| f=0.2 Modify (unsigned) | 1.0000 | 99 | 100 | - |
| f=0.2 Modify signed | 0.8567 | 0 | 86 | 634 / 86 |
| f=0.0 signed | 1.0000 | 0 | 0 | 720 / 0 |

Reading:

- **Before:** without the envelope the root's application takes the altered payload of 99 of the 600 lookups (100 alterations were made) and answers them, so lookup success stays 1.0000: nothing notices. **After:** with `signed()` it never does (0 in 600), and every alteration that reached its destination was dropped and counted: 86 alterations were made, 86 envelopes dropped, and 86 of 600 lookups are the whole loss of lookup success.
- **The price of integrity is availability:** the altered lookups fail (lookup success 0.8567 against 1.0000): the envelope turns a silent corruption into a drop, which the originator can detect (a timeout, or a secure lookup, P4) and retry over redundant routes (P5). It does not make a relay deliver honestly.
- **No false drops:** in the honest ring 720 envelopes were delivered and none dropped (all nodes share the simulated clock, so no skew: the 120 s window is not tested by the harness, only by `SignedDeliveryRingTest`).
- **Replays** are not a harness behaviour: `SignedDeliveryRingTest` replays a captured envelope from other nodes within the window (dropped as duplicate, counted, the application sees the message once) and after the window (dropped as stale).

#### After P5 (constrained table and redundant routing, 2026-12-04, `q4-p5-secure-routing`)

The cells carry the label suffix `crt` (`Scenario.constrainedTable(true)`: secure routing and `pastry_secure_crt` on, the workload's secure lookups retried by `SecureLookup.root` when their failure test fails). The constrained table is opt-in per scenario so that the P0 to P4 baselines stay comparable. `ConstrainedTableMatrixTest` (`-Pintegration`, N = 200 and 1000, 5 seeds, with and without churn of median session 60 min) gives, as means of 5 seeds without churn:

| Cell | N | Constrained share | Proximity share | Secure lookup success | Success, honest true root | Lookup success (plain route) |
| --- | --- | --- | --- | --- | --- | --- |
| honest | 200 | 0.0000 | 0.0000 | 1.0000 | 1.0000 | 0.9998 |
| PoisonRows+FastPing, f = 0.2 | 200 | 0.2101 | 0.3145 | 1.0000 | 1.0000 | 1.0000 |
| Drop+FastPing, f = 0.2 | 200 | 0.2131 | 0.2825 | 0.7653 | 0.9930 | 0.5588 |
| Misroute+FastPing, f = 0.2 | 200 | 0.2088 | 0.2721 | 0.9953 | 0.9941 | 0.7813 |
| Misroute+ForgeReceipt, f = 0.2 | 200 | 0.1993 | 0.1937 | 0.9947 | 0.9982 | 0.8520 |
| PoisonRows+FastPing, f = 0.2 | 1000 | 0.1973 | 0.3440 | 1.0000 | n/a | 1.0000 |
| Drop+FastPing, f = 0.2 | 1000 | 0.1984 | 0.2800 | 0.7770 | n/a | 0.4883 |

- **The constrained table holds `f`:** in every attacked cell, with and without churn, the malicious share of the constrained table is 0.18 to 0.21 for `f = 0.2`, whatever the behaviour. The proximity table of the same nodes holds 0.27 to 0.34 in the cells that attack it (P1 and the certified tenure already keep it far below the P0 baseline of 0.46 to 0.53). The smoke cell `AdversarialRingSmokeTest.constrainedTableHoldsNoMoreThanTheMaliciousShare` (40 min of attack, so that the 10 min tenure has run out) shows the gap that the constrained table is for: in plain mode the proximity share is 0.51 against a constrained share of 0.20; in certified mode 0.43 against 0.20.
- **Secure lookups succeed:** for every lookup whose true root is honest, the secure lookup (first test, redundant retry if it fails) ends with the oracle's root in 0.99 or more of the cases without churn (0.99 with churn, 5 seeds). A lookup whose true root is a dropping colluder cannot succeed: the root is the node closest to the key, and it answers nothing, so no routing reaches another root; those are 20 % of the lookups in the `Drop` cell, which is why its overall success is 0.77 (the plain route reaches 0.56). The provisional target of 0.99 therefore holds for the honest-root lookups, not for all lookups; to answer a lookup whose root is a colluder, the caller asks for the replica set (`replicaSet(key, k)`), not for the root.
- **The retry matters:** with `Misroute+FastPing` and `Misroute+ForgeReceipt` the plain route reaches 0.78 and 0.85, and the secure lookup with its retry 0.995. The first version of the retry recovered none of the 11 density false alarms of the smoke cell, because the same root answered all copies and failed the density test again; unconfirmed roots (design 2d, as built) fixed it.
- **Cost:** honest messages per lookup are 35 to 51 at N = 200 and 166 to 262 at N = 1000 (the workload sends one plain and one secure lookup, and the table's maintenance runs in the same window; they are not comparable with the P0 to P4 cells, which have no maintenance). The retry and the neighbour statements add one `RequestNeighbours` and `SignedNeighbours` per verified root.
- **Not measured:** the f = 0.4 cells and the domain-outage cells (P7, P9); a ring with `N > 1000`; the latency penalty of a redundant lookup in wall-clock time (the harness has no latency model).

### Test strategy

The harness proves itself: with `f = 0`, delivery ratio and lookup success are 1.0 and convergence completes; with `Drop` at `f = 0.2`, lookup success is below a threshold that the analysis predicts (sanity, not a target). The baseline cells become the red tests of later phases, kept as `@Tag("adversary")` tests with thresholds that fail today.

As built in P0 (the build must stay green while the attacks still succeed): the smoke tests (`AdversarialRingSmokeTest`, default build) assert the honest cell exactly, assert that the `Drop` cell's attack succeeds today ("gap" assertion: lookup success < 0.9), and assert for both that no metric is worse than the recorded run by more than 0.05. The matrix test (`AdversarialBaselineMatrixTest`, `@Tag("integration")`) asserts lookup success ≥ 0.99 for the honest cells without churn and no regression of any cell's mean delivery ratio and lookup success against `baseline-matrix.jsonl` (slack 0.05). A phase that improves a cell re-records the baseline and turns the gap assertion into its target.

### Cost

Test code only, apart from two seams. Build time: the smoke subset adds < 1 min to the default build.

## 5. Part 2 — secure routing (Castro et al.)

Reference: M. Castro, P. Druschel, A. Ganesh, A. Rowstron, D. Wallach, "Secure routing for structured peer-to-peer overlay networks", OSDI 2002. Its three ingredients are secure id assignment (the CA, done), secure routing-table maintenance (constrained table), and secure message forwarding (routing failure test plus redundant routing). The design keeps the proximity table for normal, fast routing and uses the secure path only when a caller asks for it or a failure test fails, as the paper proposes.

### 2a. Cheap first step: several candidates per slot, random choice, hysteresis

Mechanism:

- `pastry_rtMax` default 3 in certified mode (`CertifiedSocketPastryNodeFactory` overrides the factory config; see question Q1). `RoutingTable` already sizes `RouteSet`s from it (`pastry/.../transport/TransportPastryNodeFactory.java:100`).
- **Random near-best choice:** a new `RandomizedRouterStrategy` replaces `AliveRouterStrategy` (`StandardRouter.java:88-110`) when secure routing is on. Among the live candidates of the best `RouteSet` (first entries of `getBestRoutingCandidates`, `StandardRouter.java:285-374`) it picks uniformly among those whose proximity is within `pastry_route_random_rtt_factor` (default 2.0) of the best, so PNS keeps most of its latency benefit while a single fast colluder no longer wins every message. Leaf-set routing stays deterministic (the root is defined by ids).
- **Replacement hysteresis** in `RouteSet.put` (`RouteSet.java:122-191`): a full set replaces its worst entry only if the newcomer is better by a margin (`proximity(new) < (1 - pastry_rt_replace_margin) × proximity(worst)`, default margin 0.2) **and** the worst entry has been in the set at least `pastry_rt_min_tenure_millis` (default 600 000) — unless the worst entry is dead (`:134-146`, unchanged). The set records the insertion time per entry (local state, not on the wire).
- **Domain-aware replacement** (part 5): a replacement may not reduce the number of distinct failure domains in the set.
- **Windowed RTT** (from C5, moved here because it is the cheap fix for `FastPing`): `MinRTTProximityProvider` keeps the median of the last `transport_proximity_window` (default 8) samples younger than `transport_proximity_max_age_millis` (default 600 000), instead of the minimum ever (`MinRTTProximityProvider.java:152-159`). The 5 s ping throttle (`:64`) becomes `transport_proximity_ping_throttle_millis`.
- **Unsolicited rows:** `StandardRouteSetProtocol` accepts a `BroadcastRouteRow` it did not ask for and puts every live handle (`StandardRouteSetProtocol.java:123-141`); `StandardRouter.checkForRouteTableHole` sends such unsolicited patches (`StandardRouter.java:414-475`). Rule: unsolicited rows are processed at most once per peer per `pastry_rt_unsolicited_row_interval_millis` (default 5 000, the existing patch throttle `StandardRouter.java:474`) and only the sender itself (the authenticated previous hop, as B1 does for leaf sets) is put directly; the other handles become **candidates** that need a second, independent source (a requested row from another node, or our own ping) before they may replace a tenured entry.

Wire/API: no wire change. `RouteSet` serialization already carries its capacity (`RouteSet.java:478-500`); with `rtMax = 3` `BroadcastRouteRow` and the rows pushed into `JoinRequest` (`pastry/.../join/JoinRequest.java:160`) grow about 3×. A join through ~4 rows × 16 columns × 3 handles × ~60 bytes is ~11 KB, under `pastry_socket_writer_max_msg_size = 20480` (`freepastry.params:85`); larger rings or many multi-addresses may cross it and fall back to a big-message socket. **Unsure:** the serialized size of a `SocketNodeHandle` with several addresses; Phase 1 measures it.

Params (new unless noted): `pastry_rtMax` (existing, 1 → 3 in certified mode), `pastry_route_random_rtt_factor = 2.0`, `pastry_rt_replace_margin = 0.2`, `pastry_rt_min_tenure_millis = 600000`, `pastry_rt_unsolicited_row_interval_millis = 5000`, `transport_proximity_window = 8`, `transport_proximity_max_age_millis = 600000`, `transport_proximity_ping_throttle_millis = 5000`.

Selector and simulator: all on the selector thread (`RoutingTable.put` asserts it, `RoutingTable.java:441`); the random choice draws from the node's `RandomSource`, which is seeded in the simulator. In production `SimpleRandomSource` wraps `java.util.Random` (`core/.../environment/random/simple/SimpleRandomSource.java:114`), which an observer can predict; the certified factory therefore gives the router a `SecureRandom`-backed `RandomSource` (new small class), while the simulator keeps the seeded one.

Test (red/green): harness cell `f = 0.2, Drop+FastPing, UNIFORM`: malicious share of proximity-table entries of honest nodes drops from the baseline (expected ≫ 0.2) to ≤ 0.3, and lookup success rises by a margin fixed after the baseline. Unit tests for `RouteSet.put` hysteresis and domain rule (property tests, part 7). Windowed RTT: unit test with a manual clock — one forged low sample no longer sticks.

Cost: routing-table memory ×3 (about 60 → 180 handles for N = 10⁴); more pings while sets fill (`RouteSet.put` pings every new handle, `RouteSet.java:163`); row messages ×3. Routing latency: mean stretch rises slightly (bounded by the RTT factor). **Unsure:** how much; the harness reports stretch as an extra metric.

As built in P1 (deviations from the plan above):

- **Switch:** `pastry_routing_hardened` (plain mode, default false) turns on the random next hop, the hysteresis and the unsolicited-row rule; `CertifiedSocketPastryNodeFactory` always hardens and uses `pastry_rtMax_certified` (3) instead of `pastry_rtMax` (1). The hysteresis is not applied in plain mode by default, because with one handle per slot a 10-minute tenure would freeze PNS.
- **Reference of the RTT factor:** the slot's upper-median live entry (of three, the second closest), not the closest. With the closest as reference, a colluder that appears 10× closer (the harness's `FastPing`) excludes every honest entry for any factor below 10, so the random choice would change nothing. With the median, at least half the live entries of a slot are always eligible.
- **Hysteresis:** a live entry younger than the tenure is not a replacement candidate at all; among the tenured ones the farthest is replaced if the newcomer is closer by the margin. Insertion times are local.
- **Unsolicited rows:** a row is solicited if it comes from a peer this node sent a `RequestRouteRow` to in the last 60 s (one answer per request), or from the node itself (the rows of its own join). An unsolicited row is taken in once per sender per 5 s; it puts its connection sender and handles for empty slots (the hole repair `checkForRouteTableHole` sends it for); a handle for an occupied slot becomes a candidate and enters only when a second, different sender names it ("or our own ping" is not implemented: in the simulator proximity needs no ping). Remembered peers and candidates are bounded (1024 each, least recently used out).
- **Windowed RTT** applies everywhere (transport layer, no switch); the provider keeps its name `MinRTTProximityProvider`. The domain-aware replacement rule stays in P7.
- **Randomness:** `rice.environment.random.SecureRandomSource` in certified mode; the simulator uses the environment's seeded source, and the P0 determinism test stays green.

### 2b. Routing failure test: signed root receipt and density test

Mechanism: a lookup with `SendOptions.secure()` carries a 64-bit random nonce. The node that delivers it as root (`StandardRouter.receiveRouteMessage`, `lsPos == 0`, `StandardRouter.java:236-240`) sends a `RootReceipt` directly to the originator: `(key, nonce, rootHandle, leafSetIds[≤ pastry_lSetSize], timestamp)` signed with the root's certificate key, plus the root's certificate (the originator is usually not a TLS peer of the root, so it cannot take the key from the TLS session). The originator checks: signature and certificate chain against the CA trust store (`CertifiedSocketPastryNodeFactory.trustStoreOf`); certificate CN equals the root's id; the key lies within the receipt's leaf-set range and the root is the closest id in it; **density**: the mean id spacing `μ_r` of the receipt's leaf set is compared with the originator's estimate `μ_l` of the global spacing (part 5 monitor, initially the mean spacing of its own leaf set); the test fails if `μ_r > γ · μ_l` (the set is too sparse: honest nodes were omitted) or `μ_r < μ_l / γ` (too dense: concentrated ids). Default `γ = 2.5` (planned 2.0; the harness showed 1.5 to 2.2 % false positives at 2.0, see "After P4"), tuned with the harness against false positives under churn. **Unsure:** the γ Castro et al. found best; I recall a value close to 1.5 for their setting, but the harness must decide. A missing receipt within `pastry_secure_receipt_timeout_millis` (default 5 000) also fails the test.

On failure the originator retries with redundant routing (2d); the lookup result returned to the caller says which path produced it.

Where:

- New package `rice.pastry.secure` (pastry module): `NodeSigner` (sign/verify with the node's key; in the simulator a deterministic `SimulatedSigner` that "signs" with a per-node secret known to the harness, so malicious nodes cannot forge honest receipts but runs stay deterministic), `RootReceipt` (a `PastryRawMessage`), `RoutingFailureTest`, `DensityTest`.
- `StandardRouter`: on root delivery of a message with the secure flag, emit the receipt (before handing the message to the application, so a malicious application layer is not involved; the root is honest or not as a whole).
- `CertifiedSocketPastryNodeFactory`: builds the `NodeSigner` from the key store it already loads (it passes `store` and `keyPassword` to `SSLTransportLayer`, `:113-115`).

Wire: `RouteMessage` version 2 (`pastry/.../routing/RouteMessage.java:288-335` documents v0/v1; `pastry_protocol_router_routeMsgVersion = 1`, `freepastry.params` "the version number of the RouteMessage"): adds a flags byte (bit 0 = secure, bit 1 = redundant copy) and, if secure, the nonce and the originator handle. New message type `RootReceipt` at the router's address. Receipts are sent directly over TLS to the originator.

API: `SendOptions.setSecure(boolean)` (local), and a new `rice.p2p.commonapi.SecureLookup` interface on `Endpoint` (see 2d) — existing `route()` calls are unchanged.

Params: `pastry_secure_routing = true` in certified mode, `false` in plain mode; `pastry_secure_receipt_timeout_millis = 5000`; `pastry_secure_density_gamma = 2.5`; `pastry_secure_receipts_per_second = 50` and `pastry_secure_receipts_per_peer_per_second = 5` (signing is CPU: part 3f).

Selector thread: verification of an RSA-2048 signature is cheap (tens of microseconds), signing costs about 1–2 ms (**unsure**: depends on the host; Phase 4 measures). Signing runs on the processing thread through `Endpoint.process` and comes back with `invoke()` (ARCHITECTURE.md "The processing thread"), bounded by the receipt budget so a lookup flood cannot fill the unbounded processor queue (`core/.../environment/processing/simple/SimpleProcessor.java:71`).

Test: harness cell `f = 0.2, Drop` with `secure()` lookups: without the test, failures are silent; with it, every dropped lookup is detected (detection rate ≥ 0.99, false-positive rate ≤ 0.01 under `f = 0` with churn). Cell `LieInJoin`-style roots (a colluder root answering with a colluder leaf set) fail the density test.

Cost per secure lookup: one extra message (~24 ids × 20 B + certificate ~1 KB + signature 256 B ≈ 1.8 KB), one signature at the root, one verification at the originator.

### 2c. Constrained routing table

Mechanism (Castro et al.): beside the proximity table, each node keeps a constrained table of the same shape whose entry `(row r, column c)` must be the live node whose id is numerically closest to the point `p(r, c)` = the local id with digit `r` replaced by `c` (digits above `r` equal to the local id, digits below `r` too). Such an entry is verifiable: anyone can compute `p` and check closeness. Filling and maintenance:

- For each slot, the node runs a **secure lookup of `p(r, c)`** (2b) and takes the verified root; the root's receipt also lists its leaf set, which fills neighbouring slots without more lookups when they share the root region. Rows beyond `⌈log16 N⌉ + 1` are empty and skipped (N from the part-5 estimate).
- A candidate learned elsewhere (rows, leaf sets) replaces an entry only if it is strictly closer to `p` **and** it is verified: it answers a direct request with a signed statement of its leaf-set neighbours that the density test accepts, or a second secure lookup confirms it. Dead entries are refilled by lookup.
- Periodic refresh every `pastry_secure_crt_refresh_millis` (default 3 600 000) of a random fraction of slots, to follow churn.

Routing with it: only secure lookups' redundant copies (2d) and constrained-table maintenance use it; normal messages use the proximity table.

Where: `rice.pastry.secure.ConstrainedRoutingTable` (reuses `RouteSet` with capacity 1 and a closeness-to-point policy instead of proximity), `ConstrainedTableMaintenance` (a `PastryAppl` like `StandardRouteSetProtocol`), `SecureRouter extends RapidRerouter` (installed through the new `getRouter` seam) which picks from the constrained table for messages with the redundant flag. Admission: entries pass `PastryNode`'s identity policy like the proximity table (`PastryNode.setIdentityPolicy`, `pastry/.../PastryNode.java:456-460`).

Wire: a `RequestNeighbours`/`SignedNeighbours` pair (the latter is a `RootReceipt` without a routed message, so one type with a flag).

Params: `pastry_secure_crt = true` (certified), `pastry_secure_crt_refresh_millis = 3600000`, `pastry_secure_crt_fill_rate_per_second = 2` (spreads the initial fill: ~60 lookups take ~30 s after join).

Selector and simulator: maintenance is timer-driven on the selector; in the simulator the fill runs at simulated speed. Join completes before the constrained table is full; until then, redundant routing falls back to the leaf set and the filled part.

Test: harness cell `f = 0.2, PoisonRows+FastPing`: malicious share in the constrained table ≈ `f` (± sampling error) while the proximity table's share is far above; secure lookups succeed with ≥ 0.99 (provisional, Q12).

Cost: ~60 extra handles per node; ~60 secure lookups at join (each ~h+1 messages plus one receipt) spread over ~30 s; refresh ~1 lookup per minute per node. **Unsure:** the paper reports the constrained table's latency penalty only for redundant copies; ours is the same because normal traffic stays on the proximity table.

As built in P5 (deviations from the plan above):

- **Classes:** `ConstrainedRoutingTable` is its own small class (one handle per slot, `pointOf`, `wouldImprove`, `candidatesFor`), not a `RouteSet` with a policy: a `RouteSet` pings and sorts by proximity, and none of that applies. `ConstrainedTableMaintenance` is a `PastryAppl` that receives no messages of its own; `RequestNeighbours`, `SignedNeighbours` and `LookupProbe` are handled by `SecureRouting`, which owns the signer, the receipt budget and the pending-request bookkeeping. `SignedNeighbours` is its own type, not a flag on `RootReceipt`, because a receipt names ids only and a statement has to name handles (a replica set is a set of handles); its signed bytes are those of a receipt for the point, so `RoutingFailureTest.check` checks both the same way. `SecureRouter extends RapidRerouter` is installed through `getRouter` when `pastry_secure_crt` is on (always in certified mode); `StandardRouter` gained two protected hooks for it, `getBestRoutingCandidates(RouteMessage, Id)` and `isWithinLeafSetRange`.
- **Fill:** a node starts `pastry_secure_crt_start_delay_millis` (60 s) after it is ready, so that its leaf set has settled. It queues every slot of the rows the ring populates (`⌈log16 N⌉ + 1` from `IdSpaceMonitor.estimatedNodeCount()`, the own digit's column left out) and takes one lookup or verification per tick, `pastry_secure_crt_fill_rate_per_second` (2) ticks per second. The root of a point is accepted into the slot whether or not it shares the slot's prefix (if no node does, the closest one is still the entry). Not built: filling neighbouring slots from the leaf set of a receipt; every slot has its own lookup or its own verified candidate.
- **Verified replacement:** a handle that the proximity table or the leaf set learns of (`routeSetChange`, `leafSetChange`) is a candidate if it would take its own slot (strictly closer to `p`, or the slot is empty or dead). It is asked for a `SignedNeighbours` about `p`, which must pass the failure test (it is the closest of its leaf set to `p`, the set is in ring order and dense enough), and in certified mode must pass the identity policy; a rejected handle is not asked again for 10 minutes. Candidates and rejections are bounded (256, 512). A dropping colluder answers no request, so its verification times out.
- **Refresh and sweep:** every `pastry_secure_crt_refresh_millis` (1 h) a random fraction of the filled slots, `pastry_secure_crt_refresh_fraction` (0.25, new), is looked up again; every `pastry_secure_crt_sweep_millis` (60 s, new) the empty slots and those whose entry died are queued. A node that learned of a closer node late (it joined, and the proximity table never saw it) therefore waits for the refresh: the ring test of `ConstrainedRingTest` sets the refresh to 5 s to converge in a ring that was still forming when the early nodes filled their tables.
- **A lookup that fails its test is repeated redundantly** (`SecureLookup.root`), so a false alarm of the density test does not leave a slot empty.

### 2d. Redundant routing to the replica set

Mechanism: after a failed failure test, or when the caller asks for it (`SecureLookup.replicaSet(key, k)`, used by join and later by Past for B3/C6), the originator sends `r` copies (`pastry_secure_redundancy = 4`) of the lookup, each starting at a different member of its own leaf set chosen to cover distinct failure domains, each forwarded **only via constrained tables** (redundant flag). Every copy's root returns a signed receipt. The originator unions the leaf sets of all verified receipts, keeps the `k` ids closest to the key that pass admission, and — Castro's neighbour-set anycast — contacts them directly for the operation. The lookup succeeds if at least one copy reached an honest root, which with independent paths has probability about `1 - (1 - (1-f)^h)^r`. (My arithmetic; the harness measures it.)

Where: `rice.pastry.secure.RedundantRouting`; API `rice.p2p.commonapi.SecureLookup` with `CompletableFuture<NodeHandleSet> replicaSet(Id key, int k)` and `CompletableFuture<NodeHandle> root(Id key)` (futures, following the futures migration), obtained via `Endpoint.secureLookup()` (returns an unsupported implementation in plain mode).

Past: redundant replica-set lookup replaces the trust in one root's answer when Past asks for `replicationFactor + 1` handles (`past/.../PastImpl.java:924`) and when the root checks the replica set (`PastImpl.java:715`, `:758`). That change belongs to B3/C6, after the futures migration (`q4-futures2`), and only uses this API.

Params: `pastry_secure_redundancy = 4`, `pastry_secure_lookup_timeout_millis = 15000`.

Test: harness Past scenario (in `past` module tests) `f = 0.2, Drop+Misroute`: replica-set lookups return the oracle's replica set with ≥ 0.99 (provisional).

Cost: `r × (h + 1)` messages plus `r` receipts per redundant lookup (≈ 4 × 5 + 4 = 24 messages for N = 10⁴), used only after a failed test or for critical operations.

As built in P5 (deviations from the plan above):

- **First hops:** the copies start at `pastry_secure_redundancy` (4) members of the originator's leaf set, drawn at random from the live ones. The choice of distinct failure domains waits for the `FailureDomainProvider` of P7. A copy is an ordinary secure lookup (own nonce, own receipt) with the redundant flag and a `LookupProbe` as its payload, handed to its first hop; the first hop and every later one forward it through `ConstrainedRoutingTable.candidatesFor` (the key's slot first, then entries that share at least as many digits and are closer, closest first) and then the leaf set candidates, never through the proximity table; `RandomizedRouterStrategy` leaves such a message alone. A node whose constrained table is still empty routes a copy by its leaf set alone.
- **The result:** each root whose receipt passed asks for a `SignedNeighbours` about the key (the receipt names ids, and the caller needs handles), and the replica set is the `k` handles closest to the key among the roots and the leaf sets of the statements that passed, filtered by the identity policy. A root whose receipt fails only the density test (an honest root does in about 1 % of lookups, a forging colluder always) is *unconfirmed*: it fills the places that the verified nodes leave empty and is never preferred to one. Without this, a retry of a lookup whose first test was a density false alarm fails the same way, because the same root answers again (the first run of the smoke cell retried 11 lookups and recovered none).
- **`root(key)`** does one plain secure lookup first and goes redundant only if its test fails; `replicaSet(key, k)` is always redundant. `PastryEndpoint.routeSecure` is unchanged: it still returns the verdict of the one lookup and leaves the retry to the caller (the harness calls `SecureLookup.root` when the verdict is not `PASSED`), because the application message of that lookup has already been delivered, or not, to whichever node got it. Time bounds: every receipt and statement waits `pastry_secure_receipt_timeout_millis`, the whole lookup `pastry_secure_lookup_timeout_millis` (15 s). The lookup timeout must be at least twice the receipt timeout (a copy without a receipt waits one, the statements wait another): `RedundantRouting.Config` refuses a shorter one, because otherwise one dropped copy fails the whole lookup, which is how `ConstrainedRingTest.replicaSetIsTheOraclesSet` failed under CPU load (receipt timeout 60 s of the test, lookup timeout 15 s). The lookup ends as soon as every copy (and then every statement) has settled; at the lookup timeout it ends with the verified receipts and statements that did arrive (one honest copy suffices) and fails only if no copy brought a receipt. A timeout while copies are still out returns the verified roots without their leaf sets, so the set can hold fewer than `k` handles; the result carries no count of the copies that answered.
- **Plain mode:** `Endpoint.secureLookup()` is a default method that returns `SecureLookup.unsupported()`; `PastryEndpoint` returns the node's `RedundantRouting` when it has secure routing, whether or not it has a constrained table (without one, the copies still go through distinct first hops and the leaf set). `ExpiringIdEndpoint` and `MultiringEndpoint` keep the default; Past does not use the API yet (B3/C6).

## 6. Part 3 — rate limiting and budgets

Principle: **at a limit, refuse or slow the newcomer; never evict honest established state.** Established state = TLS-authenticated sockets with recent traffic, and sockets of peers in the leaf set, either routing table, or with in-flight messages ("pinned").

All budgets are token buckets driven by the environment's `TimeSource` (manual in tests), held in bounded LRU maps keyed by peer or prefix (`IPv4 /24`, `IPv6 /64`; params `transport_prefix_bits_v4 = 24`, `transport_prefix_bits_v6 = 64`). A shared `org.mpisws.p2p.transport.util.TokenBucket` and `PrefixKey` utility (transport module) serve every layer. Everything runs on the selector thread, so buckets need no locks.

### 3a. Accept and handshake budgets (wire layer, C1)

Today: at most `transport_wire_max_handshaking_sockets_per_address = 32` per remote **IP** (`transport/.../wire/TCPLayer.java:65`, `:216-226`), 10 s handshake deadline, 64 datagrams per selection (`transport/.../wire/UDPLayerImpl.java:212`). 10 IPs in one /24 get 320 handshakes.

Change: key the handshake count by prefix; add an accept token bucket per prefix and a global one; add a global cap on sockets in the handshake. At the limit the newly accepted socket is closed at once (no read). Datagrams: a per-prefix datagram bucket before the magic-number layer; excess datagrams are dropped unread beyond the 64-per-selection cap.

Params: `transport_wire_max_handshaking_sockets_per_prefix = 32` (replaces the per-address param), `transport_wire_max_handshaking_sockets = 256`, `transport_wire_accept_rate_per_prefix = 10/s` burst 20, `transport_wire_accept_rate = 100/s` burst 200, `transport_wire_datagram_rate_per_prefix = 200/s` burst 400.

### 3b. Two socket pools (limit-sockets layer, C1)

Today: `LimitSocketsTransportLayer` (layer 3, below TLS) closes the least recently used socket beyond `pastry_socket_scm_max_open_sockets = 300` (`transport/.../limitsockets/LimitSocketsTransportLayer.java:92`, `:150-162`), counting pre-TLS sockets, so 10 IPs × 32 handshakes evict every TLS peer (ROADMAP C1).

Change: an `LSSocket` starts in the **unauthenticated pool** (`pastry_socket_scm_max_unauthenticated_sockets = 128`) and moves to the **established pool** (`pastry_socket_scm_max_open_sockets = 300`, existing) when a layer above calls `handshakeCompleted()` (`P2PSocket.java:107`; the priority layer calls it after reading its header, `transport/.../priority/IncomingSocketDispatcher.java:101-111`; `SocketWrapperSocket.java:177` passes it down, so `LSSocket` can intercept it). Overflow of the unauthenticated pool closes the **oldest unauthenticated** socket (they are all equally untrusted and young ones may be honest). Overflow of the established pool closes the least recently used **unpinned idle** established socket; if all are pinned, the new socket is refused. Pinning: a `SocketPinPolicy` callback set by the Pastry factory answers "is this address in my leaf set / routing tables / has in-flight messages" (the layer only sees addresses, so the policy maps address → handle through the node). Outgoing sockets the node opens itself count in the established pool from the start.

### 3c. Bounded handshake executor (ssl layer, C1)

Today: TLS delegated tasks (the RSA work) run on the shared processing thread (`transport/.../ssl/SSLSocketManager.java:348-356`) behind an unbounded `PriorityBlockingQueue` (`SimpleProcessor.java:71`), so a handshake flood delays Glacier, replication and every other `process()` caller.

Change: `SSLTransportLayer` gets its own `ThreadPoolExecutor` (`transport_ssl_handshake_threads = 2`, bounded queue `transport_ssl_handshake_queue = 64`); results come back with `invoke()` as today. On rejection the socket is closed (only incoming, unauthenticated sockets can be rejected; an outgoing handshake the node started waits in a separate small reserved slot so the node can always dial its own neighbours). Also enables TLS session resumption later (ARCHITECTURE.md TODO, `SSLTransportLayer` handshake) — not in scope.

Simulator: not involved (no TLS); the executor is created by the socket factory only.

### 3d. Per-peer message budgets and fair scheduling (priority layer, C2)

Today: the reader delivers each complete message synchronously into the stack on the selector thread (`transport/.../priority/PrimarySocketBufferReader.java:117`); selection keys are shuffled each pass (ARCHITECTURE.md "The selector thread"), so sockets are served roughly fairly, but a peer with many sockets or a cheap-to-send, costly-to-handle message stream gets an unfair share, and the outgoing queue is per destination (`transport/.../priority/PeerMessageWriter.java:108`, bounded at 30).

Change (recommended first step, Q5):

- A per-peer message bucket (key: the authenticated identifier once known, else the prefix) checked in `PrimarySocketBufferReader.done` and `BigMessageReader` before `messageReceived`. When empty, the reader **stops reading** that socket (does not re-register read interest) and schedules a timer to resume when the bucket has a token. TCP backpressure then slows the sender; nothing is dropped, and other peers are unaffected.
- A per-prefix bucket on top, so many identities behind one /24 share one allowance.
- Selector time cap: at most `pastry_socket_max_messages_per_pass = 256` messages delivered per selector pass across all peers; the remainder resume next pass (also bounds latency for timers).
- Deficit round robin with per-peer inbound queues (full fair queuing) is option (b) in Q5, only if the harness or a socket flood test shows starvation remains.

Params: `pastry_socket_peer_msg_rate = 200/s` burst 400, `pastry_socket_prefix_msg_rate = 1000/s` burst 2000, `pastry_socket_max_messages_per_pass = 256`. Established, pinned peers get a 4× allowance (`pastry_socket_pinned_rate_factor = 4`) so maintenance bursts of honest neighbours are never throttled first.

### 3e. Receive-memory budget with per-peer shares and deadlines (C3)

Today: a node-wide budget `pastry_socket_writer_max_big_msg_in_flight = 64 MB` for big messages (`transport/.../priority/BigMessageBudget.java:45`, enforcement `BigMessageReader.java:108`, `:134`); no per-peer share, so one peer can hold the whole budget; no deadline for a slowly trickled big message. Past app sockets and FileTransfer have their own unbudgeted allocations (ROADMAP C3).

Change: `BigMessageBudget` becomes a `ReceiveBudget` with per-peer accounts: a peer may hold at most `max(pastry_socket_receive_min_share = 1 MB, total / (2 × activePeers))` and pinned peers at least their minimum share even when the pool is full. Each big message has a deadline derived from its size and a minimum rate (`pastry_socket_receive_min_rate = 16 KB/s`, minimum 10 s); a reader that misses it is closed and its reservation released. App sockets (`rice.pastry.socket.appsocket`, Past) and FileTransfer reserve from the same budget through a small interface in the transport module; their own caps stay. Glacier sync and Past preallocation (ROADMAP C3) wait for the futures migration for their call sites; the budget API is ready before.

Params: `pastry_socket_receive_budget = 67108864` (renames the existing in-flight param), `pastry_socket_receive_min_share = 1048576`, `pastry_socket_receive_min_rate = 16384`.

### 3f. Admission and maintenance budgets (overlay, C1–C3, 4.6.2)

Work a remote peer can trigger at will, with today's code and the proposed budget:

| Trigger | Today | Budget (per peer / global) | At the limit |
| --- | --- | --- | --- |
| `JoinRequest` at the root → leaf-set answer | answered whenever ready (`ConsistentJoinProtocol.java:414-441`) | 2/min per joiner id, 20/s global | ignore (joiner retries with backoff, `:311-316`) |
| `JoinRequest` at an intermediate hop → pushes rows (`:355-394`) | always | counts against the routed-message bucket of the previous hop | backpressure (3d) |
| `RequestRouteRow` → full row (`StandardRouteSetProtocol.java:145-153`) | always | 1/s burst 5 per peer | ignore |
| unsolicited `BroadcastRouteRow` | processed always | 1 per 5 s per peer (2a) | ignore |
| `RequestLeafSet` with lease → puts sender in leaf set (`PeriodicLeafSetProtocol.java:241-268`) | always | 1/s burst 5 per peer | ignore |
| identity probes (TLS connect per unauthenticated handle) | ≤ 32 in flight, 5 s back-off (`CertifiedSocketPastryNodeFactory.java:59-62`, `:167-171`) | add 1 probe per 10 s per source peer that supplied the handle | handle not admitted now |
| secure-routing receipts and signed neighbour statements | new | 5/s per requester, 50/s global (2b) | no receipt (requester's test fails and retries redundantly: a flood only degrades the flooder) |
| route-table hole patches sent (`StandardRouter.java:414-475`) | 5 s per prev hop, map unbounded (`:478`) | same, map becomes LRU-bounded | — |

Where: one `MaintenanceBudget` object per node (`rice.pastry.secure` or `rice.pastry.standard`), consulted by each protocol; params `pastry_budget_*` with the defaults above.

### Test strategy for part 3

- Unit tests per layer with a manual `TimeSource` and the existing test transport helpers (`TLTest` in the transport test-jar): buckets refill, pools move sockets on `handshakeCompleted`, pinned sockets survive a flood, the handshake executor rejects beyond its queue.
- Red/green socket tests (pastry test-jar, `-Pintegration` where they need TLS): **(R1)** 10 addresses in one /24 (loopback aliases 127.0.0.x, which are distinct addresses in one /24) open 32 handshakes each → today every TLS peer of a 4-node certified `SocketRing` is evicted (fails), after 3a+3b none is (passes). **(R2)** a TLS handshake flood delays a `process()` task by > 1 s today, < 100 ms after 3c. **(R3)** one authenticated peer floods `RequestRouteRow` → today the victim answers all and its leaf-set maintenance latency grows; after 3d/3f its maintenance stays within bounds. **(R4)** a peer trickles a 4 MB big message at 1 KB/s → today it holds its reservation indefinitely; after 3e it is closed at its deadline.
- Harness: 3f budgets also run in the simulator (they are overlay code), so harness cell "malicious nodes send `RequestRouteRow`/`JoinRequest` floods" measures resource amplification before and after.

### Cost

Per peer: one bucket (~32 bytes) in a bounded map (`pastry_socket_budget_max_peers = 10000`, LRU, matching the identity-layer bound). CPU: a few arithmetic operations per message. Behaviour risk: throttling honest bursts — mitigated by the pinned factor and by pausing (not dropping) established peers.

## 7. Part 4 — secure join (C4) and authenticated liveness (C5)

Only the parts that interact with parts 2 and 3.

### Secure join

Today: `InitiateJoin.getHandle()` takes the first non-dead bootstrap (`pastry/.../join/InitiateJoin.java:74`); the joiner completes with the first accepted `JoinRequest` from an authenticated sender (`ConsistentJoinProtocol.java:397-412`) and adopts its leaf set and rows (`completeJoin`, `:451-472`).

Change (certified mode):

1. **Nonce:** `JoinRequest` carries a random 64-bit nonce; an accepted answer must echo it (stops replays of old answers; `JoinRequest` wire change).
2. **Several bootstraps:** the joiner sends join requests through `pastry_join_bootstraps = 3` distinct bootstraps (distinct failure domains where known), collects the accepted answers for `pastry_join_collect_millis = 5000` after the first, and merges them: the candidate leaf set is the `lSetSize` admitted ids closest to its own id from the union.
3. **Root-closeness and density:** each answer's root must be the closest id to the joiner in its own leaf set and the joiner's id must fall inside the leaf-set range; the merged set must pass the density test (2b) against the spacing estimate derived from the bootstraps' leaf sets. An answer failing either is discarded; if all fail, the join retries via other bootstraps and logs.
4. **Signed answers:** once part 2b exists, the root's answer is a `RootReceipt` (same message shape), so a malicious intermediate cannot alter it.
5. **Secure lookup of the own id:** after the leaf set is formed, the joiner runs `SecureLookup.replicaSet(ownId, lSetSize)` (2d) and merges the verified result; this catches a set of colluding bootstraps that all route into the same colluder region, as long as one redundant copy reaches an honest root.

Interaction with budgets: the root's answer rate is limited (3f); the joiner's retries back off (`ConsistentJoinProtocol.java:311-316`).

Test: harness `LieInJoin` at `f = 0.2` (and the variant "the bootstrap itself is malicious"): today the joiner adopts a colluder leaf set (convergence never reaches the oracle while the colluders keep answering); after: the joiner's leaf set equals the oracle's in ≥ 0.99 of joins. Cost: 3× join messages, one secure lookup per join.

### Authenticated liveness

Today: liveness pings and pongs go over UDP with a nonce that only stops off-path forgers (`LivenessTransportLayer.java:375-400`, `:424-433`); proximity takes the minimum RTT ever (fixed in 2a).

Change: when a TLS socket to the peer exists, the two sides exchange a random 256-bit **liveness key** over it (a small control message in the priority layer, which knows the socket and the identifier); pongs on UDP to that peer carry `HMAC-SHA256(key, nonce ‖ timestamp)` truncated to 128 bits; a pong without a valid MAC does not mark a certified peer alive or update its RTT. Without a key (no TLS session yet) a UDP pong may still mark a route alive but **never** an authenticated handle, matching `q4-wb-overlay`'s "only a connection this node opened to a certified handle marks its route alive" (`bcf26f9d`). **Unsure:** whether JDK 25 exposes TLS keying-material exporters (RFC 5705) on `SSLSession`/`ExtendedSSLSession`; if it does, the key can be derived instead of exchanged — the exchange is the safe default.

Where: `org.mpisws.p2p.transport.liveness.LivenessTransportLayer` (verify), `PongMessage` (MAC field), priority layer (key exchange on established sockets), `HmacKeyStore` bounded like the liveness trackers (`pastry_socket_liveness_max_trackers`). Params: `transport_liveness_hmac = true` in certified mode.

Test: unit test — an on-path echo of a ping (correct nonce, no MAC) no longer marks a certified peer alive (red today: `LivenessTransportLayer.java:383-393` accepts it). Cost: 32 extra bytes per pong; one HMAC per pong.

## 8. Part 5 — diversity, id-space monitoring, partitions, churn

### Failure domains

A node's failure domain is a small record `(operator, asn, site)`; each part is optional. Sources, in order of trust (Q4):

1. **Certificate extension** (certified mode): the CA adds a non-critical extension with a private OID holding the domain record; `NodeIdCertificate` parses it; the TLS layer already has the peer certificate (`SSLTransportLayer.OPTION_CERT_SUBJECT`, ARCHITECTURE.md "Trust model"), so a handle authenticated over TLS gets a CA-asserted domain. `CertificateAuthorityTool` (`pki/.../x509/CertificateAuthorityTool.java`, extensions at `:286-288` for the CA) gains `-domain operator=..,asn=..,site=..`.
2. **Operator config**: a params entry mapping prefixes to domains (`pastry_domain_map = 10.1.0.0/16=opA/64512/zrh, ...`), for deployments without the extension.
3. **IP prefix fallback**: IPv4 /16, IPv6 /32 as a weak stand-in for "same network".

Use: (a) `RouteSet` replacement must not reduce distinct domains (2a); among equal-proximity candidates, prefer a new domain; (b) redundant routing picks first hops in distinct domains (2d); (c) the join picks bootstraps in distinct domains (part 4); (d) the leaf set cannot be chosen (ids define it), so its domain entropy is **monitored** and logged. In the simulator the harness assigns domains (part 1) through the same `FailureDomainProvider` interface.

### Id-space distribution monitoring

`IdSpaceMonitor` (`rice.pastry.secure`): estimates N from the leaf-set span (`N ≈ 2^160 × lSetSize / span`) and, independently, from the spacing seen in verified receipts and constrained-table lookups; keeps a robust (median) global spacing estimate `μ_l` for the density tests; flags a local anomaly when the own leaf set is denser than `μ_l / γ` (possible id concentration, 4.1.2) and logs it through the rate-limited security log (`q4-wb-runtime`, `ca6e9ef1`). Exposed as a metric for operators.

### Partition detection and healing

Today: `PartitionHealer` exists (`pastry/.../standard/PartitionHealer.java:87`, rejoin via a `JoinRequest` routed to the own id through a candidate, `:330-346`) but no factory installs it; only tests use it. Detection signals: N estimate drops by more than half within `pastry_partition_window_millis`; a secure lookup of the own id through a random distant node returns a different root; one leaf-set half empty while the other is full. Healing: install `PartitionHealer` in certified mode, with candidates restricted to authenticated handles and bootstraps, and rejoin through the secure join path (part 4); budgeted like joins.

### Churn hysteresis and availability history

- `AvailabilityHistory`: bounded LRU (10 000 entries) of per-handle uptime and the number of dead→alive flaps in the last hour.
- A handle that flapped more than `pastry_churn_max_flaps_per_hour = 3` is not inserted into a full routing-table slot and is a last-choice candidate in routing; tenure (2a) prevents rotation attacks (`ChurnRotate`).
- Liveness: the TODO "count a number of failures before marking a peer faulty" (`LivenessTransportLayer`, ARCHITECTURE.md TODO list) is left as is; changing failure detection is out of scope (it shifts consistency/latency trade-offs). **Unsure** whether it should be in scope; Q13.

Test: harness — `K = 16` domains, PNS monoculture: diversity entropy of routing tables rises from baseline to ≥ 0.8 normalised; a domain outage's recovery time drops; `ChurnRotate` at `f = 0.2` no longer raises the malicious share over time; a forced split (simulator link cut between two halves of the ring, a new simulator hook) is detected within the window and healed.

Cost: small; monitor runs on existing messages; healer one join per check interval (`partition_handler_check_interval = 300000`, `freepastry.params`).

## 9. Part 6 — message integrity and replay

### End-to-end signed envelope (opt-in)

Mechanism: `PastryEndpoint.route(..., SendOptions.signed())` wraps the application message in a `SignedEnvelope(originHandle, originCert?, timestamp, nonce, payloadHash, signature)` signed with `NodeSigner` (part 2b; one signing service). The destination's endpoint verifies before `Application.deliver` and passes the authenticated origin through a new `DeliveryContext` argument (`deliver(Id, Message, DeliveryContext)`, default method delegating to the three-argument `deliver(Id, Message, NodeHandle previousHop)` added in `5882a2f9`, `core/.../p2p/commonapi/Application.java`). A message that fails verification is dropped and counted. The certificate is included on first contact and omitted when the receiver has it cached (bounded cache).

### Replay windows

`ReplayWindow` (`rice.pastry.secure`): accepts a signed operation if `|now − timestamp| ≤ pastry_replay_window_millis` (default 120 000) and `(origin, nonce)` was not seen within the window; per-origin bounded set (LRU of 10 000 origins × at most 1 024 nonces per origin per window; over the cap the oldest nonces are dropped and timestamps older than the oldest kept nonce are rejected).

### Relation to B2 and C6

B2 (random 64-bit request ids bound to the expected responder) protects request/response pairs between two nodes that talk directly; it needs no signatures. The signed envelope covers routed messages whose origin must be authentic at the root (a Past insert or refresh routed over insiders). C6 (signed refresh with a counter, signed mutable content) uses the same `NodeSigner` and `ReplayWindow`; a strictly increasing counter per (owner, object) replaces the nonce set for refreshes. Order: this part provides the primitives; B2/B3/C6 adopt them after the futures migration.

As built in P8 (deviations from the plan above):

- **`SendOptions.signed()` is a map, not an instance.** `PastryEndpoint.route(..., Map<String, Object> options)` takes the options of the transport, so `SendOptions.signed()` (and `signed(Map)`, to add transport options) returns the options map with the key `OPTION_SIGNED`; `SendOptions.isSigned(Map)` reads it. A node without secure routing (`pastry_secure_routing` off, plain mode) throws `IllegalStateException` at `route`: the signer is the `NodeSigner` of `SecureRouting`, the one signing service (certified mode: the node's RSA-2048 key, decision Q3 (c)).
- **Signing is asynchronous.** `route` returns a receipt at once; the message is signed on the processing thread and routed from the selector thread when the signature is done (`SignedDelivery.seal`). Cancelling the receipt before that stops the route; a failed signature is reported to `DeliveryNotification.sendFailed`. The `sent` notification carries the receipt of the route, not the first one.
- **The envelope is a message of the application's own address**, with the reserved type `Short.MIN_VALUE` (`SignedEnvelope.TYPE`): every hop forwards it unchanged, and `PastryEndpointMessage.checkRawType` refuses an application message with that type. `Application.forward` of the hops sees a `SignedEnvelope` instead of the application's message: an application that adopts `signed()` has to look through it (a later change; Past and Scribe are not adopted yet).
- **What is signed:** `(domain tag, version, origin id, key, payload type, timestamp, nonce, SHA-256 of the payload)`. The key is in it, which the plan did not name: an envelope that is re-routed to another key is dropped (`SignedDeliveryRingTest.envelopeIsBoundToItsKey`). The payload type is in it too. The priority of the payload is not signed (it only orders the queues of the transport).
- **Verification order at the destination** (`SignedDelivery.open`): hash of the payload, signature and certificate, `ReplayWindow` (only an authenticated origin takes memory there), and only then the payload is read by the application's deserializer. A wrong signature, a missing certificate, a duplicate, a stale timestamp and an unreadable payload are five counters of `PastryEndpoint.getSignedDelivery()`.
- **Certificate:** sent with the first envelope to a key and again after `pastry_signed_certificate_resend_millis` (60 s); a receiver caches the certificate of an origin once an envelope with it verified (bounded, `pastry_signed_certificate_cache_size`, least recently used out). The sender cannot know who the root of a key is, so "omit when the receiver has it cached" is a guess per key: if the root of the key changed within the interval, the first envelope to the new root is dropped and counted as `missingCertificateCount` (the sender is not told). A reply that asks for the certificate is the better answer when Past adopts the envelope; the resend interval bounds the loss until then. A signer without certificates (the simulator's) never sends one.
- **`DeliveryContext(previousHop, authenticatedOrigin)`** is a record in `rice.p2p.commonapi`; `Application.deliver(Id, Message, DeliveryContext)` is a default method delegating to the three-argument one, and the endpoint now calls it for every routed message (unsigned: origin null). The origin is the handle in the envelope, whose id the signature proves; its address is not proven.
- **`ReplayWindow`:** as planned. Over the nonce cap the oldest nonce goes and its timestamp becomes the floor of that origin, and a timestamp at or below the floor is stale (not only "older than the oldest kept nonce": the replay of the dropped nonce itself must not pass). Nonces outside the window are dropped first and set no floor. One window per endpoint (lazily, with the first signed message), not per node.
- **Wire:** `SignedEnvelope` version 0, `byte version, NodeHandle origin, byte flags (bit 0: certificate), [certificate, at most 8 KiB], long timestamp, long nonce, byte[32] hash, signature (at most 1 KiB), short payloadType, byte payloadPriority, int payloadLength, payload`. The payload is bounded by `pastry_signed_max_payload_bytes` (1 MiB) before it is read; every field is bounded and a truncated envelope is refused (`SignedEnvelopeWireTest`).
- **Not built:** replays as a harness behaviour (they are ring tests), Past and Scribe adoption, a failed-verification feedback to the sender, a signed `route` for `routeSecure`.

Test: harness `Modify` behaviour (a relay changes the payload of routed messages to a target application) — today the root's application receives the altered payload; with `signed()` it never does, and replays of a captured signed message within and after the window are rejected (window replay: dropped as duplicate; old: dropped as stale).

Cost: one RSA signature per signed message at the origin (~1–2 ms, processing thread), one verification at the destination, ~300 B per message plus ~1 KB on first contact. Opt-in only.

## 10. Part 7 — implementation hygiene

### Dependency vulnerability scanning

Today: no scanner in the build (plugins in `pom.xml`: compiler, jar, javadoc, surefire, assembly, enforcer, spotless). Proposal (Q8): generate a CycloneDX SBOM in every build (offline, plugin `org.cyclonedx:cyclonedx-maven-plugin`), and scan it in a separate `-Psecurity-scan` profile (OWASP `dependency-check-maven`, needs network and an NVD API key) or in CI with OSV-Scanner. The default build stays offline. **Unsure:** current plugin versions; pick ones at least two weeks old when implementing.

### Explicit protocol state machines with property-based tests

Start where the state is implicit and security-relevant:

1. `ConsistentJoinProtocol`: states `IDLE → JOINING(attempt) → COLLECTING(answers) → PROBING_LEAFSET → READY ⇄ NOT_READY(lease lapsed)`; today encoded in `joinEvent`, `tryingToGoReady`, `gotResponse` and `PastryNode.isReady()` (`ConsistentJoinProtocol.java:397-512`). Extract a pure `JoinStateMachine` (events in, actions out) that the protocol drives; property: "an accepted answer changes state only in COLLECTING and only with the current nonce", "READY only after every leaf-set member answered".
2. `PeriodicLeafSetProtocol` leases: pure lease bookkeeping; property: "never ready while a lease it issued to a faulty node is outstanding".
3. `RouteSet` replacement policy (2a): pure function; properties: never replaces a live entry by a worse one, never reduces domain count, respects tenure.
4. Token buckets and pools (part 3): never negative, never above burst, pinned never evicted.

Tool (Q7): jqwik is the usual choice, but it is a JUnit 5 platform engine and this build runs the JUnit 6 platform (`pom.xml:126` comment); **unsure** whether a jqwik release supports it. Recommendation: a one-hour spike; if jqwik does not run, use seeded randomized JUnit tests with shrinking-free generators (plain loops over `SimpleRandomSource`), and Jazzer (already in the build, `pom.xml:46`) for the byte-level parsers.

As built (join state machine, before P6; item 1 only, items 2 to 4 are not built):

- **Tool (Q7): jqwik runs.** It is a test dependency of `modules/pastry` (`IdPropertyTest` ran before) and works on this build's JUnit platform; the property tests of the machine use it (`JoinStateMachinePropertyTest`, 14 properties). The seeded-loop fallback was not needed.
- **Where:** `rice.pastry.join.JoinStateMachine<H>` is pure: `handle(Event)` returns the list of `Action`s, the state (phase, join attempt, set of nodes that answered) is already the one after the event. `ConsistentJoinProtocol` feeds it what happens on the selector thread and carries out the actions; nothing moved off the selector thread. A handle is data (`H`), the leaf set comes in as a `LeafSetView` snapshot (window to hear from, complete or not, edge members). The node's ready flag comes in as a `BooleanSupplier` that the machine asks only when it needs it, at most once per decision, because `PeriodicLeafSetProtocol.isReady()` has effects (it renews leases and commits the ready state).
- **Phases as built:** `IDLE → JOINING(attempt) → PROBING_LEAF_SET(answered) → READY ⇄ NOT_READY`. There is no `COLLECTING` state: today the first usable accepted answer ends the join (`JOINING → PROBING_LEAF_SET`). P6 adds `COLLECTING` between them, at the point where `AcceptedAnswerReceived` decides `AdoptAnswer` today: the decision (is this answer taken?) is separate from the transition (`ProbingRequested`, after the answer was adopted), so P6 changes the first without touching the second.
- **No nonce today.** `JoinRequest` carries none, so "an accepted answer changes state only with the current nonce" cannot be a property yet. What is enforced and tested: an accepted answer is adopted only in `JOINING`, only while the node is not ready, and only from an authenticated sender, and the answer itself changes no state (the state changes with `ProbingRequested`). `joinAttempt` counts the join requests sent while joining (reset at `JoinInitiated`), and nothing reads it yet: it is where P6 binds the nonce.
- **`READY` and `NOT_READY` mirror the node's ready flag** (`PastryNodeListener.pastryNodeReady`), they are informational. A lapsed lease moves the node to `NOT_READY` and the join protocol does not probe the leaf set again for it (pinned by `PeriodicLeafSetLeaseTest`): only a stalled selector does (`StallDetected`, which takes the ready strategy back and probes again). `READY` as the result of the handover means "handed over to the ready strategy", the node may still wait for its leases.
- **Properties tested:** a probe request goes out only while probing; readiness is handed over only after every member of the leaf-set window answered since the probing started, only when the leaf set is complete or its window full, and only while the node is not ready (and then the retry timer is stopped); probing starts once and forgets the old answers; a stall followed by probing asks the whole window again; the phase changes only as the diagram says; the join attempt grows only while joining.
- **Three join bugs found by the extraction, fixed in `B:` commits of their own (the pins in `ConsistentJoinProtocolStateTest` were turned into the correct expectations):** (1) a stall of the selector while the node is `IDLE` or `JOINING` is ignored by the machine (no readiness to take back, no leaf set to probe), so the join retries go on and the later answer is adopted; after an accepted answer a stall still takes the readiness back and probes again (the machine's action `ProbeLeafSetAgain`). (2) A retry tick that arrives after the retry timer was stopped is ignored (it threw a `NullPointerException` on the selector thread). (3) The probing ends (`READY`, retry timer stopped) at the first decision that sees the node ready: when the last member answered, a member is lost, or at a retry tick; nothing is handed over then. The machine still asks the ready flag only where it asked before, so no lease is renewed earlier than before.
- **One deviation of behaviour:** the set of nodes that answered was a `TimerWeakHashMap` (entries dropped after 5 minutes, or by the garbage collector); the machine has no timers, so it keeps an answer until the next probing starts. To keep the memory bound, the machine remembers at most 64 answers while it is not probing (`MAX_ANSWERS_REMEMBERED_OUTSIDE_PROBING`); while probing the set is unbounded as it was, and is cleared when the probing starts. Observable difference: none in the tests; an answer older than 5 minutes during one probing is no longer forgotten.
- **Not in the machine:** the root's side of a join (`respondToJoiner`, the join budget, the rows of a join request), the gossip of failed nodes (`failed`, cleanup task), the leaf-set maintenance. `initiateJoin` is called once per node; a second call while probing would set `JOINING` again (the old code kept both flags).
- **Item 2 (leases) did not fall out of this:** `PeriodicLeafSetProtocol` mixes lease bookkeeping with sends and the ready strategy; it needs its own extraction.

## 11. Phased plan

Each phase is independently mergeable (own branch/worktree, cherry-picked into `java25-upgrade`, both builds green), with red tests that fail on the commit before it. Sizes are rough and include tests.

| Phase | Content | Depends on | Size |
| --- | --- | --- | --- |
| **P0 Harness** | Part 1: `AdversarialRing`, behaviours, oracle, metrics, churn, domains, determinism test, two seams (`leafSetForJoiner`, `getRouter`); baseline table recorded | — | L |
| **P0b Hygiene I** | SBOM in build, `-Psecurity-scan` profile; jqwik spike | — (parallel to P0) | S |
| **P1 Cheap routing** | 2a: `rtMax` 3 (certified), randomized near-best strategy, hysteresis, unsolicited-row rule, windowed RTT, SecureRandom-backed routing randomness | P0 | M |
| **P2 Socket budgets** | 3a, 3b, 3c: prefix buckets, two pools with pinning, bounded handshake executor; `TokenBucket`/`PrefixKey` utilities; socket red tests R1, R2 | — (needs only unit/socket tests; after `q4-wb-runtime`) | M |
| **P3 Peer budgets** | 3d, 3e, 3f: per-peer/prefix message buckets with read pausing, per-pass cap, receive budget with shares and deadlines, maintenance budgets; R3, R4, harness flood cells | P2 | L |
| **P4 Failure test** | 2b: `NodeSigner` (real and simulated), `RootReceipt`, `RouteMessage` v2, density test, `IdSpaceMonitor` spacing estimate, receipt budget | P0, P3 (receipt budget) | L (built 2026-11-29) |
| **P5 Constrained table + redundant routing** | 2c, 2d: constrained table and maintenance, `SecureRouter`, `SecureLookup` API | P4 | L (built 2026-12-04) |
| **P6 Secure join + HMAC liveness** | Part 4: nonce, multi-bootstrap merge, root-closeness, density, own-id secure lookup; liveness key exchange and HMAC pongs | P5 (join uses `SecureLookup`), P1 (windowed RTT) | M–L |
| **P7 Diversity and churn** | Part 5: `FailureDomainProvider` (cert extension + CA tool option, config, prefix), domain-aware selection, id-space anomaly flags, partition detection + healer wiring, availability history | P1 (selection), P4 (monitor), P6 (healing via secure join) | M |
| **P8 Integrity and replay** | Part 6: `SignedEnvelope`, `DeliveryContext`, `ReplayWindow`; harness `Modify` cell | P4 (`NodeSigner`) | M |
| **P9 State machines** | Part 7: join and lease state machines, property tests for `RouteSet` policy and budgets | P1, P6 (join changes land first, or P9 extracts before P6 — Q14) | M |

Critical path: P0 → P1 → P4 → P5 → P6 (secure routing and join). P2/P3 run in parallel from the start. Rough total: 4 L + 5 M + 1 S, about 9 000–12 000 changed lines including tests. **Unsure:** sizes of P5 and P6 depend on how much of `ConsistentJoinProtocol` must be restructured.

After all phases, the deck (`docs/presentation/source/slides/notyet.html`, `roadmap.html`) and `docs/security/ATTACK-COVERAGE.md` rows 4.2.1, 4.2.2, 4.2.4, 4.3.1–4.3.3, 4.4.1–4.4.3, 4.6.1–4.6.3, 4.8.2, 4.8.3 and sections 8–9 are updated.

## 12. Open questions for the user

Each has a recommendation (**Rec**).

1. **Default `pastry_rtMax`:** (a) keep 1, opt-in 3; (b) 3 in certified mode, 1 in plain mode; (c) 3 everywhere. **Rec (b):** plain mode only needs to not crash, and certified mode is where slot capture matters.
2. **When to use secure routing:** (a) every routed message gets the failure test (receipt per message); (b) opt-in per lookup (`SecureLookup`/`SendOptions.secure()`), with join, constrained-table maintenance and replica-set lookups always secure; (c) only after a normal lookup failed at the application level. **Rec (b):** Castro's model, bounded cost, normal traffic unchanged.
3. **Signature for receipts and envelopes:** (a) the existing RSA-2048 node key (SHA256withRSA, `CertificateAuthorityTool.java:111-113`); (b) new Ed25519 node keys (faster signing, CA and certificate change, re-issue); (c) (a) now, (b) together with C7's short-lived certificates. **Rec (c).**
4. **Failure-domain source:** (a) operator config only; (b) CA-asserted certificate extension, config override, IP-prefix fallback; (c) IP prefix only. **Rec (b).**
5. **Fair scheduling mechanism:** (a) per-peer token buckets with read pausing (TCP backpressure) plus a per-pass cap; (b) deficit round robin over per-peer inbound queues in the priority layer; (c) both from the start. **Rec (a)**, (b) only if the flood tests still show starvation.
6. **Established pool full:** (a) refuse every new peer; (b) evict the least recently used unpinned idle socket, never a pinned one (leaf set, routing tables, in-flight); (c) evict by a reputation score. **Rec (b).**
7. **Property-test tool:** (a) jqwik, if it runs on the JUnit 6 platform; (b) Jazzer structured fuzzing only; (c) seeded randomized JUnit tests. **Rec (a) after a spike, else (c)**; Jazzer stays for parsers.
8. **Dependency scanning:** (a) OWASP dependency-check in a profile; (b) CycloneDX SBOM in every build + OSV-Scanner in CI; (c) both. **Rec (c):** SBOM offline in the default build, both scanners outside it.
9. **Harness location and build time:** (a) pastry test-jar; smoke subset in the default build, full matrix under `-Pintegration`; (b) a new module `freepastry-adversary`; (c) a separate `-Padversary` profile only. **Rec (a).**
10. **End-to-end signatures:** (a) a generic opt-in envelope at `PastryEndpoint`; (b) each application signs its own messages; (c) defer to after wave E. **Rec (a)**, applications (Past refresh, Scribe topics in D2) opt in.
11. **Partition handling:** (a) install the existing `PartitionHealer` as is; (b) new detector, healing through `PartitionHealer` restricted to authenticated candidates and the secure join; (c) detect and alert only. **Rec (b).**
12. **Acceptance targets for secure lookups:** (a) `f ≤ 0.2`: success ≥ 0.99; (b) `f ≤ 0.25`: success ≥ 0.999 (the order Castro et al. report with redundancy; **unsure** of their exact figure); (c) fix after the P0 baseline, provisional (a). **Rec (c).**
13. **Failure detection threshold** (one connect failure marks a peer faulty today): (a) leave it; (b) count several failures, in this design; (c) separate item. **Rec (c):** it changes consistency behaviour, not security.
14. **State-machine extraction order:** (a) extract `JoinStateMachine` before P6 (P6 then changes a tested machine); (b) after P6. **Rec (a)**, moving that part of P9 before P6 (adds ~1 phase of latency to the critical path, lowers P6 risk).
15. **Liveness HMAC key:** (a) explicit key exchange over the TLS socket; (b) TLS keying-material exporter if JDK 25 offers one; (c) send liveness pings over TLS whenever a socket is open and stop trusting UDP pongs for certified peers. **Rec (a)**, revisit (b) after checking the JDK API.

## 13. Risks

- Density tests produce false positives under churn and small rings; mitigated by harness calibration of γ and by redundant routing as the fallback (a false positive costs messages, not correctness).
- Throttling honest bursts (join storms after a partition heals); mitigated by pinned factors and pausing instead of dropping.
- Larger rows (rtMax 3) may push join messages over the 20 KB primary-socket limit; measured in P1.
- The simulator does not run the socket stack, so part 3 relies on socket tests, which are slower; they go under `-Pintegration` where they need TLS.
- Wave B branches in flight touch the same files (`ConsistentJoinProtocol`, `PeriodicLeafSetProtocol`, liveness); P1 and later start only after `q4-wb-overlay` and `q4-wb-runtime` are merged.
