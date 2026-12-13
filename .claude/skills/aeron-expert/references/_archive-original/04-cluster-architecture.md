# Chapter 04 - Aeron Cluster: architecture, Raft mapping, determinism, snapshots, running

Sources: theaeronfiles.com pages `overview/aeron-cluster`, `aeron-cluster/detailed-overview`, `aeron-cluster/raft`, `aeron-cluster/raft-implementation`, `aeron-cluster/determinism`, `aeron-cluster/snapshots`, `aeron-cluster/deep-dives`, `aeron-cluster/running`. (Cluster content is based on Aeron 1.47.0.) Where a fact is taken from a *different* page (counters sample, cluster-files, deep dive log) it is tagged so and marked `(OBSERVED-ELSEWHERE)`. Facts from my own memory of Aeron are tagged `(OUTSIDE-SOURCE)`.

GitHub base: `https://github.com/aeron-io/aeron/`. Source classes cited by the pages are listed in "Source references" near the end.

---------------------------------------------------------------------

## 1. What Aeron Cluster is (concept)

Aeron Cluster is an implementation of the **Raft consensus algorithm** that turns a **deterministic state machine** (your service, the "Clustered Service") into a fault-tolerant **replicated state machine** with a **replicated log**, built on **Aeron Transport** (Media Driver, shared memory `cnc.dat`, log buffers) and **Aeron Archive** (durable Recordings). `[src: overview/aeron-cluster]`

### 1.1 Motivation: traditional service vs replicated state machine
- Traditional service: clients send messages, service builds internal state, sends responses; state modifications are also written to a database so a crash does not lose state. The database is a contention point and bottleneck; this architecture "will never be able to process 100,000's of messages per second with consistent, 99.999% latency measured in microseconds. Not on a typical budget anyway. Aeron Cluster aims to solve this." `[src: overview/aeron-cluster]`
- Deterministic state machine: a calculator fed `8`, `x5`, `+2`, `=` outputs `42` and has `42` as internal state; repeatable every time.
- Replicated state machine (Wikipedia "State Machine Replication": "a general method for implementing a fault-tolerant service by replicating servers and coordinating client interactions with server replicas"): put several calculators in a "box", give all the same inputs (A), merge outputs (B). Raft solves A and B (coordinating client interactions). "The box is Aeron Cluster and the calculator is your service."
- Users get the experience of one reliable state machine; some replicas can fail without being noticed.

### 1.2 Cluster member and cluster (Raft in a nutshell)
- **Cluster member** = state machine + Consensus Module + Log. The Log holds all inputs from different clients in a **single sequence**; each member processes inputs in that order, in single file. The Consensus Module contains the Raft algorithm: controls how the member manages its Log, when it feeds Log entries into its state machine, and how it interacts with other members. The state machine is isolated from the outside world and only takes input from the Log (needed for determinism).
- **Cluster**: each member runs on a different machine; there is no separate process implementing A and B. One member is elected **leader**, the others are **followers**. The leader's Consensus Module receives client inputs and sequences them into its Log, and replicates the Log to followers via their Consensus Modules. A follower can reject a Log entry in some circumstances, e.g. believing it came from an old leader that has been replaced.
- **Committed**: once the leader knows a majority of members have accepted a Log entry, consensus is achieved; the entry is *committed*. "Committed entries will never be lost, and are safe to process." Logically safe even if members crash/restart or leadership changes repeatedly; physical safety = Log on disk on a majority of members.
- Committing a new entry implicitly commits all earlier entries. Consensus Modules feed committed entries to their state machines; with determinism, state is the same on each member. Outputs from the **leader's** state machine are sent to clients.
- Aeron Cluster's use of Transport/Archive gives "efficient alternatives to some of Raft's mechanics that don't affect how the overall algorithm works, so all the safety guarantees still hold." `[src: overview/aeron-cluster]`

---------------------------------------------------------------------

## 2. Component picture (who talks to whom)

Per cluster node (machine) the components are: **Media Driver** (Aeron Transport: Conductor, Receiver, Sender agents), **Archive** (Conductor, Recorder, Replayer agents), **Consensus Module** (`ConsensusModuleAgent`), **Clustered Service** (your code, wrapped by `ClusteredServiceAgent`, created by `ClusteredServiceContainer`). Outside the cluster: **Cluster Clients** (each with its own Aeron Transport client + Media Driver; "This is the same on all machines, even the clients"). All components on a machine access `cnc.dat` as though it were in their own memory space. `[src: aeron-cluster/detailed-overview, aeron-cluster/running]`

### 2.1 Aeron Transport recap (as presented for Cluster)
- The Media Driver can run standalone or co-located with the other components in one process. It creates the shared memory file `cnc.dat`, central to everything in Aeron.
- `cnc.dat` has sections. Client API requests go into the **"to driver"** section; the driver reads, processes and replies in the **"to clients"** section. It also holds **Counters** (64-bit integers) so components share values without messages. Example: the Archive updates a Counter with how much it has written to disk in a Log recording, and the Consensus Module reads it like a local value.
- Media Driver = three Agrona Agents (Conductor, Receiver, Sender); can be on different threads or share one. The Conductor processes driver commands in `cnc.dat`, creating/cleaning up resources; once a Publication/Subscription is set up it is not on the hot path.
- Network connection = **Publication** log buffer on the sender machine and a corresponding **Image** log buffer on the receiver. Sender polls each Publication log buffer and sends new messages over the network to the Receiver; Receiver puts them into the right Image (a replica). Other log buffers are used for IPC (not sent over network). `[src: aeron-cluster/detailed-overview]`

### 2.2 The streams/channels (names as used on the pages)

| Name in diagram | What it is | Direction / endpoints |
|---|---|---|
| `ingressA`, `ingressB` (per client) | **Ingress** Publication log buffer on the client (one Ingress Publication to *each* cluster member) and a per-client Ingress **Image** log buffer on the member. Channel = member's Ingress endpoint (host:port). | client -> member's Consensus Module (Subscription to Ingress Channel) |
| `egressA`, `egressB` | **Egress**: client's Egress Subscription (client's own Egress Channel host:port) and per-client Egress Publication on the member (created by the Consensus Module from the `SessionConnectRequest`'s Egress channel; the leader's Clustered Service shares the same Egress log buffer). | leader -> client (followers' sends are dropped/faked) |
| `log` | **Log Publication** (network) created by the leader's Consensus Module; followers have Log Subscriptions with Image log buffers. Recorded by each member's Archive into the **Log Recording**. Also read via spy/IPC by the member's Clustered Service(s) (polled up to CommitPosition). | leader -> followers (UDP); locally to Archive + service |
| `consensus<sender>-<receiver>` (`consensus0-1`, `consensus0-2`, `consensus1-0`, `consensus1-2`, `consensus2-0`, `consensus2-1`) | **Consensus** channels: every member publishes to every other. "each member has two Publication log buffers to send messages and two Image log buffers to receive them" (3-member case). Carry `AppendPosition`, `CommitPosition`, etc. | member <-> member (UDP, Consensus endpoint) |
| `control-request` / `control-response` | Archive **Control Request/Response** channels between Consensus Module and its Archive. Archive subscribes to *two* control request channels: IPC (CM uses this) and UDP (Archive endpoint, used for Archive-to-Archive replication across members). | CM <-> Archive |
| `cons-module` (a.k.a. `consensus-module` in the Archive diagram) and `service` | **IPC** log buffers between Consensus Module and Clustered Service: `cons-module` = messages toward the CM, `service` = messages toward the service (the "Service channel"). IPC buffers are also used between CM, service and Archive. | CM <-> Clustered Service (IPC) |
| `replication-1`, `log-replay` (live / catchup) | Archive-internal-ish flows in the Archive diagram: replication of recordings (`ReplicationSession`) and replay of the Log recording to a follower (`ReplaySession`, `log-replay`) | leader Archive -> follower |
| Catchup endpoint | Second destination added to follower's Log Subscription during catchup (see 2.4) | leader's Archive replay -> follower |

`[src: aeron-cluster/detailed-overview, overview/aeron-cluster, aeron-cluster/raft-implementation]`

### 2.3 Cluster Member Endpoints (the five ports) -- exact text
"As we saw above, each cluster member listens on a number of ports for different endpoints. The diagram shows members listening on the Ingress, Log and Consensus endpoints, but there are two more: the Archive and Catchup endpoints." `[src: aeron-cluster/detailed-overview]`

| Endpoint | Meaning (verbatim substance) |
|---|---|
| **Ingress** | "the port that a cluster member listens on for connections from clients. Clients can connect to any member on its Ingress port and send a `SessionConnectRequest`. The leader will accept the connection, but the followers will return a `SessionEvent` containing a redirect to the leader." |
| **Log** | "the port that follower cluster members listen on to receive live Log updates from the leader. The followers have a Log Subscription and manually add this endpoint to it as a destination ('destination' from the perspective of the sender - see Multiple Destinations), when they are ready to receive live Log updates." (i.e. the Log publication uses manual MDC; observed alias `log-cm`, `control-mode=manual` - see 2.7) |
| **Consensus** | "the port that a cluster member listens on to receive Consensus messages from the other members." |
| **Archive** | "the port that a cluster member listens on for its Archive's Control (Request) Channel. When the Archive starts, it Subscribes to two Control Channels for receiving commands, one over IPC, the other over UDP. The diagram shows each Consensus Module talking to its Archive on the IPC channel, via the `control-request` log buffer. The Receiver listens on the Archive port for the UDP Control Channel. Within Aeron Cluster, this is used by a follower that starts up and discovers it is missing Log entries since before the start of the current leadership term. The follower's Consensus Module asks its Archive to connect to the leader's Archive to replicate the missing Log messages to it, using Archive replication." |
| **Catchup** | "the port that a cluster member listens on when it is a follower, and needs to receive catchup Log messages. If a follower starts up and is missing Log entries within the current leadership term, it catches up from the leader's Archive in a different way. Here, the follower's Consensus Module adds the Catchup endpoint as a second destination to its Log Subscription and sends the endpoint string to the leader in a `CatchupPosition` message. The leader sets up an Archive replay from its Archive to the follower's Catchup endpoint. This is different from Archive replication, because here, the follower listens to both the Catchup and live Log endpoints, both of which put messages into its Log Image log buffer. When the messages from the Catchup endpoint reach the start of the messages from the Log endpoint, the follower has caught up and the Catchup endpoint is removed." |

### 2.4 Cluster members configuration string (EXACT format)
Each Consensus Module "needs configuring with the 5 endpoints" (link: Cluster Tutorial wiki section 4.2.4 "consensus-module": `https://github.com/aeron-io/aeron/wiki/Cluster-Tutorial#424-consensus-module`) using a string of the format (verbatim):

```
0,ingress:port,consensus:port,log:port,catchup:port,archive:port|\
1,ingress:port,consensus:port,log:port,catchup:port,archive:port|...
```
- Per member: `memberId,ingressEndpoint,consensusEndpoint,logEndpoint,catchupEndpoint,archiveEndpoint`; members separated by `|` (the `\` in the page's code block is line continuation for display).
- **Field order in the string is: ingress, consensus, log, catchup, archive** (archive LAST). The page's port table below lists columns in a different order (Archive, Ingress, Consensus, Log, Catchup) - do not confuse them. `[src: aeron-cluster/detailed-overview]`
- The page says "It doesn't matter which ports are used." The numbers below are the ports used by the sample `BasicAuctionClusteredServiceNode` (so all 3 members can run on one machine): `https://github.com/aeron-io/aeron/blob/1.47.0/aeron-samples/src/main/java/io/aeron/samples/cluster/tutorial/BasicAuctionClusteredServiceNode.java#L104`

**Sample port table (verbatim from page; column order as on the page):**

| Member | Archive | Ingress | Consensus | Log | Catchup |
|---|---|---|---|---|---|
| 0 | 9001 | 9002 | 9003 | 9004 | 9005 |
| 1 | 9101 | 9102 | 9103 | 9104 | 9105 |
| 2 | 9201 | 9202 | 9203 | 9204 | 9205 |

**Port-offset formula as it can be derived from this table (DERIVED, not stated by the source as a rule):** `port = 9000 + 100*memberId + k`, where k = 1 Archive, 2 Ingress, 3 Consensus, 4 Log, 5 Catchup. The source explicitly states ports are arbitrary; no default port numbers and no built-in formula are stated on these pages. No "base port 10000"/20121-style defaults appear in the assigned pages.

All on localhost, the members string is:
```
0,localhost:9002,localhost:9003,localhost:9004,localhost:9005,localhost:9001|\
1,localhost:9102,localhost:9103,localhost:9104,localhost:9105,localhost:9101|\
2,localhost:9202,localhost:9203,localhost:9204,localhost:9205,localhost:9201
```
Multi-host:
```
0,host-0:9002,host-0:9003,host-0:9004,host-0:9005,host-0:9001|\
1,host-1:9102,host-1:9103,host-1:9104,host-1:9105,host-1:9101|\
2,host-2:9202,host-2:9203,host-2:9204,host-2:9205,host-2:9201
```
- Channels may be put on different networks to segregate traffic, e.g. a 'public' interface for Ingress and a 'private' one for the rest.
- **Dynamic join**: "Aeron Cluster requires each member to remain on the same host. It used to support 'dynamic join', where cluster members could be added while the cluster is running, but this was removed in version 1.41.0 (PR: https://github.com/aeron-io/aeron/pull/1519): 'Deprecate cluster dynamic join feature. This is to be replaced with a more robust and user-friendly premium offering'". Raft's own membership-change mechanism is not supported by Aeron Cluster; an alternative may return as an Aeron Premium feature. Fixed member list = the cluster size.

### 2.5 Ports seen elsewhere (OBSERVED-ELSEWHERE, counters page AeronStat sample, leader = member 0 of the BasicAuction-style layout)
`[src: aeron-cluster/counters]` (not one of my assigned pages; included because it corroborates ports/stream ids)
- Archive UDP control: `rcv-channel: aeron:udp?term-length=65536|sparse=true|endpoint=localhost:9001` (Archive port 9001).
- Ingress: `aeron:udp?endpoint=localhost:9002|term-length=64k`, **streamId 101**.
- Consensus: receive `aeron:udp?endpoint=localhost:9003|term-length=64k`, **streamId 108**; sends to peers `endpoint=localhost:9103` and `localhost:9203`, streamId 108.
- Log: `aeron:udp?term-id=0|term-length=2m|tags=67,66|term-offset=0|control-mode=manual|ssc=false|init-term-id=0|alias=log`, **streamId 100** (manual MDC, 2 destinations (`mdc-num-dest: 2`), `fc-receivers: 2`); recorded via `aeron-spy:aeron:udp?tags=67|session-id=...|alias=log` (Archive `rec-pos` counter) and a second spy `alias=log-sc-0` for Clustered Service 0.
- Egress to client: `aeron:udp?endpoint=localhost:<ephemeral, e.g. 50779/55122>`, **streamId 102** (the client's own egress endpoint is client-chosen).
- Archive control IPC: request `aeron:ipc?...alias=cm-archive-ctrl-req-cluster-0` on **streamId 10**; response `...alias=cm-archive-ctrl-resp-cluster-0` on **streamId 20** (`responseStreamId=20` also in the deep-dive log).
- CM<->service IPC: `aeron:ipc?term-length=128k` on **streamIds 104 and 105** (which is which is not stated on those pages; (OUTSIDE-SOURCE, moderate confidence) defaults are serviceStreamId=104 and consensusModuleStreamId=105).
- The catchup endpoint port (9005) and log endpoint port (9004) do not appear in the leader's steady-state sample (they are used when a follower needs them).
- Deep dive (follower offline): `Sending CanvassPosition/RequestVote/NewLeadershipTerm/CommitPosition on stream 108, channel aeron:udp?endpoint=localhost:9003|term-length=64k`; the log recording channel `aeron:udp?tags=66,67|control-mode=manual|session-id=<id>|alias=log-cm|group=true|rejoin=false` with `streamId=100`. `[src: aeron-cluster/deep-dives/follower-offline-multiple-leadership-terms]`
- (OUTSIDE-SOURCE) Aeron's stock default stream ids I recall: log 100, ingress 101, egress 102, snapshot 107, consensus 108, archive control 10/response 20; configurable via `aeron.cluster.*.stream.id` properties. Treat as unverified.

### 2.6 How a connection is established (steps, from the Transport diagram)
1. Client calls `connect()` on the Cluster client API; it uses the Transport client API to create an **Ingress Publication to each cluster member**. For one member this creates a Publication log buffer into which the client will eventually write Ingress messages. The client's Sender starts sending **SETUP** messages to the member's Ingress Channel (host:port).
2. Each Consensus Module has a Subscription to the Ingress Channel, so each Receiver listens on the Ingress port. On receiving SETUP, it creates an **Image** log buffer for that connection (a replica of the client's Publication log buffer). Each client connection has its own Image. Polling the Subscription returns messages from each client's Image.
3. Before sending SETUP, the client created a Subscription to its **Egress Channel**, so its Receiver listens on the Egress port.
4. Once Ingress is connected, the client sends a **`SessionConnectRequest`** which contains the client's Egress Channel (host:port); the Consensus Module uses it to connect back, creating its Egress Publication.
5. With two clients connected, the member has two Ingress Image log buffers and two Egress Publication log buffers; its Receiver listens on **one** Ingress port shared by both clients. "Each Publication has a unique sessionId, so when a client sends an Ingress message, the Receiver uses the sessionId in the message to identify which Image log buffer to put it into." The leader's Clustered Service also ends up connecting to the Egress and **shares** the log buffers.
6. Leader's Consensus Module creates the Log Publication (network). Followers subscribe -> they listen on two ports: Ingress and Log.
7. Consensus Modules connect to each other for consensus messages (`AppendPosition`, `CommitPosition`); named `consensus<sender>-<receiver>`; each member listens on one more port: Consensus.
8. IPC log buffers connect Consensus Module, Clustered Service and Archive. `[src: aeron-cluster/detailed-overview]`

### 2.7 Archive roles in the cluster
- Aeron Archive creates the durable copy of the Log (Log **Recording**). Each cluster **snapshot** is also stored in Recordings. On start a member can replay a snapshot Recording to load initial state and/or replay the whole or part of the Log Recording. If behind the leader, it either **replicates** the Log from the leader (Archive-to-Archive copy) or **replays** the log from the leader's Archive directly into the follower's Log Subscription (catch-up).
- Archive = three Agrona Agents: **Conductor** (Control (Request) Channel requests; creates/cleans up resources; services ControlSession, ReplicationSession, ListRecordingsSession, DeleteSegmentsSession), **Recorder** (RecordingSessions: read Subscription -> write Recording), **Replayer** (ReplaySessions: read Recording -> write Publication). Each long-running task is a **Session** added to an Agent; each duty cycle the Agent calls `doWork()` on each Session; completed sessions are removed.
  Links: `Session`, `RecordingSession`, `ReplaySession`, `ControlSession`, `ReplicationSession`, `ListRecordingsSession`, `DeleteSegmentsSession` under `https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/<Name>.java`.
- When a client connects to the Archive the Conductor creates a ControlSession which connects back on the response channel from the `ConnectionRequest` (the Control Response Channel).
- Recordings are stored in **Segment files** (max size each; next created when full - easy to archive the oldest). The Archive tracks Recordings/Segments in the **Archive Catalog** file (`archive.catalog`). `[src: aeron-cluster/detailed-overview]`

**Use Case 1 - recording the Log.** A RecordingSession appends leader's new Log Publication entries to the Log Recording; Transport sends entries to followers; a RecordingSession on each follower appends to their Log Recording.

**Use Case 2 - Archive replication (follower's Log Recording stopped before the current leadership term).** Done in election state **FOLLOWER_LOG_REPLICATION**. Archive-to-Archive copy: follower CM asks its Archive; follower's Archive creates a **ReplicationSession**, which requests a replay from the leader's Archive via its UDP Control Request Channel (the Archive port). The leader's Archive creates a **ReplaySession** and replays the requested part to a Subscription on the follower - the Recording Subscription its Archive created when the ReplicationSession opened the Log Recording to extend (append to) it. The follower has **no** Subscription to the live Log at this stage, so there is no live Log Recording.

**Use Case 3 - Catchup / replay merge (only missing entries within the current leadership term).** Done in election state **FOLLOWER_CATCHUP**. The follower replays entries from the leader's Archive straight into its Log Subscription - it processes entries as they arrive *and* records them (unlike replication). Follower adds the **Catchup** endpoint to its Log Subscription; the leader replays into it using an **ExclusivePublication** (so replay doesn't disturb the live Publication log buffer). When nearly caught up the follower adds the live (Log) endpoint to the same Subscription; the two endpoints populate different regions of the follower's Log log buffer. When entries from the catchup endpoint reach the start of those from the live endpoint it has caught up; Archive replay stops and Catchup endpoint is removed. This is **replay merge**. (Archive diagram labels also include `Election (CANVASS)`; CANVASS is not explained on these pages.)

---------------------------------------------------------------------

## 3. Raft theory (as presented) and its mapping to Aeron Cluster

### 3.1 Raft basics `[src: aeron-cluster/raft]`
- Raft = consensus algorithm for a replicated log; a group of machines presents a single interface to clients and tolerates failure of a **minority**. Separates leader election, log replication and safety. Paper: https://raft.github.io/raft.pdf ("Diego and John's paper"); site https://raft.github.io/.
- Safety = the algorithm will not lose data accepted by a majority (committed). Formally proven. Disk crashes are addressed by replicating committed data to several members.
- Clusters usually have **3 or 5** members. Each has a Consensus Module, a log, and a copy of the service.

### 3.2 Consensus / majority
- Consensus = agreement from a majority = **more than half** (including the member requiring consensus). The rest = minority. Cluster performance is determined by the majority, not the minority; a minority can be slow or offline with no impact.
- 3 nodes need 2 (tolerate 1); 5 nodes need 3 (tolerate 2); **4 nodes makes no sense** (extra cost buys nothing over 3).
- Note: overview text for Aeron says the leader computes the position that "the majority (at least half) of the members have on disk"; the Raft page defines majority as more than half. Both texts appear in the source; with the leader counting itself the quorum is floor(n/2)+1 (DERIVED).

### 3.3 Roles
- leader, follower, candidate. Candidate only exists during an election (winner -> leader, others -> followers). Followers are passive. Clients know all members but only talk to the leader; a contacted follower redirects the client to the leader (this is how clients discover the leader).
- Raft has a **strong leader**: log info only flows leader -> followers; leader solely updates the log; followers treat logs as read-only; the leader needn't consult followers before updating. Electing a leader needs a majority, so **split brain with 2 leaders is impossible**.

### 3.4 Terms
- Term = period from one election to the next; every election starts a new term. Leader leads the whole term. A split vote ends the term without leader -> another election -> another term. Terms are consecutive integers; every inter-member message carries the current term so old/new can be detected.
- Example: leader of term 1 loses contact; followers elect new leader (term 2). If old leader reconnects and sends term 1 messages, they're ignored. If it receives a message from the new leader with term 2, it accepts and becomes a follower in term 2.
- Each log entry contains: index, term number, message.
- Diagram example (reconstructed from diagram text): log indexes 1-4 term 1; 5-7 term 2; 8-12 term 4 (term 3 was a split vote). (DIAGRAM-DERIVED; the prose does not state the table.) Terms timeline: Term 1 leader member 1 (M1 wins), Term 2 leader member 4? / 2 labels ambiguous: the diagram contains "Term 2 Leader: member 4; M4 wins", "Term 2 M2 wins", "Term 4 Leader: member 2", "Term 3 ... split vote" - labelling ambiguous, treat as illustrative.

### 3.5 Raft RPCs
**AppendEntries** (leader -> followers; also an empty heartbeat to retain leadership):
```
term         - the leader's term number
prevLogIndex - identifies the expected last log index on the follower, which these entries will follow
prevLogTerm  - term for the above
entries[]    - the entries to add
leaderId     - so followers can redirect clients
leaderCommit - the commit index from the leader for previously replicated entries
Result:
term    - the follower's term number (could be ahead if the sender is an old leader)
success - true if the follower accepts the entry
```
Notes: three distinct groups of fields; **in Aeron Cluster these are sent in 3 separate messages**: (1) first 4 fields = new entries; `prevLogIndex`/`prevLogTerm` are a consistency check (follower must have an entry at prevLogIndex added in term prevLogTerm, else `success=false`); (2) `leaderId` rides free - in Aeron Cluster it is sent in a **`NewLeadershipTerm`** message at the start of a term, not every message; (3) `leaderCommit` is computed from a *previous* AppendEntries result - in Aeron Cluster it is sent in a separate **`CommitPosition`** message.

**RequestVote** (candidates during election; carries last log entry index+term so voters can judge if candidate has enough log):
```
term         - the candidate's term number (proposed new term number)
candidateId  - sender's id
lastLogIndex - last log index on the candidate
lastLogTerm  - term of the last log
Result:
term        - the follower's term number (could be ahead of the candidate's)
voteGranted - true if the follower is voting for the candidate
```
**InstallSnapshot** (leader replicates snapshot chunks to follower): Aeron Cluster supports snapshotting but not implemented this way; see page 12 of the Raft paper.

### 3.6 Leader election
- Members start as followers, remain so while receiving RPCs from leader/candidate. If none for the **election timeout**, start an election: increment current term to a 'candidate' term, become candidate, vote for self, issue RequestVote to others; waits until it wins, another wins, or timeout.
- Starting an election doesn't force others to stop; it merely asks for votes. If a majority already had an election for that term or later, the leader tells the candidate the current term via AppendEntries; the candidate becomes a follower; the majority continues uninterrupted.
- Win = votes from a majority (including self). One vote per member per term, first-come-first-served, subject to the election restriction. Majority voting => at most one leader per term.
- Loser learns by receiving AppendEntries with term >= its candidate term; becomes follower.
- Split vote -> timeout -> new election in next term. **Randomised election timeouts** per member reduce repeated split votes (small delay, simpler than alternatives).

### 3.7 Log replication
- Leader adds client requests to its log, replicates via AppendEntries to each follower, repeated if lost/follower stopped; index in each entry makes redelivery idempotent. Followers accept (or reject if term older than their current term).
- Leader tracks consensus; entries accepted by a majority are **committed**; all prior entries implicitly committed; waiting only for a majority = runs at the speed of the majority. Raft never overwrites a committed entry.
- On commit-index advance the leader applies to its state machine and returns the result; next AppendEntries carries the commit index so followers apply too (they needn't apply simultaneously).
- 11-step example (8, x5, +2, =): leader appends `8`, sends AppendEntries with commit 0; follower 1 returns success (follower 2 slow); leader sets commit 1 and applies 8; user sends `x5`,`+2`,`=` -> sent to follower 1 with commit 1; follower 2 gets an AppendEntries with *all* entries it hasn't acknowledged (in case the first was lost) with commit 1; follower 2 processes first RPC (adds 8, success; leader updates its record of follower 2 but not commit); second RPC (prevLog tells it where to append; it already has the 8; adds x5,+2,=; commit index -> 1, applies 8); follower 1 returns success; leader sets commit index 4, applies up to 4, returns the answer; after timeout leader sends empty heartbeat with commit 4; both followers apply up to 4.

### 3.8 Safety
- Leader's log is the source of truth and may overwrite followers' entries. Example (5 members, diagram-derived): M1 leader of term 1 appended 5 entries, replicated to different positions per follower; M1 dies; M3 becomes leader of term 2 (M3's log has entries at indexes 1-3 term 1, and would add the next at index 4); replicating to M2 overwrites M2's index-4 entry from term 1.
- **Election restriction**: "a candidate cannot become leader unless it contains all the committed entries." Losing uncommitted entries is OK (never processed; same as leader dying just before receipt). Committed entries may have been processed (e.g. a $10M trade) and must not be lost.
- **Up-to-date check**: each voter compares the candidate's last log entry (in RequestVote: index and term) to its own; votes only if candidate is up to date. A winning candidate needs a majority, so at least one voter knows all committed entries. Rule: **compare term first** - candidate's last log entry term must be the same or higher than the voter's; if same term, candidate must have the same or more entries in its log than the voter.
- **Election Restriction Example** (5 members, M1 leader term 1 dead; log lengths from diagram: M1 5, M2 4, M3 3 (diagram shows M3 with a term-2 entry in one variant), M4 2, M5 1; commit index at most 3 because "It can only advance the commit index to the position that is on disk on a majority of the members, so the highest it could be is index 3"):
  - **M2** could become leader with votes from any of M3, M4, M5. A new client message in term 2 goes at index 5; M1's uncommitted entry at index 5 is lost; the term-1 entry at index 4 is preserved; M2 replicates to M3-M5; if M1 returns it becomes a follower in term 2 with identical log.
  - **M3** could become leader with votes from M4 and M5 (M2 would not vote for it because M2 has more entries, but M2 could be offline). It protects the committed entries but could accept a new entry at index 4; if M1 or M2 return, M3 overwrites their uncommitted index-4 entry (M1 also removes its index-5 entry).
  - **M4** cannot become leader: only M5 can vote for it; M2/M3 refuse (election restriction).
  - **M5** cannot become leader: nobody votes for it.
- **Raft paper Figure 7** scenarios (leader of term 8; follower logs shown): (a) missing entries; (b) missing a lot (down for several terms); (c) extra uncommitted entries - follower was leader of term 6, crashed before committing index 11, term 7 split vote, follower restarted, term-8 leader won with votes from others that didn't get the entry; (d) extra uncommitted entries - follower was leader of term 7, crashed; (e) both missing and extra - leader for term 4, crashed with 2 uncommitted entries, down through terms 5 and 6; (f) both - leader for term 2 added entries and crashed uncommitted; leader term 3 added more, crashed again before commit; down while another leader populated index 4 with a term-4 entry etc. The follower loses all the uncommitted entries when it replicates from the new leader.
  - Leader (term 8) log: terms 1,1,1,4,4,5,5,6,6,6 (indexes 1-10).

### 3.9 Raft snapshots (theory)
- On restart a member applies the entire log; longer logs = longer replay and more storage. Some systems that don't carry state across days can clear the log each day (log bounded to one day's business; simple).
- Raft's mechanism: write the whole state machine state to disk and discard the log up to that point; the snapshot contains the index and term of the last applied entry. On start: load the latest snapshot, then apply entries after it. In theory identical to a never-restarted member (in practice snapshotting is tricky and a common source of bugs).
- Each Raft member takes its own snapshot. In Aeron Cluster too, but taking one **stops log processing while taken** -> latency spike -> usually taken at end of business day. Aeron Premium offers snapshots by a dedicated member that does not participate in consensus.

### 3.10 Comparison with other algorithms
Strong leader: only the leader appends; followers replicate; follower with entries not on the leader (edge case) discards them. Randomised election timers. Membership changes are not supported by Aeron Cluster (dynamic join removed in 1.41.0 due to edge cases; an alternative may return as Premium).

### 3.11 Raft concept -> Aeron Cluster concept mapping

| Raft | Aeron Cluster | Notes `[src]` |
|---|---|---|
| Replicated state machine | Clustered Service (your code, wrapped by `ClusteredServiceAgent`) | raft-implementation |
| Consensus module | Consensus Module (`ConsensusModuleAgent`) | |
| Log | The Log: an Aeron Transport log buffer (shared memory, "coincidence in same term 'log'") + durable **Log Recording** in Aeron Archive | overview |
| Term / term number | **Leadership term**, `leadershipTermId` ("Aeron Cluster calls them leadership terms, to distinguish them from other 'terms' in Aeron"). `leadershipTermId` also appears as the "Cluster leadership term id" counter (OBSERVED-ELSEWHERE) | raft-implementation |
| Log index (message 0,1,2...) | **Position**: a 64-bit byte index into the Log, starting at zero, increasing by message length + header overhead + padding | raft-implementation |
| commitIndex | **CommitPosition** Counter (shared memory): byte index pointing to the end of the last committed message (including padding) | raft-implementation |
| Follower's last log index (matchIndex reply) | **AppendPosition**: the position the member has written to disk in its Log Recording; this is the Archive's recording-position counter `rec-pos` (counters page) | overview, counters |
| AppendEntries (entries) | Not an RPC: leader's Log Publication replicated by Aeron Transport to followers' Log Subscriptions | raft-implementation |
| AppendEntries result | `AppendPosition` message follower CM -> leader whenever the Archive's recorded-position counter changes | |
| AppendEntries leaderCommit | `CommitPosition` message (sent whenever it changes, or on heartbeat) | |
| AppendEntries leaderId | `NewLeadershipTerm` message at start of term | |
| AppendEntries prevLogIndex/prevLogTerm | position/term info carried in leadership-term messages (details in other chapters) (UNVERIFIED on these pages) | |
| RequestVote | `RequestVote` message (a `CanvassPosition` message also appears in election logs, deep dive) | |
| InstallSnapshot | not used; Aeron snapshots are Archive Recordings replayed by CM/service | |
| Heartbeat (empty AppendEntries) | `CommitPosition` heartbeat message | |
| Client redirect to leader | Followers reply to `SessionConnectRequest` with a `SessionEvent` containing a redirect to the leader | detailed-overview |
| termBaseLogPosition | Not defined on the assigned pages. (OUTSIDE-SOURCE) the RecordingLog entry field marking the log position at which a leadership term begins; see the cluster-files chapter. | |

**Position details**: never resets (unless all data deleted); continues to increase even after oldest Segment file of the Log Recording is detached and deleted. Offset of a message in a buffer = `position modulo buffer size`. `[src: aeron-cluster/raft-implementation]`

---------------------------------------------------------------------

## 4. End-to-end message flow (Ingress -> Log -> Commit -> Service -> Egress)

Steps from the animated overview (8 steps) `[src: overview/aeron-cluster, aeron-cluster/raft-implementation]`:

1. **Ingress**: Client messages ("Ingress messages") arrive on an Ingress Channel on the leader; the Consensus Module reads them from a per-client Aeron Transport log buffer. Clients know all members and can connect to any; a follower replies on the client's Egress channel redirecting to the leader.
2. **Sequencing**: the Consensus Module copies Ingress messages (as they arrive) into a single sequence - the **Log** (an Aeron Transport log buffer; shared memory accessible to processes on the same machine). When messages arrive at a high rate they are processed in batches.
3. **Replication**: followers have an Aeron Transport Subscription to the leader's Log (set up after the last election); whenever the leader adds messages, Transport replicates them automatically (unlike Raft's explicit AppendEntries RPC).
4. **Recording**: after the last election each Consensus Module told its Archive to copy new Log messages to the **Log Recording** (file on disk). Writing is streaming to the end of a file (no seeking).
5. **AppendPosition**: when an Archive writes new messages it updates a shared-memory counter (the recording position). When it changes, follower CMs send an `AppendPosition` message to the leader. Followers need not be in sync; usually at slightly different positions on a busy system.
6. **Commit**: leader computes the position that the majority (at least half) of the members have on disk = **CommitPosition** (Raft's latest committed index); sends a `CommitPosition` message to followers whenever it changes (or on heartbeat). Guarantee: that amount of data is on at least one other member if one dies. Each member has a CommitPosition Counter; followers update it on receipt.
7. **Apply**: the Clustered Services watch the CommitPosition counter and process messages up to it whenever it changes. Leader and followers process up to CommitPosition. The Agent polls the Service and Log channels; Log messages polled up to the CommitPosition counter are given to the Clustered Service.
8. **Egress**: services respond to clients via Egress channels. **Only the leader's response gets through; followers' responses are silently dropped** (detailed-overview: "the leader sends the message on the Egress connection, and the followers fake a successful send"). Followers act in the background for failover. If the leader dies a follower is guaranteed to have data up to CommitPosition on disk and can become leader with automatic failover.

Cluster time: when the leader appends a message it stamps the current time into the Log message (see section 6).

Performance: "mechanical sympathy" (https://mechanical-sympathy.blogspot.com/) - shovelling bytes without interpreting them, no contention, batch processing, sequential writes; all service code runs on a **single thread** (no locking). With little garbage, 100,000's of messages with 99.999% latency in microseconds is possible.

Position example from diagrams: `CommitPosition: 4` and `AppendPosition: 4` shown exchanged between leader and each follower (illustrative values).

---------------------------------------------------------------------

## 5. Cluster clients, sessions, scheduled jobs `[src: aeron-cluster/detailed-overview]`

- Clients may connect to Ingress of any member; a follower responds redirecting them to the leader. The leader's **Consensus Module** accepts the connection and creates the connection back on the client's Egress channel.
- Leader CM monitors session liveness (closes stale sessions) and closes on client or Clustered Service request.
- On connect, the leader CM puts a message on the Log; read by follower CMs and all Clustered Services. Follower CMs use it to maintain their own session list but do **not** connect to the client's Egress. After an election the new leader has enough information to contact all clients, tell them to switch their Ingress to it and connect to their Egress channels.
- Clustered Services receiving the Log message for a new connection create a session object; the leader's session object connects to the client's Egress channel (sharing the Egress log buffer created by its CM). Services' sends: leader sends on Egress; followers "fake a successful send".
- **Authentication** is supported but **disabled by default**: encoded credentials on the connect request and/or challenge-response (https://en.wikipedia.org/wiki/Challenge%E2%80%93response_authentication); detailed elsewhere.
- **Scheduled jobs**: a Clustered Service uses the `Cluster` interface to schedule a timer (`Cluster.java#L246`): registers a `correlationId` against a deadline in the Consensus Module; when the deadline passes the CM appends a **`TimerEvent`** to the Log (same as Ingress messages) which goes through consensus and is processed by the service on each member; the service maps `correlationId` to the action. Deadline is in cluster time units.

---------------------------------------------------------------------

## 6. Determinism and time

### 6.1 The rule
"Aeron Cluster requires that you write your server side application code as a deterministic state machine that only takes input from the Log." Otherwise members of a multi-node cluster can diverge ("rendering them worthless"); even on a single node, replay on startup might not recreate the same state. Example: Bob's order accepted, system restarted, replay rejects it - "what are you going to tell Bob?" `[src: aeron-cluster/determinism]`
Determinism keeps in-memory state identical on each member and makes startup replay reproduce state. If members diverge you cannot fail over (the others may have another view). Trading example: follower might reject an order the leader accepted; downstream already notified of the trade; divergence only grows. Tiny differences (even collection iteration order) can have large impact. `[src: aeron-cluster/detailed-overview]`

### 6.2 What to avoid (self-control; Aeron feeds Log messages, the app must behave)
- don't access the system clock (Aeron Cluster provides the current time with each input message)
- don't access other services on the network
- don't generate random numbers or GUIDs (unless seeded the same on each member)
- don't start other threads
- don't configure the application through config (may differ across members, or on replay); instead configure by sending in Log messages
- be careful with data structures with undefined iteration order, e.g. Maps
- Exceptions: logging, publishing metrics - must not affect application state. Always consider whether something can affect determinism.
- "If the Clustered Service has any interaction with the outside world through any other means, even reading the current time, this compromises determinism" `[src: raft-implementation]`

### 6.3 Tales from the coalface
- 3-node cluster, all load snapshot `n`; snapshot `n+1` is taken; one member restarts and loads `n+1`, so it started from a different snapshot than the others. Ideally irrelevant, but "I have seen bugs uncovered by this scenario."
- A latent bug iterating over a Map with undefined-yet-consistent order goes unnoticed while all members have identical history. Hash collision: entry M goes to an alternate position because its ideal slot was occupied; later the ideal slot frees up (removals) but M stays. After restart + snapshot load, M can land in its *ideal* position -> iteration order differs from other members -> small differences amplified. (Author: on-call at 3 a.m. loading snapshots and replaying logs - "I'd learn to be more careful.")

### 6.4 Time
- Don't read system time: not just small clock differences between members; on restart/replay the Log may be hours/days old and original time is needed to recreate the original behaviour.
- When the leader appends a message to the Log it includes the current time as a **timestamp** in the Log message; replicated; when a member processes the message it sets the **cluster time** to this timestamp. Provided when processing the Log message (`ClusteredService.java#L80`: `https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredService.java#L80`) and also accessible on the `Cluster` interface (`https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java#L199`) - the same value.
- Cluster time = epoch time (time units since 1 Jan 1970 UTC); **default unit: milliseconds**, configurable (config property not named on these pages). Timer deadlines use cluster time units.

### 6.5 Multiple Clustered Services and determinism
Several Clustered Services (e.g. matching engine and risk module) may run in the cluster, each on its own thread, processing the **same Log**; each ignores messages not applicable. They must take input only from the Log and must **not talk to each other directly**; communication = messages appended to the Log (on Running page: "publishing a message onto an ingress channel, so it can be added to the log like all other inputs. Such messages would go to the 'back of the queue', behind any other messages already on the log."). Running page: each is created by its own `ClusteredServiceContainer` -> dedicated `ClusteredServiceAgent`, own thread, reads Log at own pace (can be out of sync). Also can run multiple instances of the same service as shards, each processing a different partition of the log (as they arrange themselves).

---------------------------------------------------------------------

## 7. Snapshots

### 7.1 Why and when `[src: aeron-cluster/snapshots]`
On start a member replays its Log to rebuild state. Apps not running 24/7 that don't carry state across days may clear the Log daily (stop app, delete all files). Otherwise replaying from the start becomes prohibitively slow. Instead take a **snapshot** at a given Log position; at startup load it and replay the Log from that position; older parts of the Log Recording can then be archived.

### 7.2 Taking a snapshot
- A snapshot affects **every** cluster member: all receive the request from the leader and **all stop processing the Log** to take the snapshot at the **same Log position**.
- Therefore **snapshots are not taken automatically**; they are done on request, either with **ClusterTool**, or from a cluster client calling **`sendAdminRequestToTakeASnapshot()`** (page says "on the AeronClient"; code link is `AeronCluster.java#L483`: `https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L483`). You decide when.
- Consensus Module writes some state to **one Recording** in Archive; **each Clustered Service writes its state to its own Recording**. One snapshot = multiple Recordings, all at the same Log position.
- A snapshot entry is added to the cluster's **recording log** whenever a snapshot is made.
- The "Snapshot process" section (what happens when ClusterTool requests a snapshot) is a TODO on the page - not documented. (OBSERVED-ELSEWHERE: counters page lists `Cluster control toggle` with a SNAPSHOT state, `Cluster snapshot count`, `Total max snapshot duration in ns`.)
- Contents of the CM snapshot and Clustered Service snapshot are described on the "Consensus Module state and snapshots" and "Clustered Service state and snapshots" pages (other chapters).

### 7.3 Loading a snapshot
The Archive **replays the snapshot Recordings**, to which the Consensus Module and Clustered Services subscribe. Startup: CM creates a RecoveryPlan (which Recording is the Log, which Recordings form the latest snapshot), creates the **RecoveryState counter**, loads its own snapshot, waits for the Clustered Service(s) to load their snapshot and **Ack** the log position they are up to (snapshot position, or zero). The service Agent waits for the RecoveryState counter to exist (it says which snapshot, if any, to load), loads snapshot into the service, sends an Ack with logPosition (should match what CM expects), then becomes active and polls Service and Log channels. `[src: aeron-cluster/detailed-overview]`

### 7.4 Standby Snapshots (Aeron Premium, "Aeron Cluster Standby"; author hasn't used it, describes belief)
PDF: https://hub.aeron.io/hubfs/Aeron-Assets/Aeron-Cluster-Standby-Overview.pdf
- An additional **standby** member takes snapshots so e.g. the 3 active members of a 3-node cluster keep processing without snapshot pauses; snapshots can be more frequent -> shorter startup.
- Log is replicated to the standby like to followers, but it **does not participate in consensus**. Standby snapshots are Recordings in the standby member's Archive.
- When a standby snapshot is taken a **`StandbySnapshot`** message is sent to the active members on the **consensus channel**. They each store an entry in their **RecordingLog** with a **'standby snapshot' entry type**, including the **channel of the standby member's Archive**, so active members can fetch it.
- On restart an active member queries the RecordingLog for standby snapshots; if it chooses one it **replicates it from the standby's Archive to its local Archive and adds it to its RecordingLog as a normal snapshot**, then loads it.
- **NodeControl** utility (`https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/NodeControl.java`) can trigger the replication on a specific member; it **sets a flag in the cnc.dat file** specific to that member. (OBSERVED-ELSEWHERE: AeronStat shows a "Node control toggle" counter.)

### 7.5 Developer replay
Startup replays the latest snapshot and then Log messages beyond the snapshot position (or just the Log). Same mechanism lets developers replay a copy of the snapshot and Log Recordings from the Archive (same code version) on a **single-node cluster**, even if production was multi-node. During replay the member does **not** try to connect Egress connections - no outside dependencies. Find the Log position/identifying data, set a breakpoint in the Clustered Service. Tip: conditional breakpoints are slow; add temporary code
```java
if (/*the condition that triggered the issue*/)
{
    System.out.println("BOOM!");   // set normal breakpoint here
}
```
and run at full speed in the debugger.

---------------------------------------------------------------------

## 8. Startup sequence `[src: aeron-cluster/detailed-overview]`

When you start Aeron Cluster you start a Media Driver, Archive, Consensus Module and Clustered Service.
1. **Media Driver**: starts from a clean slate each time; creates a new `cnc.dat`; waits for clients; creates no Publications/Subscriptions/log buffers automatically.
2. **Archive**: connects to the Media Driver, creates several Counters, refreshes its Catalog, subscribes to the IPC and UDP Control Request Channels, waits for clients.
3. **Consensus Module**: connects to Media Driver and Archive; creates a **RecoveryPlan** (Log Recording + latest snapshot Recordings); creates **RecoveryState counter** (passes recovery info to the Clustered Service); loads latest snapshot if any (CM stores some state in a snapshot separate from the service's); waits for the Clustered Service to load its snapshot and ack its log position (snapshot position or zero); moves to **FOLLOWER** role; enters an **Election**; during the election, if its Log is missing entries from the leader it copies them: missing entries from *before* the current leadership term -> **Archive Replication** up to the start of the current leadership term, then processes them; then (or if only missing entries from the current term) **catchup** replays and processes simultaneously, merging into the live Log stream near the live position ('replay merge'); after the election starts normal consensus as leader or follower.
4. **Elections**: choose a leader and get followers caught up. Can function without all members but needs a majority. When complete: at least a majority running, caught up to the leader's Log position, and the leader can 'open the doors' for new Ingress messages.
5. **Clustered Service**: wrapped by a Clustered Service Agent; waits for the RecoveryState counter; loads snapshot (if any); Acks the logPosition to CM; becomes active and polls Service and Log channels (Log messages up to CommitPosition counter go to the service).

### 8.1 Single node cluster
Allowed; lose automatic failover; keep deterministic replay for debugging (reduce logging -> better performance) and an excellent testing boundary. No different code paths other than in the Election: it goes straight to the state the leader enters upon winning. The member list contains only itself; consensus considers only its own Append position - once written to its Log Recording, an entry can be processed.

### 8.2 Testing approach
Treat the Clustered Service as a bounded context: build a test framework that instantiates the service with a 'driver' (no Aeron code running) that sends Log messages by calling the service directly and captures Egress messages for assertions; single-threaded, no races; new instance per test (millis, service has no state; set state by sending Log messages). These bounded-context tests form the bulk of the pyramid and don't constrain refactoring.

---------------------------------------------------------------------

## 9. Running Aeron Cluster `[src: aeron-cluster/running]`

### 9.1 Agents
- **ConsensusModuleAgent** (`https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java`): does all consensus work. Runs on its **own thread (the default)**, or an **invoker** can be created so you call it from your own thread (config name not given on the page).
- **ClusteredServiceAgent** (`.../cluster/service/ClusteredServiceAgent.java`): wraps the **ClusteredService** (your code; `.../cluster/service/ClusteredService.java`); **always runs on its own thread**.
- Plus Archive agents (Conductor, Recorder, Replayer) and Media Driver agents (Receiver, Driver Conductor, Sender). Per node, thus ClusteredServiceAgent + ConsensusModuleAgent + 3 Archive + 3 Driver agents.

### 9.2 ClusteredMediaDriver
`ClusteredMediaDriver` (`.../cluster/ClusteredMediaDriver.java`) is a composite/factory (NOT an agent) that starts: a **MediaDriver** (`aeron-driver/.../MediaDriver.java`; 3 Transport agents Receiver/Driver Conductor/Sender), an **Archive** (`aeron-archive/.../Archive.java`; 3 agents Conductor/Recorder/Replayer) and a **ConsensusModule** (`.../cluster/ConsensusModule.java`; starts the ConsensusModuleAgent), and closes them all on shutdown. The **ClusteredServiceAgent is created separately by a `ClusteredServiceContainer`**.
- You need not use ClusteredMediaDriver: start each part yourself; the `ClusteredServiceContainer` can run in its own process, separate from the ConsensusModule, because components talk via shared memory (obviously all on the same machine).

### 9.3 Example (end of `main()` of `BasicAuctionClusteredServiceNode`)
```java
ClusteredMediaDriver clusteredMediaDriver = ClusteredMediaDriver.launch(
    mediaDriverContext, archiveContext, consensusModuleContext);             // <1>
ClusteredServiceContainer container = ClusteredServiceContainer.launch(
    clusteredServiceContext))                                                // <2>
```
(sample source: https://github.com/aeron-io/aeron/blob/master/aeron-samples/src/main/java/io/aeron/samples/cluster/tutorial/BasicAuctionClusteredServiceNode.java; the `ClusteredServiceContainer.Context` holds an instance of your `ClusteredService` implementation.)

### 9.4 Developer 3-node-on-one-machine
Typical production = dedicated machines. On a dev machine run 3 of everything with separate port numbers and directories (shared memory dirs and regular dirs). Example script: https://github.com/aeron-io/aeron/blob/master/aeron-samples/scripts/cluster/basic-auction-cluster . In the AeronStat sample the Media Driver dir was `-Daeron.dir=/Volumes/DevShm/node-0-driver`.

### 9.5 Configuration to run a cluster (what the pages say / do not say)
- Members string (section 2.4) is the key Consensus Module config (cluster wiki: `Cluster-Tutorial#424-consensus-module`). The assigned pages name no system-property names (e.g. no `aeron.cluster.members`); (OUTSIDE-SOURCE, moderate confidence) the property is `aeron.cluster.members`, with `aeron.cluster.member.id`, `aeron.cluster.ingress.channel`, `aeron.cluster.log.channel`, `aeron.cluster.id`, `aeron.cluster.dir` etc.
- Other config named in the pages: authentication (disabled by default), cluster time unit (ms default), Agent threading (own thread default / invoker), Aeron dir (`aeron.dir`).
- Per-member separation for a local 3-node: distinct `memberId`, ports (table in 2.4), Aeron dirs, Archive dirs, cluster dirs.

---------------------------------------------------------------------

## 10. Deep dive page `[src: aeron-cluster/deep-dives]`
The author added extensive logging to a private copy of Aeron: every Cluster and Archive message plus key points like Election state changes, each with a stack trace; a post-processor outputs markdown. Not published in general; one scenario provided on the next page: "Follower offline" - a 3-node cluster, one follower killed and not restarted until a few leadership terms later; on start it **replicates 2 or 3 leadership terms, then uses catchup on the latest leadership term**. Every log line is click-expandable (message contents, stack trace). The scenario page also contains unrelated leftover log messages.

---------------------------------------------------------------------

## 11. Source references (links tagged by page)
- Wikipedia State machine replication https://en.wikipedia.org/wiki/State_machine_replication; Raft https://raft.github.io/ ; paper https://raft.github.io/raft.pdf; mechanical sympathy https://mechanical-sympathy.blogspot.com/
- `ClusteredService.java#L80` (processing the Log message), `Cluster.java#L199` (cluster time), `Cluster.java#L246` (schedule a timer) - all at tag `1.47.0` under `aeron-cluster/src/main/java/io/aeron/cluster/service/`.
- `AeronCluster.java#L483` (`sendAdminRequestToTakeASnapshot()`) at `1.47.0` `.../cluster/client/AeronCluster.java`.
- `NodeControl.java` (master, `.../cluster/NodeControl.java`).
- PR #1519 (dynamic join deprecation): https://github.com/aeron-io/aeron/pull/1519
- Aeron Cluster Standby overview: https://hub.aeron.io/hubfs/Aeron-Assets/Aeron-Cluster-Standby-Overview.pdf
- Cluster tutorial wiki: https://github.com/aeron-io/aeron/wiki/Cluster-Tutorial#424-consensus-module
- Archive classes (master): Session, RecordingSession, ReplaySession, ControlSession, ReplicationSession, ListRecordingsSession, DeleteSegmentsSession in `aeron-archive/src/main/java/io/aeron/archive/`.
- Agents/containers (master): `ConsensusModuleAgent`, `ClusteredServiceAgent`, `ClusteredService`, `ClusteredMediaDriver`, `ConsensusModule`, `MediaDriver`, `Archive`, `BasicAuctionClusteredServiceNode`, script `aeron-samples/scripts/cluster/basic-auction-cluster`.

---------------------------------------------------------------------

## Expert FAQ

1. **What is the order of fields in the cluster members string?** `memberId,ingress:port,consensus:port,log:port,catchup:port,archive:port`, members joined with `|`. Archive is last, even though the sample port table lists Archive as the first column.
2. **What ports does the BasicAuction sample use for member 1?** Archive 9101, Ingress 9102, Consensus 9103, Log 9104, Catchup 9105. Member 0: 9001-9005; member 2: 9201-9205.
3. **Is there a mandatory port formula?** No. The page says "It doesn't matter which ports are used." The sample's pattern is `9000 + 100*memberId + k` (k: 1 Archive, 2 Ingress, 3 Consensus, 4 Log, 5 Catchup) - DERIVED from the table.
4. **What does a follower do if a client connects to its Ingress?** Replies with a `SessionEvent` containing a redirect to the leader; client then switches Ingress to the leader.
5. **What are Ingress, Log, Consensus, Archive and Catchup ports for?** Ingress: client connections. Log: followers receive live Log from leader (added manually as a destination). Consensus: member-to-member consensus messages. Archive: UDP Control Request Channel for Archive-to-Archive replication. Catchup: follower receives replayed log from leader's Archive during catchup.
6. **Archive replication vs catchup - difference?** Replication (FOLLOWER_LOG_REPLICATION) copies recording data Archive-to-Archive for entries before the current leadership term; no live-log subscription, entries are not processed as they arrive. Catchup (FOLLOWER_CATCHUP) replays the current leadership term's missing entries from the leader's Archive into the follower's Log Subscription via the Catchup endpoint, processing and recording at the same time, then merges with live Log (replay merge).
7. **What message tells the leader the follower's catchup endpoint?** `CatchupPosition`, containing the endpoint string. The leader creates an ExclusivePublication replay to it.
8. **Why does the leader use an ExclusivePublication for replay?** So replay does not interfere with the live Publication log buffer.
9. **Which Raft RPC fields become separate Aeron messages?** AppendEntries -> log data via Transport; `leaderId` -> `NewLeadershipTerm`; `leaderCommit` -> `CommitPosition`; reply -> `AppendPosition`.
10. **What is Aeron's equivalent of commitIndex?** The CommitPosition Counter: byte position to the end of the last committed message including padding.
11. **What is Aeron's equivalent of a Raft term?** Leadership term (`leadershipTermId`).
12. **What is AppendPosition?** The position a member has written to disk in its Log Recording - the Archive's recording position counter (`rec-pos`); followers send it to the leader in `AppendPosition` messages whenever it changes.
13. **How is commit position computed?** The leader calculates the position that a majority of members have on disk (including itself) and publishes it as CommitPosition.
14. **Do followers have to be at the same position?** No; they will usually be at slightly different positions under load. The cluster runs at the speed of the majority.
15. **How big a cluster, and why not 4?** Typically 3 or 5. 3 tolerates 1 failure, 5 tolerates 2; 4 still tolerates only 1 (needs 3), so it adds cost for no gain.
16. **Can there be two leaders (split brain)?** No: a leader needs a majority of votes, and a member votes once per term.
17. **How is split-vote livelock avoided?** Randomised election timeouts per member.
18. **How does a voter decide whether to vote for a candidate?** Up-to-date check: compare last log entry term first (candidate's must be >=), then if equal term the candidate's log must be at least as long.
19. **Why can uncommitted entries be lost safely?** They haven't been processed; it is equivalent to the leader dying just before receipt.
20. **Why must the Clustered Service not read the system clock?** Members have different clocks, and replay hours/days later needs the original time; use the cluster-time timestamp from the Log message (also `Cluster` interface). Default unit ms, epoch-based.
21. **How do I schedule a timer?** Via the `Cluster` interface: correlationId + deadline (cluster time). CM appends a `TimerEvent` to the Log at the deadline; service maps correlationId to the action. Timers go through consensus.
22. **Can I use random numbers?** Only if seeded identically on every member (and on replay); same for GUIDs.
23. **Can the service start threads or call other services?** No (non-deterministic). Logging/metrics are tolerated if they don't touch state.
24. **How should I configure the service?** By sending config in as Log messages, not via local config.
25. **Why can a restart after a snapshot reveal bugs?** Different snapshot load can change hash-map internal layout (an entry returns to its ideal slot), changing iteration order versus members that never restarted.
26. **Are snapshots automatic?** No. Request via ClusterTool or `sendAdminRequestToTakeASnapshot()`; all members stop processing the Log and snapshot at the same position (latency spike) - often end of day.
27. **What does a snapshot consist of?** Multiple Archive Recordings at one Log position: one for the Consensus Module, one for each Clustered Service. An entry is added to the recording log.
28. **How is a snapshot loaded?** Archive replays the Recordings; CM and service(s) subscribe. The service Agent waits for the RecoveryState counter, loads, then Acks its log position.
29. **What are Standby Snapshots?** Premium: a non-voting standby member takes snapshots; `StandbySnapshot` message on the consensus channel; RecordingLog entry of standby type including its Archive channel; active member replicates it on restart (or via NodeControl, which sets a flag in cnc.dat).
30. **Do followers send responses to clients?** Services on followers 'fake a successful send'; the messages are not delivered; only the leader's egress reaches clients.
31. **What happens to client sessions on a leader change?** Follower CMs kept the session list from Log messages; the new leader contacts all clients to switch Ingress to it and connects to their Egress.
32. **Does replay in a debugger need other members?** No. Single-node cluster replay of snapshot + Log copies; Egress connections are not attempted.
33. **What changes for a single-node cluster?** Only the Election (goes straight to leader state); consensus counts only its own append position.
34. **Can I add a member at runtime?** Not in recent versions: dynamic join was removed in 1.41.0 (PR 1519); members must stay on the same hosts.
35. **Which threads do the agents run on?** ConsensusModuleAgent: own thread by default (or an invoker); ClusteredServiceAgent: always its own thread; Media Driver and Archive agents configurable dedicated or shared.
36. **How do I start a cluster node in code?** `ClusteredMediaDriver.launch(mediaDriverContext, archiveContext, consensusModuleContext)` then `ClusteredServiceContainer.launch(clusteredServiceContext)`.
37. **Can the service run in a different process from the Consensus Module?** Yes, if on the same machine (shared memory).
38. **How do multiple services communicate?** Only via messages appended to the Log (published to an ingress channel), going to the back of the queue; they read the Log independently and may be out of sync with each other.
39. **How do I calculate a message's buffer offset from position?** `position modulo buffer size`.
40. **Does position reset when old segments are deleted?** No; it keeps increasing.
41. **What stream ids are used?** Not on assigned pages; AeronStat sample (OBSERVED-ELSEWHERE): Log 100, Ingress 101, Egress 102, Consensus 108, Archive control request 10, response 20, CM/service IPC 104 and 105.
42. **What does the Media Driver create at startup?** A fresh `cnc.dat`; no Publications/Subscriptions.
43. **When can the leader accept new Ingress?** After the Election completes: majority running, caught up to the leader's Log position - the leader 'opens the doors'.
44. **Which state does a CM enter after loading its snapshot?** FOLLOWER role, then Election.

---------------------------------------------------------------------

## Quick reference

- Members string: `id,ingress,consensus,log,catchup,archive|id,...` (archive LAST).
- Sample ports (BasicAuctionClusteredServiceNode): member m: Archive 9m01, Ingress 9m02, Consensus 9m03, Log 9m04, Catchup 9m05 where m = 0,1,2 as hundreds (9001-9005, 9101-9105, 9201-9205). Arbitrary; not mandated.
- Observed stream ids (AeronStat sample): Log 100, Ingress 101, Egress 102, CM<->service IPC 104/105, Consensus 108, Archive ctl req 10 / resp 20.
- Channels: `ingressX`, `egressX`, `log`, `consensus<from>-<to>`, `control-request`, `control-response`, `cons-module`, `service`.
- Raft -> Aeron: term=leadershipTermId; index=position (64-bit byte index); commitIndex=CommitPosition counter; AppendEntries reply=AppendPosition message (value = Archive rec-pos); leaderCommit=CommitPosition message; leaderId=NewLeadershipTerm.
- Quorum: 3 -> 2, 5 -> 3; 4 pointless.
- Election states mentioned: FOLLOWER_LOG_REPLICATION (replication), FOLLOWER_CATCHUP (catchup/replay merge), CANVASS (unexplained here).
- Startup: Media Driver -> Archive -> CM (RecoveryPlan, RecoveryState counter, snapshot load, wait service Ack, FOLLOWER, Election) -> Clustered Service (wait RecoveryState, load snapshot, Ack logPosition, poll Service+Log channels up to CommitPosition).
- Cluster time: epoch, ms by default; timer -> `TimerEvent` in Log keyed by correlationId.
- Snapshot: manual (ClusterTool / `sendAdminRequestToTakeASnapshot()`), 1 CM Recording + 1 per service, same Log position, recording log entry added; Standby = Premium.
- Determinism don'ts: system clock, network, random/GUID, threads, local config, undefined iteration order.
- Dynamic join removed in 1.41.0 (PR 1519).
- ClusteredMediaDriver = MediaDriver + Archive + ConsensusModule; ClusteredServiceContainer separate; CM agent own thread by default (or invoker); service agent always own thread.
- Authentication: supported, disabled by default.
