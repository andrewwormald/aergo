# Chapter 04 - Aeron Cluster: architecture, Raft mapping, ports, streams, snapshots (verified against official source @1.47.0)

Scope: concept and architecture of Aeron Cluster, the five member endpoints and the members string, the official port / stream-id / channel tables, full ConsensusModule / ClusteredServiceContainer / AeronCluster configuration tables, quorum math, the Raft-to-Aeron mapping, message flow, determinism, snapshots, catch-up vs replication, dynamic-join status, standby (open source vs Premium), startup and running.

Provenance tags: `[official: path:line @tag]` code evidence (paths relative to `aeron-cluster/src/main/java/io/aeron/cluster/` unless stated; `CM` = `ConsensusModule.java`, `CSC` = `service/ClusteredServiceContainer.java`, `AC` = `client/AeronCluster.java`, `CMem` = `ClusterMember.java`, `CMA` = `ConsensusModuleAgent.java`, `XML` = `aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml`, `SAMPLES` = `aeron-samples/src/main/java/io/aeron/samples/cluster/`); `[wiki: Page#section]`; `[site: page]` = only the unofficial site (theaeronfiles.com) says it; `[derived]` = arithmetic from official facts; `[master: ...]` = how master (1.55.0-SNAPSHOT) differs. Cluster facts are as of tag **1.47.0**; Transport/Archive facts as of 1.44.0.

All system properties below are **Java system properties only**. There are no environment-variable equivalents for ConsensusModule, ClusteredServiceContainer or AeronCluster (no `getenv` in `aeron-cluster/src/main` or `aeron-samples`); environment variables exist only in the C media driver. `[official: grep getenv @1.47.0]` `[master: Configuration getters gain `xxx(Properties)` overloads so contexts can be configured from a `Properties` object, still no env vars]`

---------------------------------------------------------------------

## 1. What Aeron Cluster is (concept)

Aeron Cluster is an implementation of the **Raft consensus algorithm** that turns a **deterministic state machine** (your service, the "Clustered Service") into a fault-tolerant **replicated state machine** with a **replicated log**, built on **Aeron Transport** (Media Driver, shared memory `cnc.dat`, log buffers) and **Aeron Archive** (durable Recordings). `[site: overview/aeron-cluster]`

### 1.1 Motivation: traditional service vs replicated state machine
- Traditional service: clients send messages, service builds internal state, sends responses; state modifications are also written to a database so a crash does not lose state. The database is a contention point and bottleneck; this architecture cannot reach 100,000s of messages per second with consistent 99.999% latency in microseconds on a typical budget; Aeron Cluster aims to solve this. `[site: overview/aeron-cluster]`
- Deterministic state machine: a calculator fed `8`, `x5`, `+2`, `=` outputs `42` and has `42` as internal state; repeatable every time.
- Replicated state machine (Wikipedia "State Machine Replication": "a general method for implementing a fault-tolerant service by replicating servers and coordinating client interactions with server replicas"): put several calculators in a "box", give all the same inputs (A), merge outputs (B). Raft solves A and B. "The box is Aeron Cluster and the calculator is your service."
- Users get the experience of one reliable state machine; some replicas can fail without being noticed.

### 1.2 Cluster member and cluster (Raft in a nutshell)
- **Cluster member** = state machine + Consensus Module + Log. The Log holds all inputs from different clients in a **single sequence**; each member processes inputs in that order, in single file. The Consensus Module contains the Raft algorithm: controls how the member manages its Log, when it feeds Log entries into its state machine, and how it interacts with other members. The state machine is isolated from the outside world and only takes input from the Log (needed for determinism).
- **Cluster**: each member runs on a different machine; there is no separate process implementing A and B. One member is elected **leader**, the others are **followers**. The leader's Consensus Module receives client inputs and sequences them into its Log, and replicates the Log to followers via their Consensus Modules. A follower can reject a Log entry in some circumstances, e.g. believing it came from an old leader that has been replaced.
- **Committed**: once the leader knows a quorum of members has the Log entry on disk, consensus is achieved; the entry is *committed*. Committed entries are never lost and are safe to process; this holds even if members crash/restart or leadership changes repeatedly. Physical safety = Log on disk on a quorum of members.
- Committing a new entry implicitly commits all earlier entries. Consensus Modules feed committed entries to their state machines; with determinism, state is the same on each member. Outputs from the **leader's** state machine are sent to clients.
- Aeron Cluster's use of Transport/Archive gives efficient alternatives to some of Raft's mechanics that do not affect how the overall algorithm works, so all the safety guarantees still hold. `[site: overview/aeron-cluster]`

### 1.3 Quorum math (strict majority)
`ClusterMember.quorumThreshold(n) = (n >> 1) + 1` `[official: CMem:862-865 @1.47.0]`. This is a **strict** majority (more than half), including the leader itself.

| members n | quorum (n>>1)+1 | failures tolerated | `[derived]` |
|---|---|---|---|
| 1 | 1 | 0 | (1>>1)+1 = 1 |
| 2 | 2 | 0 | (2>>1)+1 = 2 |
| 3 | 2 | 1 | (3>>1)+1 = 2 |
| 4 | 3 | 1 | (4>>1)+1 = 3 (no gain over 3) |
| 5 | 3 | 2 | (5>>1)+1 = 3 |
| 7 | 4 | 3 | (7>>1)+1 = 4 |

- The commit position is the **quorum position**: `ClusterMember.quorumPosition(members, rankedPositions)` keeps the top-`quorum` positions in a ranked array (`rankedPositions = new long[quorumThreshold(activeMembers.length)]`, CMA:201) and returns the smallest of them, i.e. the highest position that at least `quorum` members (including the leader) have reached. `[official: CMem:874-899; CMA:201,3056-3069 @1.47.0]` The leader then sets `commitPosition = min(quorumPosition, own append position)`.
- Wording: the site says the leader computes the position "the majority (at least half) of the members have on disk". "At least half" is loose and wrong for even n: the code is strictly more than half.
- `hasActiveQuorum` (leader keeps leading only while a quorum of followers, counting itself, sent an `AppendPosition` within the heartbeat timeout) uses the same threshold. `[official: CMem:836-851 @1.47.0]`

---------------------------------------------------------------------

## 2. Component picture (who talks to whom)

Per cluster node (machine) the components are: **Media Driver** (Aeron Transport: Conductor, Receiver, Sender agents), **Archive** (Conductor, Recorder, Replayer agents), **Consensus Module** (`ConsensusModuleAgent`), **Clustered Service** (your code, wrapped by `ClusteredServiceAgent`, created by `ClusteredServiceContainer`). Outside the cluster: **Cluster Clients** (each with its own Aeron Transport client + Media Driver; "this is the same on all machines, even the clients"). All components on a machine access `cnc.dat` as though it were in their own memory space. `[site: aeron-cluster/detailed-overview, aeron-cluster/running]`

### 2.1 Aeron Transport recap (as presented for Cluster)
- The Media Driver can run standalone or co-located with the other components in one process. It creates the shared memory file `cnc.dat`, central to everything in Aeron.
- `cnc.dat` has sections. Client API requests go into the **"to driver"** section; the driver reads, processes and replies in the **"to clients"** section. It also holds **Counters** (64-bit integers) so components share values without messages. Example: the Archive updates a Counter with how much it has written to disk in a Log recording, and the Consensus Module reads it like a local value.
- Media Driver = three Agrona Agents (Conductor, Receiver, Sender); can be on different threads or share one. The Conductor processes driver commands in `cnc.dat`, creating/cleaning up resources; once a Publication/Subscription is set up it is not on the hot path.
- Network connection = **Publication** log buffer on the sender machine and a corresponding **Image** log buffer on the receiver. Sender polls each Publication log buffer and sends new messages over the network to the Receiver; Receiver puts them into the right Image (a replica). Other log buffers are used for IPC (not sent over network). `[site: aeron-cluster/detailed-overview]`

### 2.2 The streams/channels (names as used on the diagrams)

| Name in diagram | What it is | Direction / endpoints |
|---|---|---|
| `ingressA`, `ingressB` (per client) | **Ingress** Publication log buffer on the client (one Ingress Publication to *each* cluster member) and a per-client Ingress **Image** log buffer on the member. Channel = member's Ingress endpoint (host:port). | client -> member's Consensus Module (Subscription to Ingress Channel) |
| `egressA`, `egressB` | **Egress**: client's Egress Subscription (client's own Egress Channel host:port) and per-client Egress Publication on the member (created by the Consensus Module from the `SessionConnectRequest`'s Egress channel; the leader's Clustered Service shares the same Egress log buffer). | leader -> client (followers' sends are dropped/faked) |
| `log` | **Log Publication** (network) created by the leader's Consensus Module; followers have Log Subscriptions with Image log buffers. Recorded by each member's Archive into the **Log Recording**. Also read via spy/IPC by the member's Clustered Service(s) (polled up to CommitPosition). | leader -> followers (UDP); locally to Archive + service |
| `consensus<sender>-<receiver>` (`consensus0-1`, `consensus0-2`, `consensus1-0`, ...) | **Consensus** channels: every member publishes to every other. In a 3-member cluster each member has two Publication log buffers to send and two Image log buffers to receive. Carry `AppendPosition`, `CommitPosition`, votes, etc. | member <-> member (UDP, Consensus endpoint) |
| `control-request` / `control-response` | Archive **Control Request/Response** channels between Consensus Module and its Archive. Archive subscribes to *two* control request channels: IPC (CM uses this) and UDP (Archive endpoint, used for Archive-to-Archive replication across members). | CM <-> Archive |
| `cons-module` (a.k.a. `consensus-module` in the Archive diagram) and `service` | **IPC** log buffers between Consensus Module and Clustered Service: `cons-module` = messages toward the CM (stream 105), `service` = messages toward the service (stream 104). | CM <-> Clustered Service (IPC) |
| `replication-1`, `log-replay` (live / catchup) | Archive flows: replication of recordings (`ReplicationSession`) and replay of the Log recording to a follower (`ReplaySession`) | leader Archive -> follower |
| Catchup endpoint | Second destination added to follower's Log Subscription during catchup (see 2.8) | leader's Archive replay -> follower |

`[site: aeron-cluster/detailed-overview, overview/aeron-cluster, aeron-cluster/raft-implementation]`

### 2.3 Cluster Member Endpoints (the five ports)
Each cluster member listens on a number of ports for different endpoints. The five endpoints: `[site: aeron-cluster/detailed-overview]`; field semantics confirmed in `[official: CMem:538, CM:431-440 javadoc @1.47.0]`.

| Endpoint | Meaning |
|---|---|
| **Ingress** | The port a cluster member listens on for connections from clients. Clients can connect to any member on its Ingress port and send a `SessionConnectRequest`. The leader accepts the connection; followers return a `SessionEvent` (code `REDIRECT`) containing the leader's endpoints. |
| **Log** | The port follower cluster members listen on to receive live Log updates from the leader. Followers have a Log Subscription and manually add this endpoint to it as a destination (manual MDC; "destination" from the sender's perspective) when they are ready to receive live Log updates. The default log channel has no endpoint, which makes the leader's publication MDC with `control-mode=manual` (`isLogMdc`). `[official: CM:1987-1988; CMA:1616; Election.java:1262-1263 @1.47.0]` |
| **Consensus** | The port a member listens on to receive Consensus messages from the other members. |
| **Archive** | The port a member listens on for its Archive's Control (Request) Channel. The Archive subscribes to two control channels, one IPC (used by the local Consensus Module), one UDP (this endpoint). Used by a follower that discovers it is missing Log entries from before the start of the current leadership term: its CM asks its Archive to connect to the leader's Archive and replicate the missing Log (Archive replication). |
| **Catchup** | The port a member listens on when it is a follower and needs catchup Log messages within the current leadership term. The follower's CM adds the Catchup endpoint as a second destination to its Log Subscription and sends the endpoint string to the leader in a `CatchupPosition` message; the leader starts an Archive replay to it. The follower listens to both the Catchup and live Log endpoints, both of which feed its Log Image log buffer. When the catchup stream reaches the start of the live stream the follower has caught up and the Catchup endpoint is removed. Javadoc recommends port 0 for the catchup endpoint (ephemeral; the follower resolves the actual port from the log subscription). `[official: CMem:447-449; Election.java:940-960 @1.47.0]` |

Also see sections 3.2 and 6.

### 2.4 Cluster members configuration string (EXACT format)

Property `aeron.cluster.members` (`ConsensusModule.Context.clusterMembers`). Grammar:

```
memberId,ingress,consensus,log,catchup,archive[,archiveResponse[,egressResponse]] ( '|' next member )*
```
`[official: CMem:557-600 (ClusterMember.parse); CM:431-440 @1.47.0]`

- Split on `|` first (members), then on `,` (fields). **6 to 8 fields** per member; otherwise `ClusterException("invalid member value")`. Fields 1-6 are mandatory, fields 7-8 optional:

| # | field | meaning |
|---|---|---|
| 1 | `memberId` | integer |
| 2 | `ingressEndpoint` | client-facing ingress `host:port` |
| 3 | `consensusEndpoint` | member-facing consensus `host:port` |
| 4 | `logEndpoint` | follower log destination `host:port` |
| 5 | `catchupEndpoint` | follower catchup `host:port` (port 0 recommended) |
| 6 | `archiveEndpoint` | Archive UDP control request endpoint `host:port` (LAST of the mandatory fields; not first) |
| 7 | `archiveResponseEndpoint` (optional) | Archive control-response endpoint, for response channels |
| 8 | `egressResponseEndpoint` (optional) | response endpoint for egress |

- The Javadoc order is "ingress, consensus, log, catchup, archive". A trailing `|` is tolerated (`String.split` drops the empty tail); the official samples emit one. `[official: SAMPLES/tutorial/BasicAuctionClusteredServiceNode.java:104-118 @1.47.0]`
- `aeron.cluster.member.endpoints` (`ConsensusModule.Context.memberEndpoints`) is the *same* thing without the leading id, **exactly 5 fields** (`ClusterMember.parseEndpoints`, CMem:620-635); it identifies this member's endpoints in the members list. `aeron.cluster.consensus.endpoints` (default "") is used by Cluster Backup/Standby. `[official: CM:447-453,478-484 @1.47.0]`
- No defaults exist: `ConsensusModule.Context.conclude()` throws `ClusterException("clusterMembers must be set")` if the members string is null, and `"ingressChannel must be specified"` if the ingress channel is null. `[official: CM:1614-1616, 1750-1752 @1.47.0]`
- Channels may be put on different networks to segregate traffic, e.g. a 'public' interface for Ingress and a 'private' one for the rest. `[site]`
- Wiki warning: the `ClusterTool list-members` sample output in the Cluster-Tutorial (ingress 9003 / consensus 9004 / log 9005 / catchup 9006 / archive 9001) is stale versus the code in the same page; do not use it as the port layout. `[wiki: Cluster-Tutorial.asciidoc:913-927]`

### 2.5 Sample port scheme (aeron-samples `ClusterConfig`) vs library defaults

**There are NO default ports, members string, ingress channel or egress channel in the core library.** The widely-seen `9000 + 100*member + offset` layout is **official sample code**, but it is a sample/tutorial convention, not a library default:

| constant (SAMPLES/ClusterConfig.java @1.47.0) | value | maps to |
|---|---|---|
| `PORTS_PER_NODE` | 100 | block of 100 ports per node (:45) |
| `ARCHIVE_CONTROL_PORT_OFFSET` | 1 | Archive endpoint (:50) |
| `CLIENT_FACING_PORT_OFFSET` | 2 | Ingress (:55) |
| `MEMBER_FACING_PORT_OFFSET` | 3 | Consensus (:60) |
| `LOG_PORT_OFFSET` | 4 | Log (:65) |
| `TRANSFER_PORT_OFFSET` | 5 | Catchup ("transfer") (:70) |
| `LOG_CONTROL_PORT_OFFSET` | 6 | declared only in `BasicAuctionClusteredServiceNode.java:64`; unused, and NOT in the members string |
| `calculatePort(nodeId, portBase, offset)` | `portBase + nodeId*PORTS_PER_NODE + offset` | `ClusterConfig.java:513-515` |

- `ClusterConfig` takes the port base as a parameter (no default base exists in the helper); every sample passes `PORT_BASE = 9000` (`EchoServiceNode.java:44`, `tutorial/SingleNodeCluster.java:62`, `tutorial/BasicAuctionClusteredServiceNode.java:57`). The same scheme is in tag 1.44.0.
- The wiki tutorial states it explicitly ("Node 0, ports: 9000-9099 ... archive control request port has an offset of 1, so for Node 2 it will have port 9201"). `[wiki: Cluster-Tutorial.asciidoc:377-417]`
- Correction: an earlier version of this skill called the formula "derived, not stated". It IS stated in sample code and wiki; it is just not a library default.
- The helper builds the members string in order `id,ingress,consensus,log,catchup(transfer),archive` per member joined with `|` (:445-449).

**Sample port table** (page column order: Archive, Ingress, Consensus, Log, Catchup), port = 9000 + 100*member + offset `[derived from calculatePort]`:

| Member | Archive (+1) | Ingress (+2) | Consensus (+3) | Log (+4) | Catchup (+5) |
|---|---|---|---|---|---|
| 0 | 9001 | 9002 | 9003 | 9004 | 9005 |
| 1 | 9101 | 9102 | 9103 | 9104 | 9105 |
| 2 | 9201 | 9202 | 9203 | 9204 | 9205 |

Members string for 3 members on localhost (note field order: archive LAST):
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
(The `\` is only line-continuation for display.)

Other settings the sample helper applies (so they are *sample choices*, not defaults): MediaDriver `threadingMode SHARED`, `termBufferSparseFile true`, `MinMulticastFlowControlSupplier`; Archive control channel `aeron:udp?endpoint=<host>:<base+1>` (with `term-length=64k` in the tutorial `udpChannel`), local control channel `aeron:ipc?term-length=64k`, replication channel `aeron:udp?endpoint=<host>:0`, `recordingEventsEnabled false`, Archive threading `SHARED`; Aeron dir `<aeron dir>-<memberId>-driver`; base dir `aeron-cluster-<memberId>`. Client (BasicAuctionClusterClient) egress channel `aeron:udp?endpoint=localhost:0`; ingress channel `aeron:udp?term-length=64k`. `[official: SAMPLES/ClusterConfig.java:126-222; BasicAuctionClusterClient.java:231 @1.47.0]`

### 2.6 Official stream-id / channel table (defaults @1.47.0)

| stream | id | default channel | property (read by) | evidence |
|---|---|---|---|---|
| clustered log | **100** | `aeron:udp?term-length=64m` (no endpoint => MDC manual; must not contain `init-term-id`, `term-id`, `term-offset`) | `aeron.cluster.log.channel` / `aeron.cluster.log.stream.id` (CM) | CM:459-466,490-496,4348-4360 |
| ingress | **101** | none (required; template w/o endpoint, endpoint taken from members) | `aeron.cluster.ingress.channel` / `.ingress.stream.id` (AeronCluster.Configuration, also read by CM) | AC:1105-1123 |
| egress | **102** | none (client supplies, e.g. `aeron:udp?endpoint=host:0`) | `aeron.cluster.egress.channel` / `.egress.stream.id` | AC:1140-1158 |
| service log replay | **103** | `aeron:ipc` | `aeron.cluster.replay.channel` / `.replay.stream.id` (CSC) | CSC:214-232 |
| CM -> service ("service" channel) | **104** | `aeron:ipc?term-length=128k` | `aeron.cluster.control.channel` (channel), `aeron.cluster.service.stream.id` | CSC:238-256 |
| service -> CM ("cons-module" channel) | **105** | `aeron:ipc?term-length=128k` | `aeron.cluster.control.channel`, `aeron.cluster.consensus.module.stream.id` | CSC:238-268 |
| service snapshot | **106** | `aeron:ipc?alias=snapshot` | `aeron.cluster.snapshot.channel` / `.snapshot.stream.id` (CSC default 106) | CSC:274-292 |
| CM snapshot | **107** | `aeron:ipc?alias=snapshot` | same property names; CM default constant 107 | CM:501-506, 1048-1061 |
| consensus | **108** | `aeron:udp?term-length=64k` [master: `aeron:udp`] | `aeron.cluster.consensus.channel` / `.consensus.stream.id` | CM:528-547 |
| archive control request / response / recording events | **10 / 20 / 30** | local `aeron:ipc?term-length=64k` (client default) | `AeronArchive.Context` | AeronArchive.java:2624,2636,2648,2678 |

- Direction of 104/105: the CM publishes on `serviceStreamId` (104) and the service subscribes; the service publishes on `consensusModuleStreamId` (105) and the CM subscribes. `[official: CMA:221-222; ClusteredServiceAgent.java:168-169 @1.47.0]`
- CM and CSC both read the same property name `aeron.cluster.snapshot.stream.id` (the CM delegates to `ClusteredServiceContainer.Configuration.SNAPSHOT_STREAM_ID_PROP_NAME`), but their built-in defaults differ (service 106, CM 107). If you set the property, both use your value, and they would then collide on the same id; leave it unset or keep them distinct. `[official: CM:1048-1061 @1.47.0]`
- Other channels: replication channel (`aeron.cluster.replication.channel`, default "", effectively required: the wiki says it "was added in 1.33.0 and is a required parameter"; endpoint must be reachable, e.g. `aeron:udp?endpoint=host:0`) `[official: CM:553; wiki: Cluster-Tutorial.asciidoc:553-557]`; follower catchup channel (`aeron.cluster.follower.catchup.channel`, default `aeron:udp`; endpoint = member's catchup endpoint) `[official: CM:559-566]`; leader archive control channel (`aeron.cluster.leader.archive.control.channel`, default `aeron:udp?term-length=64k`) `[official: CM:572-579]`.

### 2.7 Ports and streams as observed on a live leader (AeronStat sample)
`[site: aeron-cluster/counters]`, consistent with the table above. Leader = member 0 of the BasicAuction layout.
- Archive UDP control: `aeron:udp?term-length=65536|sparse=true|endpoint=localhost:9001`.
- Ingress: `aeron:udp?endpoint=localhost:9002|term-length=64k`, streamId 101.
- Consensus: receive `aeron:udp?endpoint=localhost:9003|term-length=64k`, streamId 108; sends to peers `endpoint=localhost:9103` and `localhost:9203`, streamId 108.
- Log: `aeron:udp?term-id=0|term-length=2m|tags=67,66|term-offset=0|control-mode=manual|ssc=false|init-term-id=0|alias=log`, streamId 100 (manual MDC, `mdc-num-dest: 2`, `fc-receivers: 2`); recorded via `aeron-spy:aeron:udp?tags=67|session-id=...|alias=log` (Archive `rec-pos` counter) and a second spy `alias=log-sc-0` for Clustered Service 0.
- Egress to client: `aeron:udp?endpoint=localhost:<ephemeral>`, streamId 102.
- Archive control IPC: request `aeron:ipc?...alias=cm-archive-ctrl-req-cluster-0` on stream 10; response `...alias=cm-archive-ctrl-resp-cluster-0` on stream 20.
- CM<->service IPC: `aeron:ipc?term-length=128k` on streams 104 and 105.
- The catchup (9005) and log (9004) ports do not appear in the leader's steady-state sample (used when a follower needs them).
- Deep dive (follower offline): `Sending CanvassPosition/RequestVote/NewLeadershipTerm/CommitPosition on stream 108, channel aeron:udp?endpoint=localhost:9003|term-length=64k`; the log recording channel `aeron:udp?tags=66,67|control-mode=manual|session-id=<id>|alias=log-cm|group=true|rejoin=false`, streamId 100. `[site: aeron-cluster/deep-dives/follower-offline-multiple-leadership-terms]`

### 2.8 How a connection is established (steps)
1. Client calls `connect()` on the Cluster client API; it uses the Transport client API to create an **Ingress Publication to each cluster member** (from `aeron.cluster.ingress.endpoints` `0=host:port,1=...` for unicast, or a single ingress channel). The client's Sender starts sending **SETUP** messages to the member's Ingress Channel (host:port).
2. Each Consensus Module has a Subscription to the Ingress Channel, so each Receiver listens on the Ingress port. On receiving SETUP it creates an **Image** log buffer for that connection (a replica of the client's Publication log buffer). Each client connection has its own Image.
3. Before sending SETUP, the client created a Subscription to its **Egress Channel**, so its Receiver listens on the Egress port.
4. Once Ingress is connected, the client sends a **`SessionConnectRequest`** containing the client's Egress Channel (host:port); the Consensus Module uses it to connect back, creating its Egress Publication.
5. With two clients connected, the member has two Ingress Image log buffers and two Egress Publication log buffers; its Receiver listens on **one** Ingress port shared by both clients. Each Publication has a unique sessionId, so the Receiver uses the sessionId in the message to pick the Image. The leader's Clustered Service also ends up connecting to the Egress and **shares** the log buffers.
6. Leader's Consensus Module creates the Log Publication (network). Followers subscribe: they listen on two ports, Ingress and Log.
7. Consensus Modules connect to each other for consensus messages (`AppendPosition`, `CommitPosition`, ...); named `consensus<sender>-<receiver>`; each member listens on one more port: Consensus.
8. IPC log buffers connect Consensus Module, Clustered Service and Archive. `[site: aeron-cluster/detailed-overview]`

### 2.9 Archive roles in the cluster
- Aeron Archive creates the durable copy of the Log (Log **Recording**). Each cluster **snapshot** is also stored in Recordings. On start a member can replay a snapshot Recording to load initial state and/or replay the whole or part of the Log Recording. If behind the leader, it either **replicates** the Log from the leader (Archive-to-Archive copy) or **replays** the log from the leader's Archive directly into the follower's Log Subscription (catch-up).
- Archive = three Agrona Agents: **Conductor** (Control (Request) Channel requests; creates/cleans up resources; services ControlSession, ReplicationSession, ListRecordingsSession, DeleteSegmentsSession), **Recorder** (RecordingSessions: read Subscription -> write Recording), **Replayer** (ReplaySessions: read Recording -> write Publication). Each long-running task is a **Session** added to an Agent; each duty cycle the Agent calls `doWork()` on each Session; completed sessions are removed.
- When a client connects to the Archive the Conductor creates a ControlSession which connects back on the response channel from the `ConnectionRequest`.
- Recordings are stored in **Segment files**; the Archive tracks them in `archive.catalog`. `[site: aeron-cluster/detailed-overview]` (details: chapter 03)

### 2.10 Three ways a member gets log data (use cases) and catch-up vs replication paths

**Use Case 1 - recording the Log.** A RecordingSession appends the leader's new Log Publication entries to the Log Recording; Transport sends entries to followers; a RecordingSession on each follower appends to their Log Recording.

**Use Case 2 - Archive replication** (follower's Log Recording stopped before the current leadership term). Election state **FOLLOWER_LOG_REPLICATION** (ordinal 9); the **LEADER_LOG_REPLICATION** (5) state is the leader-side analogue. Archive-to-Archive copy: follower CM asks its Archive; follower's Archive creates a **ReplicationSession**, which requests a replay from the leader's Archive via its UDP Control Request Channel (the Archive port, field 6 of the members string). The leader's Archive creates a **ReplaySession** and replays the requested part to the Recording Subscription the follower's Archive created when the ReplicationSession opened the Log Recording to extend. The follower has **no** Subscription to the live Log at this stage, so no live Log Recording. Entries are not processed as they arrive; they are processed after replication, up to the start of the current leadership term.

**Use Case 3 - Catchup / replay merge** (only missing entries within the current leadership term). Election states, in order:
1. **FOLLOWER_CATCHUP_INIT** (11): the follower adds the **Catchup** destination to its log subscription (`ChannelUri.createDestinationUri(logChannel, catchupEndpoint)`), resolves its catchup endpoint (if it ends in `:0` the actual port is resolved from the subscription), and sends `CatchupPosition{leadershipTermId, logPosition, followerMemberId, catchupEndpoint}` to the leader; then moves to AWAIT. If it cannot send within the leader heartbeat timeout: TimeoutException. `[official: Election.java:940-995, 1228-1233 @1.47.0]`
2. **Leader side** (`onCatchupPosition`, only when role is LEADER and the follower has no catchup replay yet): builds the replay channel from `aeron.cluster.follower.catchup.channel` with `endpoint=<catchupEndpoint>`, `session-id=<log publication session id>`, `linger=0`, `eos=false`, and calls `archive.startReplay(logRecordingId, logPosition, Long.MAX_VALUE, channel, logStreamId)`. Replay publications are Archive `ExclusivePublication`s, so replay does not disturb the live Publication log buffer. Because the replay uses the same session id as the live log, the follower's single Image receives both streams. `[official: CMA:1072-1092 @1.47.0]`
3. **FOLLOWER_CATCHUP_AWAIT** (12): waits for the Image for the log session; `tryJoinLogAsFollower`; then FOLLOWER_CATCHUP. Timeouts use leader heartbeat timeout.
4. **FOLLOWER_CATCHUP** (13): polls the catchup stream up to the catchup commit position. When `isCatchupNearLive(position)` is true (the image position is within `min(termBufferLength/4, LIVE_ADD_MAX_WINDOW)` of the target; `LIVE_ADD_MAX_WINDOW` = 32 MiB, same constant as ReplayMerge) the follower adds the **live** log destination (`logEndpoint`) to the same Subscription. The two endpoints populate different regions of the same Image's log buffer. `[official: CMA:1928-1940; Election.java:1004-1028 @1.47.0]`
5. When the commit position reaches the catchup join/commit position and the catchup destination has been removed (after the leader's `StopCatchup`, handled in `onStopCatchup` which removes the catchup destination), the follower goes to **FOLLOWER_LOG_INIT** (14) -> **FOLLOWER_LOG_AWAIT** (15) -> **FOLLOWER_READY** (16). The Archive replay is stopped. This is the **replay merge** concept (same idea as Archive `ReplayMerge`, implemented separately in the election).

Contrast of the two paths:

| | Archive replication | Catchup (replay merge) |
|---|---|---|
| Election state | FOLLOWER_LOG_REPLICATION (9) | FOLLOWER_CATCHUP_INIT/AWAIT/CATCHUP (11-13) |
| Missing data | before the current leadership term | inside the current leadership term |
| Mechanism | follower's Archive ReplicationSession pulls from leader's Archive UDP control (Archive endpoint) | leader CM starts Archive replay into follower's Catchup endpoint |
| Follower log subscription | none yet | yes; catchup destination, then live destination added |
| Processing | after copy | simultaneously with receipt and recording |
| Messages | Archive control protocol | `CatchupPosition` (follower->leader), `StopCatchup` (leader->follower) |

(`FOLLOWER_REPLAY` (10) is separate: a follower replaying its own already-recorded log locally.)

---------------------------------------------------------------------

## 3. Raft theory (as presented) and its mapping to Aeron Cluster

### 3.1 Raft basics `[site: aeron-cluster/raft]`
- Raft = consensus algorithm for a replicated log; a group of machines presents a single interface to clients and tolerates failure of a **minority**. Separates leader election, log replication and safety. Paper: https://raft.github.io/raft.pdf ; site https://raft.github.io/.
- Safety = the algorithm will not lose data accepted by a quorum (committed). Formally proven. Disk crashes are addressed by replicating committed data to several members.
- Clusters usually have **3 or 5** members. Each has a Consensus Module, a log, and a copy of the service.

### 3.2 Consensus / quorum
- Consensus = agreement from a strict majority, **more than half** (including the member requiring consensus): `(n>>1)+1`, see 1.3. The rest = minority. Cluster performance is determined by the quorum, not the minority; a minority can be slow or offline with no impact.
- 3 nodes need 2 (tolerate 1); 5 nodes need 3 (tolerate 2); **4 nodes makes no sense** (needs 3, still tolerates only 1).
- The overview text "at least half of the members have on disk" is loose; code is strictly more than half. `[official: CMem:862-865 @1.47.0]`

### 3.3 Roles
- leader, follower, candidate. Candidate only exists during an election (winner -> leader, others -> followers). Followers are passive. Clients know all members but only talk to the leader; a contacted follower redirects the client to the leader (this is how clients discover the leader).
- Raft has a **strong leader**: log info only flows leader -> followers; leader solely updates the log; followers treat logs as read-only; the leader needn't consult followers before updating. Electing a leader needs a quorum, so **split brain with 2 leaders is impossible**.

### 3.4 Terms
- Term = period from one election to the next; every election starts a new term. Leader leads the whole term. A split vote ends the term without leader -> another election -> another term. Terms are consecutive integers; every inter-member message carries the current term so old/new can be detected.
- Example: leader of term 1 loses contact; followers elect new leader (term 2). If old leader reconnects and sends term 1 messages, they're ignored. If it receives a message from the new leader with term 2, it accepts and becomes a follower in term 2.
- Each log entry contains: index, term number, message. (Diagram example: log indexes 1-4 term 1; 5-7 term 2; 8-12 term 4, term 3 was a split vote; illustrative.)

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
In Aeron Cluster these are split across **separate mechanisms** `[site: aeron-cluster/raft]` with SBE fields confirmed `[official: XML:438-505 @1.47.0]`:
1. entries = the Log stream itself (Transport replication, no RPC). `prevLogIndex`/`prevLogTerm` consistency check = the `logLeadershipTermId` + `logPosition` ("prev") fields of `NewLeadershipTerm` (and `leadershipTermId` of `AppendPosition`); `nextLeadershipTermId`/`nextTermBaseLogPosition`/`nextLogPosition` describe the next term.
2. `leaderId` = `NewLeadershipTerm.leaderMemberId`, sent at the start of a term, not with every message.
3. `leaderCommit` = `CommitPosition{leadershipTermId, logPosition, leaderMemberId}`.
4. Result = `AppendPosition{leadershipTermId, logPosition, followerMemberId, flags}` (`flags` since schema version 8).

**RequestVote**: `RequestVote{logLeadershipTermId, logPosition, candidateTermId, candidateMemberId, protocolVersion}` (candidate's last log entry + proposed term); reply `Vote`. `CanvassPosition` (id 50) is the pre-vote position exchange of CANVASS. Message ids: CanvassPosition 50, RequestVote 51, Vote 52, NewLeadershipTerm 53, AppendPosition 54, CommitPosition 55, CatchupPosition 56, StopCatchup 57. `[official: XML:438-505 @1.47.0]` (full layouts in chapter 08/11).

**InstallSnapshot**: not used. Aeron snapshots are Archive recordings loaded locally (or replicated Archive-to-Archive); see section 7.

### 3.6 Leader election (theory)
- Members start as followers, remain so while receiving RPCs from leader/candidate. If none for the **election timeout**, start an election: increment current term to a 'candidate' term, become candidate, vote for self, issue RequestVote to others; waits until it wins, another wins, or timeout.
- Starting an election doesn't force others to stop; it merely asks for votes. If a quorum already had an election for that term or later, the leader tells the candidate the current term; the candidate becomes a follower.
- Win = votes from a quorum (including self). One vote per member per term, first-come-first-served, subject to the election restriction.
- Split vote -> timeout -> new election in next term. **Randomised election timeouts** reduce repeated split votes. (Aeron's concrete implementation: 18 election states, ordinals 0-17, see chapter 07.)

### 3.7 Log replication (theory)
- Leader adds client requests to its log, replicates via AppendEntries to each follower, repeated if lost; index in each entry makes redelivery idempotent. Followers reject if term older than their current term.
- Leader tracks consensus; entries accepted by a quorum are **committed**; all prior entries implicitly committed; waiting only for a quorum = runs at the speed of the quorum. Raft never overwrites a committed entry.
- On commit-index advance the leader applies to its state machine and returns the result; next AppendEntries carries the commit index so followers apply too (they needn't apply simultaneously).
- 11-step example (8, x5, +2, =): leader appends `8`, sends AppendEntries with commit 0; follower 1 returns success; leader sets commit 1 and applies 8; user sends `x5`,`+2`,`=`; follower 2 gets an AppendEntries with *all* entries it hasn't acknowledged; ...; leader sets commit index 4, applies and answers; after timeout leader sends an empty heartbeat with commit 4; both followers apply up to 4.

### 3.8 Safety
- Leader's log is the source of truth and may overwrite followers' uncommitted entries.
- **Election restriction**: a candidate cannot become leader unless it contains all the committed entries. Losing uncommitted entries is OK (never processed). Committed entries may have been processed and must not be lost.
- **Up-to-date check**: each voter compares the candidate's last log entry (index and term) to its own; compare **term first** (candidate's must be same or higher); if same term, candidate must have the same or more entries.
- **Example** (5 members; M1 leader of term 1 dead; log lengths M1 5, M2 4, M3 3, M4 2, M5 1; commit index at most 3, because it can only advance to the position on disk on a quorum): M2 could win with votes from any of M3-M5 (M1's uncommitted entry at index 5 is lost, the index-4 entry is preserved); M3 could win with votes from M4 and M5 (M2 would refuse; M3 overwrites later index-4); M4 cannot win (M2/M3 refuse); M5 cannot win.
- Raft paper Figure 7 scenarios (a)-(f): followers missing entries, or holding extra uncommitted entries from older terms; all uncommitted extras are lost when replicating from the new leader.

### 3.9 Raft snapshots (theory)
- On restart a member applies the entire log; longer logs = longer replay and more storage. Raft's mechanism: write the whole state machine state to disk and discard the log up to that point; snapshot contains index and term of the last applied entry. On start: load the latest snapshot, then apply entries after it.
- Each Raft member takes its own snapshot. In Aeron Cluster too, but taking one **stops log processing while taken** -> latency spike -> usually taken at end of business day. Premium offers snapshots on a dedicated standby member that does not participate in consensus (section 7.5).

### 3.10 Comparison with other algorithms
Strong leader: only the leader appends; followers replicate. Randomised election timers. Membership changes are not supported (dynamic join removed, section 8.3).

### 3.11 Raft concept -> Aeron Cluster concept mapping (corrected)

| Raft | Aeron Cluster | Evidence / notes |
|---|---|---|
| Replicated state machine | Clustered Service (your code, wrapped by `ClusteredServiceAgent`) | site raft-implementation |
| Consensus module | Consensus Module (`ConsensusModuleAgent`) | |
| Log | The Log: an Aeron Transport log buffer (shared memory, publication stream 100) + durable **Log Recording** in Archive | |
| Term / term number | **Leadership term**, `leadershipTermId` ("Aeron Cluster calls them leadership terms, to distinguish them from other 'terms' in Aeron"); counter `LEADERSHIP_TERM_ID` (type id 239) | AeronCounters |
| Log index (message 0,1,2...) | **Position**: a 64-bit byte index into the Log, starting at zero, increasing by message length + header + padding. Offset in a term buffer = position mod buffer size. | |
| commitIndex | **CommitPosition** Counter (type id 203): byte position of the end of the last committed message (incl. padding) | |
| Follower's matchIndex | **AppendPosition**: position the member has written to disk in its Log Recording = the Archive `rec-pos` counter (type id 100) | |
| AppendEntries entries | Not an RPC: leader's Log Publication replicated by Transport into followers' Log Subscriptions | |
| AppendEntries result | `AppendPosition{leadershipTermId, logPosition, followerMemberId, flags}`, sent follower CM -> leader when the recording position changes (and on a ~200 ms heartbeat timer if unchanged) | XML:488-505 |
| AppendEntries leaderCommit | `CommitPosition{leadershipTermId, logPosition, leaderMemberId}` (sent when it changes and as heartbeat). **Not a reply** to AppendPosition: both run on independent ~200 ms timers (`aeron.cluster.leader.heartbeat.interval` default 200 ms). | CM:690-696 |
| AppendEntries leaderId | `NewLeadershipTerm.leaderMemberId` at start of term | |
| AppendEntries prevLogIndex/prevLogTerm | `NewLeadershipTerm.logLeadershipTermId` + `logPosition` ("prev"), plus `nextLeadershipTermId`, `nextTermBaseLogPosition`, `nextLogPosition` | XML:469-483 |
| RequestVote | `RequestVote` + `Vote`; preceded by `CanvassPosition` | |
| InstallSnapshot | not used; snapshots are Archive recordings replayed by CM/service | |
| Heartbeat (empty AppendEntries) | `CommitPosition` (leader->followers) and `AppendPosition` (followers->leader) | |
| Client redirect to leader | `SessionEvent` with code `REDIRECT` (`EventCode` 2) carrying leader endpoints, in reply to `SessionConnectRequest` | |
| (no Raft equivalent) termBaseLogPosition | log position at which a leadership term starts; field in `NewLeadershipTerm` and the `recording.log` term entries | XML:469-483 |

**Position details**: never resets; continues to increase even after the oldest Segment file of the Log Recording is detached and deleted. `[site: aeron-cluster/raft-implementation]`

---------------------------------------------------------------------

## 4. End-to-end message flow (Ingress -> Log -> Commit -> Service -> Egress)

Steps `[site: overview/aeron-cluster, aeron-cluster/raft-implementation]`:

1. **Ingress**: client messages arrive on an Ingress Channel (stream 101) on the leader; the Consensus Module reads them from a per-client Image. A follower replies on the client's Egress channel redirecting to the leader.
2. **Sequencing**: the Consensus Module copies Ingress messages into a single sequence, the **Log** (Publication on stream 100; shared memory); high rates are processed in batches. The leader stamps each Log message with cluster time (section 6.4).
3. **Replication**: followers have a Transport Subscription to the leader's Log (set up after the last election); Transport replicates automatically.
4. **Recording**: after the last election each CM told its Archive to record the Log into the **Log Recording** (streaming write to end of file).
5. **AppendPosition**: when an Archive writes new messages it updates the recording-position counter. When it changes, follower CMs send an `AppendPosition` message to the leader. Followers need not be in sync.
6. **Commit**: leader computes the **quorum position** (section 1.3) = **CommitPosition**, capped at its own append position; sends `CommitPosition` to followers whenever it changes (or on heartbeat). Guarantee: that data is on disk on at least a quorum of members. Each member has a CommitPosition Counter; followers update it on receipt.
7. **Apply**: the Clustered Services watch the CommitPosition counter and process messages up to it. A follower polls the Log up to `min(notifiedCommitPosition, own append position)`. Leader and followers process up to CommitPosition.
8. **Egress**: services respond to clients via Egress channels (stream 102). **Only the leader's response gets through; followers' sends are faked as successful** and dropped. If the leader dies a follower is guaranteed to have data up to CommitPosition on disk and can become leader.

Timing: CM slow tick at most every 10 ms; service agent 1 ms tick. `[official canonical]` All service code runs on a **single thread** (no locking). "Mechanical sympathy": shovelling bytes without interpreting them, no contention, batching, sequential writes.

---------------------------------------------------------------------

## 5. Cluster clients, sessions, scheduled jobs `[site: aeron-cluster/detailed-overview]`

- Clients may connect to Ingress of any member; a follower responds with a `SessionEvent` REDIRECT. The leader's **Consensus Module** accepts the connection and creates the connection back on the client's Egress channel.
- `SessionEvent` codes: OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4. `CloseReason`: CLIENT_ACTION 0, SERVICE_ACTION 1, TIMEOUT 2. `[official: XML:30-70]` The leader CM monitors session liveness (`aeron.cluster.session.timeout`, default 10 s), limits sessions (`aeron.cluster.max.sessions`, default 10), closes on client or service request.
- On connect, the leader CM puts a message on the Log; read by follower CMs and all Clustered Services. Follower CMs maintain their own session list but do **not** connect to the client's Egress. After an election the new leader contacts all clients, tells them to switch their Ingress and connects to their Egress channels.
- Clustered Services receiving the Log message create a session object; the leader's session object connects to the client's Egress (sharing the Egress log buffer created by its CM). Followers fake a successful send.
- **Authentication** is supported but **disabled by default** (`aeron.cluster.authenticator.supplier` = `io.aeron.security.DefaultAuthenticatorSupplier`). Authorisation service default allows only `BackupQuery` (`aeron.cluster.authorisation.service.supplier`). `[official: CM:739-757 @1.47.0]`
- **Scheduled jobs**: a Clustered Service uses `Cluster.scheduleTimer(correlationId, deadline)` (`Cluster.java#L246`): when the deadline passes the CM appends a **`TimerEvent`** to the Log which goes through consensus and is delivered to `onTimerEvent` on every member; the service maps `correlationId` to the action. Deadline is in cluster time units. Default timer implementation `WheelTimerService` (tick resolution 8 ms, 128 ticks per wheel); alternative `PriorityHeapTimerServiceSupplier`. `[official: CM:813-876 @1.47.0]`
- Snapshot request from a client: `AeronCluster.sendAdminRequestToTakeASnapshot(correlationId)` (`AC:483`), see section 7.

---------------------------------------------------------------------

## 6. Determinism and time

### 6.1 The rule
Write your server-side application as a deterministic state machine that only takes input from the Log. Otherwise members diverge, and even on a single node startup replay may not recreate the same state. `[site: aeron-cluster/determinism]` Tiny differences (even collection iteration order) can have large impact; divergence only grows. (Design guidance, not code-checkable.)

### 6.2 What to avoid
- don't access the system clock (cluster time arrives with each Log message)
- don't access other services on the network
- don't generate random numbers or GUIDs (unless seeded identically on each member)
- don't start other threads
- don't configure the application through local config; configure by sending in Log messages
- be careful with data structures with undefined iteration order, e.g. Maps
- Exceptions: logging, publishing metrics, as long as they cannot affect application state.

### 6.3 Tales from the coalface
- 3-node cluster, all load snapshot `n`; snapshot `n+1` is taken; one member restarts and loads `n+1`, so it started from a different snapshot than the others; bugs have been uncovered by this.
- A latent Map-order bug: hash collision puts entry M in an alternate slot; later the ideal slot frees; after restart + snapshot load, M lands in its ideal slot -> iteration order differs from other members.

### 6.4 Time
- When the leader appends a message to the Log it includes the current time as a **timestamp**; when a member processes the message it sets the **cluster time** to this timestamp. Provided as the `timestamp` parameter of `ClusteredService.onSessionMessage` (`ClusteredService.java#L80`) and via `Cluster.time()` (`Cluster.java#L199`) - same value.
- Cluster time = epoch time in the configured unit. **Default unit: milliseconds**. Property `aeron.cluster.clock` (since 1.44.0), default `io.aeron.cluster.MillisecondClusterClock` (alternative `NanosecondClusterClock`). `ClusterTimeUnit` enum: MILLIS 0, MICROS 1, NANOS 2. The snapshot records the time unit and the CM checks it matches on load. `[official: CM:924-925; XML:56-60; CMA:541-548 @1.47.0]`

### 6.5 Multiple Clustered Services
Several Clustered Services (e.g. matching engine and risk module) may run in the cluster (`aeron.cluster.service.count`, default 1), each in its own `ClusteredServiceContainer` (own `ClusteredServiceAgent`, own thread, `serviceId` contiguous from 0), processing the **same Log** at their own pace. They must not talk to each other directly; communication = messages appended to the Log via ingress (back of the queue). Each service writes its own snapshot recording.

---------------------------------------------------------------------

## 7. Snapshots

### 7.1 Why and when
On start a member replays its Log to rebuild state. Replaying from the start becomes prohibitively slow, so take a **snapshot** at a given Log position; at startup load it and replay the Log from that position; older parts of the Log Recording can then be archived. (Applications that carry no state across days may instead clear the Log daily.)

### 7.2 Snapshots are manual
A snapshot affects **every** member: all receive the request from the leader and all stop processing the Log to take the snapshot at the **same Log position**. Therefore **snapshots are never taken automatically**; request one with:
- `ClusterTool <cluster-dir> snapshot` (`ClusterTool.java:50,194`), or
- `AeronCluster.sendAdminRequestToTakeASnapshot(long correlationId)` from a client (`AC:483`; `AdminRequestType.SNAPSHOT` 0, answered with `AdminResponse`, code OK 0 / ERROR 1 / UNAUTHORISED_ACCESS 2; needs the authorisation service to allow it). `[official: CMA:744-752; XML:30-70 @1.47.0]`

### 7.3 Snapshot flow (leader driven; exact code path)
1. The request toggles the `ClusterControl` counter from NEUTRAL to `ToggleState.SNAPSHOT` (4) (`compareAndSet`; failure -> "Failed to switch ClusterControl to the ToggleState.SNAPSHOT state").
2. The leader's CM sees the toggle (slow tick), appends a **`ClusterAction`** log message `SNAPSHOT` with `flags = CLUSTER_ACTION_FLAGS_DEFAULT (0)` to the Log and sets its state to `ConsensusModule.State.SNAPSHOT` (3). `[official: CMA:2435-2447]`
3. Followers (and every service) see the same `ClusterAction` when it passes through the Log at the same log position; follower CMs enter State SNAPSHOT (`CMA:1543-1549`).
4. Each Clustered Service, on `ClusterAction.SNAPSHOT` (flags default), calls `onTakeSnapshot(publication)`: it opens an ExclusivePublication on `snapshotChannel`/`snapshotStreamId` (106), starts an Archive recording of it (LOCAL), writes `markBegin`, its sessions, its own state via your `onTakeSnapshot`, `markEnd`, waits for the recording, and sends an **Ack** to the CM with `(logPosition, timestamp, ackId, relevantId = recordingId, serviceId)`. On failure the ack carries `NULL_VALUE`. `[official: ClusteredServiceAgent.java:942-1047]`
5. When all service acks for that position arrived (`snapshotOnServiceAck`; immediately if service count is 0), the CM checks `isSnapshotSetComplete` (any service with NULL snapshot id logs "service=N failed to take snapshot" and no snapshot is taken), then `takeSnapshot`: ExclusivePublication on `snapshotChannel`/`snapshotStreamId` (107), Archive recording, then `snapshotState`: `markBegin(SNAPSHOT_TYPE_ID = 1, ...)`, CM state (`nextSessionId`, pending service message tracker), every OPEN/CLOSING session, timers, pending service message trackers, `markEnd`; waits for the recording; then appends snapshot entries to **`recording.log`** for each service and the CM (service id `SERVICE_ID` = -1 for the CM): `appendSnapshot(recordingId, leadershipTermId, termBaseLogPosition, logPosition, timestamp, serviceId)`, `force(fileSyncLevel)`, rebuilds the recovery plan and increments the snapshot counter. `[official: CMA:3265-3425 @1.47.0]`
6. Session activity timers are reset, state returns to ACTIVE, and the leader resets the control toggle to NEUTRAL (or, for a shutdown, proceeds to TERMINATING).

One snapshot = **one CM recording + one recording per Clustered Service, all at the same Log position**, and corresponding entries (type snapshot) in `recording.log`. Counters: `SNAPSHOT_COUNTER` 205, `TOTAL_MAX_SNAPSHOT_DURATION` 234, `CLUSTERED_SERVICE_MAX_SNAPSHOT_DURATION` 236 (type ids). Thresholds: `aeron.cluster.total.snapshot.threshold` (1 s), `aeron.cluster.service.snapshot.threshold` (1 s since 1.44.0).

**ClusterAction vs toggle state** (do not conflate): the SBE `ClusterAction` enum has only SUSPEND 0, RESUME 1, SNAPSHOT 2 (plus a `flags` field; 1 = standby snapshot). The `ClusterControl.ToggleState` counter values are: INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7. SHUTDOWN = SNAPSHOT action then orderly termination; ABORT = stop without snapshot; STANDBY_SNAPSHOT = SNAPSHOT action with `CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT`, and the toggle is reset at once (no CM snapshot taken). `[official: XML:44-48; ClusterControl.java:48-83; CMA:2420-2490 @1.47.0]`

### 7.4 Loading a snapshot
1. CM creates a **RecoveryPlan** from `recording.log` (Log recording id + the latest snapshot set: CM snapshot first, then service snapshots) and the **RecoveryState** counter (type 204) carrying leadershipTermId, logPosition, timestamp and the snapshot recording ids per service.
2. CM `loadSnapshot`: `archive.startReplay(snapshot.recordingId, 0, NULL_LENGTH, channel, streamId)` replays the CM snapshot recording to itself; sets commit position and leadership term from the snapshot; `expectedAckPosition = snapshot.logPosition`. (A snapshot ending unexpectedly = `ClusterException("snapshot ended unexpectedly")`.) The appVersion and time unit recorded in the snapshot are validated. `[official: CMA:2948-3030, 541-548 @1.47.0]`
3. The service agent waits for the RecoveryState counter, replays its own snapshot recording into `ClusteredService.onStart(cluster, snapshotImage)` (`ClusteredServiceAgent.loadSnapshot`, :890-940), then sends an Ack with its logPosition (should match what the CM expects), becomes active and polls Service and Log channels.
4. CM waits for service acks, moves to FOLLOWER role and enters an Election.

### 7.5 Standby snapshots: open source vs Premium
**Premium** (needs the licensed Cluster Standby product): the standby *member* itself (module `cluster-standby`), which replicates the Log like a follower but does not participate in consensus and takes snapshots into its own Archive. `[wiki: Cluster-Standby-Change-Log, now at aeron.io/premium-docs/aeron-cluster-standby]` Overview PDF: https://hub.aeron.io/hubfs/Aeron-Assets/Aeron-Cluster-Standby-Overview.pdf

**Open source @1.47.0** (the active-member side that accepts and uses standby snapshots):
- `aeron.cluster.accept.standby.snapshots` (default **false**) `[official: CM:915-916]`.
- SBE message `StandbySnapshot` (sent by the standby to the active members on the consensus channel; authorisation required: "Not authorised for StandbySnapshot") `[official: XML:638; CMA:2676-2710]`. Each active member stores `recordingLog.appendStandbySnapshot(...)` entries in `recording.log` with entry type **STANDBY_SNAPSHOT (2)** including the standby's archive endpoint.
- `ClusterSession.Action` values CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT (`ClusterSession.java:44-47`).
- `StandbySnapshotReplicator` (replicates a standby snapshot Archive-to-Archive and registers it as a normal snapshot), `replicateStandbySnapshotsForStartup()` at CM start (`CMA:292`), and `NodeControl` (separate counter `NODE_CONTROL_TOGGLE` 233, `NodeControl.ToggleState` INACTIVE 0, NEUTRAL 1, **REPLICATE_STANDBY_SNAPSHOT 2**; node-local, not cluster-wide) which triggers replication on a specific member while running (`CMA:2526`).
- `ClusterTool standby-snapshot` (`ClusterTool.java:51`) toggles `ClusterControl.ToggleState.STANDBY_SNAPSHOT`: appends a `ClusterAction` SNAPSHOT with flags=1; a standby member (not a plain member) acts on it. Services honour it only if `aeron.cluster.standby.snapshot.enabled` (`ClusteredServiceContainer.Context.standbySnapshotEnabled`, default false) `[master: this property is removed from ClusteredServiceContainer]`. A normal member ignores flags=1 snapshots (`shouldSnapshot(flags)`), so no pause on the active members. `[official: ClusteredServiceAgent.java:1019,1045-1047; CSC:537]`
- On restart an active member queries `recording.log` for standby snapshots; if it chooses one it replicates it into its local Archive and appends it as a normal snapshot, then loads it.
- Counters: `STANDBY_SNAPSHOT_COUNTER` 232 and others in range 220-231 are Standby-agent counters (Premium).

### 7.6 Developer replay
Startup replays the latest snapshot and then Log messages beyond the snapshot position. The same mechanism lets developers replay a copy of the snapshot and Log Recordings (same code version) on a **single-node cluster**, even if production was multi-node. During replay the member does not connect Egress. Tip: conditional breakpoints are slow; add temporary code
```java
if (/*the condition that triggered the issue*/)
{
    System.out.println("BOOM!");   // set normal breakpoint here
}
```
and run at full speed in the debugger.

---------------------------------------------------------------------

## 8. Startup sequence, single node, dynamic join

### 8.1 Startup sequence `[site: aeron-cluster/detailed-overview]`
When you start Aeron Cluster you start a Media Driver, Archive, Consensus Module and Clustered Service.
1. **Media Driver**: starts from a clean slate each time; creates a new `cnc.dat`; creates no Publications/Subscriptions automatically.
2. **Archive**: connects to the Media Driver, creates several Counters, refreshes its Catalog, subscribes to the IPC and UDP Control Request Channels, waits for clients.
3. **Consensus Module**: connects to Media Driver and Archive; creates a **RecoveryPlan** (Log Recording + latest snapshot Recordings); creates the **RecoveryState counter**; loads its snapshot if any; waits for the Clustered Service(s) to load theirs and Ack their log position (snapshot position or zero); moves to **FOLLOWER** role; enters an **Election**; during the election, if its Log is missing entries from the leader it copies them: entries from *before* the current leadership term via **Archive replication** (FOLLOWER_LOG_REPLICATION), then entries within the current term via **catchup** (FOLLOWER_CATCHUP), replay-merging into the live Log; then normal consensus as leader or follower. (Details of the 18 election states and the CANVASS timeouts: chapter 07. In short: CANVASS waits up to `aeron.cluster.startup.canvass.timeout` = 60 s for node-startup elections until it first leaves CANVASS; a full set of canvass positions skips the wait; otherwise 10 s `aeron.cluster.leader.heartbeat.timeout` since the last NewLeadershipTerm/CommitPosition.)
4. **Elections**: choose a leader and get followers caught up. Works without all members but needs a quorum. When complete the leader can 'open the doors' for new Ingress messages.
5. **Clustered Service**: wrapped by a Clustered Service Agent; waits for the RecoveryState counter; loads snapshot (if any); Acks the logPosition to CM; becomes active and polls Service and Log channels.

### 8.2 Single node cluster
Allowed; lose automatic failover; keep deterministic replay for debugging and an excellent testing boundary. No different code paths other than the Election, which goes straight to the state the leader enters upon winning. Quorum is 1: consensus considers only its own append position. Sample: `SingleNodeCluster` (ports base 9000). `[site: detailed-overview; official: quorumThreshold(1)=1]`

### 8.3 Dynamic join: status
Dynamic join (adding members at runtime) **was removed**. The site says it was deprecated/removed in 1.41.0 (PR #1519, "to be replaced with a more robust and user-friendly premium offering"). Locally verifiable: tags 1.44.0 and 1.47.0 contain no dynamic-join code in the Consensus Module; leftovers are the SBE `ChangeType` JOIN/QUIT enum, messages marked `deprecated="12"` (e.g. `RemoveMember`, id 35), and comments `// Removed Dynamic Join` (`BoundedLogAdapter.java:256`, `RecordingLog.java:1118`, `ClusterMarkFile.java:376`). The properties `aeron.cluster.members.ignore.snapshot` and `aeron.cluster.dynamic.join.interval` exist at 1.44.0 and are gone in 1.47.0. The Standby change log notes "Remove remaining dynamic join APIs" in 1.47.0. `[official: grep both tags; wiki: Cluster-Standby-Change-Log.asciidoc:170]` The exact removal release (1.41.0) and the PR number could not be checked locally (no 1.40/1.41 tree). Result: the member list is fixed for the life of the cluster; members must keep their hosts (endpoints may use hostnames).

### 8.4 Testing approach
Treat the Clustered Service as a bounded context: a test driver instantiates the service without Aeron, sends Log messages by calling the service directly and captures Egress; single-threaded, new instance per test (state set by sending Log messages). These tests form the bulk of the pyramid. `[site]`

---------------------------------------------------------------------

## 9. Running Aeron Cluster `[site: aeron-cluster/running]`

### 9.1 Agents and threading
- **ConsensusModuleAgent**: does all consensus work. Runs on its **own thread by default** (`AgentRunner`), or with `Context.useAgentInvoker(true)` (default false) you call an `AgentInvoker` from your own thread. `[official: CM:244,1549 @1.47.0]`
- **ClusteredServiceAgent**: wraps your `ClusteredService`; **always runs on its own thread** (`ClusteredServiceContainer` always uses an `AgentRunner`). `[official: CSC:78,101]`
- Plus Archive agents (Conductor, Recorder, Replayer) and Media Driver agents (Receiver, Driver Conductor, Sender).
- `ClusteredService` callbacks: `onStart`, `onSessionOpen`, `onSessionClose`, `onSessionMessage`, `onTimerEvent`, `onTakeSnapshot`, `onRoleChange`, `onTerminate`, plus default methods `onNewLeadershipTermEvent` and `doBackgroundWork`. Service agent tick 1 ms; CM slow tick at most every 10 ms.

### 9.2 ClusteredMediaDriver
`ClusteredMediaDriver` is a composite/factory (NOT an agent) that launches a **MediaDriver**, an **Archive** and a **ConsensusModule**, and closes them all on shutdown. The `ClusteredServiceAgent` is created separately by a **`ClusteredServiceContainer`**, which may run in its own process (shared memory, same machine). You need not use ClusteredMediaDriver.

### 9.3 Example
```java
ClusteredMediaDriver clusteredMediaDriver = ClusteredMediaDriver.launch(
    mediaDriverContext, archiveContext, consensusModuleContext);
ClusteredServiceContainer container = ClusteredServiceContainer.launch(
    clusteredServiceContext);
```
(`BasicAuctionClusteredServiceNode`; the `ClusteredServiceContainer.Context` holds your `ClusteredService` instance.)

### 9.4 Developer 3-node-on-one-machine
Run 3 of everything with separate port numbers (section 2.5) and directories (Aeron dirs, Archive dirs, cluster dirs). Script: `aeron-samples/scripts/cluster/basic-auction-cluster`.

### 9.5 Minimum configuration (all of these have NO default and must be supplied)
- Consensus Module: `aeron.cluster.members` (or `member.id` + members), `aeron.cluster.member.id`, ingress channel (`aeron.cluster.ingress.channel`), replication channel (`aeron.cluster.replication.channel`), Archive control channels, `aeron.cluster.dir`.
- Client: ingress channel (+ `ingress.endpoints` for unicast), egress channel.
- Per-member separation for a local 3-node: distinct `memberId`, ports, Aeron dirs, Archive dirs, cluster dirs.

---------------------------------------------------------------------

## 10. Configuration reference @1.47.0 (system properties; master noted)

### 10.1 ConsensusModule.Configuration (+ properties it reads from other classes)
Defaults from CM line ranges [official @1.47.0]; "-" = no default.

| property | default | notes / CM line |
|---|---|---|
| aeron.cluster.member.id | 0 | 403-409 |
| aeron.cluster.appointed.leader.id | -1 (none) | test only; 418-425 |
| aeron.cluster.members | - (required) | 440, 1614 |
| aeron.cluster.member.endpoints | "" | this member's 5 endpoints; 478-484 |
| aeron.cluster.consensus.endpoints | "" | backup/standby use; 447-453 |
| aeron.cluster.ingress.channel | - (required) | AeronCluster.Configuration; AC:1105; CM:1750 |
| aeron.cluster.ingress.stream.id | 101 | AC:1123 |
| aeron.cluster.ingress.fragment.limit | 50 | 374-380 |
| aeron.cluster.ingress.ipc.allowed | false | 386-392 |
| aeron.cluster.egress.channel | - | clients supply; AC:1146 |
| aeron.cluster.log.channel | `aeron:udp?term-length=64m` | no endpoint => MDC; 459-466 |
| aeron.cluster.log.stream.id | 100 | 490-496 |
| aeron.cluster.consensus.channel | `aeron:udp?term-length=64k` | [master: `aeron:udp`]; 528-535 |
| aeron.cluster.consensus.stream.id | 108 | 541-547 |
| aeron.cluster.replication.channel | "" (effectively required) | 553 |
| aeron.cluster.follower.catchup.channel | `aeron:udp` | 559-566 |
| aeron.cluster.leader.archive.control.channel | `aeron:udp?term-length=64k` | 572-579 |
| aeron.cluster.snapshot.channel / .stream.id | `aeron:ipc?alias=snapshot` / 107 | shared names with CSC; 501-506 |
| aeron.cluster.service.count | 1 | 642-648 |
| aeron.cluster.max.sessions | 10 | 654-660 |
| aeron.cluster.session.timeout | 10 s | 666-672 |
| aeron.cluster.leader.heartbeat.timeout | 10 s | 678-684 |
| aeron.cluster.leader.heartbeat.interval | 200 ms | 690-696 |
| aeron.cluster.startup.canvass.timeout | 60 s | 703-710 |
| aeron.cluster.election.timeout | 1 s | 716-722 |
| aeron.cluster.election.status.interval | 100 ms | 728-734 |
| aeron.cluster.termination.timeout | 10 s | 775, 807-808 |
| aeron.cluster.cycle.threshold | 1 s (1000 ms) | [master: 100 ms]; 782-788 |
| aeron.cluster.total.snapshot.threshold | 1 s | 794-802 |
| aeron.cluster.error.buffer.length | `ClusterMarkFile.ERROR_BUFFER_MIN_LENGTH` (1 MiB) | 763-769 |
| aeron.cluster.authenticator.supplier | `io.aeron.security.DefaultAuthenticatorSupplier` | auth off; 739-740 |
| aeron.cluster.authorisation.service.supplier | "" -> default allows only `BackupQuery` | 745-757 |
| aeron.cluster.wheel.tick.resolution | 8 ms | the `@Config` annotation says 4 ms; the constant (8 ms) is what runs; 813-820 |
| aeron.cluster.ticks.per.wheel | 128 | 826-834 |
| aeron.cluster.timer.service.supplier | `io.aeron.cluster.WheelTimerServiceSupplier` | alt `PriorityHeapTimerServiceSupplier`; 857-876 |
| aeron.cluster.file.sync.level | 0 | 0 normal, 1 data, 2 data+metadata; 845-851 |
| aeron.cluster.replication.progress.timeout / .interval | 10 s / unset | since 1.41.0; 891-909 |
| aeron.cluster.accept.standby.snapshots | false | 915-916 |
| aeron.cluster.clock | `io.aeron.cluster.MillisecondClusterClock` | since 1.44.0; 925 |
| aeron.cluster.consensus.module.agent.role.name | "" -> `consensus-module-<clusterId>-<memberId>` | 882; 1707-1709 |
| aeron.cluster.consensus.module.extension | none | since 1.45.0; requires service count 0; 932 |
| aeron.cluster.id | 0 | CSC:171-177 |
| aeron.cluster.dir | `aeron-cluster` | CSC:298-304 |
| aeron.cluster.idle.strategy | `org.agrona.concurrent.BackoffIdleStrategy` | CSC:530-533 |
| (Context only) appVersion | `SemanticVersion.compose(0,0,1)` | CM:1467 |
| (Context only) useAgentInvoker | false | CM:1549 |
| CM-CM protocol version | 1.0.0 | CM:343-355 |
| files in cluster dir | `recording.log`, `cluster-mark.dat` (+`.lnk`), `node-state.dat` | RecordingLog.java:621; ClusterMarkFile.java:92,96; NodeStateFile.java:76 |

`[master]` adds: `aeron.cluster.cpu.affinity`, `aeron.cluster.service.cpu.affinity` (since 1.54.0), `aeron.cluster.consensus.control.enable`, `aeron.cluster.log.control.enable`, `aeron.cluster.standby.snapshot.notification.processing.delay`, AeronCluster `aeron.cluster.client.name` (since 1.49.0), cycle threshold 100 ms, consensus channel `aeron:udp`; removes `standby.snapshot.enabled` from the service container. SBE schema 111 is **version 12 at 1.47.0, 18 in master**. `[official: XML:5 both trees]`

### 10.2 ClusteredServiceContainer.Configuration

| property | default | CSC line |
|---|---|---|
| aeron.cluster.id | 0 | 171 |
| aeron.cluster.service.id | 0 (contiguous from 0) | 183 |
| aeron.cluster.service.name | `clustered-service` | 195-201 |
| aeron.cluster.service.class.name | - | 208 |
| aeron.cluster.replay.channel / .stream.id | `aeron:ipc` / 103 | 214-232 |
| aeron.cluster.control.channel | `aeron:ipc?term-length=128k` | 238-244 |
| aeron.cluster.service.stream.id | 104 | 250-256 |
| aeron.cluster.consensus.module.stream.id | 105 | 262-268 |
| aeron.cluster.snapshot.channel / .stream.id | `aeron:ipc?alias=snapshot` / 106 | 274-292 |
| aeron.cluster.dir / .services.dir / .mark.file.dir | `aeron-cluster` / = cluster dir / null | 298-317 |
| aeron.cluster.service.error.buffer.length | 1 MiB | 323-329 |
| aeron.cluster.service.responder | true (service sends egress) | 335-341 |
| aeron.cluster.log.fragment.limit | 50 | 347-353 |
| aeron.cluster.service.delegating.error.handler | "" | 360 |
| aeron.cluster.service.cycle.threshold | 1 s | 368-377; [master 100 ms] |
| aeron.cluster.service.snapshot.threshold | 1 s | since 1.44.0; 385-393 |
| aeron.cluster.idle.strategy | Backoff | 524-533 |
| aeron.cluster.standby.snapshot.enabled | false | 537; [master: removed] |

### 10.3 AeronCluster.Configuration (client)

| property | default | AC line |
|---|---|---|
| aeron.cluster.message.timeout | 5 s | 1073-1079 |
| aeron.cluster.ingress.endpoints | null (`0=host:port,1=host:port`, unicast only) | 1091-1097 |
| aeron.cluster.ingress.channel | null (required; template, or multicast) | 1105-1111 |
| aeron.cluster.ingress.stream.id | 101 | 1117-1123 |
| aeron.cluster.egress.channel | null (required; e.g. `aeron:udp?endpoint=host:0`, port 0 = ephemeral since 1.30.0) | 1140-1146 |
| aeron.cluster.egress.stream.id | 102 | 1152-1158 |
| aeron.cluster.client.name | none | master only, since 1.49.0 |

**Correction**: the wiki Configuration-Options says the egress channel default is `aeron:udp?endpoint=localhost:0`. The code default is **null** and `AeronCluster.Context.conclude()` requires it. `[official: AC:1146; wiki: Configuration-Options.md:1734]`

### 10.4 ClusterBackup.Configuration and ClusterTool
Backup: `aeron.cluster.backup.catchup.endpoint` null; `.catchup.channel` `aeron:udp?alias=backup|cc=cubic|so-sndbuf=512k|so-rcvbuf=512k|rcv-wnd=512k`; `.interval` 1 hour; `.response.timeout` 5 s; `.progress.timeout` 10 s; `.cool.down.interval` 30 s; `.source.type` ANY; `cluster.backup.initial.replay.start` (no `aeron.` prefix) BEGINNING. ClusterTool: `aeron.cluster.tool.timeout`, `aeron.cluster.tool.delay`, `aeron.cluster.tool.replay.channel` / `.stream.id` (103). `[official: ClusterBackup.java:314-541; ClusterTool.java:67-109 @1.47.0]`

### 10.5 Enums and constants
- `ConsensusModule.State`: INIT 0, ACTIVE 1, SUSPENDED 2, SNAPSHOT 3, QUITTING 4, TERMINATING 5, CLOSED 6.
- `Cluster.Role`: FOLLOWER 0, CANDIDATE 1, LEADER 2.
- `ClusterControl.ToggleState` and `ClusterAction`: see 7.3. `SnapshotMark`: BEGIN 0, SECTION 1, END 2. `AdminRequestType` SNAPSHOT 0.
- Relevant counter type ids (chapter 05/11): CONSENSUS_MODULE_STATE 200, NODE_ROLE 201, CONTROL_TOGGLE 202, COMMIT_POSITION 203, RECOVERY_STATE 204, SNAPSHOT_COUNTER 205, ELECTION_STATE 207, ELECTION_COUNT 238, LEADERSHIP_TERM_ID 239.

---------------------------------------------------------------------

## 11. Deep dive page and source references
- The site's deep-dives page: the author logged every Cluster and Archive message with stack traces on a private Aeron copy; scenario "Follower offline": 3-node cluster, one follower killed until a few leadership terms later; on start it **replicates 2 or 3 leadership terms (Archive replication), then uses catchup on the latest leadership term**. `[site: aeron-cluster/deep-dives]`
- Source: `ConsensusModuleAgent`, `ClusteredServiceAgent`, `ClusteredService`, `Election`, `ClusterMember`, `ConsensusModule`, `ClusteredMediaDriver`, `NodeControl`, `StandbySnapshotReplicator`, `RecordingLog`, `aeron-samples/.../cluster/ClusterConfig.java`, `.../tutorial/BasicAuctionClusteredServiceNode.java`, script `aeron-samples/scripts/cluster/basic-auction-cluster`.
- Raft: https://raft.github.io/raft.pdf ; Cluster tutorial wiki `Cluster-Tutorial` (section "consensus-module").

---------------------------------------------------------------------

## Expert FAQ

1. **What is the field order of the cluster members string?** `memberId,ingress,consensus,log,catchup,archive[,archiveResponse[,egressResponse]]`, members joined with `|`. Archive is last of the mandatory six even though the sample port table lists Archive first.
2. **How many fields per member?** 6 to 8; 6 mandatory (id + 5 endpoints), 2 optional response endpoints. Anything else = `ClusterException("invalid member value")`. `member.endpoints` is exactly 5 fields.
3. **What ports does the BasicAuction sample use?** Member m: Archive 9m01, Ingress 9m02, Consensus 9m03, Log 9m04, Catchup 9m05 (member 0: 9001-9005, 1: 9101-9105, 2: 9201-9205).
4. **Is the 9000+100*m+offset scheme official?** Yes, as sample code (`aeron-samples ClusterConfig`, `PORT_BASE` 9000, `PORTS_PER_NODE` 100, offsets 1-5; `log-control` offset 6 declared but unused) and wiki tutorial. It is not a library default.
5. **What are the library default ports?** None. The core library has no default ports, members, ingress channel or egress channel; `conclude()` throws if members or ingress channel are missing.
6. **What does a follower do if a client connects to its Ingress?** Replies with `SessionEvent` code REDIRECT containing the leader's endpoints.
7. **What are Ingress, Log, Consensus, Archive, Catchup ports for?** Ingress: clients. Log: followers' live Log destination (manual MDC). Consensus: member-to-member messages. Archive: UDP control request channel for Archive-to-Archive replication. Catchup: destination for replayed log during catchup.
8. **Archive replication vs catchup?** Replication (FOLLOWER_LOG_REPLICATION) copies recording data before the current leadership term Archive-to-Archive, with no live-log subscription. Catchup (FOLLOWER_CATCHUP_INIT/AWAIT/CATCHUP) replays missing entries of the current term from the leader's Archive into the follower's Log Subscription via the Catchup endpoint, processing and recording at once, then adds the live destination and merges.
9. **Which message carries the catchup endpoint?** `CatchupPosition{leadershipTermId, logPosition, followerMemberId, catchupEndpoint}`; the leader answers by starting an Archive replay (session id = live log session id, `linger=0`, `eos=false`) and later `StopCatchup`.
10. **Why does catchup use the live session id?** So the replay and the live stream feed the same Image on the follower; the follower adds the live destination once within `min(termLength/4, 32 MiB)` of the target.
11. **What is Aeron's equivalent of commitIndex?** The CommitPosition counter (type id 203): byte position at the end of the last committed message including padding.
12. **Equivalent of a Raft term?** Leadership term, `leadershipTermId`.
13. **What is AppendPosition?** The position a member has written to disk in its Log Recording (Archive `rec-pos` counter), sent to the leader in `AppendPosition` messages.
14. **How is the commit position computed?** The quorum position: the highest position reached by `(n>>1)+1` members including the leader, capped at the leader's own append position.
15. **Is CommitPosition a reply to AppendPosition?** No. They are independent messages on ~200 ms (`leader.heartbeat.interval`) timers.
16. **Quorum for 3/4/5 members?** 2/3/3. 4 members tolerate only 1 failure, so 4 is pointless.
17. **Can there be two leaders?** No: a leader needs a quorum of votes and each member votes once per term.
18. **How is split-vote livelock avoided?** Randomised nomination deadline (election timeout 1 s base; chapter 07).
19. **How does a voter decide?** Up-to-date check: compare last log term first, then position.
20. **Can the service read the system clock?** No; use cluster time from the Log timestamp (`onSessionMessage` timestamp / `Cluster.time()`). Default unit ms (`aeron.cluster.clock`).
21. **How do I schedule a timer?** `cluster.scheduleTimer(correlationId, deadline)`; the CM appends a `TimerEvent` at the deadline, delivered to `onTimerEvent` on each member.
22. **Random numbers / threads / other services?** No (non-deterministic) unless seeded identically; logging and metrics are tolerated.
23. **Are snapshots automatic?** No. `ClusterTool snapshot` or `AeronCluster.sendAdminRequestToTakeASnapshot(correlationId)`. All members stop processing at the same Log position (latency spike).
24. **What does a snapshot consist of?** One CM recording (snapshot stream 107) + one recording per service (stream 106), same Log position, entries in `recording.log`.
25. **What are the snapshot stream ids?** Service 106, CM 107 (defaults); both read property `aeron.cluster.snapshot.stream.id`.
26. **How does a snapshot get triggered internally?** Toggle counter NEUTRAL -> SNAPSHOT (4); the leader appends `ClusterAction` SNAPSHOT; services take their snapshots and ack with their recording ids; the CM then takes its own and appends all to `recording.log`.
27. **What is the `ClusterAction` enum?** SUSPEND 0, RESUME 1, SNAPSHOT 2 only, plus a `flags` field (1 = standby snapshot).
28. **Then what are SHUTDOWN/ABORT/STANDBY_SNAPSHOT?** Values of the `ClusterControl.ToggleState` counter (INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7), not of ClusterAction.
29. **What if one service fails its snapshot?** Its ack carries NULL_VALUE; the CM logs "service=N failed to take snapshot" and does not record the snapshot set.
30. **How is a snapshot loaded?** CM builds a RecoveryPlan, creates the RecoveryState counter, replays its snapshot recording, services replay theirs and ack their log position; then Election.
31. **Is standby snapshot Premium only?** The standby member product is Premium. The active-member side (`StandbySnapshot` message, `STANDBY_SNAPSHOT` recording.log entry type 2, `StandbySnapshotReplicator`, `NodeControl`, `ClusterTool standby-snapshot`, `aeron.cluster.accept.standby.snapshots` default false) is in open source at 1.47.0.
32. **What does NodeControl do?** Node-local toggle (`REPLICATE_STANDBY_SNAPSHOT`=2) via the `NODE_CONTROL_TOGGLE` counter (233) to replicate standby snapshots into this member's Archive.
33. **Do followers send responses to clients?** Services on followers fake a successful send; only the leader's egress reaches clients.
34. **What happens to client sessions on a leader change?** Follower CMs kept the session list from Log messages; the new leader contacts all clients to switch Ingress and connects to their Egress.
35. **Does a debugger replay need other members?** No; a single-node cluster replays snapshot + Log copies without Egress.
36. **What changes in a single-node cluster?** Only the Election; quorum is 1.
37. **Can I add a member at runtime?** No. Dynamic join was removed (absent in 1.44.0 and 1.47.0; site says 1.41.0, PR 1519).
38. **Which threads?** ConsensusModuleAgent: own thread by default or an invoker; ClusteredServiceAgent: always its own thread.
39. **How do I start a node?** `ClusteredMediaDriver.launch(mdCtx, archiveCtx, cmCtx)` then `ClusteredServiceContainer.launch(csCtx)`.
40. **Can the service run in another process?** Yes, same machine (shared memory).
41. **How do multiple services communicate?** Only via messages appended to the Log (ingress), going to the back of the queue.
42. **Buffer offset from position?** `position mod buffer size`; positions never reset.
43. **Which stream ids are used?** Log 100, ingress 101, egress 102, replay 103, CM->service 104, service->CM 105, service snapshot 106, CM snapshot 107, consensus 108; Archive control 10/20/30.
44. **Which direction is 104 vs 105?** 104 = CM publishes, service subscribes; 105 = service publishes, CM subscribes.
45. **What is the default consensus channel?** `aeron:udp?term-length=64k` at 1.47.0; `aeron:udp` in master.
46. **Do environment variables configure the cluster?** No; Java system properties only (master adds `Properties` overloads).
47. **What is the egress channel default?** null (required); the wiki's `aeron:udp?endpoint=localhost:0` is wrong.
48. **Which SBE schema version?** Schema id 111, version 12 at 1.47.0 (18 in master); aergo's 8 is stale.
49. **Which timeouts matter?** session 10 s, leader heartbeat timeout 10 s, heartbeat interval 200 ms, election timeout 1 s, status interval 100 ms, startup canvass 60 s, termination 10 s, message timeout (client) 5 s.
50. **When does the leader accept new Ingress?** After the election completes (leader reaches LEADER_READY/ACTIVE with a quorum caught up).

---------------------------------------------------------------------

## Quick reference

- Members string: `id,ingress,consensus,log,catchup,archive[,archiveResp[,egressResp]]|...` (6-8 fields; `member.endpoints` 5 fields). Quorum `(n>>1)+1`: 1/2/3/4/5 -> 1/2/2/3/3.
- Sample ports (aeron-samples only): `9000 + 100*member + {1 archive, 2 ingress, 3 consensus, 4 log, 5 catchup, 6 log-control (unused)}`. Library defaults: none.
- Streams: log 100 | ingress 101 | egress 102 | replay 103 | CM->svc 104 | svc->CM 105 | svc snapshot 106 | CM snapshot 107 | consensus 108 | archive ctl 10 / resp 20 / events 30.
- Default channels: log `aeron:udp?term-length=64m` (MDC); consensus `aeron:udp?term-length=64k`; ipc control `aeron:ipc?term-length=128k`; snapshot `aeron:ipc?alias=snapshot`; replay `aeron:ipc`; follower catchup `aeron:udp`; leader archive control `aeron:udp?term-length=64k`; ingress/egress/replication: none.
- Timers: session 10 s, leader heartbeat timeout 10 s, heartbeat interval 200 ms, election timeout 1 s, status interval 100 ms, canvass (startup) 60 s, termination 10 s, max sessions 10, service count 1, ingress/log fragment limit 50.
- Enums: `State` INIT0 ACTIVE1 SUSPENDED2 SNAPSHOT3 QUITTING4 TERMINATING5 CLOSED6; `ClusterAction` SUSPEND0 RESUME1 SNAPSHOT2 (+flags); Toggle INACTIVE0 NEUTRAL1 SUSPEND2 RESUME3 SNAPSHOT4 SHUTDOWN5 ABORT6 STANDBY_SNAPSHOT7; `EventCode` OK0 ERROR1 REDIRECT2 AUTHENTICATION_REJECTED3 CLOSED4; `CloseReason` CLIENT_ACTION0 SERVICE_ACTION1 TIMEOUT2; `ClusterTimeUnit` MILLIS0 MICROS1 NANOS2.
- Raft -> Aeron: term = leadershipTermId; index = position (byte); commitIndex = CommitPosition counter 203; AppendEntries reply = AppendPosition msg (value = Archive rec-pos); leaderCommit = CommitPosition msg; leaderId = NewLeadershipTerm.leaderMemberId; prevLog* = NewLeadershipTerm.logLeadershipTermId/logPosition.
- Election states for data transfer: FOLLOWER_LOG_REPLICATION 9 (replication), FOLLOWER_CATCHUP_INIT/AWAIT/CATCHUP 11/12/13 (catchup), LEADER_LOG_REPLICATION 5.
- Live-join window for catchup: `min(termLength/4, 32 MiB)`.
- Snapshot: manual; toggle SNAPSHOT -> `ClusterAction` SNAPSHOT in the Log; one CM recording + one per service, same position, appended to `recording.log`; `SNAPSHOT_TYPE_ID` 1.
- Cluster time: epoch, ms default (`aeron.cluster.clock`); `TimerEvent` keyed by correlationId; wheel 8 ms x 128.
- Dynamic join removed (absent at 1.44.0/1.47.0). Standby member = Premium; open-source side exists.
- Schema 111 v12 @1.47.0 (v18 master). Java: system properties only.

---------------------------------------------------------------------

## Glossary corrections (what the report corrected in old chapter 00 / SKILL)

| old glossary / CORE text | correction |
|---|---|
| `ClusterAction` enum = SUSPEND, RESUME, SNAPSHOT, SHUTDOWN, ABORT, STANDBY_SNAPSHOT (+ counter INACTIVE, NEUTRAL) | WRONG. SBE `ClusterAction` = SUSPEND 0, RESUME 1, SNAPSHOT 2 only (plus `flags`; 1 = standby). The 8-value list is `ClusterControl.ToggleState` (counter `Cluster control toggle`): INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7; set only from NEUTRAL. SHUTDOWN = SNAPSHOT action + orderly stop; ABORT = stop without snapshot. |
| "majority (at least half)" in ch00 s2.3 / s3.2 and ch04 s3.2 / s4 step 6 | Strict majority: `quorumThreshold(n) = (n>>1)+1` (3->2, 4->3, 5->3). |
| Port formula "DERIVED, no built-in formula, ports arbitrary" (ch04 2.4, FAQ 3, SKILL known issue) | It is stated in official sample code and wiki (`PORT_BASE 9000`, `PORTS_PER_NODE 100`, offsets 1-5), but only in aeron-samples; the library has no default ports/members/ingress/egress. |
| Members string "5 endpoints" / "6 fields" | 6 to 8 comma fields: id + 5 mandatory endpoints + optional archive-response and egress-response endpoints. |
| snapshot stream "107" only | Service container 106, Consensus Module 107 (same property name). |
| Standby = "all Premium" | Standby *member* is Premium; the accept/replicate side (StandbySnapshot message, STANDBY_SNAPSHOT recording.log entry type 2, StandbySnapshotReplicator, NodeControl, `ClusterTool standby-snapshot`, `aeron.cluster.accept.standby.snapshots`) is open source @1.47.0. |
| SessionEvent codes "OK, CLOSED, ERROR, REDIRECT" (SKILL CORE 06) | Five codes: OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4. |
| Archive "Control Channel ... local `aeron:ipc`" (ch00 s5) | Client default `aeron:ipc?term-length=64k`, request stream 10, response 20, recording events 30. |
| 104/105 mapping "not stated" | 104 = CM->service, 105 = service->CM. |
| Cluster time unit "config not named" | `aeron.cluster.clock` (since 1.44.0), default MillisecondClusterClock; `ClusterTimeUnit` MILLIS/MICROS/NANOS. |
| SBE schema version 8 (aergo, ch08) | Version 12 at 1.47.0 (18 in master). |
| "CommitPosition is the reply to AppendPosition"-style reading | Independent 200 ms heartbeat-driven messages. |
| Egress channel default `aeron:udp?endpoint=localhost:0` (wiki) | null in code. |

---------------------------------------------------------------------

## Open / unverified
- The exact release that removed dynamic join (site: 1.41.0, PR #1519): no 1.40/1.41 tree or release notes locally; only the absence at 1.44.0 and 1.47.0 is verified.
- Raft theory narrative, deep-dive log traces and determinism guidance are design advice from the site, not code-checkable.
- Not re-checked against code in this chapter: nomination-deadline randomisation (up to 500 ms), LEADER_READY 10 s (chapter 07), single-node election shortcut details.
- Wiki Cluster-Component-Model.md was not read in full for port/stream statements.
