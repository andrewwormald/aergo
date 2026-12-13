# Chapter 08 - Aeron Cluster: protocol messages (SBE)

Sources: theaeronfiles.com `aeron-cluster/messages` (index), `/messages/ingress`, `/egress`, `/consensus`, `/log`, `/consensus-module`, `/service` (all based on **Aeron v1.47.0**, schema file [aeron-cluster-codecs.xml](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml)). Where a fact comes from elsewhere it is tagged: `[src: ...other page...]`, `(OUTSIDE-SOURCE: ...)`, `(DERIVED: ...)`, `(UNVERIFIED)`.

Tag legend used below:
- `[src: messages/<family>]` = the page named. `[src: deep-dives/follower-offline]` = the Follower-offline deep-dive page (real logged payloads). `[src: detailed-overview]` = the Cluster "Detailed Overview" page.
- `(OUTSIDE-SOURCE: aergo repo)` = taken from the Go implementation in `/home/user/aergo` (`cluster_messages.go`, `cluster_sbe.go`), NOT from theaeronfiles.
- `(DERIVED: ...)` = computed by me (e.g. byte sizes from field types, stream ids from SVG group ids).

> IMPORTANT HONESTY NOTE. The theaeronfiles message pages do **not** list SBE template ids, schema id, block lengths, or the SBE header layout. They list only field names/types in a *documentation* order. Template ids for the 8 client-facing messages and the schema id/version were cross-checked from the aergo Go code (OUTSIDE-SOURCE). All other template ids are "not in source" - read `aeron-cluster-codecs.xml`. The doc's field order is **not guaranteed to equal the wire (SBE block) order** - see "Doc order vs wire order" below.

---

## 1. What this chapter covers (message universe)

Aeron Cluster messages are SBE-encoded and defined in `aeron-cluster-codecs.xml`. "Most are for messages, but some definitions below are for the format within snapshots. Note that some messages are used on more than one stream, e.g. SessionMessageHeader." [src: messages index]

Messages are grouped by the **stream/channel family** they travel on:

| Family | Direction | Transport | Page |
|---|---|---|---|
| **Ingress** | client (`AeronCluster`) -> Consensus Module (leader; `SessionConnectRequest` may go to any member) | UDP, member's *ingress endpoint* | messages/ingress |
| **Egress** | leader (Consensus Module or Clustered Service) -> client | UDP, the client's own egress endpoint | messages/egress |
| **Consensus** | Consensus Module <-> Consensus Module (plus ClusterBackupAgent / Cluster Standby tooling) | UDP, member's *consensus endpoint* | messages/consensus |
| **Log** | leader Consensus Module appends -> followers' CMs + all Clustered Services (and recorded by Archive) | UDP MDC (multi-destination-cast) publication | messages/log |
| **Consensus Module (CM)** | Clustered Service (and ClusterTool) -> Consensus Module | IPC publication | messages/consensus-module |
| **Service** | Consensus Module -> Clustered Service (and -> ClusterTool) | IPC publication | messages/service |
| Snapshot (CM) / Snapshot (Clustered Service) | formats within snapshot recordings (not wire messages) | n/a | listed in index only on these pages |
| Deprecated | removed in v1.41.0 | - | listed in index |

### 1.1 Complete message list by family (from the index page)  [src: messages index]

- **Ingress**: AdminRequest, ChallengeResponse, SessionCloseRequest, SessionConnectRequest, SessionKeepAlive, SessionMessageHeader
- **Consensus**: AppendPosition, BackupQuery, BackupResponse, CanvassPosition, CatchupPosition, Challenge, ChallengeResponse, CommitPosition, HeartbeatRequest, HeartbeatResponse, NewLeadershipTerm, RequestVote, StandbySnapshot, StopCatchup, TerminationAck, TerminationPosition, Vote
- **Log**: ClusterActionRequest, NewLeadershipTermEvent, SessionCloseEvent, SessionMessageHeader, SessionOpenEvent, TimerEvent
- **Consensus Module**: CancelTimer, CloseSession, ClusterMembersQuery, ScheduleTimer, ServiceAck, SessionMessageHeader
- **Service**: ClusterMembersExtendedResponse, ClusterMembersResponse, JoinLog, requestServiceAck (spelled lower-case `r` in the index; the section heading elsewhere is `RequestServiceAck`), ServiceTerminationPosition
- **Egress**: AdminResponse, Challenge, NewLeaderEvent, SessionMessageHeader, SessionEvent
- **Snapshot (Consensus Module)**: ClusterSession, ConsensusModule, PendingMessageTracker, SnapshotMarker, Timer
- **Snapshot (Clustered Service)**: ClientSession, SnapshotMarker
- **Deprecated** (dynamic join was removed in version **1.41.0**, [PR #1519](https://github.com/aeron-io/aeron/pull/1519); "Aeron Cluster requires each member to remain on the same host"): AddPassiveMember, ClusterMembers, ClusterMembersChange, JoinCluster, MembershipChangeEvent, RemoveMember, SnapshotRecordingQuery, SnapshotRecordings

Messages that appear on more than one stream:
- `SessionMessageHeader`: Ingress, Log, Egress, Consensus Module (4 streams).
- `Challenge` and `ChallengeResponse`: Egress/Ingress for ordinary clients; **also Consensus stream** for `ClusterBackupAgent` (so they are listed in both the Ingress/Egress and Consensus families).

---

## 2. SBE framing, schema ids, and encoding conventions

### 2.1 SBE message header (8 bytes, little-endian)  (OUTSIDE-SOURCE: aergo `cluster_sbe.go`; standard SBE)

Every message on every stream starts with the SBE message header (not described on theaeronfiles pages):

| Offset | Size | Field | Type | Notes |
|---|---|---|---|---|
| 0 | 2 | `blockLength` | uint16 | size of the fixed-size field block that follows the header (excludes var-data) |
| 2 | 2 | `templateId` | uint16 | identifies the message (see master index) |
| 4 | 2 | `schemaId` | uint16 | **111** for the Cluster schema (OUTSIDE-SOURCE: aergo `SchemaId = 111`) |
| 6 | 2 | `version` | uint16 | SBE schema version; aergo emits `SchemaVersion = 8` (OUTSIDE-SOURCE) |

Body follows at offset 8 from message start: fixed block (`blockLength` bytes), then repeating groups (if any), then variable-length data (strings / byte[]) in declaration order.

Schema ids (OUTSIDE-SOURCE): Cluster schema id = **111** (aergo). Archive control protocol schema id = **101** (aergo `ArchiveSchemaId`, also stated in aergo CLAUDE.md "schema 101"). The Archive messages (`ControlResponse`, `ConnectRequest`, `ReplayRequest` ...) travel on separate Archive control streams (stream 10 request, stream 20 response in the logs [src: deep-dives/follower-offline]) and are covered in the Archive chapter.

**Do not confuse the three version numbers** (all appear in this domain):
1. SBE header `version` (schema version; aergo uses 8).
2. `SessionConnectRequest.version` / `SessionEvent.version` = *client protocol semantic version*. In the logged deep dive it is `version=768` [src: deep-dives/follower-offline] = 0x000300 (DERIVED) = Java `SemanticVersion.compose(0, 3, 0)` (OUTSIDE-SOURCE: aergo `ProtocolSemanticVersion = 0x000300` with that comment).
3. `CanvassPosition.protocolVersion` / `RequestVote.protocolVersion` = *consensus module version*; logged value `protocolVersion=65536` ("hardcoded version") [src: messages/consensus] = 0x010000 (DERIVED: compose(1,0,0)). And `NewLeadershipTerm.appVersion` = "consensus module version" per the page, logged as `appVersion=1`; `NewLeadershipTermEvent.appVersion` = "user assigned application version" (logged 1) [src: messages/log, deep-dives]. (NOTE: the Consensus page calls `NewLeadershipTerm.appVersion` "consensus module version", while the Log page calls `NewLeadershipTermEvent.appVersion` "user assigned application version"; the observed value is 1 in both. Likely both the user app version; UNVERIFIED.)
(Archive protocol logs show `version=68352` in ControlResponse [src: deep-dives] = 0x010B00 (DERIVED) - Archive, not Cluster.)

### 2.2 Field type vocabulary used by the pages

| Page type | Meaning | Wire size |
|---|---|---|
| `long` | signed 64-bit | 8 |
| `int` | signed 32-bit | 4 |
| `byte` | 8-bit (used only for `AppendPosition.flags`) | 1 |
| `boolean` / `Boolean` | boolean (used on `Vote.vote`, `NewLeadershipTerm.isStartup`, `JoinLog.isStartup`, `ClusterMembersQuery.extended`) | size not stated in source (UNVERIFIED; in Aeron SBE a BooleanType enum - not on the pages) |
| enum (`EventCode`, `AdminRequestType`, `AdminResponseCode`, `CloseReason`, `ClusterAction`, `ClusterTimeUnit`) | SBE enum | 4 bytes for EventCode (DERIVED: aergo writes `int32(code)` at offset 28); others not stated |
| `String` | var-data: uint32 length prefix + bytes (ASCII) | 4 + len (OUTSIDE-SOURCE: aergo `putVarString`) |
| `byte[]` | var-data: uint32 length prefix + bytes | 4 + len (OUTSIDE-SOURCE: aergo) |
| `name [ ... ]` | SBE repeating group (`snapshots`, `activeMembers`, `passiveMembers`) | group header then N entries (group header layout not on pages; standard SBE `blockLength u16 + numInGroup u16` = UNVERIFIED) |

Special values seen in logs: `-1` = null leadership term / recording id / log position (`NULL`), `Long.MAX_VALUE = 9223372036854775807` = "no stop position" in JoinLog.

### 2.3 Doc order vs wire order (important caveat)

The page struct listings use a presentation order. The aergo Go client (which interoperates with a real driver) places fixed-block fields in this order, which differs from the page order for several messages (OUTSIDE-SOURCE: aergo `cluster_messages.go`):

| Message | Page order | aergo (wire) order and offsets |
|---|---|---|
| SessionMessageHeader | leadershipTermId, clusterSessionId, timestamp | same: 0 leadershipTermId, 8 clusterSessionId, 16 timestamp; blockLength 24 |
| SessionEvent | clusterSessionId, correlationId, leadershipTermId, leaderMemberId, code, version, detail | 0 clusterSessionId, 8 correlationId, 16 leadershipTermId, 24 leaderMemberId(int32), 28 code(int32); blockLength constant **32**; detail var string at offset 32. aergo's comment says "36 bytes" and lists no `version`; the page lists `version int` - so `version` (4 B at offset 32 in a 36-byte block?) is **UNRESOLVED** - the aergo code decodes with `egressFits(... sessionEventBlockLength ...)`; check the XML |
| SessionConnectRequest | correlationId, responseStreamId, version, responseChannel, encodedCredentials | 0 correlationId(i64), 8 responseStreamId(i32), 12 version(i32); blockLength 16; then var string responseChannel, then var data credentials |
| SessionCloseRequest | leadershipTermId, clusterSessionId | **0 clusterSessionId, 8 leadershipTermId**; blockLength 16 (order differs from page) |
| SessionKeepAlive | leadershipTermId, clusterSessionId | 0 leadershipTermId, 8 clusterSessionId; blockLength 16 |
| NewLeaderEvent | leadershipTermId, clusterSessionId, leaderMemberId, ingressEndpoints | **0 clusterSessionId, 8 leadershipTermId**, 16 leaderMemberId(i32); blockLength 20; ingressEndpoints var string |
| Challenge | correlationId, clusterSessionId, encodedChallenge | **0 clusterSessionId, 8 correlationId, 16 leadershipTermId ("v8+")**; blockLength 24; challenge data var |
| ChallengeResponse | correlationId, clusterSessionId, encodedCredentials | 0 correlationId, 8 clusterSessionId; blockLength 16; credentials var |

So: treat the page order as *documentation order*; for byte-exact encode/decode use the XML (or the aergo offsets above for these 8 messages). Also note aergo sees a `leadershipTermId` in `Challenge` ("v8+") that the page does not list (UNVERIFIED which is right for 1.47.0).

---

## 3. Stream ids, channels, endpoints, ports

### 3.1 Which StreamId belongs to which family

All message pages carry the same cluster diagram with six `StreamId: N` badges (102, 104, 105, 100, 108, 101). The page **text never maps** numbers to families; the SVG source groups them: the badge for 102 sits in SVG group `egress_group`, 104 in `service_group`, 105 in `consensus_module_group`, 100 in `log_group`, 108 in `consensus_group`, 101 in `ingress_group` (DERIVED: from SVG element ids in the HTML originals). The Follower-offline deep dive logs confirm every one of them ("Sending X on stream N, channel ...") [src: deep-dives/follower-offline].

| StreamId | Family | Channel as logged (3-node localhost example) | Publisher -> Subscriber |
|---|---|---|---|
| **101** | **Ingress** | `aeron:udp?endpoint=localhost:9102` (each member's *ingress endpoint*, e.g. `localhost:9202` for node 2) | client AeronCluster -> member CM `IngressAdapter` |
| **102** | **Egress** | `aeron:udp?endpoint=localhost:63921` (the *client's* egress endpoint chosen by the client; ephemeral port, e.g. 62880 for client 2) | CM / ClusteredServiceAgent -> client. The streamId 102 itself is what the client sends in `SessionConnectRequest.responseStreamId` (not hard-wired; client configurable) |
| **108** | **Consensus** | `aeron:udp?endpoint=localhost:9003\|term-length=64k` (the target member's *consensus endpoint*) | member CM -> member CM (full mesh: `consensusX-Y`), plus ClusterBackupAgent / Standby |
| **100** | **Log** | leader pub: `aeron:udp?term-id=0\|term-length=2m\|tags=67,66\|term-offset=0\|control-mode=manual\|ssc=false\|init-term-id=0\|alias=log` (MDC manual control; later terms: `term-length=2097152\|tags=68,67\|mtu=1408\|term-offset=2848\|...`) ; follower sub: `aeron:udp?tags=66,67\|control-mode=manual\|session-id=464720373\|alias=log-cm\|group=true\|rejoin=false`; leader's own Clustered Service uses a spy: `aeron-spy:aeron:udp?tags=67\|session-id=464720373\|alias=log` | leader CM -> followers (MDC), Archives record it |
| **104** | **Service** (CM -> Clustered Service) | `aeron:ipc?term-length=128k` | CM `ServiceProxy` -> `ClusteredServiceAgent` `ServiceAdapter` (also ClusterTool receives its responses) |
| **105** | **Consensus Module** (Clustered Service -> CM) | `aeron:ipc?term-length=128k` | `ConsensusModuleProxy` -> CM `ConsensusModuleAdapter` (also ClusterTool sends `ClusterMembersQuery`) |
| 103 | (not on the diagram) Archive **replay** stream for Log replay | `aeron:ipc` (config: ConsensusModule `replayChannel` default `aeron:ipc`, `replayStreamId` default **103**) [src: elections/leader-replay] | Archive -> CM when replaying the Log recording |
| 10 / 20 | (Archive control request / response) | `aeron:ipc` or `aeron:udp` | Archive chapter |

The numbers 100/101/102/103/104/105/108 are the defaults (log=100, ingress=101, egress=102 [client-chosen], replay=103, service=104, consensus module=105, consensus=108) - the page states only 108 as "the Consensus streamId 108" and 100 as "the normal Log streamId (100)" [src: elections/leader-init], 103 as replay default [src: elections/leader-replay]. Config property names for these stream ids are not in the message pages (UNVERIFIED; see Cluster configuration chapter).

### 3.2 Member endpoints and default ports  [src: detailed-overview]

Each Consensus Module is configured with 5 endpoints per member, as the `cluster.members` string:
```
0,ingress:port,consensus:port,log:port,catchup:port,archive:port|\
1,ingress:port,consensus:port,log:port,catchup:port,archive:port|...
```
Endpoint meaning:
- **Ingress** - port a member listens on for client connections; clients may connect to any member and send `SessionConnectRequest`; followers answer with a REDIRECT `SessionEvent`.
- **Log** - port followers listen on for live Log updates from the leader (followers manually add this as a *destination* to the Log Subscription when ready).
- **Consensus** - port a member listens on for Consensus messages from the other members.
- **Archive** - port for the Archive's UDP Control (Request) Channel (the Archive also has an IPC control channel); used by a follower for Archive replication of missing Log entries before the current term.
- **Catchup** - port a follower listens on to receive catchup replay of the leader's Log within the current term (second destination on its Log Subscription); sent to the leader in `CatchupPosition.catchupEndpoint`.

Sample (BasicAuctionClusteredServiceNode) ports so 3 members share one machine:

| Member | Archive | Ingress | Consensus | Log | Catchup |
|---|---|---|---|---|---|
| 0 | 9001 | 9002 | 9003 | 9004 | 9005 |
| 1 | 9101 | 9102 | 9103 | 9104 | 9105 |
| 2 | 9201 | 9202 | 9203 | 9204 | 9205 |

"It doesn't matter which ports are used." Example string: `0,localhost:9002,localhost:9003,localhost:9004,localhost:9005,localhost:9001|1,localhost:9102,...|2,localhost:9202,...`. Channels can be on different networks (e.g. public NIC for ingress, private for the rest). The member list in `SessionEvent.detail` / `NewLeaderEvent.ingressEndpoints` uses the *client* form `0=localhost:9002,1=localhost:9102,2=localhost:9202` [src: deep-dives/follower-offline, SessionEvent REDIRECT].

### 3.3 Where these appear in the overview diagram

For a 3-node cluster each node has: Clustered Service, Consensus Module, Archive, `cnc.dat` (media driver). IPC log buffers: `cons-module` (stream 105) and `service` (stream 104) between CM and service; `control-request`/`control-response` between CM and Archive. UDP: `consensusA-B` publications/subscriptions (108, full mesh), one `log` MDC publication on leader and `log` subscription on followers (100), `ingressA/B` and `egressA/B` per client (101/102). Media driver agents: Conductor, Receiver, Sender. Followers temporarily create an ingress and egress buffer to send a REDIRECT, then tear them down. [src: messages/ingress, detailed-overview]

---

## 4. Master index of all messages

Template ids: **only** the 8 client messages (1-8) are known from the aergo Go code (OUTSIDE-SOURCE); everything else is "n/s" = not in source (see aeron-cluster-codecs.xml). Stream = StreamId from section 3.1.

| # | Message | Template id | Family (page) | Stream | Sender -> Receiver | Handler on receipt |
|---|---|---|---|---|---|---|
| 1 | SessionMessageHeader | **1** | Ingress | 101 | client -> leader CM | `IngressAdapter` -> `ConsensusModuleAgent.onIngressMessage()` |
| 1 | SessionMessageHeader | 1 | Log | 100 | leader CM (LogPublisher.appendMessage) -> follower CMs, all services | CM `LogAdapter` -> `onReplaySessionMessage()`; service `BoundedLogAdapter` -> `onSessionMessage()` |
| 1 | SessionMessageHeader | 1 | Egress | 102 | leader's ClusteredServiceAgent -> client | `AeronCluster.pollEgress()` -> `EgressListener` |
| 1 | SessionMessageHeader | 1 | Consensus Module | 105 | Clustered Service -> CM | `ConsensusModuleAdapter` -> appended to Log |
| 2 | SessionEvent | **2** | Egress | 102 | leader CM -> client | `AeronCluster.pollEgress()` -> `EgressListener` (ClusterBackupAgent also) |
| 3 | SessionConnectRequest | **3** | Ingress | 101 | client -> any CM | `IngressAdapter` |
| 4 | SessionCloseRequest | **4** | Ingress | 101 | client -> leader CM | `IngressAdapter` |
| 5 | SessionKeepAlive | **5** | Ingress | 101 | client -> leader CM | `IngressAdapter` |
| 6 | NewLeaderEvent | **6** | Egress | 102 | leader CM -> client | `pollEgress()` -> `onNewLeader()` |
| 7 | Challenge | **7** | Egress (and Consensus for backup) | 102 / 108 | leader CM -> client / ClusterBackupAgent | `AsyncConnect` (client) / `ClusterBackupAgent` |
| 8 | ChallengeResponse | **8** | Ingress (and Consensus for backup) | 101 / 108 | client / ClusterBackupAgent -> CM | `IngressAdapter` / `ConsensusAdapter` |
| - | AdminRequest | n/s | Ingress | 101 | client -> leader CM | `IngressAdapter` -> `onAdminRequest()` |
| - | AdminResponse | n/s | Egress | 102 | leader CM -> client | `pollEgress()` -> `EgressListener` |
| - | SessionOpenEvent | n/s | Log | 100 | leader CM -> followers/services | `onReplaySessionOpen()` / `onSessionOpen()` |
| - | SessionCloseEvent | n/s | Log | 100 | leader CM -> followers/services | `onReplaySessionClose()` / `onSessionClose()` |
| - | TimerEvent | n/s | Log | 100 | leader CM -> followers/services | `onReplayTimerEvent()` / `onTimerEvent()` |
| - | ClusterActionRequest | n/s | Log | 100 | leader CM -> followers/services | `onReplayClusterAction()` / `onServiceAction()` |
| - | NewLeadershipTermEvent | n/s | Log | 100 | leader CM -> followers/services | `onReplayNewLeadershipTermEvent()` / `onNewLeadershipTermEvent()` |
| - | CanvassPosition | n/s | Consensus | 108 | member -> all other members | `ConsensusAdapter` -> `Election.onCanvassPosition()` |
| - | RequestVote | n/s | Consensus | 108 | candidate -> all others | `Election.onRequestVote()` |
| - | Vote | n/s | Consensus | 108 | voter -> candidate | `Election.onVote()` |
| - | NewLeadershipTerm | n/s | Consensus | 108 | leader -> followers | `ConsensusModuleAgent` / Election |
| - | AppendPosition | n/s | Consensus | 108 | follower -> leader | stored against member; commit-position calc |
| - | CommitPosition | n/s | Consensus | 108 | leader -> followers | follower sets `commit-pos` Counter |
| - | CatchupPosition | n/s | Consensus | 108 | follower -> leader | leader asks Archive to replay Log |
| - | StopCatchup | n/s | Consensus | 108 | leader -> follower | follower removes catchup endpoint |
| - | TerminationPosition | n/s | Consensus | 108 | leader -> followers | sets `terminationPosition` |
| - | TerminationAck | n/s | Consensus | 108 | follower -> leader | leader terminates when all acked |
| - | BackupQuery | n/s | Consensus | 108 | ClusterBackupAgent -> random CM | `onBackupQuery()` |
| - | BackupResponse | n/s | Consensus | 108 (responseStreamId) | CM -> ClusterBackupAgent | `ClusterBackupAgent` |
| - | HeartbeatRequest | n/s | Consensus | 108 (probably) | Cluster Standby -> CM | `onHeartbeatRequest()` (unused in OSS) |
| - | HeartbeatResponse | n/s | Consensus | 108 | CM -> Standby | nothing receives it in OSS |
| - | StandbySnapshot | n/s | Consensus | 108 | CM -> remote (Standby notification) | Premium only; unused in OSS |
| - | ScheduleTimer | n/s | Consensus Module | 105 | Clustered Service -> CM | `onScheduleTimer()` |
| - | CancelTimer | n/s | Consensus Module | 105 | Clustered Service -> CM | `onCancelTimer()` |
| - | ServiceAck | n/s | Consensus Module | 105 | Clustered Service -> CM | `onServiceAck()` |
| - | CloseSession | n/s | Consensus Module | 105 | Clustered Service -> CM | `onServiceCloseSession()` |
| - | ClusterMembersQuery | n/s | Consensus Module | 105 | ClusterTool -> CM | `onClusterMembersQuery()` |
| - | JoinLog | n/s | Service | 104 | CM -> Clustered Service | `onJoinLog()` |
| - | ServiceTerminationPosition | n/s | Service | 104 | CM -> Clustered Service | `onServiceTerminationPosition()` |
| - | RequestServiceAck | n/s | Service | 104 | CM -> Clustered Service | `onRequestServiceAck()` |
| - | ClusterMembersResponse | n/s | Service | 104 (presumed; UNVERIFIED) | CM -> ClusterTool | `ClusterControlAdapter` |
| - | ClusterMembersExtendedResponse | n/s | Service | 104 | CM -> ClusterTool | `ClusterControlAdapter` |

Observed fact from logs: `ClusterMembersExtendedResponse` is logged "on stream 104, channel aeron:ipc?term-length=128k" [src: deep-dives/follower-offline] (confirms the Service stream), and `ServiceAck` "on stream 105".

---

## 5. Ingress messages (stream 101, client -> Consensus Module)

**What this is.** Clients use the `AeronCluster` API object ([AeronCluster.java](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java)) to send Ingress messages and handle some Egress responses. Ingress goes to a Consensus Module. All ingress must go to the **leader**, except the first message `SessionConnectRequest`, which can go to *any* member: followers reply with a `SessionEvent` REDIRECT (this is how clients discover the leader). **Followers ignore all other Ingress messages.** When a client connects to a follower, the follower temporarily creates an Ingress log buffer and an Egress log buffer to send the redirect, then tears them down. All are received by the CM's `IngressAdapter`. [src: messages/ingress]

Authentication: if configured, credentials in `SessionConnectRequest` are authenticated; the CM may return a `Challenge` (Egress), answered by the client with `ChallengeResponse`. A successful connect returns an OK `SessionEvent` carrying `clusterSessionId`, which `AeronCluster` automatically includes in every subsequent Ingress message.

### 5.1 SessionMessageHeader (Ingress)  - template id 1

Envelope for application messages. The CM does not read the payload; it just appends it to the Log. Sent from [`AeronCluster.offer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L408) and [`AeronCluster.tryClaim()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L387), which wrap the caller's message with this header. Received by the `IngressAdapter`.

| Offset (DERIVED) | Size | Field | Type | Meaning |
|---|---|---|---|---|
| 0 | 8 | `leadershipTermId` | long | the leadership term the client thinks is current (from `SessionEvent` on connect, or `NewLeaderEvent` after an election). **If it does not match the CM's current leadership term, the message is dropped.** |
| 8 | 8 | `clusterSessionId` | long | identifies the session |
| 16 | 8 | `timestamp` | long | **not set by client on Ingress** (epoch time in cluster time units). Set by the CM from the cluster clock (time the Ingress message was received) when it appends to the Log. |

blockLength 24 (OUTSIDE-SOURCE: aergo). Application payload follows the 32-byte (8 header + 24) prefix.

### 5.2 SessionConnectRequest - template id 3

Sent by `AeronCluster.connect()` ([L107](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L107)). Before sending, the client creates a Subscription for the Egress; the channel and streamId of that Egress are passed so the cluster can connect back. Response = `SessionEvent`. Handled by `IngressAdapter`; client-session handling is described in "Consensus Module Clients".

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | returned in the response |
| `responseStreamId` | int | egress streamId for the cluster to connect back to the client (logged: 102) |
| `version` | int | version of the Aeron Cluster client (logged: 768) |
| `responseChannel` | String | egress channel to connect back to the client (logged `aeron:udp?endpoint=localhost:63921`) |
| `encodedCredentials` | byte[] | if using authentication, otherwise empty (logged "0 bytes of raw data") |

Logged example: `Sending SessionConnectRequest on stream 101, channel aeron:udp?endpoint=localhost:9202` / `correlationId=6|responseStreamId=102|version=768|responseChannel='aeron:udp?endpoint=localhost:63921'|encodedCredentials=0 bytes of raw data` [src: deep-dives]. (Note correlationId 6 then 10: the client sends one to a follower first [REDIRECT, correlationId=6], then reconnects to the leader with correlationId=10.) Error case: `ERROR` SessionEvent if version incompatible or too many clients (default 10).

### 5.3 SessionCloseRequest - template id 4

Sent by `AeronCluster.close()` ([L258](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L258)), explicit or via `AutoCloseable`. Cleanly closes the session, cleaning resources in the CMs and Clustered Services.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |

(aergo wire order: clusterSessionId at offset 0, leadershipTermId at 8 - see 2.3.)

### 5.4 SessionKeepAlive - template id 5

Sent by [`AeronCluster.sendKeepAlive()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L436); the client must call it periodically if not otherwise sending Ingress messages, to stop the session timing out (**`aeron.cluster.session.timeout=10s`**).

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |

### 5.5 ChallengeResponse (Ingress) - template id 8

Sent automatically inside `AeronCluster` in reply to a `Challenge`, when authentication is configured.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | to be returned in the `SessionEvent` response |
| `clusterSessionId` | long | identifies the session |
| `encodedCredentials` | byte[] | the response data for the challenge |

NOTE: `ClusterBackupAgent` is another cluster client that connects to the CM and can be challenged, but it uses the **Consensus** streamId (see Challenge / ChallengeResponse in section 7).

### 5.6 AdminRequest

Generic admin request with currently **one request type: snapshot the cluster**. Sent by [`AeronCluster.sendAdminRequestToTakeASnapshot()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L483). Response = `AdminResponse`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |
| `correlationId` | long | to be returned in the response |
| `requestType` | AdminRequestType | enum with only one value: `SNAPSHOT` |
| `payload` | byte[] | optional, empty for SNAPSHOT |

Handler: `ConsensusModuleAgent.onAdminRequest()` ([L715](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L715)), which also sends the response. The resulting snapshot is a `ClusterActionRequest(SNAPSHOT)` appended to the Log (section 8.5).

---

## 6. Egress messages (stream 102, leader -> client)

**What this is.** Response messages from the cluster back to a client, on the egress endpoint (channel + streamId) the client supplied in `SessionConnectRequest`. They **always come from the leader**, from either its Consensus Module (session/election/admin events, challenges) or its Clustered Service (application responses). The CM sends the non-application ones when the connection is being established, after an Election, or when the connection is closing. [src: messages/egress]

### 6.1 SessionMessageHeader (Egress) - template id 1

Same struct as Ingress but in the opposite direction: an application-level response from the leader's Clustered Service. Sent when the leader's Clustered Service calls `ClientSession.offer()` ([L85](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClientSession.java#L85)) or `tryClaim()` ([L133](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClientSession.java#L133)); the call is routed through `ClusteredServiceAgent`, which checks whether it is the leader.

- **Followers fake the send**: when a follower Clustered Service attempts the same Egress publish, the publishing is faked so the service thinks it succeeded and the client does not get duplicate responses.
- A Clustered Service should only publish when responding to a Log message (origins: Ingress, fired timers, messages the service published back). Every Log message carries a `timestamp` (time appended to the Log). `ClusteredServiceAgent` automatically sets the Egress header `timestamp` to that same timestamp, so all responses to one Log message carry the same timestamp ("as though time stood still while it was being processed").

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |
| `timestamp` | long | timestamp of the current Log message (epoch time in cluster time units) |

Received in `AeronCluster` when the app calls [`pollEgress()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L543); it hands the message to the [`EgressListener`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L736) (the interface the client implements). Logged: `Sending SessionMessageHeader on stream 102, channel aeron:udp?endpoint=localhost:62880`, `payload: leadershipTermId=0|clusterSessionId=2|timestamp=1737306780493`, sent from `ClusteredServiceAgent.offer` [src: deep-dives].

### 6.2 SessionEvent - template id 2

Sent by the leader CM, related to the session itself. Carries an `EventCode`: OK, ERROR, REDIRECT, AUTHENTICATION_REJECTED, CLOSED. All but CLOSED are used while connecting; CLOSED can occur later (closed by client request, by the Clustered Service, or by CM timeout/shutdown). Sent from [`EgressPublisher.sendEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/EgressPublisher.java#L38), called from several places in `ConsensusModuleAgent` (e.g. `sendRedirects()`, `ClusterSession.sendSessionOpenEvent()` [src: deep-dives]).

EventCode (values 0-4 are OUTSIDE-SOURCE: aergo):

| Code | Value | Meaning |
|---|---|---|
| OK | 0 | successful response to `SessionConnectRequest` |
| ERROR | 1 | failure to connect: version in `SessionConnectRequest` not compatible with cluster's version, or too many clients connected (**default 10**, [ConsensusModule.java#L1083](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModule.java#L1083); property name not given on the page) |
| REDIRECT | 2 | `SessionConnectRequest` sent to a follower; `detail` holds the ingress endpoints so the client finds the leader |
| AUTHENTICATION_REJECTED | 3 | authentication enabled and client failed it |
| CLOSED | 4 | session closed: client request, Clustered Service, or CM timeout/shutdown |

| Field | Type | Meaning |
|---|---|---|
| `clusterSessionId` | long | created by the CM for this session (logged `-1` for a REDIRECT) |
| `correlationId` | long | from the client's last Ingress message |
| `leadershipTermId` | long | current leadership term |
| `leaderMemberId` | int | current leader |
| `code` | EventCode | enum above |
| `version` | int | protocol version (logged 768) |
| `detail` | String | further detail, e.g. error message or list of cluster ingress endpoints |

Logged: REDIRECT `clusterSessionId=-1|correlationId=6|leadershipTermId=0|leaderMemberId=1|code=REDIRECT|version=768|detail='0=localhost:9002,1=localhost:9102,2=localhost:9202'`; OK `clusterSessionId=1|correlationId=10|leadershipTermId=0|leaderMemberId=1|code=OK|version=768|detail=''` [src: deep-dives]. Received via `pollEgress()` -> `EgressListener`. `ClusterBackupAgent` (another client) ignores `SessionMessageHeader` but [listens to SessionEvents](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterBackupAgent.java#L442).

### 6.3 Challenge (Egress) - template id 7

Authentication challenge from the leader CM to a connecting client. The `Authenticator` can challenge the client, which must reply with `ChallengeResponse`. Sent by [`EgressPublisher.sendChallenge()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/EgressPublisher.java#L76), reachable from the Authenticator via [`ClusterSessionProxy.challenge()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterSessionProxy.java#L47). Received in the `AsyncConnect` object (used to build `AeronCluster`) when it [polls the Egress while connecting](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L2210). `ClusterBackupAgent` can also handle it.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | from the client's last Ingress message |
| `clusterSessionId` | long | created by the CM for this session |
| `encodedChallenge` | byte[] | the challenge (page comment says "the challenge response" - it is the challenge data) |

### 6.4 NewLeaderEvent - template id 6

Sent by the leader CM at the **end of an Election** to tell the client there is a new leader; the client uses it to switch its Ingress connection. Mechanism: each CM keeps a list of `ClusterSession`s even though followers do not connect to their Egress. At the end of an Election the new leader [marks each ClusterSession as having a NewLeaderEvent pending](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2258); later marked sessions go into [`sendNewLeaderEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2876), which sends the event.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | from the Election |
| `clusterSessionId` | long | the same id from the last leader connection |
| `leaderMemberId` | int | the new leader id |
| `ingressEndpoints` | String | as before - will not have changed |

Received via `pollEgress()` and ends up in [`onNewLeader()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L597), which connects to the new leader's Ingress and notifies the ClusteredService via the `EgressListener` interface. (aergo block length 20; 0 clusterSessionId, 8 leadershipTermId, 16 leaderMemberId.)

### 6.5 AdminResponse

Sent by the leader CM in response to `AdminRequest`, from `ConsensusModuleAgent.onAdminRequest()`. `AeronCluster` does nothing with it; it is just [passed to the EgressListener](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L807).

| Field | Type | Meaning |
|---|---|---|
| `clusterSessionId` | long | session id of the client that made the request |
| `correlationId` | long | from the `AdminRequest` |
| `requestType` | AdminRequestType | enum: `SNAPSHOT` is the only type |
| `responseCode` | AdminResponseCode | enum: `OK`, `ERROR`, `UNAUTHORISED_ACCESS` |
| `message` | String | e.g. an error message |
| `payload` | byte[] | optional response payload, empty for SNAPSHOT |

---
## 7. Consensus messages (stream 108, member <-> member)

**What this is.** Most Consensus messages flow between Consensus Modules to achieve consensus on the Log or to communicate during an Election. Each cluster member keeps a Consensus Publication to each of the others (full mesh, named `consensus<sender>-<receiver>`). A few messages use the Consensus streamId but come from external tooling/frameworks (`ClusterBackupAgent`, Cluster Standby). All are received by the CM's `ConsensusAdapter`. All logged as `Sending X on stream 108, channel aeron:udp?endpoint=localhost:9003|term-length=64k` (the receiver's consensus endpoint) [src: deep-dives]. Handling inside Elections is detailed in the Elections chapters (links: [Election.java](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java)).

Message list: CanvassPosition, RequestVote, Vote, NewLeadershipTerm, AppendPosition, CommitPosition, CatchupPosition, StopCatchup, TerminationPosition, TerminationAck, BackupQuery (from ClusterBackupAgent), BackupResponse (to ClusterBackupAgent), Challenge (to ClusterBackupAgent), ChallengeResponse (from ClusterBackupAgent), HeartbeatRequest (from Cluster Standby), HeartbeatResponse (to Cluster Standby), StandbySnapshot (part of Cluster Standby).

### 7.1 CanvassPosition

Sent by a CM's Election object in the **CANVASS** or **NOMINATE** state. Publishes the member's Log Recording append position to all other members so all can see who has the most recent state before electing a leader. Sent to all other members.

| Field | Type | Meaning |
|---|---|---|
| `logLeadershipTermId` | long | leadership term of the last message in the Log Recording |
| `logPosition` | long | position of the last message in the Log Recording |
| `leadershipTermId` | long | current leadership term of the member |
| `followerMemberId` | int | this member's id, so recipients know the sender |
| `protocolVersion` | int | consensus module version |

Received by `ConsensusAdapter`. If in an Election -> [`Election.onCanvassPosition()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L279). Otherwise (not in an Election) `ConsensusModuleAgent` returns a **`NewLeadershipTerm`** to the sender, telling it to join the current leadership term (this is the "leader replies to a restarted member" case).

First CanvassPosition from a brand-new member with no state:
```
CanvassPosition {
    logLeadershipTermId: -1     // nothing in the Log Recording
    logPosition        : 0      // never received any Log messages
    leadershipTermId   : -1     // current term (not in one, as not yet been in an Election)
    followerMemberId   : 1      // member id
    protocolVersion    : 65536  // hardcoded version
}
```
(Logged 214 times in the deep dive: canvass repeats while waiting.)

### 7.2 RequestVote

Sent by the Election in **CANDIDATE_BALLOT** to ask others to vote for it - after it has received CanvassPositions from the others and thinks it has the latest (or joint-latest) Log Recording.

| Field | Type | Meaning |
|---|---|---|
| `logLeadershipTermId` | long | leadership term of the last message in the Log Recording |
| `logPosition` | long | position of the last message in the Log Recording |
| `candidateTermId` | long | proposed next leadership term |
| `candidateMemberId` | int | this member's id, so recipients know the sender |
| `protocolVersion` | int | consensus module version |

Received by `ConsensusAdapter`. In an Election -> [`Election.onRequestVote()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L325); otherwise, if `candidateTermId` is higher than the current leadership term, the member enters an Election itself.

First RequestVote of a new empty member: `logLeadershipTermId: -1, logPosition: 0, candidateTermId: 0, candidateMemberId: 1, protocolVersion: 65536`.

### 7.3 Vote

Sent by the Election in response to a `RequestVote`.

| Field | Type | Meaning |
|---|---|---|
| `candidateTermId` | long | from RequestVote |
| `logLeadershipTermId` | long | sender's leadership term of the last message in its Log Recording |
| `logPosition` | long | sender's position of the last message in its Log Recording |
| `candidateMemberId` | int | from RequestVote |
| `followerMemberId` | int | this (voting) member's id |
| `vote` | boolean | voting intention |

Received by `ConsensusAdapter`; in an Election -> [`Election.onVote()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L368), which records the vote; **otherwise ignored**. Logged: `candidateTermId=0|logLeadershipTermId=-1|logPosition=0|candidateMemberId=1|followerMemberId=2|vote=TRUE`.

### 7.4 NewLeadershipTerm  (DEPTH TARGET - verbatim detail)

Sent by the **leader** CM in three circumstances:
1. **When it has won the Election**, to notify the other members; it describes the leadership term it is leading. **The same message is sent to all followers every 200 ms** while in `LEADER_LOG_REPLICATION`, `LEADER_REPLAY` and `LEADER_READY`.
2. As a **reply to one member** that starts and sends a `CanvassPosition` while the other members are already running. The leader does not enter an Election itself. It echoes `logLeadershipTermId` from the CanvassPosition and returns information about the *next* leadership term after that one, and about the current leadership term. The member uses this to start back-filling missing Log entries.
3. As a **reply to one member** that sends a `RequestVote`. ("To be honest, I'm not sure how this situation can arise! todo: investigate" - the author.)

Fields, with usage when sent in response to a CanvassPosition (see "Replication and Catchup Details" for a worked example):

| Field | Type | Meaning |
|---|---|---|
| `logLeadershipTermId` | long | echoed from CanvassPosition - **the next 3 fields are relative to this term** |
| `nextLeadershipTermId` | long | next term's id |
| `nextTermBaseLogPosition` | long | next term's start position |
| `nextLogPosition` | long | next term's log position (end position); `-1` when that next term is the current one |
| *--- above here is in response to a CANVASS ---* | | |
| `leadershipTermId` | long | the current term's id |
| `termBaseLogPosition` | long | the current term's start position |
| `logPosition` | long | the current log position (log publisher position) |
| `leaderRecordingId` | long | the current log recordingId on the leader (`-1` before the recording exists) |
| `timestamp` | long | current time on the leader (epoch time in cluster time units) |
| `leaderMemberId` | int | leader's id |
| `logSessionId` | int | Aeron sessionId of the log Publication |
| `appVersion` | int | consensus module version |
| `isStartup` | boolean | **FALSE when sent in reply to a CanvassPosition** (and in LEADER_LOG_REPLICATION); TRUE in LEADER_REPLAY/LEADER_READY in the examples |

**When not sent in response to a CanvassPosition, the first 4 fields refer to the leadership term that is about to start.**

Received by `ConsensusAdapter` -> `ConsensusModuleAgent`. If in an Election, the member accepts the new leader and moves to the right follower Election state: `FOLLOWER_LOG_REPLICATION` if behind with the Log, or `FOLLOWER_REPLAY` to start replaying the Log, etc.

Full worked example - every `NewLeadershipTerm` sent in the "Follower offline deep dive" (3 nodes, member ids 0/1/2). Message numbers refer to that deep dive: 1) cluster starts first time, node 1 leader of term 0; 8) node 0 was killed and nodes 1 and 2 restarted without it - node 1 leader again in term 1; 13) after nodes 1 and 2 restarted without node 0 - node 2 leader in term 2; 18) again restarted without node 0 - node 1 leader in term 3; 22) after node 0 started and went through replication and catchup, progressing through the leadership terms (4 replies to its 4 canvass positions, in response to `onCanvassPosition`). Verbatim [src: messages/consensus]:

```
1)  in LEADER_LOG_REPLICATION, to nodes 0 and 2:    payload: logLeadershipTermId=-1|nextLeadershipTermId=0|nextTermBaseLogPosition=0   |nextLogPosition=-1  |leadershipTermId=0|termBaseLogPosition=0   |logPosition=0   |leaderRecordingId=-1|timestamp=1737306778533|leaderMemberId=1|logSessionId=464720373  |appVersion=1|isStartup=FALSE
                                                    payload: logLeadershipTermId=-1|nextLeadershipTermId=0|nextTermBaseLogPosition=0   |nextLogPosition=-1  |leadershipTermId=0|termBaseLogPosition=0   |logPosition=0   |leaderRecordingId=-1|timestamp=1737306778533|leaderMemberId=1|logSessionId=464720373  |appVersion=1|isStartup=FALSE
    in LEADER_REPLAY, to nodes 0 and 2:             payload: logLeadershipTermId=-1|nextLeadershipTermId=0|nextTermBaseLogPosition=0   |nextLogPosition=-1  |leadershipTermId=0|termBaseLogPosition=0   |logPosition=0   |leaderRecordingId=-1|timestamp=1737306778533|leaderMemberId=1|logSessionId=464720373  |appVersion=1|isStartup=TRUE
                                                    payload: logLeadershipTermId=-1|nextLeadershipTermId=0|nextTermBaseLogPosition=0   |nextLogPosition=-1  |leadershipTermId=0|termBaseLogPosition=0   |logPosition=0   |leaderRecordingId=-1|timestamp=1737306778533|leaderMemberId=1|logSessionId=464720373  |appVersion=1|isStartup=TRUE
    in LEADER_READY, to nodes 0 and 2:              payload: logLeadershipTermId=0 |nextLeadershipTermId=0|nextTermBaseLogPosition=0   |nextLogPosition=-1  |leadershipTermId=0|termBaseLogPosition=0   |logPosition=0   |leaderRecordingId=0 |timestamp=1737306778547|leaderMemberId=1|logSessionId=464720373  |appVersion=1|isStartup=TRUE
                                                    payload: logLeadershipTermId=0 |nextLeadershipTermId=0|nextTermBaseLogPosition=0   |nextLogPosition=-1  |leadershipTermId=0|termBaseLogPosition=0   |logPosition=0   |leaderRecordingId=0 |timestamp=1737306778547|leaderMemberId=1|logSessionId=464720373  |appVersion=1|isStartup=TRUE
8)  in LEADER_LOG_REPLICATION, to node 2:           payload: logLeadershipTermId=0 |nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=-1  |leadershipTermId=1|termBaseLogPosition=2848|logPosition=2848|leaderRecordingId=0 |timestamp=1737306850311|leaderMemberId=1|logSessionId=1884081998 |appVersion=1|isStartup=FALSE
    in LEADER_REPLAY, both to node 2:               payload: logLeadershipTermId=0 |nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=-1  |leadershipTermId=1|termBaseLogPosition=2848|logPosition=2848|leaderRecordingId=0 |timestamp=1737306850312|leaderMemberId=1|logSessionId=1884081998 |appVersion=1|isStartup=TRUE
                                                    payload: logLeadershipTermId=0 |nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=-1  |leadershipTermId=1|termBaseLogPosition=2848|logPosition=2848|leaderRecordingId=0 |timestamp=1737306850335|leaderMemberId=1|logSessionId=1884081998 |appVersion=1|isStartup=TRUE
    in LEADER_READY, to node 2:                     payload: logLeadershipTermId=1 |nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=-1  |leadershipTermId=1|termBaseLogPosition=2848|logPosition=2848|leaderRecordingId=0 |timestamp=1737306850656|leaderMemberId=1|logSessionId=1884081998 |appVersion=1|isStartup=TRUE
13) in LEADER_LOG_REPLICATION, to node 1:           payload: logLeadershipTermId=1 |nextLeadershipTermId=2|nextTermBaseLogPosition=4064|nextLogPosition=-1  |leadershipTermId=2|termBaseLogPosition=4064|logPosition=4064|leaderRecordingId=0 |timestamp=1737306917688|leaderMemberId=2|logSessionId=-2066487224|appVersion=1|isStartup=FALSE
    in LEADER_REPLAY, both to node 1:               payload: logLeadershipTermId=1 |nextLeadershipTermId=2|nextTermBaseLogPosition=4064|nextLogPosition=-1  |leadershipTermId=2|termBaseLogPosition=4064|logPosition=4064|leaderRecordingId=0 |timestamp=1737306917688|leaderMemberId=2|logSessionId=-2066487224|appVersion=1|isStartup=TRUE
                                                    payload: logLeadershipTermId=1 |nextLeadershipTermId=2|nextTermBaseLogPosition=4064|nextLogPosition=-1  |leadershipTermId=2|termBaseLogPosition=4064|logPosition=4064|leaderRecordingId=0 |timestamp=1737306917698|leaderMemberId=2|logSessionId=-2066487224|appVersion=1|isStartup=TRUE
    in LEADER_READY, to node 1:                     payload: logLeadershipTermId=2 |nextLeadershipTermId=2|nextTermBaseLogPosition=4064|nextLogPosition=-1  |leadershipTermId=2|termBaseLogPosition=4064|logPosition=4064|leaderRecordingId=0 |timestamp=1737306918111|leaderMemberId=2|logSessionId=-2066487224|appVersion=1|isStartup=TRUE
18) in LEADER_LOG_REPLICATION, to node 2:           payload: logLeadershipTermId=2 |nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1  |leadershipTermId=3|termBaseLogPosition=5280|logPosition=5280|leaderRecordingId=0 |timestamp=1737306985374|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=FALSE
    in LEADER_REPLAY, both to node 2:               payload: logLeadershipTermId=2 |nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1  |leadershipTermId=3|termBaseLogPosition=5280|logPosition=5280|leaderRecordingId=0 |timestamp=1737306985374|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=TRUE
                                                    payload: logLeadershipTermId=2 |nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1  |leadershipTermId=3|termBaseLogPosition=5280|logPosition=5280|leaderRecordingId=0 |timestamp=1737306985388|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=TRUE
    in LEADER_READY, to node 2:                     payload: logLeadershipTermId=3 |nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1  |leadershipTermId=3|termBaseLogPosition=5280|logPosition=5280|leaderRecordingId=0 |timestamp=1737306985861|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=TRUE
22) onCanvassPosition, to node 0 (all 4):           payload: logLeadershipTermId=0 |nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=4064|leadershipTermId=3|termBaseLogPosition=5280|logPosition=6496|leaderRecordingId=0 |timestamp=1737306989652|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=FALSE
                                                    payload: logLeadershipTermId=0 |nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=4064|leadershipTermId=3|termBaseLogPosition=5280|logPosition=6496|leaderRecordingId=0 |timestamp=1737306989744|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=FALSE
                                                    payload: logLeadershipTermId=1 |nextLeadershipTermId=2|nextTermBaseLogPosition=4064|nextLogPosition=5280|leadershipTermId=3|termBaseLogPosition=5280|logPosition=6496|leaderRecordingId=0 |timestamp=1737306989946|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=FALSE
                                                    payload: logLeadershipTermId=2 |nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1  |leadershipTermId=3|termBaseLogPosition=5280|logPosition=6592|leaderRecordingId=0 |timestamp=1737306989974|leaderMemberId=1|logSessionId=1115055142 |appVersion=1|isStartup=FALSE

```

How to read it (DERIVED):
- Each leader state sends the same payload to the follower(s); each line is one publication to one recipient, so "to nodes 0 and 2" = 2 lines. In LEADER_LOG_REPLICATION `isStartup=FALSE`, `leaderRecordingId=-1` only for the very first term (1); `logLeadershipTermId` is the *previous* term while replicating and equals `leadershipTermId` once in LEADER_READY.
- Term chain from the data: term 0 base 0; term 1 base 2848; term 2 base 4064; term 3 base 5280 (each term ends where the next begins: `nextLogPosition` 4064 for term 1 in message 22). In message 22 the leader (node 1, term 3, `logPosition=6496`) answers node 0's four canvass requests by walking it forward through terms: (logLeadershipTermId=0,next=1 @2848..4064), (1,next=2 @4064..5280), (2,next=3 @5280, nextLogPosition=-1 = open). The 4th has `logPosition=6592` (leader moved on 96 bytes).
- `timestamp` is epoch ms (`1737306778533` = 2025-01-19 ~17:12 UTC), because the cluster time unit in that run is MILLIS.

See [`onNewLeadershipTerm`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java) handling in the Elections chapters.

### 7.5 AppendPosition

Sent by **followers** to the leader: how much of the Log the follower has written to disk in its Log Recording. Sent as part of the CM's regular duty cycle **whenever it has changed, or on the leader heartbeat interval (200 ms)** ([ConsensusModule.java#L1116](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModule.java#L1116)). Also sent from a few Election states to confirm where the follower is up to (e.g. `Election.followerReady`).

CAVEAT: `leadershipTermId` refers to the term the **follower is in**, not the term of the Log entry at `logPosition`. If the follower is replicating missing Log entries those will be from an earlier term.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the follower |
| `logPosition` | long | follower's append position |
| `followerMemberId` | int | follower's id |
| `flags` | byte | indicates whether the follower is in `FOLLOWER_CATCHUP` (the "catchup" flag; logged `flags=0` normally, `flags=1` while catching up) |

Received by the leader's `ConsensusAdapter`, stored against the member; the leader uses it to compute the **commit position**. (Logged 221 times.)

### 7.6 CommitPosition

Sent by the **leader** to followers: the new commit position = the Log position that a **majority** of members have written to disk. The Clustered Services are safe to process up to it.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader (logged `-1` early in the first startup before a term existed) |
| `logPosition` | long | the commit position, calculated from a majority of the AppendPositions |
| `leaderMemberId` | int | leader's id |

Follower CM receives via `ConsensusAdapter`, processes the Log up to the new commit position, then sets the **`commit-pos` Counter**, which the Clustered Service uses as the limit for `BoundedLogAdapter`. (Logged 257 times; sent from `ConsensusModuleAgent.publishCommitPosition`.)

### 7.7 CatchupPosition

Sent by a follower's Election in **FOLLOWER_CATCHUP_INIT**: the leader has been running in the current term without the follower, so it must catch up within the current term. It asks the leader to have its **Archive** set up a Replay of the Log from `logPosition` to the `catchupEndpoint` that the follower's CM listens on.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the follower |
| `logPosition` | long | position to replay the leader's Log from |
| `followerMemberId` | int | follower's id |
| `catchupEndpoint` | String | follower's catchup endpoint that the leader's Archive replays to (logged `localhost:9005`) |

Received by the leader's `ConsensusAdapter`; the leader asks its Archive to replay the Log to that endpoint. Logged once: `leadershipTermId=3|logPosition=5280|followerMemberId=0|catchupEndpoint='localhost:9005'`.

### 7.8 StopCatchup

Sent by the leader to a follower to stop listening on the Catchup endpoint. While catching up the follower is subscribed to (a) an Archive Replay of the leader's Log arriving on the Catchup endpoint and (b) the leader's live Log Publication on its live Log endpoint, and sends `AppendPosition` with the catchup flag set. When the leader sees the follower has caught up it tells its Archive to stop the replay and sends `StopCatchup`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the follower |
| `followerMemberId` | int | follower's id |

On receipt the follower removes its catchup endpoint from its Log Subscription, so it receives only the live Log: this is "replay merge" and the follower has caught up. Logged from `ConsensusModuleAgent.trackCatchupCompletion`.

### 7.9 TerminationPosition

Sent by the leader to followers to tell them to perform an orderly shutdown after reaching a Log position, because the leader is shutting down (ClusterTool `shutdown` = with snapshot; `abort` = without snapshot).

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `logPosition` | long | the Log position to reach before terminating |

Follower: sets `terminationPosition` in `ConsensusModuleAgent`, checked on its duty cycle; when found, sends `ServiceTerminationPosition` (Service stream) to its Clustered Service; the service terminates at that position and returns a `ServiceAck`; the CM then sends **`TerminationAck`** to the leader, records the Log position in the **RecordingLog**, and terminates. (Sent from `ClusterTermination.terminationPosition`.)

### 7.10 TerminationAck

Sent by a follower to the leader to acknowledge that it (and its Clustered Service) reached the position in the `TerminationPosition` (page text says "TerminatePosition") and is about to terminate.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the follower |
| `logPosition` | long | current Log position on the follower |
| `memberId` | int | follower's id |

Leader terminates once **all** followers have terminated/acked.

### 7.11 BackupQuery  (from ClusterBackupAgent)

Sent by [`ClusterBackupAgent`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterBackupAgent.java#L411) to **one CM chosen at random** to query snapshot information.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | returned in the response |
| `responseStreamId` | int | to connect back to ClusterBackupAgent for the response (here the Consensus streamId **108**) |
| `version` | int | consensus module version |
| `responseChannel` | String | to connect back to ClusterBackupAgent |
| `encodedCredentials` | byte[] | set if authentication is enabled, to authenticate ClusterBackupAgent |

Handler: [`onBackupQuery()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1140) adds a `ClusterSession` to `pendingBackupSessions` with **Action `BACKUP`** (client sessions have Action `CLIENT`). Credentials are checked if authentication is configured, which may cause a `Challenge`, sent on `responseStreamId` (which "happens to be the Consensus streamId 108", not the Egress). Once authenticated, the CM [returns a BackupResponse](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2635) built from the RecordingLog and RecoveryPlan, then removes the ClusterSession.

### 7.12 BackupResponse  (to ClusterBackupAgent)

Sent in response to a BackupQuery to its `responseChannel`/`responseStreamId`; includes everything needed for a backup operation. Received by [`ClusterBackupAgent`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterBackupAgent.java#L598), which stores the data and moves to the next backup stage.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | from the BackupQuery |
| `logRecordingId` | long | from the RecoveryPlan |
| `logLeadershipTermId` | long | from the RecoveryPlan |
| `logTermBaseLogPosition` | long | from the RecoveryPlan |
| `lastLeadershipTermId` | long | from the last entry in the RecordingLog |
| `lastTermBaseLogPosition` | long | from the last entry in the RecordingLog |
| `commitPositionCounterId` | int | counter id on the consensus module |
| `leaderMemberId` | int | leader's id |
| `memberId` | int | of the consensus module |
| `snapshots[]` (group) | | snapshots for the consensus module and clustered service(s): `recordingId` long, `leadershipTermId` long, `termBaseLogPosition` long, `logPosition` long, `timestamp` long (cluster time units), `serviceId` int - all "of the last snapshot" |
| `clusterMembers` | String | endpoints string |

### 7.13 Challenge / ChallengeResponse on the Consensus stream

- **Challenge**: same message as the Egress Challenge (template 7; fields correlationId, clusterSessionId, encodedChallenge), but the CM returns it to `ClusterBackupAgent` over the **Consensus stream** (the backup agent uses the Consensus streamId as its response stream, not the Egress). It is a separate channel to the CM, so it does not affect the normal CM-to-CM Consensus channels.
- **ChallengeResponse**: same as the Ingress ChallengeResponse (template 8; correlationId, clusterSessionId, encodedCredentials) but sent by `ClusterBackupAgent` on the Consensus stream.

### 7.14 HeartbeatRequest  (from Cluster Standby; unused in OSS)

A request that can be sent to a CM but **is not currently used in the Open Source Aeron Cluster**; it looks like it is used by **Aeron Cluster Standby, part of Aeron Premium** ([ConsensusModule.java#L3844](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModule.java#L3844)). Sendable from `heartbeatRequest()` ([ConsensusPublisher.java#L515](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusPublisher.java#L515)) but that method is unused.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | returned in the response |
| `responseStreamId` | int | to connect back to the sender |
| `responseChannel` | String | to connect back to the sender |
| `encodedCredentials` | byte[] | if authenticating the request |

Handler [`onHeartbeatRequest()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1178): adds a `ClusterSession` to `pendingBackupSessions` with **Action `HEARTBEAT`**; credentials checked (a `Challenge` would go to `responseStreamId`, "probably the Consensus streamId 108"); once authenticated returns a `HeartbeatResponse` ([L2667](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2667)) and removes the ClusterSession.

### 7.15 HeartbeatResponse

Sent by a CM in response to HeartbeatRequest. Field: `correlationId` (long, from the HeartbeatRequest). **Not received by anything in OSS Aeron Cluster.**

### 7.16 StandbySnapshot

Notification from the CM that a Standby Snapshot has been taken on a remote node; used by Aeron Cluster Standby (Aeron Premium), not OSS. Sent from `standbySnapshotTaken()` ([ConsensusPublisher.java#L565](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusPublisher.java#L565)), an unused method in OSS.

| Field | Type |
|---|---|
| `correlationId` | long |
| `version` | int |
| `responseStreamId` | int |
| `snapshots[]` (group) | `recordingId` long, `leadershipTermId` long, `termBaseLogPosition` long, `logPosition` long, `timestamp` long, `serviceId` int, `archiveEndpoint` String |
| `responseChannel` | String |
| `encodedCredentials` | byte[] |

(Field meanings are not given on the page; `ClusterActionRequest.STANDBY_SNAPSHOT` with `flags` is the Log-side trigger.)

---

## 8. Log messages (stream 100, leader -> everyone; the Raft Log)

**What this is.** Messages written to the **Log** by the cluster leader - the Raft Log. The main source is client Ingress messages sequenced by the leader into a single order; the Clustered Service can also publish messages back into the cluster, and timers: when a timer fires on the leader it adds a `TimerEvent` so every Clustered Service processes it at the same Log position. [src: messages/log]

Key behaviours:
- Consumers: **Consensus Modules** (maintain a list of client sessions needing `timeOfLastActivityNs` updates) and **Clustered Services**.
- The **leader CM does not process messages by reading the Log** - it adds messages to the Log and actions them immediately (this does not break consensus; it concerns maintaining live Ingress/Egress connections).
- Followers' CMs read via `LogAdapter` -> `ConsensusModuleAgent`; they keep a list of client sessions like the leader but with no live connections, ready to take over if the leader dies.
- Clustered Services read via **`BoundedLogAdapter`** -> `ClusteredServiceAgent` -> `ClusteredService`; the adapter uses the **`commit-pos` Counter** as the upper bound when polling.
- The Log Publication is an **MDC (multi-destination-cast)** channel: the Sender sends to multiple recipients (the followers); there is **not** a separate Publication per follower.
- The Log on each member is also recorded by the Archive into the **Log Recording**.

Log messages: SessionMessageHeader, SessionOpenEvent, SessionCloseEvent, TimerEvent, ClusterActionRequest, NewLeadershipTermEvent. Every one except ClusterActionRequest carries `leadershipTermId` first and a `timestamp` from the cluster clock.

### 8.1 SessionMessageHeader (Log) - template id 1

Same struct as Ingress, copied onto the Log. The leader CM's `IngressAdapter` polls the Ingress Subscription, iterating all underlying Ingress log buffers (from different clients, **in a different order each time**). For each SessionMessageHeader it calls [`onIngressMessage()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L763), which appends it to the Log via `LogPublisher`, **setting `timestamp` to the current cluster time**.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |
| `timestamp` | long | set from the cluster clock (epoch time in cluster time units) |

Follower CMs: `LogAdapter` -> [`onReplaySessionMessage()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1441) - only updates the ClusterSession's last activity timestamp. Services: `BoundedLogAdapter` -> [`onSessionMessage()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L460) -> delivered to the ClusteredService, only up to the bound (commit-pos). Logged: `Sending SessionMessageHeader on stream 100 ...` from `LogPublisher.appendMessage` via `onIngressMessage` [src: deep-dives].

### 8.2 SessionOpenEvent

Appended by the leader when a client successfully connects; tells follower CMs and Clustered Services about the new session. Appended by `ConsensusModuleAgent` in [`processPendingSessions()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2604) when a pending session becomes authenticated.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `correlationId` | long | from the client's `SessionConnectRequest` |
| `clusterSessionId` | long | session id of the client connection |
| `timestamp` | long | cluster clock (cluster time units) |
| `responseStreamId` | int | egress streamId for the cluster to connect back to the client |
| `responseChannel` | String | egress channel to connect back to the client |
| `encodedPrincipal` | byte[] | from the Authenticator |

Followers: `LogAdapter` -> [`onReplaySessionOpen()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1492) adds a new `ClusterSession` (list in sync with leader). Services: `BoundedLogAdapter` -> [`onSessionOpen()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L483) -> `ClusteredService.onSessionOpen()` (app notified of new client). Logged: `leadershipTermId=0|correlationId=10|clusterSessionId=1|timestamp=1737306780337|responseStreamId=102|responseChannel='aeron:udp?endpoint=localhost:63921'|encodedPrincipal=0 bytes of raw data`; sent from `ClusterSession.appendSessionToLogAndSendOpen` [src: deep-dives]. (On the leader the service's session shows a non-null `responsePublication`; on followers it is null - egress is faked/absent there.)

### 8.3 SessionCloseEvent

Appended by the leader when a client session has closed (by client, Clustered Service, or inactivity timeout); appended in several places in `ConsensusModuleAgent`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `clusterSessionId` | long | session id of the client connection |
| `timestamp` | long | cluster clock |
| `closeReason` | CloseReason | enum: `CLIENT_ACTION`, `SERVICE_ACTION`, `TIMEOUT` |

Followers: [`onReplaySessionClose()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1516) removes the ClusterSession. Services: [`onSessionClose()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L513) -> `ClusteredService.onSessionClose()`. Logged example: `leadershipTermId=1|clusterSessionId=2|timestamp=1737306850666|closeReason=TIMEOUT` from `ConsensusModuleAgent.checkSessions` (the clients timed out while the cluster was down).

### 8.4 TimerEvent

Appended by the leader when a timer fires; all Clustered Services process it at the same Log position relative to other messages. Appended by [`onTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L843), called by the `TimerService`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `correlationId` | long | timer id used when adding the timer (the `ScheduleTimer.correlationId`) |
| `timestamp` | long | cluster clock |

Followers: [`onReplayTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1484) just **cancels the timer** (it has fired), keeping their TimerService in sync. Services: [`onTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L476) -> `ClusteredService.onTimerEvent()`.

### 8.5 ClusterActionRequest  (DEPTH TARGET)

Appended by the leader when [`checkClusterControlToggle()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2419) finds that ClusterTool has set an action in the **Cluster Control Toggle Counter**. ClusterTool can set the counter to:

| Action | Meaning |
|---|---|
| `SUSPEND` | suspend Ingress and Timers, i.e. stop appending to the Log |
| `RESUME` | undo SUSPEND |
| `SNAPSHOT` | take a snapshot (can also be triggered by an `AdminRequest` on the Ingress) |
| `SHUTDOWN` | take a snapshot and perform an orderly shutdown |
| `ABORT` | perform an orderly shutdown (no snapshot) |
| `STANDBY_SNAPSHOT` | trigger a snapshot that will only occur on a cluster standby member |

The Counter can also hold **`INACTIVE`** (not accepting new actions) and **`NEUTRAL`** (ready to accept a new action) - these are counter-only states, not appended actions. It is appended to the Log so **all members perform the action at the same Log position**.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `logPosition` | long | position of this message = where the snapshot should be taken |
| `timestamp` | long | cluster clock |
| `action` | ClusterAction | enum above |
| `flags` | int | only set for `STANDBY_SNAPSHOT` |

Followers: [`onReplayClusterAction()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1526) sets the CM state to **SUSPENDED, ACTIVE or SNAPSHOT** to match the leader. Services: [`onServiceAction()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L546) -> [`executeAction()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L1013); if SNAPSHOT it takes a snapshot then sends a `ServiceAck` to the CM confirming the snapshot at `logPosition`.

### 8.6 NewLeadershipTermEvent  (DEPTH TARGET)

Appended by the leader when its Election is in **LEADER_READY** (election about to complete). NOT the same as the `NewLeadershipTerm` Consensus message (which can be sent multiple times earlier in the Election or outside one). This Log message is a **permanent record** of the new term on the Log, replayed whenever the Log is replayed. Appended in [`appendNewLeadershipTermEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1814), called from the Election's [`leaderReady()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L822).

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `logPosition` | long | position of this message |
| `timestamp` | long | cluster clock |
| `termBaseLogPosition` | long | start position of the leadership term in the Log |
| `leaderMemberId` | int | leader's id |
| `logSessionId` | int | Aeron Transport sessionId of the Log Publication |
| `timeUnit` | ClusterTimeUnit | enum: `MILLIS`, `MICROS` or `NANOS` |
| `appVersion` | int | user-assigned application version |

Followers: [`onReplayNewLeadershipTermEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1555) stores `leadershipTermId` and updates the Election. Services: [`onNewLeadershipTermEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L558) -> `ClusteredService.onNewLeadershipTermEvent()`. Logged examples: term 0: `leadershipTermId=0|logPosition=96|timestamp=1737306778672|termBaseLogPosition=0|leaderMemberId=1|logSessionId=464720373|timeUnit=MILLIS|appVersion=1`; term 1: `leadershipTermId=1|logPosition=2944|timestamp=1737306850656|termBaseLogPosition=2848|leaderMemberId=1|logSessionId=1884081998|timeUnit=MILLIS|appVersion=1` (note logPosition = termBase + 96: the event itself is the first message of the term; 96 bytes after it) [src: deep-dives].

---
## 9. Consensus Module messages (stream 105, Clustered Service / ClusterTool -> CM)

**What this is.** Sent from the Clustered Service to the Consensus Module over an **IPC Publication** (`aeron:ipc?term-length=128k`, stream 105). Inside the CM, `ConsensusModuleAgent` polls its `ConsensusModuleAdapter` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAdapter.java)) during consensus work; the adapter polls the ConsensusModule Subscription, decodes and calls methods on `ConsensusModuleAgent`. When **ClusterTool** is used it connects to the CM over the **same IPC streams** (finding channel/streamIds from the Cluster mark file) and sends a different set of messages. [src: messages/consensus-module]

List: SessionMessageHeader (from ClusteredService), ScheduleTimer (CS), CancelTimer (CS), ServiceAck (CS), CloseSession (CS), ClusterMembersQuery (from ClusterTool).

### 9.1 SessionMessageHeader (CM stream) - template id 1

Same as the Ingress header but an **application-level message the Clustered Service wants published to the Log**. Useful when running more than one Clustered Service and one must message another. **All** Clustered Services receive it, so the sender must ignore its own message. (Fields as in 5.1; sent by `ClusteredServiceAgent.offer`.)

### 9.2 ScheduleTimer

Sent when the service calls [`Cluster.scheduleTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java#L246) (implemented by `ClusteredServiceAgent`). Each timer is identified by a `correlationId`; it is up to the service to map it to work. See "Time" for cluster time units.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | timer id |
| `deadline` | long | epoch time in cluster time units |

Handling: `ConsensusModuleAdapter` -> [`ConsensusModuleAgent.onScheduleTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1395) adds it to the `TimerService` - on **all** members, so TimerServices converge; momentary differences on followers don't matter because **only the leader acts on timers**. The leader polls its TimerService in consensus work; when a timer elapses, [`onTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L843) appends a **TimerEvent** to the Log (replicated like Ingress messages; section 8.4).

### 9.3 CancelTimer

Sent for [`Cluster.cancelTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java#L277).

| Field | Type |
|---|---|
| `correlationId` | long |

Handled by [`onCancelTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1407): removes it from the TimerService on all members.

### 9.4 ServiceAck

Acknowledges to the CM that the service has reached a given Log position. Sent in five situations:
1. **Startup**, after it recovered state (loaded a snapshot if any) and reached the `logPosition` in the **RecoveryState Counter** set by the CM (the snapshot position or zero). (Logged `ackId=0`, `relevantId=37`/`36`, from `ClusteredServiceAgent.recoverState`.)
2. In response to a **JoinLog**: acknowledging the Log position it joined at.
3. After processing a **ClusterActionRequest** requesting a snapshot: acknowledges the position of the snapshot.
4. In response to a **RequestServiceAck**: when the service has reached the requested position.
5. In response to a **ServiceTerminationPosition**: when it reached the termination position.

| Field | Type | Meaning |
|---|---|---|
| `logPosition` | long | Log position being acknowledged |
| `timestamp` | long | cluster time units |
| `ackId` | long | ack sequence id (logged 0 at startup, 1 after JoinLog, 2 after the snapshot ack - DERIVED) |
| `relevantId` | long | logged `-1` for most acks; startup ack carries a recording id (e.g. 36/37 - the snapshot recording ids; DERIVED/UNVERIFIED) |
| `serviceId` | int | which Clustered Service |

Handled by [`onServiceAck()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1412): stores the ack so the waiting task can find it; may trigger follow-ups such as snapshotting the CM when the ack confirms the service's snapshot. Logged: `Sending ServiceAck on stream 105, channel aeron:ipc?term-length=128k`, `logPosition=2848|timestamp=1737306786378|ackId=2|relevantId=-1|serviceId=0` (sent from `ConsensusModuleProxy.ack`) [src: deep-dives].

### 9.5 CloseSession

Sent for [`Cluster.closeClientSession()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java#L192) or [`ClientSession.close()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClientSession.java#L67) (both implemented in `ClusteredServiceAgent`).

| Field | Type |
|---|---|
| `clusterSessionId` | long |

Handled by [`onServiceCloseSession()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1367): marks the ClusterSession **CLOSING** (on all members). Then, **if leader**: appends a `SessionCloseEvent` to the Log (which essentially closes its Egress Publication if it has one and removes the ClusterSession), sends a `SessionEvent` with code **CLOSED** to the client (closed by the Clustered Service), adds it to `uncommittedClosedSessions`, and closes/removes the ClusterSession.

### 9.6 ClusterMembersQuery  (from ClusterTool)

Sent by ClusterTool for the `list-members` command (also used by `snapshot` per the Service page). ClusterTool reads the Cluster mark file to find channel and streamId of the CM and Service streams, then sends it.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | |
| `extended` | Boolean | true -> `ClusterMembersExtendedResponse`, false -> `ClusterMembersResponse` |

Handled by [`onClusterMembersQuery()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1205); the response is on the **Service stream**. NOTE: **ClusterTool currently hardcodes `extended` to `true`.**

---

## 10. Service messages (stream 104, CM -> Clustered Service / ClusterTool)

**What this is.** Sent from the CM to the Clustered Service via an **IPC Publication** (stream 104, `aeron:ipc?term-length=128k`). `ClusteredServiceAgent` polls its [`ServiceAdapter`](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/service/ServiceAdapter.java) ([poll site](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L1112)), which decodes and calls methods on the `ClusteredServiceAgent`. **These messages are directed at the ClusteredServiceAgent, not the ClusteredService - the ClusteredService only takes input from the Log.** ClusterTool uses the same IPC streams to receive Service messages, but the Service and ClusterTool care about **mutually exclusive** sets. [src: messages/service]

List: JoinLog, ServiceTerminationPosition, RequestServiceAck (to the service); ClusterMembersResponse, ClusterMembersExtendedResponse (to ClusterTool).

### 10.1 JoinLog

Sent from the CM during an Election: tells the Clustered Service to subscribe to the Log from a position and start processing. **The CM waits for the service to acknowledge** (with a `ServiceAck`).

| Field | Type | Meaning |
|---|---|---|
| `logPosition` | long | start position to subscribe from |
| `maxLogPosition` | long | stop position, or `Long.MAX_VALUE` (9223372036854775807) |
| `memberId` | int | |
| `logSessionId` | int | sessionId for the Log Subscription |
| `logStreamId` | int | streamId for the Log Subscription (100; replay 103) |
| `isStartup` | Boolean | true if the cluster member is starting |
| `role` | int | **0 = FOLLOWER, 1 = CANDIDATE, 2 = LEADER** |
| `logChannel` | String | channel for the Log Subscription |

Sent in two scenarios:
- **Replaying Log messages from the Log Recording** in `LEADER_REPLAY` or `FOLLOWER_REPLAY`, up to the end of the Recording to restore cluster state (stop position = end of Recording; logged `maxLogPosition=2848` with `logStreamId=103`, `logChannel='aeron:ipc?session-id=...'`, `isStartup=TRUE`, `role=0`).
- **Near the end of the Election**, to get ready for new Log messages in `LEADER_INIT`, `FOLLOWER_CATCHUP_AWAIT` or `FOLLOWER_LOG_AWAIT` (stop = Long.MAX_VALUE).

Logged: leader: `logPosition=0|maxLogPosition=9223372036854775807|memberId=1|logSessionId=464720373|logStreamId=100|isStartup=TRUE|role=2|logChannel='aeron-spy:aeron:udp?tags=67|session-id=464720373|alias=log'` (the leader's service uses an **aeron-spy** subscription of its own Log publication); follower: `...|memberId=0|logSessionId=464720373|logStreamId=100|isStartup=FALSE|role=0|logChannel='aeron:udp?tags=66,67|control-mode=manual|session-id=464720373|alias=log-cm|group=true|rejoin=false'` [src: deep-dives]. Sent from `ServiceProxy.joinLog` via `ConsensusModuleAgent.awaitServicesReady`.

Receiver: `ClusteredServiceAgent` polls `ServiceAdapter`; [`onJoinLog()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L428) stores it in `activeLogEvent`; straight after the poll [`joinActiveLog()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L802) subscribes to the Log and uses the [`ConsensusModuleProxy`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ConsensusModuleProxy.java#L146) to send a `ServiceAck` for the requested position.

### 10.2 ServiceTerminationPosition

Sent when the CM is terminating: the service must terminate when it reaches the Log position. **The CM waits for the service's ack before continuing its own termination.**

| Field | Type |
|---|---|
| `logPosition` | long |

Origins:
- on the **leader**, when ClusterTool sets the cluster control toggle Counter to `SHUTDOWN` (snapshot + stop) or `ABORT` (stop) (logged from `checkClusterControlToggle`);
- on a **follower**, after the leader's Consensus `TerminationPosition` (so followers stop at the same position) (logged from `consensusWork`);
- an **abnormal termination** (unexpected cluster state).

Receiver: [`onServiceTerminationPosition()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L450) stores `terminationPosition`; after each poll the agent [checks whether it has reached it](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L1121); then calls [`ClusteredService.onTerminate()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredService.java#L118), sends a `ServiceAck` via `ConsensusModuleProxy`, and throws [`ClusterTerminationException`](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusterTerminationException.java) to end its own thread, stopping the service.

### 10.3 RequestServiceAck  (index spells it `requestServiceAck`)

Sent when the CM starts from **bootstrap state (internal use only)**: tells the service to acknowledge when it has reached the Log position. Originates from [`ConsensusModuleAgent.recoverFromBootstrapState()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L3711).

| Field | Type |
|---|---|
| `logPosition` | long |

Receiver: [`onRequestServiceAck()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L455) stores `requestedAckPosition`; after each poll it [checks reaching it](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L1132) and sends a `ServiceAck`.

### 10.4 ClusterMembersResponse  (to ClusterTool)

Response to `ClusterMembersQuery` (extended=false). ClusterTool is the recipient; ignored by the Clustered Service. The query is used by a few ClusterTool commands such as `snapshot` and `list-members`.

| Field | Type |
|---|---|
| `correlationId` | long |
| `leaderMemberId` | int |
| `activeMembers` | String |
| `passiveFollowers` | String |

Sent by `onClusterMembersQuery()`; received by [`ClusterControlAdapter`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterControlAdapter.java#L82) (part of ClusterTool).

### 10.5 ClusterMembersExtendedResponse  (to ClusterTool)

Same, larger payload; returned if the query has `extended=true`.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | |
| `currentTimeNs` | long | epoch time in cluster time units |
| `leaderMemberId` | int | |
| `memberId` | int | the member answering |
| `activeMembers[]` (group) | | members **with voting rights**; each: `leadershipTermId` long, `logPosition` long, `timeOfLastAppendNs` long (cluster time units), `memberId` int, `ingressEndpoint` String, `consensusEndpoint` String, `logEndpoint` String, `catchupEndpoint` String, `archiveEndpoint` String |
| `passiveMembers[]` (group) | | members **without voting rights** that could become active; same entry fields |

Received by [`ClusterControlAdapter`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterControlAdapter.java#L96). Logged on stream 104: `correlationId=80|currentTimeNs=1737306780021000000|leaderMemberId=1|memberId=0|activeMembers=[(leadershipTermId=-1|logPosition=0|timeOfLastAppendNs=-1|memberId=0|ingressEndpoint='localhost:9002'|consensusEndpoint='localhost:9003'|logEndpoint='localhost:9004'|catchupEndpoint='localhost:9005'|archiveEndpoint='localhost:9001'),(... member 1 ... 9102..9101),(... member 2 ... 9202..9201)]|passiveMembers=[]` [src: deep-dives]. (Note the endpoint order in the message - ingress, consensus, log, catchup, archive - differs from the `cluster.members` string order only in that archive is last in both.)

---

## 11. Snapshot formats and deprecated messages (index only)

The index page lists, without field definitions on these pages:
- **Snapshot (Consensus Module)**: ClusterSession, ConsensusModule, PendingMessageTracker, SnapshotMarker, Timer
- **Snapshot (Clustered Service)**: ClientSession, SnapshotMarker
(Fields are documented in the Consensus Module / Clustered Service "state and snapshots" pages - other chapters.)
- **Deprecated** (dynamic join removed in **1.41.0**): AddPassiveMember, ClusterMembers, ClusterMembersChange, JoinCluster, MembershipChangeEvent, RemoveMember, SnapshotRecordingQuery, SnapshotRecordings. Consequence: cluster membership is fixed, all members stay on the same host/endpoint set.

---

## 12. End-to-end flows (how the messages fit together)

### 12.1 Client connect and application message
1. Client creates egress Subscription (own endpoint, streamId 102) -> sends `SessionConnectRequest` (stream 101) to any member.
2. Follower: replies `SessionEvent{REDIRECT, detail="0=h:9002,1=h:9102,2=h:9202", clusterSessionId=-1}`; client reconnects to leader.
3. Leader `IngressAdapter` -> pending session -> (auth: `Challenge`/`ChallengeResponse`) -> `processPendingSessions()` appends `SessionOpenEvent` to Log (stream 100) and sends `SessionEvent{OK, clusterSessionId}` on egress.
4. Client sends `SessionMessageHeader`+payload (101). Leader: `onIngressMessage()` appends to Log with `timestamp`. Followers' CM update session activity; every Clustered Service (via `BoundedLogAdapter`, bounded by `commit-pos`) delivers to the app. Leader's service replies with `SessionMessageHeader` (102) with the same `timestamp`; followers fake the send.
5. Liveness: `SessionKeepAlive` if idle (timeout 10 s -> `SessionCloseEvent{TIMEOUT}` + `SessionEvent{CLOSED}`).
6. Close: client `SessionCloseRequest` (`SessionCloseEvent{CLIENT_ACTION}`), or service `CloseSession` (105) (`SessionCloseEvent{SERVICE_ACTION}`, `SessionEvent{CLOSED}`).

### 12.2 Election and recovery message order
`CanvassPosition` (all, repeated) -> `RequestVote` -> `Vote` -> winner: `NewLeadershipTerm` every 200 ms (LEADER_LOG_REPLICATION/REPLAY/READY) + `JoinLog` to its service + `ServiceAck` -> `NewLeadershipTermEvent` appended to Log (LEADER_READY) -> followers `AppendPosition` -> leader `CommitPosition`; clients get `NewLeaderEvent` (egress). Late joiner: `CanvassPosition` -> reply `NewLeadershipTerm` (isStartup=FALSE) -> replication by Archive; in-term lag: `CatchupPosition` -> leader Archive replay to catchup endpoint -> `AppendPosition(flags=1)` -> `StopCatchup`.

### 12.3 Commit position
Followers send `AppendPosition` on change or every **200 ms** heartbeat. Leader takes the majority position -> `CommitPosition` to all. Followers set the `commit-pos` Counter; services poll the Log only up to it.

### 12.4 Snapshot
`AdminRequest(SNAPSHOT)` (ingress) or ClusterTool toggle=SNAPSHOT -> leader appends `ClusterActionRequest(SNAPSHOT)` (logPosition = snapshot position) -> followers set state SNAPSHOT; each service snapshots and sends `ServiceAck` (105); CM snapshots after acks; `AdminResponse` (egress) to the requesting client.

### 12.5 Orderly shutdown
ClusterTool toggle SHUTDOWN/ABORT -> leader sends Consensus `TerminationPosition` to followers and `ServiceTerminationPosition` (104) to own service -> service `onTerminate()` + `ServiceAck` -> followers likewise then `TerminationAck` -> leader terminates when all followers acked. (SHUTDOWN also snapshots; ABORT does not.)

### 12.6 Timers
`ScheduleTimer` (105) on every member -> TimerService; leader fires -> `TimerEvent` (Log) -> all services' `onTimerEvent`; followers cancel the timer on `onReplayTimerEvent`.

---

## Expert FAQ

1. **Which stream carries ingress, egress, log, consensus, service and consensus-module messages?** Ingress 101, Egress 102, Log 100, Consensus 108, Service (CM->service) 104, Consensus Module (service->CM) 105; replay 103. Stream numbers per family are DERIVED from SVG group ids and confirmed by "Sending X on stream N" lines in the deep dive.
2. **Are 102/101 hard-coded?** Ingress 101 is what the client publishes to; egress streamId is whatever the client puts in `SessionConnectRequest.responseStreamId` (logged 102) - the cluster connects back to that channel+stream. Log streamId is passed in `JoinLog.logStreamId`.
3. **What is the SBE header layout?** 8 bytes: blockLength u16 @0, templateId u16 @2, schemaId u16 @4, version u16 @6, little-endian (OUTSIDE-SOURCE: aergo). The theaeronfiles pages do not state it.
4. **What is the cluster schema id and what are the template ids?** Schema id 111; client messages: SessionMessageHeader 1, SessionEvent 2, SessionConnectRequest 3, SessionCloseRequest 4, SessionKeepAlive 5, NewLeaderEvent 6, Challenge 7, ChallengeResponse 8 (all OUTSIDE-SOURCE: aergo). Other ids are not on the pages.
5. **Does a follower accept SessionConnectRequest?** Yes - and only that. It replies `SessionEvent` code REDIRECT with the ingress endpoints list. All other ingress messages to a follower are ignored.
6. **What happens if the client's `leadershipTermId` is stale?** The CM drops the `SessionMessageHeader`.
7. **Who sets `SessionMessageHeader.timestamp`?** Client leaves it unset on Ingress; the CM sets it from the cluster clock when appending to the Log; `ClusteredServiceAgent` sets Egress responses' timestamp to the timestamp of the Log message being processed.
8. **Why do followers not send duplicate egress responses?** `ClusteredServiceAgent` checks leadership; on followers the `offer()/tryClaim()` is faked as successful.
9. **What is the session timeout and keepalive?** `aeron.cluster.session.timeout=10s`; clients call `AeronCluster.sendKeepAlive()` (SessionKeepAlive) when idle. On timeout the leader appends `SessionCloseEvent` with closeReason `TIMEOUT`.
10. **What is the default maximum number of clients?** 10; exceeding it yields an ERROR `SessionEvent` (as does an incompatible version).
11. **What are the EventCodes?** OK(0), ERROR(1), REDIRECT(2), AUTHENTICATION_REJECTED(3), CLOSED(4) (numbers OUTSIDE-SOURCE: aergo).
12. **What are the Log message types?** SessionMessageHeader, SessionOpenEvent, SessionCloseEvent, TimerEvent, ClusterActionRequest, NewLeadershipTermEvent.
13. **Difference between NewLeadershipTerm and NewLeadershipTermEvent?** `NewLeadershipTerm` is a Consensus message (stream 108) sent repeatedly (every 200 ms in LEADER_LOG_REPLICATION/REPLAY/READY) or as a reply to Canvass/RequestVote; `NewLeadershipTermEvent` is a single Log record (stream 100) appended in LEADER_READY as the permanent record replayed with the Log. It also carries `timeUnit` and `appVersion`.
14. **What does `isStartup` mean in NewLeadershipTerm?** FALSE in LEADER_LOG_REPLICATION and when replying to a CanvassPosition; TRUE in LEADER_REPLAY and LEADER_READY in the logged example (follower is starting up / replaying).
15. **What are the first 4 fields of NewLeadershipTerm?** `logLeadershipTermId` (echoed from Canvass), `nextLeadershipTermId`, `nextTermBaseLogPosition`, `nextLogPosition`: they describe the term after `logLeadershipTermId`; when not replying to a Canvass they refer to the term about to start.
16. **Why is `leaderRecordingId=-1` in the first NewLeadershipTerm?** The leader's Log Recording does not exist yet at LEADER_LOG_REPLICATION of the very first term; it is 0 by LEADER_READY.
17. **How is commit position computed and communicated?** Leader calculates the majority of followers' `AppendPosition` positions and sends `CommitPosition{leadershipTermId, logPosition, leaderMemberId}`; followers set the `commit-pos` Counter, which bounds `BoundedLogAdapter`.
18. **How often do followers send AppendPosition?** On change or every leader heartbeat interval (200 ms).
19. **What does `AppendPosition.leadershipTermId` mean?** The follower's *current* term, not the term of the entry at `logPosition`; during replication the entries can be from an earlier term.
20. **What is the `flags` byte in AppendPosition?** Indicates the follower is in FOLLOWER_CATCHUP (logged 1 while catching up, 0 otherwise). Leader then compares positions to decide when to send StopCatchup.
21. **Catchup vs replication?** Replication: follower's missing entries precede the current term - Archive-to-Archive replication. Catchup: lag inside the current term - `CatchupPosition` -> leader Archive replays to the follower's catchup endpoint while it also gets the live Log; on merge the leader sends `StopCatchup`.
22. **What does a not-in-election member do on receiving CanvassPosition?** `ConsensusModuleAgent` replies with a `NewLeadershipTerm` so the sender joins the current term.
23. **What happens on RequestVote when not in an election?** If `candidateTermId` is higher than the current term the member starts its own Election.
24. **Is Vote handled outside an Election?** Ignored.
25. **What is protocolVersion=65536 in CanvassPosition/RequestVote?** The hard-coded consensus-module version; 0x010000 (DERIVED: major 1, minor 0, patch 0).
26. **What is version=768 in SessionConnectRequest?** Client protocol version 0x000300 = 0.3.0 (DERIVED + aergo comment `SemanticVersion.compose(0,3,0)`); distinct from the SBE schema version in the header.
27. **How does ClusterBackupAgent talk to the cluster?** On the Consensus stream (108): `BackupQuery` to a random member, authentication via `Challenge`/`ChallengeResponse` on the same stream, then `BackupResponse` back to its `responseChannel/responseStreamId`. CM adds a `ClusterSession` with Action BACKUP (client sessions: CLIENT; heartbeat: HEARTBEAT) in `pendingBackupSessions`.
28. **Are HeartbeatRequest / HeartbeatResponse / StandbySnapshot usable in open source?** No: HeartbeatRequest is never sent (unused method), nothing receives HeartbeatResponse, StandbySnapshot is sent only by an unused method; they belong to Aeron Cluster Standby (Premium).
29. **How do timers work across members?** `ScheduleTimer` is applied on all members' TimerServices; only the leader fires; the fired timer is appended as `TimerEvent` so every service handles it at the same position; followers just cancel on replay.
30. **Which ServiceAck triggers exist?** Startup recovery (RecoveryState counter position), JoinLog, snapshot ClusterActionRequest, RequestServiceAck, ServiceTerminationPosition.
31. **What does JoinLog.role mean?** 0 FOLLOWER, 1 CANDIDATE, 2 LEADER. Leader's logged JoinLog uses `aeron-spy:` channel; followers use MDC-subscribe `aeron:udp?tags=66,67|control-mode=manual|...|group=true|rejoin=false`.
32. **How can the service replay the Log after restart?** CM sends JoinLog with `maxLogPosition` = end of Log Recording and an IPC replay channel (stream 103); then near election end another JoinLog with Long.MAX_VALUE.
33. **How does ClusterTool query members?** Reads the Cluster mark file, publishes `ClusterMembersQuery{correlationId, extended}` on the CM stream (105), receives `ClusterMembersExtendedResponse` on the Service stream (104). It hardcodes extended=true.
34. **What are ClusterAction values and counter-only states?** SUSPEND, RESUME, SNAPSHOT, SHUTDOWN, ABORT, STANDBY_SNAPSHOT; the counter additionally holds INACTIVE and NEUTRAL.
35. **When is ClusterActionRequest.flags used?** Only for STANDBY_SNAPSHOT.
36. **What is the shutdown order?** Leader TerminationPosition(108) -> followers ServiceTerminationPosition(104) -> service onTerminate + ServiceAck(105) -> follower records position in RecordingLog, TerminationAck(108) -> leader terminates after all acks; service thread ends via `ClusterTerminationException`.
37. **Which message tells clients about a new leader?** `NewLeaderEvent{leadershipTermId, clusterSessionId, leaderMemberId, ingressEndpoints}` from the new leader's CM on the egress; `onNewLeader()` reconnects Ingress.
38. **How does the Log publication reach followers?** One MDC publication (control-mode=manual) with followers' log endpoints added as destinations; Archive records it on each member.
39. **Does the leader read its own Log?** No: the leader CM appends and acts immediately; followers' CMs read via `LogAdapter`; services always read through `BoundedLogAdapter` up to `commit-pos`.
40. **Why do the same message names (Challenge, ChallengeResponse, SessionMessageHeader) show up in several families?** They are the same SBE templates reused on different streams.
41. **Can I rely on the page field order for binary decoding?** No. Use the XML; the aergo implementation puts `clusterSessionId` first in SessionCloseRequest and NewLeaderEvent, contrary to the page order.
42. **Where is `SessionEvent.version` on the wire?** Page lists it; aergo's SessionEvent block length 32 contains no version field (its own comment says 36 bytes) - unresolved discrepancy (UNVERIFIED).

## Quick reference

| Item | Value |
|---|---|
| SBE header | 8 B: blockLength u16 @0, templateId u16 @2, schemaId u16 @4, version u16 @6 (OUTSIDE-SOURCE) |
| Cluster schema id / version | 111 / 8 (OUTSIDE-SOURCE: aergo); Archive schema 101 |
| Template ids known | SessionMessageHeader 1, SessionEvent 2, SessionConnectRequest 3, SessionCloseRequest 4, SessionKeepAlive 5, NewLeaderEvent 6, Challenge 7, ChallengeResponse 8 |
| Streams | Log 100, Ingress 101, Egress 102 (client-chosen), Replay 103, Service 104, ConsensusModule 105, Consensus 108 |
| Channels | Ingress `aeron:udp?endpoint=<ingress>`; Consensus `aeron:udp?endpoint=<consensus>\|term-length=64k`; Service/CM `aeron:ipc?term-length=128k`; Log = MDC manual control, tags, alias=log / log-cm; leader service uses `aeron-spy:` |
| Sample ports (member 0/1/2) | Archive 9001/9101/9201, Ingress 9002/9102/9202, Consensus 9003/9103/9203, Log 9004/9104/9204, Catchup 9005/9105/9205 |
| Intervals/limits | leader heartbeat/NewLeadershipTerm 200 ms; session timeout 10 s (`aeron.cluster.session.timeout`); max clients 10 |
| Versions seen | client protocol 768 (0.3.0); consensus protocolVersion 65536; appVersion 1; timeUnit MILLIS |
| EventCode | OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4 |
| CloseReason | CLIENT_ACTION, SERVICE_ACTION, TIMEOUT |
| ClusterAction | SUSPEND, RESUME, SNAPSHOT, SHUTDOWN, ABORT, STANDBY_SNAPSHOT (+ counter INACTIVE, NEUTRAL) |
| AdminRequestType / ResponseCode | SNAPSHOT / OK, ERROR, UNAUTHORISED_ACCESS |
| ClusterTimeUnit | MILLIS, MICROS, NANOS |
| JoinLog.role | 0 FOLLOWER, 1 CANDIDATE, 2 LEADER; maxLogPosition Long.MAX_VALUE = 9223372036854775807 |
| Egress sources | CM (SessionEvent, Challenge, NewLeaderEvent, AdminResponse); Clustered Service (SessionMessageHeader) |
| pendingBackupSessions Actions | CLIENT, BACKUP, HEARTBEAT |
| Dynamic join | removed in 1.41.0 |
