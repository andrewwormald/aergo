# Chapter 08 - Aeron Cluster: protocol messages (SBE), schema 111 v12 @1.47.0 (verified against official XML)

Truth used: `aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml` at tag **1.47.0** (schema `id=111`, `version=12`, `semanticVersion=5.4`, `byteOrder=littleEndian`), plus `aeron-cluster-mark-codecs.xml` (id 110, version 2) and `aeron-cluster-node-state-codecs.xml` (id 112, version 10), compared with **master** (1.55.0-SNAPSHOT; cluster schema **version 18**). All byte offsets in this chapter were recomputed by summing the XML field sizes in declaration order (no SBE-generated Java is in the source tree; it is generated at build time). Behaviour (who sends what, when) comes from `aeron-cluster/src/main/java/io/aeron/cluster/**` at 1.47.0 and from the Aeron Files message pages (which are based on 1.47.0). Logged payload samples are from the Aeron Files "follower offline" deep dive.

Provenance tags: `[official: path:line @tag]` code/schema evidence; `[wiki: Page#section]`; `[site: page]` only from the unofficial Aeron Files site (behaviour/log samples, no official contradiction); `[derived]` arithmetic from official facts (shown); `[master: ...]` how master differs from 1.47.0.

> Honesty note. The site pages list field names/types but not template ids, block lengths, enum values or the SBE header. Everything numeric below comes from the official XML, not from the site. The `aergo` Go client discrepancies (it was written from the site + a Java capture, not from the XML) are collected in the last section; they have **not** been tested against a live Java cluster.

---

## 1. What this chapter covers (message universe)

Aeron Cluster messages are SBE-encoded and defined in one XML schema. "Most are for messages, but some definitions are for the format within snapshots. Some messages are used on more than one stream, e.g. SessionMessageHeader." [site: messages index]

Messages are grouped by the **stream/channel family** they travel on:

| Family | Direction | Transport | Stream (default) |
|---|---|---|---|
| **Ingress** | client (`AeronCluster`) -> Consensus Module (leader; `SessionConnectRequest` may go to any member) | UDP to the member's *ingress endpoint* | 101 |
| **Egress** | leader (Consensus Module or Clustered Service) -> client | UDP to the client's own egress channel (given in `SessionConnectRequest`) | 102 (client chosen) |
| **Consensus** | Consensus Module <-> Consensus Module (plus `ClusterBackupAgent` and Cluster Standby) | UDP to the member's *consensus endpoint* | 108 |
| **Log** | leader CM appends -> followers' CMs + all Clustered Services (recorded by the Archive) | UDP MDC (multi-destination-cast, manual control) publication | 100 |
| **Consensus Module (CM)** | Clustered Service (and ClusterTool) -> CM | IPC | 105 |
| **Service** | CM -> Clustered Service (and -> ClusterTool) | IPC | 104 |
| **Snapshot (CM / service)** | formats inside snapshot recordings, not live wire messages | IPC recordings | 107 (CM) / 106 (service container) |
| **Deprecated** | `deprecated="12"` in the XML: ids 35, 70-74 (dynamic membership; see 5.8) | - | - |

[official: ConsensusModule.java:496,506,547; ClusteredServiceContainer.java:232,256,268,292; AeronCluster.java:1123,1158 @1.47.0]

### 1.1 Complete message list by family (from the site index, with official template ids)

- **Ingress**: SessionMessageHeader 1, SessionConnectRequest 3, SessionCloseRequest 4, SessionKeepAlive 5, ChallengeResponse 8, AdminRequest 26
- **Egress**: SessionMessageHeader 1, SessionEvent 2, NewLeaderEvent 6, Challenge 7, AdminResponse 27
- **Consensus**: CanvassPosition 50, RequestVote 51, Vote 52, NewLeadershipTerm 53, AppendPosition 54, CommitPosition 55, CatchupPosition 56, StopCatchup 57, TerminationPosition 75, TerminationAck 76, BackupQuery 77, BackupResponse 78, HeartbeatRequest 79, HeartbeatResponse 80, StandbySnapshot 81, plus Challenge 7 / ChallengeResponse 8 reused for the backup agent
- **Log**: SessionMessageHeader 1, TimerEvent 20, SessionOpenEvent 21, SessionCloseEvent 22, ClusterActionRequest 23, NewLeadershipTermEvent 24 (MembershipChangeEvent 25 is defined but legacy)
- **Consensus Module (service/tool -> CM)**: SessionMessageHeader 1, CloseSession 30, ScheduleTimer 31, CancelTimer 32, ServiceAck 33, ClusterMembersQuery 34 (RemoveMember 35, deprecated)
- **Service (CM -> service/tool)**: JoinLog 40, ClusterMembersResponse 41, ServiceTerminationPosition 42, ClusterMembersExtendedResponse 43, requestServiceAck 108 (spelled with a lower-case `r` in the XML; `RequestServiceAck` in Java)
- **Snapshot formats**: SnapshotMarker 100, ClientSession 102, ClusterSession 103, Timer 104, ConsensusModule 105, ClusterMembers 106, PendingMessageTracker 107
- **Deprecated** (`deprecated="12"`): RemoveMember 35, AddPassiveMember 70, ClusterMembersChange 71, SnapshotRecordingQuery 72, SnapshotRecordings 73, JoinCluster 74

Messages that appear on more than one stream:
- `SessionMessageHeader` (1): Ingress 101, Log 100, Egress 102, Consensus Module 105 (four streams).
- `Challenge` (7) / `ChallengeResponse` (8): Egress/Ingress for ordinary clients and **also on the Consensus stream** for `ClusterBackupAgent` (the backup agent uses the Consensus stream id 108 as its response stream).

---

## 2. SBE framing and encoding conventions

### 2.1 Message header (8 bytes, little endian)  [official: codecs.xml:8-15 @1.47.0]

Every message on every stream starts with this `messageHeader` composite (all `uint16`):

| Offset | Size | Field | Notes |
|---|---|---|---|
| 0 | 2 | `blockLength` | byte length of the fixed field block of the message root (excludes groups and var data) |
| 2 | 2 | `templateId` | message id (section 5) |
| 4 | 2 | `schemaId` | **111** for the Cluster schema |
| 6 | 2 | `version` | the **sender's** schema version (**12** at 1.47.0, **18** in master) |

Body starts at offset 8: the fixed block (`blockLength` bytes), then repeating groups, then variable-length data in declaration order. Decoders must use the header's `blockLength` (not their compiled-in constant) to find the groups/var data, so a sender with a larger block (newer schema) stays readable by an older decoder; fields with `sinceVersion` greater than the header `version` are absent and decode as their null value (optional fields) - this is exactly how version-gated fields such as `SessionEvent.version` (sinceVersion 6) work.

Other schema ids [official @1.47.0]: Cluster **111**; ClusterMarkFile **110** (v2); node state **112** (v10); Archive control protocol **101** (version 10 in the 1.47.0 tree, 14 in master; see Archive chapter). The mark and node-state schemas differ in the header only for node state (section 5.10).

Every Cluster message is one Aeron message (one fragment sequence). A session message is `8 B messageHeader + 24 B SessionMessageHeader block = 32 B` followed directly by the application payload in the same Aeron message (`AeronCluster.SESSION_HEADER_LENGTH = MessageHeaderEncoder.ENCODED_LENGTH + SessionMessageHeaderEncoder.BLOCK_LENGTH` = 32) [official: AeronCluster.java:56-57 @1.47.0].

### 2.2 Layout rules (what "wire order" means)

1. Fixed fields are laid out **in XML declaration order, packed, no padding** (not in `id` order). All fields are naturally sized, little-endian.
2. SBE requires `fields`, then `groups`, then `data` in the XML; the wire follows the same order.
3. Ids can be non-contiguous: `SessionOpenEvent` has field ids 1,2,3,4,**6** (5 unused); `HeartbeatRequest` ids 1,2,**4,5** (3 unused); `BackupResponse.memberId` is id **17** declared right after `leaderMemberId` (id 8), so it sits at offset 56, not last by id. In master `SessionEvent.leaderHeartbeatTimeoutNs` is id 8 declared before `detail` (id 7) and `BackupQuery.logPosition` is id 6 declared before `responseChannel` (id 4).
4. **Wire order == XML order == the site's page order for every message.** The earlier claim that the wire order of `SessionCloseRequest`, `NewLeaderEvent` and `Challenge` differs from the pages is wrong; it described layouts of the aergo Go client (section 8). Use the offsets in section 5.

### 2.3 Primitive types  [official: codecs.xml:8-30,74-80 @1.47.0]

| XML type | Wire | Notes |
|---|---|---|
| `int64` / `time_t` | 8 | `time_t` = int64 "Epoch time since 1 Jan 1970 UTC" in the **cluster time unit** (MILLIS by default; the unit is carried in `NewLeadershipTermEvent.timeUnit` and `SnapshotMarker.timeUnit`) |
| `int32` | 4 | |
| `uint8` | 1 | only `AppendPosition.flags` |
| `version_t` | int32 | optional, nullValue **0**, minValue 1, maxValue **16777215** (0xFFFFFF); semantic version, see 2.6 |
| `capacity_t` | int32 | optional, nullValue 0 |
| every enum (`BooleanType`, `EventCode`, ...) | **int32** (4 bytes) | all enums use `encodingType="int32"` |
| `BooleanType` | int32 | FALSE = 0, TRUE = 1 (so "boolean" fields take **4 bytes**) |
| `varAsciiEncoding` | `uint32 length` + `length` ASCII bytes | no terminator; `maxValue` 1073741824 |
| `varDataEncoding` | `uint32 length` + `length` raw bytes | same max |
| `groupSizeEncoding` | `uint16 blockLength` + `uint16 numInGroup` (4 bytes) | per-entry fixed block length and count |

A var-data element therefore costs `4 + len` bytes; an empty string/byte[] is 4 zero bytes. Total frame size = `8 + blockLength + Σ groups + Σ (4 + len)`.

**Groups with var data inside** (`ClusterMembersExtendedResponse` active/passive members, `StandbySnapshot.snapshots`): the group header's `blockLength` is the *fixed* part of one entry only (28 or 44); each entry is then followed by its own var-data fields, so entries are variable length and must be walked sequentially.

Special values seen in logs: `-1` = null leadership term / recording id / log position (`NULL_VALUE`); `Long.MAX_VALUE = 9223372036854775807` = "no stop position" in `JoinLog.maxLogPosition`; `0` = null for `version_t`/`capacity_t`.

### 2.4 Enums and sets (schema 111 v12 @1.47.0; all int32)  [official: codecs.xml:28-70]

| Enum | Values |
|---|---|
| `BooleanType` | FALSE 0, TRUE 1 |
| `EventCode` | OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4 |
| `CloseReason` | CLIENT_ACTION 0, SERVICE_ACTION 1, TIMEOUT 2 |
| `ClusterAction` (wire) | SUSPEND 0, RESUME 1, SNAPSHOT 2 - **only these three** |
| `SnapshotMark` | BEGIN 0, SECTION 1, END 2 |
| `ChangeType` | JOIN 0, QUIT 1 |
| `ClusterTimeUnit` | MILLIS 0, MICROS 1, NANOS 2 |
| `AdminRequestType` | SNAPSHOT 0 (the only value) |
| `AdminResponseCode` | OK 0, ERROR 1, UNAUTHORISED_ACCESS 2 |

There are no SBE `set` types in the cluster schema. Master adds no enum values (only the `position_t` type, section 6).

**ClusterAction vs the control toggle.** The names SHUTDOWN, ABORT, STANDBY_SNAPSHOT, INACTIVE and NEUTRAL are **not** `ClusterAction` values. They are values of the `ClusterControl.ToggleState` *counter* set by ClusterTool:

| `ClusterControl.ToggleState` (counter) | Code | What the leader CM does |
|---|---|---|
| INACTIVE | 0 | not accepting new actions |
| NEUTRAL | 1 | ready to accept a new action |
| SUSPEND | 2 | appends `ClusterActionRequest{SUSPEND, flags 0}`, state -> SUSPENDED |
| RESUME | 3 | appends `ClusterActionRequest{RESUME}` |
| SNAPSHOT | 4 | appends `ClusterActionRequest{SNAPSHOT, flags 0}`, state -> SNAPSHOT |
| SHUTDOWN | 5 | appends `ClusterActionRequest{SNAPSHOT, flags 0}`, then terminates (sends `TerminationPosition`) |
| ABORT | 6 | **no** ClusterActionRequest: sends `TerminationPosition` + `ServiceTerminationPosition`, state -> TERMINATING |
| STANDBY_SNAPSHOT | 7 | appends `ClusterActionRequest{SNAPSHOT, flags = 1}` and resets the toggle |

[official: ClusterControl.java:43-83; ConsensusModuleAgent.java:2420-2490; ConsensusModule.java:88,93 @1.47.0]. `flags` is `CLUSTER_ACTION_FLAGS_DEFAULT = 0` / `CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT = 1`. `ConsensusModule.State` codes (counter, not on the wire): INIT 0, ACTIVE 1, SUSPENDED 2, SNAPSHOT 3, QUITTING 4, TERMINATING 5, CLOSED 6. `JoinLog.role` (plain int32, not an enum in the XML): `Cluster.Role` FOLLOWER 0, CANDIDATE 1, LEADER 2 [official: service/Cluster.java:51-66].

### 2.5 Flag constants carried in plain integer fields

| Field | Values |
|---|---|
| `AppendPosition.flags` (uint8, sinceVersion 8) | `APPEND_POSITION_FLAG_NONE = 0`, `APPEND_POSITION_FLAG_CATCHUP = 1` (follower is in FOLLOWER_CATCHUP) [official: ConsensusModuleAgent.java:73-74]; the decoder maps the null value (sent by a pre-v8 peer, `AppendPositionDecoder.flagsNullValue()`) to NONE (ConsensusAdapter.java:164-168) |
| `ClusterActionRequest.flags` (int32, optional, sinceVersion 11) | 0 default, 1 standby snapshot |

### 2.6 The three (four) version numbers - do not confuse them

`SemanticVersion.compose(major, minor, patch) = (major << 16) | (minor << 8) | patch` (Agrona; the source is not in the Aeron tree, the formula is confirmed by the constants below: 0.3.0 -> 768, 1.0.0 -> 65536 and by `version_t` max 0xFFFFFF = 255.255.255 in 3 bytes) [derived].

| # | Where | What | Value |
|---|---|---|---|
| 1 | SBE header `version` (u16) | sender's schema version | 12 at 1.47.0 / 18 master |
| 2 | `SessionConnectRequest.version`, `SessionEvent.version`, `BackupQuery.version` | **client protocol version** `AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION = compose(0,3,0)` | `(0<<16)\|(3<<8)\|0 = 768` (0x000300); logs show `version=768` [official: AeronCluster.java:1047-1067] |
| 3 | `CanvassPosition.protocolVersion`, `RequestVote.protocolVersion` (sinceVersion 9) | **consensus protocol version** `ConsensusModule.Configuration.PROTOCOL_SEMANTIC_VERSION = compose(1,0,0)` | `1<<16 = 65536` (0x010000) [official: ConsensusModule.java:343-363] |
| 4 | `NewLeadershipTerm.appVersion`, `NewLeadershipTermEvent.appVersion`, `SnapshotMarker.appVersion` | **user application version** (`ConsensusModule.Context.appVersion` / `ClusteredServiceContainer.Context.appVersion`) | default `compose(0,0,1) = 1` [official: ConsensusModule.java:1470; ClusteredServiceContainer.java:723] |

Correction: the site's Consensus page describes `NewLeadershipTerm.appVersion` as "consensus module version"; it is the user **application** version like in `NewLeadershipTermEvent` (the observed `appVersion=1` is the default 0.0.1). The consensus protocol version is only in `CanvassPosition`/`RequestVote`. Archive logs showing `version=68352` (0x010B00 = 1.11.0) are the Archive protocol, not Cluster.

Receivers of `SessionConnectRequest`/`BackupQuery`/`StandbySnapshot` check `SemanticVersion.major(version) == AeronCluster.Configuration.PROTOCOL_MAJOR_VERSION` and otherwise reject with `SessionEvent{ERROR}` whose detail starts `"invalid client version <v>, cluster=<v>"` (`SESSION_INVALID_VERSION_MSG`) [official: ConsensusModule.java:521; ConsensusModuleAgent.java:674-676,1162-1169,1245-1252 @1.47.0].

---

## 3. Stream ids, channels, endpoints, ports

**What this is.** Every family above travels on its own Aeron stream. The defaults are code constants (system properties override them); the Aeron Files diagram only shows the numbers, so the family mapping was derived from the SVG group ids and is confirmed by the code constants and by the "Sending X on stream N" lines in the deep dive.

### 3.1 Streams per family (defaults @1.47.0)

| Stream | Family / purpose | Property | Default channel | Publisher -> subscriber |
|---|---|---|---|---|
| **100** | **Log** | `aeron.cluster.log.stream.id` | `aeron:udp?term-length=64m` (`aeron.cluster.log.channel`) | leader CM -> followers' CMs + services; Archive records it on each member |
| **101** | **Ingress** | `aeron.cluster.ingress.stream.id` | none (`aeron.cluster.ingress.channel` default `null`; the CM's `ingressChannel` must be set or `conclude()` throws) | client `AeronCluster` -> member CM `IngressAdapter` |
| **102** | **Egress** | `aeron.cluster.egress.stream.id` (client) | none (`aeron.cluster.egress.channel` default `null`) | CM / `ClusteredServiceAgent` -> client; the id is whatever the client puts in `SessionConnectRequest.responseStreamId` |
| **103** | Replay (Log replay into services/CM) | `aeron.cluster.replay.stream.id` | `aeron:ipc` (`aeron.cluster.replay.channel`) | Archive -> CM / service when replaying the Log recording |
| **104** | **Service** (CM -> service, also ClusterTool replies) | `aeron.cluster.service.stream.id` | `aeron:ipc?term-length=128k` (`aeron.cluster.control.channel`) | CM `ServiceProxy` -> `ClusteredServiceAgent` `ServiceAdapter`; ClusterTool subscribes here for `ClusterMembers*Response` |
| **105** | **Consensus Module** (service/tool -> CM) | `aeron.cluster.consensus.module.stream.id` | `aeron:ipc?term-length=128k` | `ConsensusModuleProxy` -> CM `ConsensusModuleAdapter` |
| **106** | Snapshot (service container) | `aeron.cluster.snapshot.stream.id` | `aeron:ipc?alias=snapshot` (`aeron.cluster.snapshot.channel`) | service writes its snapshot via the Archive |
| **107** | Snapshot (CM constant `SNAPSHOT_STREAM_ID_DEFAULT`) | same property | `aeron:ipc?alias=snapshot` | CM writes its snapshot via the Archive |
| **108** | **Consensus** | `aeron.cluster.consensus.stream.id` | `aeron:udp?term-length=64k` (`aeron.cluster.consensus.channel`) | member CM -> member CM (full mesh `consensus<sender>-<receiver>`), plus `ClusterBackupAgent` / Standby |
| 10 / 20 / 30 | Archive control request / response / recording events | Archive chapter | - | CM <-> Archive |

[official: ConsensusModule.java:459-579; ClusteredServiceContainer.java:214-292; AeronCluster.java:1105-1158 @1.47.0]. Other cluster channel defaults: `aeron.cluster.follower.catchup.channel` default `aeron:udp`; `aeron.cluster.leader.archive.control.channel` default `aeron:udp?term-length=64k`; `aeron.cluster.replication.channel` has no default (null). Properties are read as **Java system properties** by the Java components; the cluster has no environment-variable convention.

### 3.2 Channels as observed in the 3-node localhost deep dive  [site: deep-dives/follower-offline]

| Stream | Observed channel |
|---|---|
| 101 | `aeron:udp?endpoint=localhost:9102` (member 1's ingress endpoint; `localhost:9202` for member 2) |
| 102 | `aeron:udp?endpoint=localhost:63921` (client's ephemeral egress endpoint; e.g. `localhost:62880` for another client) |
| 108 | `aeron:udp?endpoint=localhost:9003\|term-length=64k` (the *target* member's consensus endpoint) |
| 100 | leader publication: `aeron:udp?term-id=0\|term-length=2m\|tags=67,66\|term-offset=0\|control-mode=manual\|ssc=false\|init-term-id=0\|alias=log` (MDC manual control; later terms: `term-length=2097152\|tags=68,67\|mtu=1408\|term-offset=2848\|...`); follower subscription: `aeron:udp?tags=66,67\|control-mode=manual\|session-id=464720373\|alias=log-cm\|group=true\|rejoin=false`; the leader's *own* service uses a spy: `aeron-spy:aeron:udp?tags=67\|session-id=464720373\|alias=log` |
| 104 / 105 | `aeron:ipc?term-length=128k` |
| 103 | `aeron:ipc?session-id=...` (JoinLog for log replay) |

(The `term-length=2m` there is that run's configured `aeron.cluster.log.channel`; the library default is 64m.) `ClusterMembersExtendedResponse` is logged "on stream 104" and `ServiceAck` "on stream 105", confirming the family mapping.

### 3.3 Member endpoints and the members string

Each Consensus Module is configured with 5 endpoints per member: `aeron.cluster.members` (system property) is `id,ingress,consensus,log,catchup,archive` per member, members separated by `|`; a 6-field entry is the minimum, up to 8 fields when the two optional response endpoints are supplied. [official: ConsensusModule.java:440 @1.47.0; canonical fact]

```
0,ingress:port,consensus:port,log:port,catchup:port,archive:port|1,ingress:port,consensus:port,log:port,catchup:port,archive:port|...
```

- **Ingress** - port a member listens on for client connections (`SessionConnectRequest` to any member; followers answer with a REDIRECT `SessionEvent`).
- **Consensus** - port a member listens on for Consensus messages (stream 108) from the other members.
- **Log** - port a follower listens on for live Log updates from the leader; added manually as a *destination* of the MDC Log subscription when the follower is ready.
- **Catchup** - port a follower listens on to receive catchup replay of the leader's Log inside the current term (second destination of its Log subscription); sent to the leader in `CatchupPosition.catchupEndpoint`.
- **Archive** - port of the Archive's UDP control request channel (the Archive also has an IPC control channel); used for Archive-to-Archive replication of missing Log entries from earlier terms.

Quorum for these members is `(n >> 1) + 1`.

**Ports are not defaulted in the library.** The core library has NO default ports, members string, ingress channel or egress channel. The commonly seen `9000 + 100*memberId + offset` scheme is **sample code only** (`aeron-samples/.../cluster/ClusterConfig.java`: `PORT_BASE 9000`, `PORTS_PER_NODE 100`, offsets archive-control 1, client-facing/ingress 2, member-facing/consensus 3, log 4, transfer/catchup 5, [log-control 6, unused in the members string]; `port = portBase + nodeId*100 + offset`) [official: ClusterConfig.java:45-70,515 @1.47.0]. It reproduces the site's sample ports:

| Member | Archive | Ingress | Consensus | Log | Catchup |
|---|---|---|---|---|---|
| 0 | 9001 | 9002 | 9003 | 9004 | 9005 |
| 1 | 9101 | 9102 | 9103 | 9104 | 9105 |
| 2 | 9201 | 9202 | 9203 | 9204 | 9205 |

Example string: `0,localhost:9002,localhost:9003,localhost:9004,localhost:9005,localhost:9001|1,localhost:9102,...|2,localhost:9202,...`. Channels can be on different networks (public NIC for ingress, private for the rest). The member list in `SessionEvent.detail` (REDIRECT / OK) and `NewLeaderEvent.ingressEndpoints` uses the *client* form `0=localhost:9002,1=localhost:9102,2=localhost:9202` (leader first in OK; for a REDIRECT the CM lists endpoints so the client can find the leader) - this is also the format of the client property `aeron.cluster.ingress.endpoints`.

### 3.4 Where these appear in the overview diagram

Each node has a Clustered Service, a Consensus Module, an Archive and a media driver (`cnc.dat`). IPC buffers: `cons-module` (stream 105) and `service` (stream 104) between CM and service; `control-request`/`control-response` between CM and Archive. UDP: `consensusA-B` pubs/subs (108, full mesh), one `log` MDC publication on the leader and a `log` subscription on each follower (100), `ingressA/B` and `egressA/B` per client (101/102). Followers temporarily create an ingress and an egress buffer to send a REDIRECT, then tear them down. Media driver agents: Conductor, Receiver, Sender. [site: messages/ingress, detailed-overview]

---

## 4. Index of senders, receivers and handlers

Handlers are Java classes at 1.47.0 (`io.aeron.cluster`). "Tool" = ClusterTool / `ClusterToolOperator`.

| Id | Message | Stream | Sender -> receiver | Handler on receipt |
|---|---|---|---|---|
| 1 | SessionMessageHeader | 101 | client -> leader CM | `IngressAdapter` -> `ConsensusModuleAgent.onIngressMessage()` |
| 1 | SessionMessageHeader | 100 | leader CM (`LogPublisher.appendMessage`) -> follower CMs, all services | CM `LogAdapter` -> `onReplaySessionMessage()`; service `BoundedLogAdapter` -> `onSessionMessage()` |
| 1 | SessionMessageHeader | 102 | leader's `ClusteredServiceAgent` -> client | `AeronCluster.pollEgress()` -> `EgressListener.onMessage` |
| 1 | SessionMessageHeader | 105 | Clustered Service -> CM | `ConsensusModuleAdapter` -> appended to the Log |
| 2 | SessionEvent | 102 | leader/follower CM -> client (also `ClusterBackupAgent`) | `pollEgress()` -> `EgressListener.onSessionEvent` |
| 3 | SessionConnectRequest | 101 | client -> any CM | `IngressAdapter` -> `onSessionConnect()` |
| 4 / 5 | SessionCloseRequest / SessionKeepAlive | 101 | client -> leader CM | `IngressAdapter` |
| 6 | NewLeaderEvent | 102 | new leader CM -> client | `pollEgress()` -> `onNewLeader()` |
| 7 | Challenge | 102 / 108 | leader CM -> client / `ClusterBackupAgent` | `AsyncConnect` (client) / `ClusterBackupAgent` |
| 8 | ChallengeResponse | 101 / 108 | client / `ClusterBackupAgent` -> CM | `IngressAdapter` / `ConsensusAdapter` |
| 26 / 27 | AdminRequest / AdminResponse | 101 / 102 | client -> leader CM / leader CM -> client | `onAdminRequest()` / `EgressListener.onAdminResponse` |
| 20-24 | TimerEvent, SessionOpenEvent, SessionCloseEvent, ClusterActionRequest, NewLeadershipTermEvent | 100 | leader CM -> followers/services | `onReplayTimerEvent()`, `onReplaySessionOpen()`, `onReplaySessionClose()`, `onReplayClusterAction()`, `onReplayNewLeadershipTermEvent()` (CM); `onTimerEvent()`, `onSessionOpen()`, `onSessionClose()`, `onServiceAction()`, `onNewLeadershipTermEvent()` (service) |
| 50 / 51 / 52 | CanvassPosition / RequestVote / Vote | 108 | member -> all / candidate -> all / voter -> candidate | `ConsensusAdapter` -> `Election.onCanvassPosition()/onRequestVote()/onVote()` |
| 53 | NewLeadershipTerm | 108 | leader -> follower(s) | `ConsensusModuleAgent` / `Election.onNewLeadershipTerm()` |
| 54 / 55 | AppendPosition / CommitPosition | 108 | follower -> leader / leader -> followers | stored against member, commit calc / follower sets `commit-pos` counter |
| 56 / 57 | CatchupPosition / StopCatchup | 108 | follower -> leader / leader -> follower | leader asks Archive to replay / follower removes catchup destination |
| 75 / 76 | TerminationPosition / TerminationAck | 108 | leader -> followers / follower -> leader | sets `terminationPosition` / leader counts acks |
| 77 / 78 | BackupQuery / BackupResponse | 108 (response on `responseStreamId`) | `ClusterBackupAgent` -> random CM / CM -> backup agent | `onBackupQuery()` / `ClusterBackupAgent` |
| 79 / 80 | HeartbeatRequest / HeartbeatResponse | 108 | Standby -> CM / CM -> Standby | `onHeartbeatRequest()` (CM); no OSS receiver of the response |
| 81 | StandbySnapshot | 108 | Standby tooling -> CM | `onStandbySnapshot()`, appends to the recording log (needs `aeron.cluster.accept.standby.snapshots`) |
| 30-33 | CloseSession, ScheduleTimer, CancelTimer, ServiceAck | 105 | Clustered Service -> CM | `onServiceCloseSession()`, `onScheduleTimer()`, `onCancelTimer()`, `onServiceAck()` |
| 34 | ClusterMembersQuery | 105 | Tool -> CM | `onClusterMembersQuery()` |
| 40 / 42 / 108 | JoinLog / ServiceTerminationPosition / requestServiceAck | 104 | CM -> Clustered Service | `onJoinLog()`, `onServiceTerminationPosition()`, `onRequestServiceAck()` |
| 41 / 43 | ClusterMembersResponse / ClusterMembersExtendedResponse | 104 | CM -> Tool | `ClusterControlAdapter` |

`ClusterSession.Action` (the kind of pending session the CM tracks in `pendingBackupSessions`): `CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT` [official: ClusterSession.java:46 @1.47.0].
