# Chapter 08 - Aeron Cluster: protocol messages (SBE), schema 111 v12 @1.47.0 (verified against official XML)

Truth used: `aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml` at tag **1.47.0** (schema `id=111`, `version=12`, `semanticVersion=5.4`, `byteOrder=littleEndian`), plus `aeron-cluster-mark-codecs.xml` (id 110, version 2) and `aeron-cluster-node-state-codecs.xml` (id 112, version 10), compared with **master** (1.55.0-SNAPSHOT; cluster schema **version 18**). All byte offsets in this chapter were recomputed by summing the XML field sizes in declaration order (generated Java codecs are built from the XML). Behaviour (who sends what, when) comes from `aeron-cluster/src/main/java/io/aeron/cluster/**` at 1.47.0 and from the Aeron Files message pages (which are based on 1.47.0). Logged payload samples are from the Aeron Files "follower offline" deep dive.

Provenance tags: `[official: path:line @tag]` code/schema evidence; `[wiki: Page#section]`; `[site: page]` only from the unofficial Aeron Files site (behaviour/log samples, no official contradiction); `[derived]` arithmetic from official facts (shown); `[master: ...]` how master differs from 1.47.0.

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
| **Deprecated** | `deprecated="12"` in the XML: ids 35, 70-74 (dynamic membership; see §11) | - | - |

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

Other schema ids [official @1.47.0]: Cluster **111**; ClusterMarkFile **110** (v2); node state **112** (v10); Archive control protocol **101** (version 10 in the 1.47.0 tree, 14 in master; see Archive chapter). The mark and node-state schemas differ in the header only for node state (see chapter 05).

Every Cluster message is one Aeron message (one fragment sequence). A session message is `8 B messageHeader + 24 B SessionMessageHeader block = 32 B` followed directly by the application payload in the same Aeron message (`AeronCluster.SESSION_HEADER_LENGTH = MessageHeaderEncoder.ENCODED_LENGTH + SessionMessageHeaderEncoder.BLOCK_LENGTH` = 32) [official: AeronCluster.java:56-57 @1.47.0].

### 2.2 Layout rules (what "wire order" means)

1. Fixed fields are laid out **in XML declaration order, packed, no padding** (not in `id` order). All fields are naturally sized, little-endian.
2. SBE requires `fields`, then `groups`, then `data` in the XML; the wire follows the same order.
3. Ids can be non-contiguous: `SessionOpenEvent` has field ids 1,2,3,4,**6** (5 unused); `HeartbeatRequest` ids 1,2,**4,5** (3 unused); `BackupResponse.memberId` is id **17** declared right after `leaderMemberId` (id 8), so it sits at offset 56, not last by id. In master `SessionEvent.leaderHeartbeatTimeoutNs` is id 8 declared before `detail` (id 7) and `BackupQuery.logPosition` is id 6 declared before `responseChannel` (id 4).
4. The XML defines the fixed offsets. Use the layout for the sending schema version and its acting block length.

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

`NewLeadershipTerm.appVersion` carries the user application version, as do the log term event and snapshot marker. Consensus protocol version is carried separately in CanvassPosition and RequestVote.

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

Each member entry supplies five required endpoints: `aeron.cluster.members` (system property) is `id,ingress,consensus,log,catchup,archive` per member, members separated by `|`; a 6-field entry is the minimum, up to 8 fields when the two optional response endpoints are supplied. [official: ConsensusModule.java:440 @1.47.0; canonical fact]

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

Example: the member endpoints list in a REDIRECT’s SessionEvent.detail and in NewLeaderEvent.ingressEndpoints uses the client format `0=localhost:9002,1=localhost:9102,2=localhost:9202`. Use the advertised leader member id to look up the endpoint. A successful connection OK has empty detail.

### 3.4 Where these appear in the overview diagram

Each node has a Clustered Service, a Consensus Module, an Archive and a media driver (`cnc.dat`). IPC buffers: `cons-module` (stream 105) and `service` (stream 104) between CM and service; `control-request`/`control-response` between CM and Archive. UDP: `consensusA-B` pubs/subs (108, full mesh), one `log` MDC publication on the leader and a `log` subscription on each follower (100), client ingress publications and node-level ingress subscriptions (101), with egress publications for client responses (102). A follower receiving SessionConnectRequest creates a temporary response publication to send REDIRECT and closes it afterward. Media driver agents: Conductor, Receiver, Sender. [site: messages/ingress, detailed-overview]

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
| 77 / 78 | BackupQuery / BackupResponse | 108 (response on `responseStreamId`) | `ClusterBackupAgent` -> one CM from its shuffled endpoint list / CM -> backup agent | `onBackupQuery()` / `ClusterBackupAgent` |
| 79 / 80 | HeartbeatRequest / HeartbeatResponse | 108 | Standby -> CM / CM -> Standby | `onHeartbeatRequest()` (CM); no OSS receiver of the response |
| 81 | StandbySnapshot | 108 | Standby tooling -> CM | `onStandbySnapshot()`, appends to the recording log (needs `aeron.cluster.accept.standby.snapshots`) |
| 30-33 | CloseSession, ScheduleTimer, CancelTimer, ServiceAck | 105 | Clustered Service -> CM | `onServiceCloseSession()`, `onScheduleTimer()`, `onCancelTimer()`, `onServiceAck()` |
| 34 | ClusterMembersQuery | 105 | Tool -> CM | `onClusterMembersQuery()` |
| 40 / 42 / 108 | JoinLog / ServiceTerminationPosition / requestServiceAck | 104 | CM -> Clustered Service | `onJoinLog()`, `onServiceTerminationPosition()`, `onRequestServiceAck()` |
| 41 / 43 | ClusterMembersResponse / ClusterMembersExtendedResponse | 104 | CM -> Tool | `ClusterControlAdapter` |

`ClusterSession.Action` (the kind of pending session the CM tracks in `pendingBackupSessions`): `CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT` [official: ClusterSession.java:46 @1.47.0].

## 5. Ingress messages (stream 101, client -> Consensus Module)

**What this is.** Clients use the `AeronCluster` API object ([AeronCluster.java](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java)) to send Ingress messages and handle some Egress responses. Ingress goes to a Consensus Module. All ingress must go to the **leader**, except the first message `SessionConnectRequest`, which can go to *any* member: followers reply with a `SessionEvent` REDIRECT (this is how clients discover the leader). A follower can forward an ingress ChallengeResponse over consensus. In 1.47.0 the consensus handler looks up pending backup sessions; ordinary client authentication completes over ingress to the leader. When a client connects to a follower, the follower creates a response publication to send the redirect and closes that publication after the response. All are received by the CM's `IngressAdapter`. [src: messages/ingress]

Authentication: if configured, credentials in `SessionConnectRequest` are authenticated; the CM may return a `Challenge` (Egress), answered by the client with `ChallengeResponse`. A successful connect returns an OK `SessionEvent` carrying `clusterSessionId`, which `AeronCluster` automatically includes in every subsequent Ingress message.

### 5.1 SessionMessageHeader (Ingress)  - template id 1

[official: aeron-cluster-codecs.xml, template 1 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 1 | `SessionMessageHeader` | 24 | `0:leadershipTermId` int64, `8:clusterSessionId` int64, `16:timestamp` time_t | — |

Envelope for application messages. The CM does not read the payload; it just appends it to the Log. Sent from [`AeronCluster.offer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L408) and [`AeronCluster.tryClaim()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L387), which wrap the caller's message with this header. Received by the `IngressAdapter`.

| Offset (DERIVED) | Size | Field | Type | Meaning |
|---|---|---|---|---|
| 0 | 8 | `leadershipTermId` | long | the leadership term the client thinks is current (from `SessionEvent` on connect, or `NewLeaderEvent` after an election). **If it does not match the CM's current leadership term, the message is dropped.** |
| 8 | 8 | `clusterSessionId` | long | identifies the session |
| 16 | 8 | `timestamp` | long | **not set by client on Ingress** (cluster clock units). Set by the CM from the cluster clock (time the Ingress message was received) when it appends to the Log. |

Fixed block length 24. Application payload follows the 32-byte (8 header + 24) prefix.

### 5.2 SessionConnectRequest - template id 3

[official: aeron-cluster-codecs.xml, template 3 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 3 | `SessionConnectRequest` | 16 | `0:correlationId` int64, `8:responseStreamId` int32, `12:version` version_t (v2+) optional | `responseChannel` ASCII; `encodedCredentials` bytes |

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

[official: aeron-cluster-codecs.xml, template 4 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 4 | `SessionCloseRequest` | 16 | `0:leadershipTermId` int64, `8:clusterSessionId` int64 | — |

Sent by `AeronCluster.close()` ([L258](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L258)), explicit or via `AutoCloseable`. Cleanly closes the session, cleaning resources in the CMs and Clustered Services.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |

### 5.4 SessionKeepAlive - template id 5

[official: aeron-cluster-codecs.xml, template 5 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 5 | `SessionKeepAlive` | 16 | `0:leadershipTermId` int64, `8:clusterSessionId` int64 | — |

Sent by [`AeronCluster.sendKeepAlive()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L436); the client must call it periodically if not otherwise sending Ingress messages, to stop the session timing out (**`aeron.cluster.session.timeout=10s`**).

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |

### 5.5 ChallengeResponse (Ingress) - template id 8

[official: aeron-cluster-codecs.xml, template 8 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 8 | `ChallengeResponse` | 16 | `0:correlationId` int64, `8:clusterSessionId` int64 | `encodedCredentials` bytes |

Sent automatically inside `AeronCluster` in reply to a `Challenge`, when authentication is configured.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | to be returned in the `SessionEvent` response |
| `clusterSessionId` | long | identifies the session |
| `encodedCredentials` | byte[] | the response data for the challenge |

NOTE: `ClusterBackupAgent` is another cluster client that connects to the CM and can be challenged, but it uses the **Consensus** streamId (see Challenge / ChallengeResponse in section 7).

### 5.6 AdminRequest

[official: aeron-cluster-codecs.xml, template 26 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 26 | `AdminRequest` | 28 | `0:leadershipTermId` int64, `8:clusterSessionId` int64, `16:correlationId` int64, `24:requestType` AdminRequestType | `payload` bytes |

Generic admin request with currently **one request type: snapshot the cluster**. Sent by [`AeronCluster.sendAdminRequestToTakeASnapshot()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L483). Response = `AdminResponse`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |
| `correlationId` | long | to be returned in the response |
| `requestType` | AdminRequestType | enum with only one value: `SNAPSHOT` |
| `payload` | byte[] | optional, empty for SNAPSHOT |

Handler: `ConsensusModuleAgent.onAdminRequest()` ([L715](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L715)), which also sends the response. The handler acknowledges request acceptance. Execution proceeds via a `ClusterActionRequest(SNAPSHOT)` appended to the Log (section 8.5).

---

## 6. Egress messages (stream 102, leader -> client)

Egress is the endpoint and stream supplied by the client in SessionConnectRequest. The leader sends session and application responses there. A follower can send a redirect during connection. The CM owns session/admin/election events, and the leader’s service owns application responses.

### 6.1 SessionMessageHeader (Egress) - template id 1

[official: aeron-cluster-codecs.xml, template 1 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 1 | `SessionMessageHeader` | 24 | `0:leadershipTermId` int64, `8:clusterSessionId` int64, `16:timestamp` time_t | — |

Same struct as Ingress but in the opposite direction: an application-level response from the leader's Clustered Service. Sent when the leader's Clustered Service calls `ClientSession.offer()` ([L85](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClientSession.java#L85)) or `tryClaim()` ([L133](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClientSession.java#L133)); the call is routed through `ClusteredServiceAgent`, which checks whether it is the leader.

- **Followers fake the send**: when a follower Clustered Service attempts the same Egress publish, the publishing is faked so the service thinks it succeeded and the client does not get duplicate responses.
- A Clustered Service should only publish when responding to a Log message (origins: Ingress, fired timers, messages the service published back). Every Log message carries a `timestamp` (time appended to the Log). `ClusteredServiceAgent` automatically sets the Egress header `timestamp` to that same timestamp, so all responses to one Log message carry the same timestamp ("as though time stood still while it was being processed").

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |
| `timestamp` | long | timestamp of the current Log message (cluster clock units) |

Received in `AeronCluster` when the app calls [`pollEgress()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L543); it hands the message to the [`EgressListener`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L736) (the interface the client implements). Logged: `Sending SessionMessageHeader on stream 102, channel aeron:udp?endpoint=localhost:62880`, `payload: leadershipTermId=0|clusterSessionId=2|timestamp=1737306780493`, sent from `ClusteredServiceAgent.offer` [src: deep-dives].

### 6.2 SessionEvent - template id 2

The client protocol version is optional since schema v6 and sits at fixed offset 32. Follow the acting block length to locate detail.

[official: aeron-cluster-codecs.xml, template 2 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 2 | `SessionEvent` | 36 | `0:clusterSessionId` int64, `8:correlationId` int64, `16:leadershipTermId` int64, `24:leaderMemberId` int32, `28:code` EventCode, `32:version` version_t (v6+) optional | `detail` ASCII |

SessionEvent carries OK, ERROR, REDIRECT, AUTHENTICATION_REJECTED or CLOSED. A follower sends REDIRECT during discovery. The leader can send the other events during session admission or shutdown. The egress publisher uses the request’s correlation id where applicable.

EventCode values are defined in the schema.

| Code | Value | Meaning |
|---|---|---|
| OK | 0 | successful response to `SessionConnectRequest` |
| ERROR | 1 | failure to connect: version in `SessionConnectRequest` not compatible with cluster's version, or too many clients connected (**default 10**, [ConsensusModule.java#L1083](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModule.java#L1083); `aeron.cluster.max.sessions`) |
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

The fixed block consists of correlation id and cluster session id. Its 16-byte block is followed by encoded challenge bytes.

[official: aeron-cluster-codecs.xml, template 7 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 7 | `Challenge` | 16 | `0:correlationId` int64, `8:clusterSessionId` int64 | `encodedChallenge` bytes |

Authentication challenge from the leader CM to a connecting client. The `Authenticator` can challenge the client, which must reply with `ChallengeResponse`. Sent by [`EgressPublisher.sendChallenge()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/EgressPublisher.java#L76), reachable from the Authenticator via [`ClusterSessionProxy.challenge()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterSessionProxy.java#L47). Received in the `AsyncConnect` object (used to build `AeronCluster`) when it [polls the Egress while connecting](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L2210). `ClusterBackupAgent` can also handle it.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | from the client's last Ingress message |
| `clusterSessionId` | long | created by the CM for this session |
| `encodedChallenge` | byte[] | the challenge (page comment says "the challenge response" - it is the challenge data) |

### 6.4 NewLeaderEvent - template id 6

[official: aeron-cluster-codecs.xml, template 6 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 6 | `NewLeaderEvent` | 20 | `0:leadershipTermId` int64, `8:clusterSessionId` int64, `16:leaderMemberId` int32 | `ingressEndpoints` ASCII |

Sent by the leader CM at the **end of an Election** to tell the client there is a new leader; the client uses it to switch its Ingress connection. Mechanism: each CM keeps a list of `ClusterSession`s even though followers do not connect to their Egress. At the end of an Election the new leader [marks each ClusterSession as having a NewLeaderEvent pending](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2258); later marked sessions go into [`sendNewLeaderEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2876), which sends the event.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | from the Election |
| `clusterSessionId` | long | the same id from the last leader connection |
| `leaderMemberId` | int | the new leader id |
| `ingressEndpoints` | String | as before - will not have changed |

Received via `pollEgress()` and ends up in [`onNewLeader()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L597), which connects to the new leader's Ingress and notifies the ClusteredService via the `EgressListener` interface. (aergo block length 20; 0 clusterSessionId, 8 leadershipTermId, 16 leaderMemberId.)

### 6.5 AdminResponse

[official: aeron-cluster-codecs.xml, template 27 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 27 | `AdminResponse` | 24 | `0:clusterSessionId` int64, `8:correlationId` int64, `16:requestType` AdminRequestType, `20:responseCode` AdminResponseCode | `message` ASCII; `payload` bytes |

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

[official: aeron-cluster-codecs.xml, template 50 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 50 | `CanvassPosition` | 32 | `0:logLeadershipTermId` int64, `8:logPosition` int64, `16:leadershipTermId` int64, `24:followerMemberId` int32, `28:protocolVersion` version_t (v9+) optional | — |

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

[official: aeron-cluster-codecs.xml, template 51 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 51 | `RequestVote` | 32 | `0:logLeadershipTermId` int64, `8:logPosition` int64, `16:candidateTermId` int64, `24:candidateMemberId` int32, `28:protocolVersion` version_t (v9+) optional | — |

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

[official: aeron-cluster-codecs.xml, template 52 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 52 | `Vote` | 36 | `0:candidateTermId` int64, `8:logLeadershipTermId` int64, `16:logPosition` int64, `24:candidateMemberId` int32, `28:followerMemberId` int32, `32:vote` BooleanType | — |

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

[official: aeron-cluster-codecs.xml, template 53 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 53 | `NewLeadershipTerm` | 88 | `0:logLeadershipTermId` int64, `8:nextLeadershipTermId` int64, `16:nextTermBaseLogPosition` int64, `24:nextLogPosition` int64, `32:leadershipTermId` int64, `40:termBaseLogPosition` int64, `48:logPosition` int64, `56:leaderRecordingId` int64, `64:timestamp` time_t, `72:leaderMemberId` int32, `76:logSessionId` int32, `80:appVersion` version_t optional, `84:isStartup` BooleanType | — |

Sent by the **leader** CM in three circumstances:
1. **When it has won the Election**, to notify the other members; it describes the leadership term it is leading. **The same message is sent to all followers every 200 ms** while in `LEADER_LOG_REPLICATION`, `LEADER_REPLAY` and `LEADER_READY`.
2. As a **reply to one member** that starts and sends a `CanvassPosition` while the other members are already running. The leader does not enter an Election itself. It echoes `logLeadershipTermId` from the CanvassPosition and returns information about the *next* leadership term after that one, and about the current leadership term. The member uses this to start back-filling missing Log entries.
3. A current leader can send it after rejecting a RequestVote from a candidate with a less recent log. See Election.onRequestVote (chapter 07).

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
| `timestamp` | long | current time on the leader (cluster clock units) |
| `leaderMemberId` | int | leader's id |
| `logSessionId` | int | Aeron sessionId of the log Publication |
| `appVersion` | int | Configured application semantic version (default 0.0.1). |
| `isStartup` | boolean | Leader’s node-startup flag, copied from `isNodeStartup` when leader replay begins. It can be true in a directed election response. The flag starts false during leader log replication, and steady-state Consensus Module replies use false. |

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

[official: aeron-cluster-codecs.xml, template 54 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 54 | `AppendPosition` | 21 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:followerMemberId` int32, `20:flags` uint8 (v8+) | — |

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

[official: aeron-cluster-codecs.xml, template 55 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 55 | `CommitPosition` | 20 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:leaderMemberId` int32 | — |

Sent by the **leader** to followers: the new commit position = the Log position that a **majority** of members have written to disk. The Clustered Services are safe to process up to it.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader (logged `-1` early in the first startup before a term existed) |
| `logPosition` | long | the commit position, calculated from a majority of the AppendPositions |
| `leaderMemberId` | int | leader's id |

Follower CM receives via `ConsensusAdapter`, processes the Log up to the new commit position, then sets the **`commit-pos` Counter**, which the Clustered Service uses as the limit for `BoundedLogAdapter`. (Logged 257 times; sent from `ConsensusModuleAgent.publishCommitPosition`.)

### 7.7 CatchupPosition

[official: aeron-cluster-codecs.xml, template 56 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 56 | `CatchupPosition` | 20 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:followerMemberId` int32 | `catchupEndpoint` ASCII |

Sent by a follower's Election in **FOLLOWER_CATCHUP_INIT**: the leader has been running in the current term without the follower, so it must catch up within the current term. It asks the leader to have its **Archive** set up a Replay of the Log from `logPosition` to the `catchupEndpoint` that the follower's CM listens on.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the follower |
| `logPosition` | long | position to replay the leader's Log from |
| `followerMemberId` | int | follower's id |
| `catchupEndpoint` | String | follower's catchup endpoint that the leader's Archive replays to (logged `localhost:9005`) |

Received by the leader's `ConsensusAdapter`; the leader asks its Archive to replay the Log to that endpoint. Logged once: `leadershipTermId=3|logPosition=5280|followerMemberId=0|catchupEndpoint='localhost:9005'`.

### 7.8 StopCatchup

[official: aeron-cluster-codecs.xml, template 57 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 57 | `StopCatchup` | 12 | `0:leadershipTermId` int64, `8:followerMemberId` int32 | — |

Sent by the leader to a follower to stop listening on the Catchup endpoint. While catching up the follower is subscribed to (a) an Archive Replay of the leader's Log arriving on the Catchup endpoint and (b) the leader's live Log Publication on its live Log endpoint, and sends `AppendPosition` with the catchup flag set. When the leader sees the follower has caught up it tells its Archive to stop the replay and sends `StopCatchup`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the follower |
| `followerMemberId` | int | follower's id |

On receipt the follower removes its catchup endpoint from its Log Subscription, so it receives only the live Log: this is "replay merge" and the follower has caught up. Logged from `ConsensusModuleAgent.trackCatchupCompletion`.

### 7.9 TerminationPosition

[official: aeron-cluster-codecs.xml, template 75 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 75 | `TerminationPosition` | 16 | `0:leadershipTermId` int64, `8:logPosition` int64 | — |

Sent by the leader to followers to tell them to perform an orderly shutdown after reaching a Log position, because the leader is shutting down (ClusterTool `shutdown` = with snapshot; `abort` = without snapshot).

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `logPosition` | long | the Log position to reach before terminating |

Follower: sets `terminationPosition` in `ConsensusModuleAgent`, checked on its duty cycle; when found, sends `ServiceTerminationPosition` (Service stream) to its Clustered Service; the service terminates at that position and returns a `ServiceAck`; the CM then sends **`TerminationAck`** to the leader, records the Log position in the **RecordingLog**, and terminates. (Sent from `ClusterTermination.terminationPosition`.)

### 7.10 TerminationAck

[official: aeron-cluster-codecs.xml, template 76 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 76 | `TerminationAck` | 20 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:memberId` int32 | — |

Sent by a follower to the leader to acknowledge that it (and its Clustered Service) reached the position in the `TerminationPosition` (page text says "TerminatePosition") and is about to terminate.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the follower |
| `logPosition` | long | current Log position on the follower |
| `memberId` | int | follower's id |

After its own services terminate, the leader can finish when all followers acknowledge the termination position or the termination deadline expires. [official: ClusterTermination.java:38–56 @1.47.0]

### 7.11 BackupQuery  (from ClusterBackupAgent)

[official: aeron-cluster-codecs.xml, template 77 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 77 | `BackupQuery` | 16 | `0:correlationId` int64, `8:responseStreamId` int32, `12:version` version_t (v2+) optional | `responseChannel` ASCII; `encodedCredentials` bytes |

The [ClusterBackupAgent](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterBackupAgent.java#L676) sends it to one CM to query backup metadata. The agent shuffles its endpoint list, then cycles through it on timeout. [official: PublicationGroup.java:53–110 @1.47.0]

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | returned in the response |
| `responseStreamId` | int | to connect back to ClusterBackupAgent for the response (here the Consensus streamId **108**) |
| `version` | int | Client protocol semantic version 0.3.0 (encoded 768) in 1.47.0. |
| `responseChannel` | String | to connect back to ClusterBackupAgent |
| `encodedCredentials` | byte[] | set if authentication is enabled, to authenticate ClusterBackupAgent |

Handler: [`onBackupQuery()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1140) adds a `ClusterSession` to `pendingBackupSessions` with **Action `BACKUP`** (client sessions have Action `CLIENT`). Credentials are checked if authentication is configured, which may cause a `Challenge`, sent on `responseStreamId` (which "happens to be the Consensus streamId 108", not the Egress). Once authenticated, the CM [returns a BackupResponse](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2635) built from the RecordingLog and RecoveryPlan, then removes the ClusterSession.

### 7.12 BackupResponse  (to ClusterBackupAgent)

[official: aeron-cluster-codecs.xml, template 78 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 78 | `BackupResponse` | 60 | `0:correlationId` int64, `8:logRecordingId` int64, `16:logLeadershipTermId` int64, `24:logTermBaseLogPosition` int64, `32:lastLeadershipTermId` int64, `40:lastTermBaseLogPosition` int64, `48:commitPositionCounterId` int32, `52:leaderMemberId` int32, `56:memberId` int32 (v10+) | `snapshots` group (44 B per fixed entry; `0:recordingId` int64, `8:leadershipTermId` int64, `16:termBaseLogPosition` int64, `24:logPosition` int64, `32:timestamp` time_t, `40:serviceId` int32); `clusterMembers` ASCII |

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

[official: aeron-cluster-codecs.xml, template 7 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 7 | `Challenge` | 16 | `0:correlationId` int64, `8:clusterSessionId` int64 | `encodedChallenge` bytes |

- **Challenge**: same message as the Egress Challenge (template 7; fields correlationId, clusterSessionId, encodedChallenge), but the CM returns it to `ClusterBackupAgent` over the **Consensus stream** (the backup agent uses the Consensus streamId as its response stream, not the Egress). It is a separate channel to the CM, so it does not affect the normal CM-to-CM Consensus channels.
- **ChallengeResponse**: same as the Ingress ChallengeResponse (template 8; correlationId, clusterSessionId, encodedCredentials) but sent by `ClusterBackupAgent` on the Consensus stream.

### 7.14 HeartbeatRequest  (from Cluster Standby; unused in OSS)

[official: aeron-cluster-codecs.xml, template 79 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 79 | `HeartbeatRequest` | 12 | `0:correlationId` int64, `8:responseStreamId` int32 | `responseChannel` ASCII; `encodedCredentials` bytes |

A request that can be sent to a CM but **is not currently used in the Open Source Aeron Cluster**; it looks like it is used by **Aeron Cluster Standby, part of Aeron Premium** ([ConsensusModule.java#L3844](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModule.java#L3844)). Sendable from `heartbeatRequest()` ([ConsensusPublisher.java#L515](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusPublisher.java#L515)) but that method is unused.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | returned in the response |
| `responseStreamId` | int | to connect back to the sender |
| `responseChannel` | String | to connect back to the sender |
| `encodedCredentials` | byte[] | if authenticating the request |

Handler [`onHeartbeatRequest()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1178): adds a `ClusterSession` to `pendingBackupSessions` with **Action `HEARTBEAT`**; credentials checked (a `Challenge` would go to `responseStreamId`, "probably the Consensus streamId 108"); once authenticated returns a `HeartbeatResponse` ([L2667](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2667)) and removes the ClusterSession.

### 7.15 HeartbeatResponse

[official: aeron-cluster-codecs.xml, template 80 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 80 | `HeartbeatResponse` | 8 | `0:correlationId` int64 | — |

Sent by a CM in response to HeartbeatRequest. Field: `correlationId` (long, from the HeartbeatRequest). **Not received by anything in OSS Aeron Cluster.**

### 7.16 StandbySnapshot

[official: aeron-cluster-codecs.xml, template 81 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 81 | `StandbySnapshot` (v11+) | 16 | `0:correlationId` int64, `8:version` int32, `12:responseStreamId` int32 | `snapshots` group (44 B per fixed entry; `0:recordingId` int64, `8:leadershipTermId` int64, `16:termBaseLogPosition` int64, `24:logPosition` int64, `32:timestamp` int64, `40:serviceId` int32; followed by `archiveEndpoint` ASCII); `responseChannel` ASCII; `encodedCredentials` bytes |

A standby sender reports its snapshot recordings and Archive endpoints to a remote Consensus Module. The open-source receiver handles StandbySnapshot when it is configured to accept them. The standby member itself is part of Aeron Premium. [official: ConsensusModuleAgent.onStandbySnapshot @1.47.0]

| Field | Type |
|---|---|
| `correlationId` | long |
| `version` | int |
| `responseStreamId` | int |
| `snapshots[]` (group) | `recordingId` long, `leadershipTermId` long, `termBaseLogPosition` long, `logPosition` long, `timestamp` long, `serviceId` int, `archiveEndpoint` String |
| `responseChannel` | String |
| `encodedCredentials` | byte[] |

Each reported service snapshot includes its own Archive endpoint inside the repeating group. On the Log, a standby slot is signalled by ClusterActionRequest with action SNAPSHOT and flags 1.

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

Log messages: SessionMessageHeader, SessionOpenEvent, SessionCloseEvent, TimerEvent, ClusterActionRequest, NewLeadershipTermEvent. Each of these templates starts with `leadershipTermId` and includes a timestamp in cluster clock units.

### 8.1 SessionMessageHeader (Log) - template id 1

[official: aeron-cluster-codecs.xml, template 1 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 1 | `SessionMessageHeader` | 24 | `0:leadershipTermId` int64, `8:clusterSessionId` int64, `16:timestamp` time_t | — |

Same struct as Ingress, copied onto the Log. The leader CM's `IngressAdapter` polls the Ingress Subscription, iterating all underlying Ingress log buffers (from different clients, **in a different order each time**). For each SessionMessageHeader it calls [`onIngressMessage()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L763), which appends it to the Log via `LogPublisher`, **setting `timestamp` to the current cluster time**.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term |
| `clusterSessionId` | long | identifies the session |
| `timestamp` | long | set from the cluster clock (cluster clock units) |

Follower CMs: `LogAdapter` -> [`onReplaySessionMessage()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1441) - updates the client session’s last activity timestamp, or sweeps the service’s pending messages when the session id is synthetic. Services: `BoundedLogAdapter` -> [`onSessionMessage()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L460) -> delivered to the ClusteredService, only up to the bound (commit-pos). Logged: `Sending SessionMessageHeader on stream 100 ...` from `LogPublisher.appendMessage` via `onIngressMessage` [src: deep-dives].

### 8.2 SessionOpenEvent

[official: aeron-cluster-codecs.xml, template 21 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 21 | `SessionOpenEvent` | 36 | `0:leadershipTermId` int64, `8:correlationId` int64, `16:clusterSessionId` int64, `24:timestamp` time_t, `32:responseStreamId` int32 | `responseChannel` ASCII; `encodedPrincipal` bytes |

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

[official: aeron-cluster-codecs.xml, template 22 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 22 | `SessionCloseEvent` | 28 | `0:leadershipTermId` int64, `8:clusterSessionId` int64, `16:timestamp` time_t, `24:closeReason` CloseReason | — |

Appended by the leader when a client session has closed (by client, Clustered Service, or inactivity timeout); appended in several places in `ConsensusModuleAgent`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `clusterSessionId` | long | session id of the client connection |
| `timestamp` | long | cluster clock |
| `closeReason` | CloseReason | enum: `CLIENT_ACTION`, `SERVICE_ACTION`, `TIMEOUT` |

Followers: [`onReplaySessionClose()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1516) removes the ClusterSession. Services: [`onSessionClose()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L513) -> `ClusteredService.onSessionClose()`. Logged example: `leadershipTermId=1|clusterSessionId=2|timestamp=1737306850666|closeReason=TIMEOUT` from `ConsensusModuleAgent.checkSessions` (the clients timed out while the cluster was down).

### 8.4 TimerEvent

[official: aeron-cluster-codecs.xml, template 20 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 20 | `TimerEvent` | 24 | `0:leadershipTermId` int64, `8:correlationId` int64, `16:timestamp` time_t | — |

Appended by the leader when a timer fires; all Clustered Services process it at the same Log position relative to other messages. Appended by [`onTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L843), called by the `TimerService`.

| Field | Type | Meaning |
|---|---|---|
| `leadershipTermId` | long | current leadership term on the leader |
| `correlationId` | long | timer id used when adding the timer (the `ScheduleTimer.correlationId`) |
| `timestamp` | long | cluster clock |

Followers: [`onReplayTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1484) just **cancels the timer** (it has fired), keeping their TimerService in sync. Services: [`onTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L476) -> `ClusteredService.onTimerEvent()`.

### 8.5 ClusterActionRequest  (DEPTH TARGET)

[official: aeron-cluster-codecs.xml, template 23 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 23 | `ClusterActionRequest` | 32 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:timestamp` time_t, `24:action` ClusterAction, `28:flags` int32 (v11+) optional | — |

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
| `action` | ClusterAction | Wire enum SUSPEND 0, RESUME 1, SNAPSHOT 2. |
| `flags` | int32 | Optional since v11, 0 default or 1 for a standby snapshot. |

On replay, [the follower CM](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1526) applies SUSPEND or RESUME, and enters SNAPSHOT for the default snapshot flags. [The service](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L1013) takes a snapshot and sends ServiceAck for the default flags or when the flags match an enabled standby snapshot flag.

### 8.6 NewLeadershipTermEvent  (DEPTH TARGET)

[official: aeron-cluster-codecs.xml, template 24 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 24 | `NewLeadershipTermEvent` | 48 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:timestamp` time_t, `24:termBaseLogPosition` int64, `32:leaderMemberId` int32, `36:logSessionId` int32, `40:timeUnit` ClusterTimeUnit (v4+) optional, `44:appVersion` version_t (v4+) optional | — |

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

[official: aeron-cluster-codecs.xml, template 1 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 1 | `SessionMessageHeader` | 24 | `0:leadershipTermId` int64, `8:clusterSessionId` int64, `16:timestamp` time_t | — |

Same as the Ingress header but an **application-level message the Clustered Service wants published to the Log**. Useful when running more than one Clustered Service and one must message another. **All** Clustered Services receive it, so the sender must ignore its own message. (Fields as in 5.1; sent by `ClusteredServiceAgent.offer`.)

### 9.2 ScheduleTimer

[official: aeron-cluster-codecs.xml, template 31 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 31 | `ScheduleTimer` | 16 | `0:correlationId` int64, `8:deadline` time_t | — |

Sent when the service calls [`Cluster.scheduleTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java#L246) (implemented by `ClusteredServiceAgent`). Each timer is identified by a `correlationId`; it is up to the service to map it to work. See "Time" for cluster time units.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | timer id |
| `deadline` | long | Absolute deadline in the configured cluster clock units. |

Handling: `ConsensusModuleAdapter` -> [`ConsensusModuleAgent.onScheduleTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1395) adds it to the `TimerService` - on **all** members, so TimerServices converge; momentary differences on followers don't matter because **only the leader acts on timers**. The leader polls its TimerService in consensus work; when a timer elapses, [`onTimerEvent()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L843) appends a **TimerEvent** to the Log (replicated like Ingress messages; section 8.4).

### 9.3 CancelTimer

[official: aeron-cluster-codecs.xml, template 32 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 32 | `CancelTimer` | 8 | `0:correlationId` int64 | — |

Sent for [`Cluster.cancelTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java#L277).

| Field | Type |
|---|---|
| `correlationId` | long |

Handled by [`onCancelTimer()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1407): removes it from the TimerService on all members.

### 9.4 ServiceAck

[official: aeron-cluster-codecs.xml, template 33 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 33 | `ServiceAck` | 36 | `0:logPosition` int64, `8:timestamp` time_t, `16:ackId` int64, `24:relevantId` int64, `32:serviceId` int32 | — |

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
| `ackId` | long | ack sequence id (increments with each acknowledgment; zero is the initial startup acknowledgment) |
| `relevantId` | long | Snapshot recording id during the snapshot acknowledgment, service client id during initial startup, or a null value where unused. |
| `serviceId` | int | which Clustered Service |

Handled by [`onServiceAck()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1412): stores the ack so the waiting task can find it; may trigger follow-ups such as snapshotting the CM when the ack confirms the service's snapshot. Logged: `Sending ServiceAck on stream 105, channel aeron:ipc?term-length=128k`, `logPosition=2848|timestamp=1737306786378|ackId=2|relevantId=-1|serviceId=0` (sent from `ConsensusModuleProxy.ack`) [src: deep-dives].

### 9.5 CloseSession

[official: aeron-cluster-codecs.xml, template 30 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 30 | `CloseSession` | 8 | `0:clusterSessionId` int64 | — |

Sent for [`Cluster.closeClientSession()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java#L192) or [`ClientSession.close()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClientSession.java#L67) (both implemented in `ClusteredServiceAgent`).

| Field | Type |
|---|---|
| `clusterSessionId` | long |

Handled by [`onServiceCloseSession()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1367): marks the ClusterSession **CLOSING** (on all members). Then, **if leader**: appends a `SessionCloseEvent` to the Log (which essentially closes its Egress Publication if it has one and removes the ClusterSession), sends a `SessionEvent` with code **CLOSED** to the client (closed by the Clustered Service), adds it to `uncommittedClosedSessions`, and closes/removes the ClusterSession.

### 9.6 ClusterMembersQuery  (from ClusterTool)

[official: aeron-cluster-codecs.xml, template 34 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 34 | `ClusterMembersQuery` | 12 | `0:correlationId` int64, `8:extended` BooleanType (v5+) optional | — |

ClusterTool uses ClusterMembersQuery for membership discovery and a separate control counter for snapshot requests.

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

[official: aeron-cluster-codecs.xml, template 40 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 40 | `JoinLog` | 36 | `0:logPosition` int64, `8:maxLogPosition` int64, `16:memberId` int32, `20:logSessionId` int32, `24:logStreamId` int32, `28:isStartup` BooleanType, `32:role` int32 | `logChannel` ASCII |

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

[official: aeron-cluster-codecs.xml, template 42 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 42 | `ServiceTerminationPosition` | 8 | `0:logPosition` int64 | — |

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

[official: aeron-cluster-codecs.xml, template 108 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 108 | `requestServiceAck` | 8 | `0:logPosition` int64 | — |

Sent when the CM starts from **bootstrap state (internal use only)**: tells the service to acknowledge when it has reached the Log position. Originates from [`ConsensusModuleAgent.recoverFromBootstrapState()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L3711).

| Field | Type |
|---|---|
| `logPosition` | long |

Receiver: [`onRequestServiceAck()`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L455) stores `requestedAckPosition`; after each poll it [checks reaching it](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java#L1132) and sends a `ServiceAck`.

### 10.4 ClusterMembersResponse  (to ClusterTool)

[official: aeron-cluster-codecs.xml, template 41 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 41 | `ClusterMembersResponse` | 12 | `0:correlationId` int64, `8:leaderMemberId` int32 | `activeMembers` ASCII; `passiveFollowers` ASCII |

Response to `ClusterMembersQuery` (extended=false). ClusterTool is the recipient; ignored by the Clustered Service. `list-members` uses the membership query. `snapshot` toggles the cluster control counter.

| Field | Type |
|---|---|
| `correlationId` | long |
| `leaderMemberId` | int |
| `activeMembers` | String |
| `passiveFollowers` | String (empty in open-source Java 1.47.0) |

Sent by `onClusterMembersQuery()`; received by [`ClusterControlAdapter`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterControlAdapter.java#L82) (part of ClusterTool).

### 10.5 ClusterMembersExtendedResponse  (to ClusterTool)

[official: aeron-cluster-codecs.xml, template 43 @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 43 | `ClusterMembersExtendedResponse` | 24 | `0:correlationId` int64, `8:currentTimeNs` time_t, `16:leaderMemberId` int32, `20:memberId` int32 | `activeMembers` group (28 B per fixed entry; `0:leadershipTermId` int64, `8:logPosition` int64, `16:timeOfLastAppendNs` time_t, `24:memberId` int32; followed by `ingressEndpoint` ASCII; `consensusEndpoint` ASCII; `logEndpoint` ASCII; `catchupEndpoint` ASCII; `archiveEndpoint` ASCII); `passiveMembers` group (28 B per fixed entry; `0:leadershipTermId` int64, `8:logPosition` int64, `16:timeOfLastAppendNs` time_t, `24:memberId` int32; followed by `ingressEndpoint` ASCII; `consensusEndpoint` ASCII; `logEndpoint` ASCII; `catchupEndpoint` ASCII; `archiveEndpoint` ASCII) |

Same, larger payload; returned if the query has `extended=true`.

| Field | Type | Meaning |
|---|---|---|
| `correlationId` | long | |
| `currentTimeNs` | long | Epoch time in nanoseconds, independent of the configured cluster clock unit. |
| `leaderMemberId` | int | |
| `memberId` | int | the member answering |
| `activeMembers[]` (group) | | members **with voting rights**; each: `leadershipTermId` long, `logPosition` long, `timeOfLastAppendNs` long (append time in nanoseconds; initial value −1), `memberId` int, `ingressEndpoint` String, `consensusEndpoint` String, `logEndpoint` String, `catchupEndpoint` String, `archiveEndpoint` String |
| `passiveMembers[]` (group) | | Empty in open-source Java 1.47.0. The schema retains the group and its entry fields. |

Received by [`ClusterControlAdapter`](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterControlAdapter.java#L96). Logged on stream 104: `correlationId=80|currentTimeNs=1737306780021000000|leaderMemberId=1|memberId=0|activeMembers=[(leadershipTermId=-1|logPosition=0|timeOfLastAppendNs=-1|memberId=0|ingressEndpoint='localhost:9002'|consensusEndpoint='localhost:9003'|logEndpoint='localhost:9004'|catchupEndpoint='localhost:9005'|archiveEndpoint='localhost:9001'),(... member 1 ... 9102..9101),(... member 2 ... 9202..9201)]|passiveMembers=[]` [src: deep-dives]. (Note the endpoint order in the message - ingress, consensus, log, catchup, archive - differs from the `cluster.members` string order only in that archive is last in both.)

---

## 11. Snapshot formats and legacy templates

[official: aeron-cluster-codecs.xml @1.47.0]

SnapshotMarker and ClientSession are written in service recordings. A CM snapshot records SnapshotMarker, ConsensusModule, ClusterSession, Timer and PendingMessageTracker. A PendingMessageTracker may be followed by raw pending SessionMessageHeader records. ClusterMembers is a legacy schema definition. See chapter 06 for load order.

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 100 | `SnapshotMarker` | 40 | `0:typeId` int64, `8:logPosition` int64, `16:leadershipTermId` int64, `24:index` int32, `28:mark` SnapshotMark, `32:timeUnit` ClusterTimeUnit (v4+) optional, `36:appVersion` version_t (v4+) optional | — |
| 102 | `ClientSession` | 12 | `0:clusterSessionId` int64, `8:responseStreamId` int32 | `responseChannel` ASCII; `encodedPrincipal` bytes |
| 103 | `ClusterSession` | 40 | `0:clusterSessionId` int64, `8:correlationId` int64, `16:openedLogPosition` int64, `24:timeOfLastActivity` time_t, `32:closeReason` CloseReason, `36:responseStreamId` int32 | `responseChannel` ASCII |
| 104 | `Timer` | 16 | `0:correlationId` int64, `8:deadline` time_t | — |
| 105 | `ConsensusModule` | 28 | `0:nextSessionId` int64, `8:nextServiceSessionId` int64 (v3+) optional, `16:logServiceSessionId` int64 (v3+) optional, `24:pendingMessageCapacity` capacity_t (v3+) optional | — |
| 106 | `ClusterMembers` | 8 | `0:memberId` int32, `4:highMemberId` int32 | `clusterMembers` ASCII |
| 107 | `PendingMessageTracker` | 24 | `0:nextServiceSessionId` int64, `8:logServiceSessionId` int64, `16:pendingMessageCapacity` capacity_t optional, `20:serviceId` int32 | — |

Dynamic join was deprecated in Aeron 1.41.0 and the remaining Java APIs removed in 1.47.0. A decoder of older captures can still encounter the legacy ids. The XML marks 35 and 70–74 deprecated since schema v12. MembershipChangeEvent 25 remains defined without a deprecated attribute.

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 25 | `MembershipChangeEvent` | 40 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:timestamp` time_t, `24:leaderMemberId` int32, `28:clusterSize` int32, `32:changeType` ChangeType, `36:memberId` int32 | `clusterMembers` ASCII |
| 35 | `RemoveMember` (deprecated v12) | 8 | `0:memberId` int32, `4:isPassive` BooleanType | — |
| 70 | `AddPassiveMember` (deprecated v12) | 8 | `0:correlationId` int64 | `memberEndpoints` ASCII |
| 71 | `ClusterMembersChange` (deprecated v12) | 12 | `0:correlationId` int64, `8:leaderMemberId` int32 | `activeMembers` ASCII; `passiveMembers` ASCII |
| 72 | `SnapshotRecordingQuery` (deprecated v12) | 12 | `0:correlationId` int64, `8:requestMemberId` int32 | — |
| 73 | `SnapshotRecordings` (deprecated v12) | 8 | `0:correlationId` int64 | `snapshots` group (44 B per fixed entry; `0:recordingId` int64, `8:leadershipTermId` int64, `16:termBaseLogPosition` int64, `24:logPosition` int64, `32:timestamp` time_t, `40:serviceId` int32); `memberEndpoints` ASCII |
| 74 | `JoinCluster` (deprecated v12) | 12 | `0:leadershipTermId` int64, `8:memberId` int32 | — |

## 12. End-to-end flows (how the messages fit together)

### 12.1 Client connect and application message
1. Client creates egress Subscription (own endpoint, streamId 102) -> sends `SessionConnectRequest` (stream 101) to any member.
2. Follower: replies `SessionEvent{REDIRECT, detail="0=h:9002,1=h:9102,2=h:9202", clusterSessionId=-1}`; client reconnects to leader.
3. Leader `IngressAdapter` -> pending session -> (auth: `Challenge`/`ChallengeResponse`) -> `processPendingSessions()` appends `SessionOpenEvent` to Log (stream 100) and sends `SessionEvent{OK, clusterSessionId}` on egress.
4. Client sends `SessionMessageHeader`+payload (101). Leader: `onIngressMessage()` appends to Log with `timestamp`. Followers' CM update session activity; every Clustered Service (via `BoundedLogAdapter`, bounded by `commit-pos`) delivers to the app. Leader's service replies with `SessionMessageHeader` (102) with the same `timestamp`; followers fake the send.
5. Liveness: `SessionKeepAlive` if idle (timeout 10 s -> `SessionCloseEvent{TIMEOUT}` + `SessionEvent{CLOSED}`).
6. Close: client `SessionCloseRequest` (`SessionCloseEvent{CLIENT_ACTION}`), or service `CloseSession` (105) (`SessionCloseEvent{SERVICE_ACTION}`, `SessionEvent{CLOSED}`).

### 12.2 Election and recovery message order
During an election, members exchange `CanvassPosition`, then a candidate sends `RequestVote` and receives `Vote` responses. The winner announces `NewLeadershipTerm` on the heartbeat cadence (200 ms by default) while replicating/replaying its log and waiting in `LEADER_READY`. The leader coordinates `JoinLog` and `ServiceAck` with its services. Follower `AppendPosition` reports help the leader pass the `LEADER_READY` position check before it appends `NewLeadershipTermEvent`. Progress and `CommitPosition` messages continue during the term. Clients receive `NewLeaderEvent` on egress. A member joining a steady-state term can learn the term from the reply to `CanvassPosition` (isStartup=FALSE) and use Archive replication. In-term lag can trigger `CatchupPosition`, a leader Archive replay, `AppendPosition(flags=1)` and `StopCatchup`.

### 12.3 Commit position
Followers send AppendPosition on progress or at the 200 ms default heartbeat interval. The leader publishes its commit bound on progress or at its own heartbeat interval. A follower advances its commit counter to the local log adapter position after applying entries within both the notified and recorded bounds. Services poll through the counter.

### 12.4 Snapshot
`AdminRequest(SNAPSHOT)` (ingress) or ClusterTool toggle=SNAPSHOT -> leader appends `ClusterActionRequest(SNAPSHOT)` (logPosition = snapshot position) -> followers set state SNAPSHOT; each service snapshots and sends `ServiceAck` (105); CM snapshots after the service acks. The client receives AdminResponse for request acceptance separately from snapshot completion.

### 12.5 Orderly shutdown
ClusterTool sets SHUTDOWN or ABORT. SHUTDOWN also snapshots. The leader sends `TerminationPosition` to followers and `ServiceTerminationPosition` to its services. Services invoke `onTerminate()` and send `ServiceAck`. Followers report their progress with `TerminationAck`. The leader waits for its own services and then finishes once all followers acknowledge the termination position or the termination deadline expires.

### 12.6 Timers
`ScheduleTimer` (105) on every member -> TimerService; leader fires -> `TimerEvent` (Log) -> all services' `onTimerEvent`; followers cancel the timer on `onReplayTimerEvent`.

---

## 13. Schema changes after 1.47.0

[master: aeron-cluster-codecs.xml] The compared upstream schema is v18. The templates below have changed fixed layouts or trailing fields relative to the 1.47.0 schema. Earlier versions still use the fields presented above.

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 2 | `SessionEvent` | 44 | `0:clusterSessionId` int64, `8:correlationId` int64, `16:leadershipTermId` int64, `24:leaderMemberId` int32, `28:code` EventCode, `32:version` version_t (v6+) optional, `36:leaderHeartbeatTimeoutNs` int64 (v13+) optional | `detail` ASCII |
| 3 | `SessionConnectRequest` | 16 | `0:correlationId` int64, `8:responseStreamId` int32, `12:version` version_t (v2+) optional | `responseChannel` ASCII; `encodedCredentials` bytes; `clientInfo` ASCII (v14+) |
| 23 | `ClusterActionRequest` | 40 | `0:leadershipTermId` int64, `8:logPosition` int64, `16:timestamp` time_t, `24:action` ClusterAction, `28:flags` int32 (v11+) optional, `32:termBaseLogPosition` position_t (v18+) optional | — |
| 40 | `JoinLog` | 40 | `0:logPosition` int64, `8:maxLogPosition` int64, `16:memberId` int32, `20:logSessionId` int32, `24:logStreamId` int32, `28:isStartup` BooleanType, `32:role` int32, `36:isStandby` BooleanType (v16+) optional | `logChannel` ASCII |
| 42 | `ServiceTerminationPosition` | 12 | `0:logPosition` int64, `8:ackRequired` BooleanType (v17+) | — |
| 53 | `NewLeadershipTerm` | 96 | `0:logLeadershipTermId` int64, `8:nextLeadershipTermId` int64, `16:nextTermBaseLogPosition` int64, `24:nextLogPosition` int64, `32:leadershipTermId` int64, `40:termBaseLogPosition` int64, `48:logPosition` int64, `56:leaderRecordingId` int64, `64:timestamp` time_t, `72:leaderMemberId` int32, `76:logSessionId` int32, `80:appVersion` version_t optional, `84:isStartup` BooleanType, `88:commitPosition` int64 (v15+) | — |
| 77 | `BackupQuery` | 24 | `0:correlationId` int64, `8:responseStreamId` int32, `12:version` version_t (v2+) optional, `16:logPosition` int64 (v16+) optional | `responseChannel` ASCII; `encodedCredentials` bytes |
| 100 | `SnapshotMarker` | 48 | `0:typeId` int64, `8:logPosition` int64, `16:leadershipTermId` int64, `24:index` int32, `28:mark` SnapshotMark, `32:timeUnit` ClusterTimeUnit (v4+) optional, `36:appVersion` version_t (v4+) optional, `40:termBaseLogPosition` position_t (v18+) optional | — |

## 14. Aergo codec comparison

The Go client on PR #49 was compared with Aeron 1.47.0 schema 111 and the Java-generated encoders.

| Item | Official encoding | Aergo observation |
|---|---|---|
| Message header | v12 in Aeron 1.47.0 | Aergo advertises v8. Evaluate each frame against its declared acting version and the fields required at that version. |
| SessionCloseRequest | term at 0, session at 8 | The Go encoder writes session at 0 and term at 8. The Java ingress handler checks for the current term and an open session using the official order. |
| NewLeaderEvent | term at 0, session at 8, member at 16 | The Go decoder swaps term and session. The client role-change path stores the decoded term, so it stores the session ID for a Java event. |
| Challenge | correlation at 0, session at 8, length-prefixed challenge after the 16-byte block | The Go decoder requires 24 fixed bytes and rejects the Java frame. Its expected layout swaps correlation and session and adds a leadership term field absent from the schema. |
| SessionEvent | version i32 at 32 since v6, fixed block 36 | The Go encoder advertises v8 and emits a 32-byte block without the version field. The Go decoder uses the acting block length to locate the detail text. |

An offline check used Aeron 1.47.0 Java-generated frames to reproduce the Challenge rejection and the NewLeaderEvent term/session swap. The SessionCloseRequest and SessionEvent encoder findings come from comparing `cluster_messages.go` with the tagged schema. Live-cluster behavior remains unverified.

## Expert FAQ

1. **Which stream carries ingress, egress, log, consensus, service and consensus-module messages?** Defaults are ingress 101, egress 102, log 100, replay 103, service 104, consensus-module 105, service snapshot 106, CM snapshot 107, consensus 108.
2. **Are 102/101 hard-coded?** Ingress 101 is what the client publishes to; egress streamId is whatever the client puts in `SessionConnectRequest.responseStreamId` (logged 102) - the cluster connects back to that channel+stream. Log streamId is passed in `JoinLog.logStreamId`.
3. **What is the SBE header layout?** 8 bytes: blockLength u16 at 0, templateId u16 at 2, schemaId u16 at 4, version u16 at 6. All are little-endian.
4. **What is the cluster schema id and version?** Schema 111, version 12 at Aeron 1.47.0. Client-facing templates occupy ids 1–8, 26 and 27. See sections 5–11 for every template.
5. **Does a follower accept SessionConnectRequest?** It can respond with REDIRECT and the ingress endpoint list. It can also forward ChallengeResponse over consensus, where 1.47.0 matches pending backup sessions. Ordinary client authentication completes on leader ingress.
6. **What happens if the client's `leadershipTermId` is stale?** The CM drops the `SessionMessageHeader`.
7. **Who sets `SessionMessageHeader.timestamp`?** Client leaves it unset on Ingress; the CM sets it from the cluster clock when appending to the Log; `ClusteredServiceAgent` sets Egress responses' timestamp to the timestamp of the Log message being processed.
8. **Why do followers not send duplicate egress responses?** `ClusteredServiceAgent` checks leadership; on followers the `offer()/tryClaim()` is faked as successful.
9. **What is the session timeout and keepalive?** `aeron.cluster.session.timeout=10s`; clients call `AeronCluster.sendKeepAlive()` (SessionKeepAlive) when idle. On timeout the leader appends `SessionCloseEvent` with closeReason `TIMEOUT`.
10. **What is the default maximum number of clients?** 10; exceeding it yields an ERROR `SessionEvent` (as does an incompatible version).
11. **What are the EventCodes?** OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4.
12. **What are the Log message types?** SessionMessageHeader, SessionOpenEvent, SessionCloseEvent, TimerEvent, ClusterActionRequest, NewLeadershipTermEvent.
13. **Difference between NewLeadershipTerm and NewLeadershipTermEvent?** `NewLeadershipTerm` is a Consensus message (stream 108) sent repeatedly (every 200 ms in LEADER_LOG_REPLICATION/REPLAY/READY) or as a reply to Canvass/RequestVote; `NewLeadershipTermEvent` is a single Log record (stream 100) appended in LEADER_READY as the permanent record replayed with the Log. It also carries `timeUnit` and `appVersion`.
14. **What does `isStartup` mean in NewLeadershipTerm?** The election leader copies its own node-startup flag at leader replay and can include it in directed election replies. Steady-state Consensus Module replies use false.
15. **What are the first 4 fields of NewLeadershipTerm?** `logLeadershipTermId` (echoed from Canvass), `nextLeadershipTermId`, `nextTermBaseLogPosition`, `nextLogPosition`: they describe the term after `logLeadershipTermId`; when not replying to a Canvass they refer to the term about to start.
16. **Why is `leaderRecordingId=-1` in the first NewLeadershipTerm?** The leader's Log Recording does not exist yet at LEADER_LOG_REPLICATION of the very first term; it is 0 by LEADER_READY.
17. **How is the commit position computed?** The leader bounds the quorum position by its own recorded append position and periodically publishes CommitPosition. Followers update their local counter as they consume through the notified position.
18. **How often do followers send AppendPosition?** On change or every leader heartbeat interval (200 ms).
19. **What does `AppendPosition.leadershipTermId` mean?** The follower's *current* term, not the term of the entry at `logPosition`; during replication the entries can be from an earlier term.
20. **What is the `flags` byte in AppendPosition?** Indicates the follower is in FOLLOWER_CATCHUP (logged 1 while catching up, 0 otherwise). Leader then compares positions to decide when to send StopCatchup.
21. **Catchup vs replication?** Replication: follower's missing entries precede the current term - Archive-to-Archive replication. Catchup: lag inside the current term - `CatchupPosition` -> leader Archive replays to the follower's catchup endpoint while it also gets the live Log; on merge the leader sends `StopCatchup`.
22. **How does a steady-state member handle CanvassPosition?** The leader answers with NewLeadershipTerm when the reported log term is at or below its own leadership term. A follower does not send that reply.
23. **What happens on RequestVote when not in an election?** If `candidateTermId` is higher than the current term the member starts its own Election.
24. **Is Vote handled outside an Election?** Ignored.
25. **What is protocolVersion=65536 in CanvassPosition/RequestVote?** The hard-coded consensus-module version; 0x010000 (DERIVED: major 1, minor 0, patch 0).
26. **What is version 768 in SessionConnectRequest?** The client semantic version 0.3.0. The SBE header version is separately 12 at 1.47.0.
27. **How does ClusterBackupAgent talk to the cluster?** On the Consensus stream (108): `BackupQuery` to one endpoint from its shuffled list, cycling on timeout, authentication via `Challenge` on the advertised response publication and `ChallengeResponse` on the consensus publication, then `BackupResponse` back to its `responseChannel/responseStreamId`. CM adds a `ClusterSession` with Action BACKUP (client sessions: CLIENT; heartbeat: HEARTBEAT) in `pendingBackupSessions`.
28. **Where are the standby message handlers?** The open-source Consensus Module can handle HeartbeatRequest and configured StandbySnapshot requests. The standby client belongs to Aeron Premium.
29. **How do timers work across members?** `ScheduleTimer` is applied on all members' TimerServices; only the leader fires; the fired timer is appended as `TimerEvent` so every service handles it at the same position; followers just cancel on replay.
30. **Which ServiceAck triggers exist?** Startup recovery (RecoveryState counter position), JoinLog, snapshot ClusterActionRequest, RequestServiceAck, ServiceTerminationPosition.
31. **What does JoinLog.role mean?** 0 FOLLOWER, 1 CANDIDATE, 2 LEADER. Leader's logged JoinLog uses `aeron-spy:` channel; followers use MDC-subscribe `aeron:udp?tags=66,67|control-mode=manual|...|group=true|rejoin=false`.
32. **How can the service replay the Log after restart?** CM sends JoinLog with `maxLogPosition` = end of Log Recording and an IPC replay channel (stream 103); then near election end another JoinLog with Long.MAX_VALUE.
33. **How does ClusterTool query members?** Reads the Cluster mark file, publishes `ClusterMembersQuery{correlationId, extended}` on the CM stream (105), receives `ClusterMembersExtendedResponse` on the Service stream (104). It hardcodes extended=true.
34. **What are ClusterAction values?** The wire enum is SUSPEND 0, RESUME 1, SNAPSHOT 2. The eight cluster toggle values are in §2.4.
35. **When is ClusterActionRequest.flags used?** It is optional since v11. Zero means default; flag 1 marks the SNAPSHOT action as standby.
36. **What is the shutdown order?** The leader sends `TerminationPosition` to followers. A follower signals its services with `ServiceTerminationPosition`. After they invoke `onTerminate()` and ack, it sends `TerminationAck`, commits the position in RecordingLog, and closes. The leader finishes after its own services terminate and it has a current-term acknowledgement at or beyond the target from each follower, or after its deadline once its services have terminated.
37. **Which message tells clients about a new leader?** `NewLeaderEvent{leadershipTermId, clusterSessionId, leaderMemberId, ingressEndpoints}` from the new leader's CM on the egress; `onNewLeader()` reconnects Ingress.
38. **How does the Log publication reach followers?** One MDC publication (control-mode=manual) with followers' log endpoints added as destinations; Archive records it on each member.
39. **Does the leader read its own Log?** No: the leader CM appends and acts immediately; followers' CMs read via `LogAdapter`; services always read through `BoundedLogAdapter` up to `commit-pos`.
40. **Why do the same message names (Challenge, ChallengeResponse, SessionMessageHeader) show up in several families?** They are the same SBE templates reused on different streams.
41. **Where are the term id and session id in SessionCloseRequest and NewLeaderEvent?** Both put the term id at fixed-body offset 0 and session id at offset 8. NewLeaderEvent adds leaderMemberId at offset 16.
42. **Where is SessionEvent.version?** Optional i32 at body offset 32 since v6. In schema v12 the fixed block is 36 bytes, then the length-prefixed detail.

## Quick reference

| Item | Value |
|---|---|
| SBE header | 8 B LE: block length u16 at 0, template id at 2, schema id at 4, acting version at 6 |
| Cluster schema | 111 v12 at Aeron 1.47.0 |
| Client-facing ids | SessionMessageHeader 1, SessionEvent 2, SessionConnectRequest 3, SessionCloseRequest 4, SessionKeepAlive 5, NewLeaderEvent 6, Challenge 7, ChallengeResponse 8, AdminRequest 26, AdminResponse 27 |
| Streams | 100 log, 101 ingress, 102 egress, 103 replay, 104 CM → service, 105 service → CM, 106 service snapshot, 107 CM snapshot, 108 consensus |
| Channels | Ingress `aeron:udp?endpoint=<ingress>`; Consensus `aeron:udp?endpoint=<consensus>\|term-length=64k`; Service/CM `aeron:ipc?term-length=128k`; Log = MDC manual control, tags, alias=log / log-cm; leader service uses `aeron-spy:` |
| Sample ports (member 0/1/2) | Archive 9001/9101/9201, Ingress 9002/9102/9202, Consensus 9003/9103/9203, Log 9004/9104/9204, Catchup 9005/9105/9205 |
| Intervals/limits | leader heartbeat/NewLeadershipTerm 200 ms; session timeout 10 s (`aeron.cluster.session.timeout`); max clients 10 |
| Versions seen | client protocol 768 (0.3.0); consensus protocolVersion 65536; appVersion 1; timeUnit MILLIS |
| EventCode | OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4 |
| CloseReason | CLIENT_ACTION, SERVICE_ACTION, TIMEOUT |
| ClusterAction | SUSPEND 0, RESUME 1, SNAPSHOT 2. Optional flags at 28 since v11, 1 for standby. |
| AdminRequestType / ResponseCode | SNAPSHOT / OK, ERROR, UNAUTHORISED_ACCESS |
| ClusterTimeUnit | MILLIS, MICROS, NANOS |
| JoinLog.role | 0 FOLLOWER, 1 CANDIDATE, 2 LEADER; maxLogPosition Long.MAX_VALUE = 9223372036854775807 |
| Egress sources | CM (SessionEvent, Challenge, NewLeaderEvent, AdminResponse); Clustered Service (SessionMessageHeader) |
| ClusterSession.Action | CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT |
| Legacy membership templates | 35 and 70–74 marked deprecated in schema v12. 25 and 106 remain defined. |
| SessionEvent body | 36 B at v12; code i32 at 28, optional version i32 at 32, detail at acting block end |
| Challenge body | 16 B: correlation id at 0, session id at 8, then length-prefixed bytes |
| NewLeadershipTerm.isStartup | The leader’s startup flag during election replay and readiness. A steady-state canvass reply sends false. |
| Cluster termination | After local services terminate, the leader can finish when followers reach the termination position or its deadline expires. |
| BackupQuery.version | Client protocol semantic version 0.3.0 (768). The agent cycles through a shuffled endpoint list. |
