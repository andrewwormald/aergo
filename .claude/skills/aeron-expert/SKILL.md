---
name: aeron-expert
description: Answer detailed questions about Aeron Transport, Archive, and Cluster internals, from shared memory and flow control through recordings, elections, and SBE. Use the tagged Aeron sources when checking protocol or runtime behavior in the Aergo Go client.
---

# Aeron expert

The baseline is Aeron **1.44.0** for Transport and Archive, and **1.47.0** for Cluster. The chapters identify later behavior explicitly. The Aeron Files supplied worked examples and traces. The official Java source, SBE schemas and the matching dependencies define layouts and behavior.

## Answering protocol

1. Use the quick reference for common constants. Read the routed chapter for guards, field layouts, examples and provenance.
2. Identify the relevant release. For an exact number or behavior, cite the implementation or schema at that release. For an inference, show how it follows from the source. Use the wiki for explanatory context and its versioned guidance.
3. Use chapter 00 for the glossary and chapter 09 for the follower-offline trace. Interpret the trace with the corresponding chapter on the runtime or wire protocol and keep observations from the sample distinct from release-wide guarantees.
4. Chapters 10–12 preserve the verification reports and supporting tables. The upstream implementation at the selected version resolves conflicts, including where these audit references predate a correction.
5. Use `references/INDEX-source-pages.md` to find bundled example pages and source links. The follower-offline trace is distilled in chapter 09. If a question depends on an omitted event or payload, consult the original trace.

## Routing table
| Topic | Chapter file |
|---|---|
| What Aeron/Transport/Archive/Cluster are, glossary, agents/duty cycles (Agrona), change log, "which page covers what" | references/00-overview-and-glossary.md |
| Memory-mapped files, cnc.dat layout, ring/broadcast buffers, counters buffers, log buffer files, terms, TermId/ActiveTermCount, tail counters, frame header, metadata section, padding, directory/file names, MTU/term limits, threading modes | references/01-transport-memory.md |
| Publication/subscription/image lifecycle, client<->driver command/event sequences, Sender/Receiver/Conductor duties, SETUP/SM/NAK, flow control, positions & limits (pub-lmt, snd-pos, rcv-hwm...), loss, cleaning, timers, MDC | references/02-transport-publications.md |
| Archive: catalog, segment files, recordings, control protocol, start/stop recording, replay, replay merge, auth, Archive files/mark file | references/03-archive.md |
| Cluster big picture, Raft mapping, streams/channels, members string, default/sample ports, message flow, determinism, snapshots overview, running a cluster | references/04-cluster-architecture.md |
| ClusterClient (AeronCluster) connect state machine/leader redirect, cluster directory files, recording.log, mark files, ALL counters, ClusterTool, ClusterBackup | references/05-cluster-client-files-counters-tools.md |
| Consensus Module & Clustered Service: duty cycles, sessions & auth/challenge, ingress->log, services, timers, cluster time, snapshots in CM/service | references/06-consensus-module-and-service.md |
| Elections: every state, transitions, timeouts, voting rules, replication/catchup/replay, message-by-state matrix | references/07-elections.md |
| Every cluster message with fields, stream ids per family, channels, SBE header, template ids | references/08-cluster-messages.md |
| Historical verification reports and upstream source pointers | references/10-official-verification-errata.md |
| Verification supplements: byte layouts (log buffer, frames, cnc.dat, catalog, mark files, recording.log), enums, SBE message table with offsets, state tables, command/event ids | references/11-official-supplements.md |
| Release configuration properties, defaults, env vars (C driver), counters, wiki-vs-code discrepancies | references/12-official-config-and-defaults.md |
| Real traced example: 3 nodes, multiple leadership terms, follower offline then catching up (actual payloads/values) | references/09-cluster-deep-dive-trace.md |

# Quick reference

## 01 · Transport memory, log buffers and CnC

[01-transport-memory.md](references/01-transport-memory.md) · Aeron 1.44.0

| Item | Value |
|---|---|
| Files | `cnc.dat`, `loss-report.dat`, `publications/<regId>.logbuffer`, `images/<regId>.logbuffer` (memory-mapped files in the configured Aeron directory) |
| Log buffer layout | Three equal terms, optional alignment padding, then 4 KiB metadata starting at file length − 4,096 |
| Term length | 2^16 .. 2^30 (64 KB - 1 GB); max msg = termLength/8, <= 16 MB |
| Active term / id | `count % 3`; `InitialTermId + count` |
| Tail counter | 64-bit: TermId (hi 32) / term offset (lo 32) |
| Frame header | 32 bytes: 0 len(4), 4 ver(1), 5 flags(1), 6 type(2), 8 termOffset(4), 12 session(4), 16 stream(4), 20 termId(4), 24 reservedValue(8) |
| Frame alignment | 32 bytes |
| DATA flags | BEGIN 0x80, END 0x40, EOS 0x20. Unfragmented DATA uses BEGIN + END (0xC0). |
| UDP and IPC defaults | MTU 1,408 B (payload max 1,376 B); default term length 16 MiB UDP, 64 MiB IPC |
| Page size | default 4 KB, up to 1 GB |
| Metadata offsets (from section start) | 0x00 tail0, 0x08 tail1, 0x10 tail2, 0x18 activeTermCount, 0x80 EOS pos, 0x88 isConnected, 0x8C activeTransportCount, 0x100 regId(8), 0x108 initialTermId, 0x10C hdrLen, 0x110 MTU, 0x114 termLen, 0x118 pageSize, 0x140 default frame header (32B) |
| Network Image metadata | The receiver-side Image correlation ID identifies the Image, names the log file, and is stored at metadata offset 0x100. |
| Connected flag | Set according to driver connection state. For a network publication, configured simulated connection can count a local spy. |
| Example 64KB log file | metadata at 0x30000, file end 0x31000 |
| cnc.dat header | 48 B (aligned 128): ver, 5 lengths, liveness timeout 10 s, start ts, PID |
| Default cnc sections | to-driver 1 MB + 0x300; to-clients 1 MB + 0x80; counters meta 4 MB; counter values 1 MB; error log 1 MB; total 8,389,632 -> 8,392,704 file |
| Multi-driver check | Heartbeat at the configured driver timer interval (1 s default). `aeron.driver.timeout` defaults to 10 s. `aeron.dir.delete.on.start=true` skips the liveness check. |
| Threading modes | INVOKER (caller), SHARED (1 thread), SHARED_NETWORK (2), DEDICATED (3, default) |
| Subscriptions | reliable by default; not thread-safe; round-robin over Images |
| Counter capacity | 8,192 by default, 128 B per value record and 512 B per metadata record |
| Default CnC section starts | 128, 1,049,472, 2,098,176, 6,292,480, 7,341,056 |
| Frame commit | Read length with acquire semantics; positive is ready, PAD advances without delivery |

## 02 · Publications, image lifecycle and flow control

[02-transport-publications.md](references/02-transport-publications.md) · Aeron 1.44.0

| Item | Value |
|---|---|
| SETUP interval | 100 ms |
| Sender connection timeout | 5 s since the last SM clears receiver presence. The driver reduces pub-lmt to snd-pos when neither receiver requirements nor the simulated spy condition is met. |
| Conductor resource timer check | Every 1 s by default. Rechecks connection state and timeouts. |
| Image liveness timeout | 10 s since last packet |
| DRAINING → LINGER | Drained and five configured SM timeouts elapsed (1 s with the 200 ms default) |
| Blocked tryClaim unblock | > 15 s -> PAD, UNBLOCKED_PUBLICATIONS++ |
| Default receiver window | min(128 KB, termLength/2) |
| Publication window | Half a term by default; configured positive window capped at half a term |
| Offer position check | Java checks the starting position against pub-lmt. An accepted offer can end above the current limit. |
| Network pub-lmt | `min(snd-pos, spy positions...) + termWindowLength` while eligible, otherwise reduced to `snd-pos` |
| IPC pub-lmt | `min(sub-pos) + termWindowLength` on crossing the trip limit. With no subscribers, reduced to the consumer position. |
| snd-lmt | Flow-control strategy applied to receiver positions and windows; min/tagged can also lower the limit on idle. |
| Publication clean point | Minimum sender and participating spy positions minus a term. The sender position supplies the bound when no spy participates. IPC cleans to minimum subscriber position or consumer position. |
| Image clean point | `min(sub-pos) - termLength` |
| Conductor rebuild start | max(current rebuild position, highest subscriber position) |
| Tail counter | TermId in high 32, TermOffset in low 32; TC0 start 0x3ed00000000 for TermId 1005 |
| Frame alignment | 32 bytes; DATA header 32 bytes |
| tryClaim max | MTU - 32 |
| Counters | pub-pos, pub-lmt, snd-pos, snd-lmt, snd-bpe, rcv-pos, rcv-hwm, sub-pos, rcv-channel |
| System counters | SENDER_FLOW_CONTROL_LIMITS, UNBLOCKED_PUBLICATIONS, SHORT_SENDS |
| Files | publications/<regId>.logbuffer, images/<regId>.logbuffer, loss-report.dat, cnc.dat |
| Client->driver | PublicationMessage, SubscriptionMessage (to-driver ManyToOneRingBuffer) |
| Driver->client | PublicationBuffersReady, SubscriptionReady, ImageReady, image-unavailable (to-clients BroadcastTransmitter) |
| Frames | SETUP, DATA, PAD, SM, NAK, RTTM, heartbeat (idle) |
| PublicationImage states | INIT → ACTIVE → DRAINING → LINGER → DONE |
| MDC dynamic example | `aeron:udp?control=localhost:40456\|control-mode=dynamic` ; sub `aeron:udp?endpoint=localhost:40457\|control=192.168.0.1:40456\|control-mode=dynamic` |
| MDC manual example | `aeron:udp?control=localhost:40456\|control-mode=manual` ; `addDestination("aeron:udp?endpoint=localhost:30567")` |
| ReplayMerge live join | Gap ≤ min(term length / 4, 32 MiB); see Archive chapter |
| Heartbeat wire encoding | 32-byte DATA header with encoded frame length 0, BEGIN/END flags and optional EOS |
| New network image | Starts at SETUP term id and offset; an extra subscriber on an existing image joins at the minimum of rebuild/subscriber positions |
| NAK delays in 1.44.0 | 100 µs initial unicast delay; 10 ms retry with default ratio |

## 03 · Archive files, recording and replay

[03-archive.md](references/03-archive.md) · Aeron 1.44.0

| Item | Value |
|---|---|
| Segment filename | `<recordingId>-<segmentFileBasePosition>.rec` |
| Segment length | Configured power of two, 64 KiB to 1 GiB, default 128 MiB. Effective length is at least the recording term length. |
| Catalog file | `archive.catalog`: 32-byte file header; entry = 32-byte entry header + 80-byte descriptor + three strings and padding. Entry-size alignment 64 B (legacy 1024 B). |
| Mark file | `archive-mark.dat` (MarkFileHeader + DistinctErrorLog); timestamp every 1 s; startup exits if timestamp < 10 s old |
| Default dir | `aeron-archive` under working dir |
| Sentinels | stopPosition -1 (active); stopTimestamp -1 (unset) |
| Frame alignment | 32 bytes (replayPosition multiple of 32) |
| Control defaults | UDP enabled with no channel default, request stream 10. Local Archive listener: `aeron:ipc`, stream 10 at 1.44.0. Client response stream 20. |
| Threading | INVOKER 0 / SHARED 1 / DEDICATED 3 (default) |
| ReplayBuffer | 1 MB (`aeron.archive.file.io.max.length`) |
| Replay connect timeout | 5 s -> INACTIVE |
| ReplaySession states | INIT → REPLAY → INACTIVE → DONE. A length of −1 requests the entire available range. |
| Replay length | The position check uses each frame’s start. Replay can send the complete final DATA frame across a non-frame-aligned bound. |
| replaySessionId | upper 32 = replayId (from 1), lower 32 = replay Publication sessionId |
| SourceLocation | LOCAL 0 for a sending-side UDP spy, REMOTE 1 for a receiving-side UDP subscription. IPC is resolved independently. |
| Recorder counters | 44 max write ns, 45 total write bytes, 46 total write ns (example ids) |
| Replayer counters | 47 max read ns, 48 total read bytes, 49 total read ns (example ids) |
| Recording events | RecordingStarted / RecordingProgress / RecordingStopped (disabled by default, configured publication URI, dynamic UDP MDC by default) |
| Padding and progress | The recorder writes the PAD header and advances across the full padding. Progress notifications can coalesce. |
| ReplayMerge live join | UDP manual MDS, gap ≤ min(term length / 4, 32 MiB) |
| Session creation | AuthConnectRequest -> ControlSession(controlSessionId) -> ControlResponse(OK) |
| Recording example | TermLength 2 MB, InitialTermId 1005, segment 4 MB: `0-0.rec`, `0-4194304.rec` |
| Archive wire schema | 101 v9 at 1.44.0, v10 at 1.47.0. ReplayRequest id 6, BoundedReplayRequest id 18. |
| Valid stopped replay start | 32-byte aligned, at or after recording start and strictly before stop |

## 04 · Cluster architecture, ports and streams

[04-cluster-architecture.md](references/04-cluster-architecture.md) · Aeron 1.47.0

- Members string: `id,ingress,consensus,log,catchup,archive[,archiveResp[,egressResp]]|...` (6-8 fields; `member.endpoints` 5 fields). Quorum `(n>>1)+1`: 1/2/3/4/5 -> 1/2/2/3/3.
- Sample ports (aeron-samples only): `9000 + 100*member + {1 archive, 2 ingress, 3 consensus, 4 log, 5 catchup, 6 log-control (unused)}`. Library defaults: none.
- Streams: log 100 | ingress 101 | egress 102 | replay 103 | CM->svc 104 | svc->CM 105 | svc snapshot 106 | CM snapshot 107 | consensus 108 | Archive request 10 / client response default 20 / events 30. The CM’s auto-created local response stream is 120 for cluster 0 at default settings.
- Default channels: log `aeron:udp?term-length=64m` (MDC); consensus `aeron:udp?term-length=64k`; ipc control `aeron:ipc?term-length=128k`; snapshot `aeron:ipc?alias=snapshot`; replay `aeron:ipc`; follower catchup `aeron:udp`; leader archive control `aeron:udp?term-length=64k`; ingress/egress/replication: none.
- Timers: session 10 s, leader heartbeat timeout 10 s, heartbeat interval 200 ms, election timeout 1 s, status interval 100 ms, canvass (startup) 60 s, termination 10 s, max sessions 10, service count 1, ingress/log fragment limit 50.
- Enums: `State` INIT0 ACTIVE1 SUSPENDED2 SNAPSHOT3 QUITTING4 TERMINATING5 CLOSED6; `ClusterAction` SUSPEND0 RESUME1 SNAPSHOT2 (+flags); Toggle INACTIVE0 NEUTRAL1 SUSPEND2 RESUME3 SNAPSHOT4 SHUTDOWN5 ABORT6 STANDBY_SNAPSHOT7; `EventCode` OK0 ERROR1 REDIRECT2 AUTHENTICATION_REJECTED3 CLOSED4; `CloseReason` CLIENT_ACTION0 SERVICE_ACTION1 TIMEOUT2; `ClusterTimeUnit` MILLIS0 MICROS1 NANOS2.
- Raft mapping: leadershipTermId is the term, position is the log byte index, and type id 203 is the commit-position counter. AppendPosition reports a member’s recorded progress. NewLeadershipTerm carries next-term boundaries and the leader’s current position for catch-up.
- Election states for data transfer: FOLLOWER_LOG_REPLICATION 9 (replication), FOLLOWER_CATCHUP_INIT/AWAIT/CATCHUP 11/12/13 (catchup), LEADER_LOG_REPLICATION 5.
- Live-join window for catchup: `min(termLength/4, 32 MiB)`.
- Snapshot: manual; toggle SNAPSHOT -> `ClusterAction` SNAPSHOT in the Log; one CM recording + one per service, same position, appended to `recording.log`; Snapshot marker type ids: CM 1, service 2.
- Cluster time: epoch, ms default (`aeron.cluster.clock`); `TimerEvent` keyed by correlationId; wheel 8 ms x 128.
- Membership is configured at startup. Open-source members can receive standby snapshots from a standby deployment.
- Schema 111 v12 @1.47.0 (v18 master). Java: system properties only.

## 05 · Cluster client, files, counters and tools

[05-cluster-client-files-counters-tools.md](references/05-cluster-client-files-counters-tools.md) · Aeron 1.47.0

| Item | Value |
|---|---|
| Client class | `io.aeron.cluster.client.AeronCluster` (Configuration, Context, AsyncConnect inner classes) |
| Egress channel example | `aeron:udp?endpoint=<client host>:0` (0 = ephemeral, resolved and sent in SessionConnectRequest) |
| Ingress channel | UDP with an optional endpoint map. IPC ingress is opt-in (`aeron.cluster.ingress.ipc.allowed`) and leader-only. |
| Ingress endpoints | `0=<host>:<port>,1=<host>:<port>,2=<host>:<port>` |
| Default Ingress publication | ExclusivePublication (ConcurrentPublication configurable) |
| AsyncConnect | CREATE_EGRESS_SUBSCRIPTION (−1), CREATE_INGRESS_PUBLICATIONS (0), AWAIT_PUBLICATION_CONNECTED (1), SEND_MESSAGE (2), POLL_RESPONSE (3), CONCLUDE_CONNECT (4), DONE (5) |
| EventCodes handled | OK, AUTHENTICATION_REJECTED, ERROR, REDIRECT |
| Connect result | clusterSessionId, leadershipTermId, leaderMemberId |
| Auto-reconnect | No (follows leader changes only) |
| Auth default | off; empty CredentialsSupplier; no-op Authenticator |
| CM files | recording.log and node-state.dat in clusterDir. cluster-mark.dat in markFileDir, with a link in clusterDir when separate. |
| Service mark file | cluster-mark-service-<id>.dat in markFileDir (defaults to clusterDir) |
| Transient files | cnc.dat, loss-report.dat, log buffers (deleted at Media Driver start) |
| Persistent | Archive Recordings (log segments, snapshots), archive.catalog, archive-mark.dat |
| recording.log fields | recordingId, leadershipTermId, termBaseLogPosition, logPosition, timestamp, serviceId, type, isValid, entryIndex |
| recording.log | 64-byte alignment, TERM 0, SNAPSHOT 1, STANDBY_SNAPSHOT 2; CM service id −1; an uncommitted term log position is −1 |
| Example snapshot positions | 1408 (term 0), 4960 (term 1); term 0 ended at 1504 |
| Key CM counters (sample id) | Errors 55, CM state 56, election state 57, election count 58, term id 59, node role 60, commit-pos 61, control toggle 62, node control toggle 63, snapshot count 64, timed-out clients 65, max cycle 66, cycle exceeded 67, max snapshot duration 68, snapshot exceeded 69 |
| Key service counters (sample id) | errors 75, max cycle 76, cycle exceeded 77, snapshot max 78, snapshot exceeded 79 |
| Archive counters (sample id) | max cycle 41, exceeded 42, control sessions 43, recording sessions 44, replay sessions 45, recorder max write 46, write bytes 47, write time 48, replayer max read 49, read bytes 50, read time 51 |
| Heartbeat counters | 40 archive (id=1), 54 consensus-module-0-0 (id=17), 74 clustered-service-0-0 (id=37) |
| AppendPosition | Archive `rec-pos` counter (sample id 127) |
| Cycle-time threshold in sample | 1000000000 ns |
| ClusterControl.ToggleState | INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7 |
| ClusterTool | uses mark file's control channel + CM streamId + service streamId; IPC publication to CM, subscription on service stream; `recording-log` prints recording.log |
| ClusterBackup | Copies snapshots and log to local Archive. States BACKUP_QUERY 0 through CLOSED 7. |
| Redirect | Reuse or create leader publication and close others. Continue AWAIT_PUBLICATION_CONNECTED. |
| Default timeouts | Client connect 5 s; server session inactivity 10 s |
| Node state | 8-byte file prefix followed by 16-byte record headers (schema 112); candidate term frame at offset 8 |

## 06 · Consensus Module and Clustered Service

[06-consensus-module-and-service.md](references/06-consensus-module-and-service.md) · Aeron 1.47.0

| Item | Value |
|---|---|
| CM slow tick | 10 ms idle cadence; eligible again on the next cycle after productive work |
| CS slow tick | 1 ms |
| Mark file update / staleness | 1 s / 10 s |
| Session timeout | 10 s (`aeron.cluster.session.timeout`, `SESSION_TIMEOUT_DEFAULT_NS`) |
| Leader heartbeat timeout | 10 s (`aeron.cluster.leader.heartbeat.timeout`) |
| Commit/AppendPosition resend | Steady-state commit on advancement or heartbeat. Follower append position on progress or heartbeat. Default interval 200 ms. |
| CM role and state | FOLLOWER initially. State codes INIT 0, ACTIVE 1, SUSPENDED 2, SNAPSHOT 3, QUITTING 4, TERMINATING 5, CLOSED 6. |
| ClusterSession.State | INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, REJECTED, OPEN, CLOSING, INVALID, CLOSED |
| ClusterSession.Action | CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT |
| SessionEvent codes | OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4 |
| CloseReason | CLIENT_ACTION, SERVICE_ACTION, TIMEOUT (NULL_VAL when open) |
| SnapshotMarker | typeId(long: 1 CM,2 CS), logPosition(long), leadershipTermId(long), index(int,0), mark(BEGIN/SECTION/END), timeUnit(MILLIS/MICROS/NANOS), appVersion(int, 0.0.1) |
| CM snapshot | BEGIN, ConsensusModule, OPEN/CLOSING ClusterSession records, Timer records, each PendingMessageTracker and its raw pending messages, END, optional extension data |
| Service snapshot | BEGIN, ClientSession records, END, then application data |
| ClientSession snapshot | clusterSessionId long, responseStreamId int, responseChannel String, encodedPrincipal byte[] |
| CM files | recording.log and node-state.dat in clusterDir. cluster-mark.dat is in the mark directory. |
| Service mark file | cluster-mark-service-<id>.dat in markFileDir (defaults to clusterDir) |
| CM adapters | Consensus, Ingress, Log, ConsensusModule |
| CS adapters | BoundedLogAdapter (Log, <= commit-pos), ServiceAdapter |
| Service msgs (CM->CS) | JoinLog, ServiceTerminationPosition, RequestServiceAck |
| CS->CM msgs | SessionMessageHeader, ScheduleTimer, CancelTimer, ServiceAck, CloseSession |
| Log msgs seen by CS | SessionMessageHeader, TimerEvent, SessionOpenEvent, SessionCloseEvent, ClusterActionRequest, NewLeadershipTermEvent |
| Followers' offer | `ClientSession.MOCKED_OFFER` |
| Follower commit | Poll through min(leader-notified commit, local append/recording stop). Publish the actual adapter position to gate services. |
| Leader commit | Minimum of quorum position and local recorded append position. Notify on progress or at the heartbeat interval. |

## 07 · Elections, replication and catch-up

[07-elections.md](references/07-elections.md) · Aeron 1.47.0

| Item | Value |
|---|---|
| Happy leader path | INIT, CANVASS, NOMINATE, CANDIDATE_BALLOT, LEADER_LOG_REPLICATION, LEADER_REPLAY, LEADER_INIT, LEADER_READY, CLOSED |
| Happy follower path | INIT, CANVASS, (NOMINATE,) FOLLOWER_BALLOT, FOLLOWER_REPLAY, FOLLOWER_LOG_INIT, FOLLOWER_LOG_AWAIT, FOLLOWER_READY, CLOSED |
| Catchup path | FOLLOWER_REPLAY -> FOLLOWER_CATCHUP_INIT -> FOLLOWER_CATCHUP_AWAIT -> FOLLOWER_CATCHUP -> FOLLOWER_LOG_INIT -> FOLLOWER_READY |
| Replication path | -> FOLLOWER_LOG_REPLICATION (1 term) -> CANVASS (repeat) |
| CanvassPosition interval | 100 ms |
| Election timeout | 1 s (`aeron.cluster.election.timeout`) |
| Nomination deadline | random <= 500 ms |
| Startup canvass timeout | 60 s from CANVASS state entry until the startup election first leaves CANVASS; unanimity can proceed earlier |
| Leader heartbeat timeout | 10 s (`aeron.cluster.leader.heartbeat.timeout`) |
| `aeron.cluster.leader.heartbeat.interval` | 200 ms default for leader new-term/commit retransmission and follower position heartbeats |
| LEADER_READY | At first checks positions of members with recorded ballots. After 10 s by default, a quorum at the required position is sufficient. |
| Catch-up live join | Image position reaches max(catchup join, catchup commit) minus min(term length / 4, 32 MiB) |
| replayChannel / replayStreamId | `aeron:ipc` / 103 |
| logStreamId | 100 |
| JoinLog role | 0 FOLLOWER (replay), 2 LEADER (live) |
| APPEND_POSITION_FLAG_CATCHUP | flags=1 |
| candidateTermId | highest seen + 1; in node-state.dat |
| Vote rules | once per candidateTermId; negative if term <=, or voter's log more recent; positive in CANVASS/NOMINATE/CANDIDATE_BALLOT/FOLLOWER_BALLOT |
| Win | Unanimity (allowing the gracefully closed leader exception and requiring quorum), or after the ballot timeout a quorum with no negative vote for that candidate term |
| RequestVote empty-log values | logLeadershipTermId -1, logPosition 0 |
| Messages ignored in INIT | AppendPosition, CommitPosition |
| onNewLeadershipTerm accepted in | CANVASS; FOLLOWER_BALLOT/CANDIDATE_BALLOT (same term) |
| onReplayNewLeadershipTermEvent accepted in | FOLLOWER_CATCHUP, FOLLOWER_REPLAY |
| Example positions | A=1312, B=2848, C=4064, D=6496 (moving 6592, 6656, 6880) |
| Example JoinLog ids | replay session 1448296859 (stream 103), live 1448296858 (stream 100) |
| Triggers | Relevant newer-term traffic, unexpected recording stop, inactive quorum, leader heartbeat timeout, or log Image closure |
| Election states | Counter codes 0–17, INIT through CLOSED; see §3 |
| Follower replay versus live | Local bounded Archive replay on stream 103; in-term catch-up and live log use stream 100 |

## 08 · Cluster wire messages and SBE

[08-cluster-messages.md](references/08-cluster-messages.md) · Aeron 1.47.0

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
