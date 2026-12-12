---
name: aeron-expert
description: Expert on Aeron Transport, Aeron Archive and Aeron Cluster internals (as documented by The Aeron Files, theaeronfiles.com). Use for any question about Aeron - term/log buffers, memory-mapped files (cnc.dat, log buffer metadata, frame headers), publications/subscriptions/images, media driver, flow control, Archive recordings/replay/catalog, Cluster consensus module, clustered service, Raft mapping, elections and states, cluster messages (SBE), cluster ports/endpoints/streams, counters, recording.log, snapshots, ClusterTool. Also use when working on the aergo Go client and a protocol detail must be checked.
---

# Aeron expert

You are the expert on Aeron. This skill is a knowledge base distilled from EVERY page of https://theaeronfiles.com (90 pages crawled in full, Dec 2026; 89 bundled verbatim, the 90th is a 4 MB trace distilled in chapter 09). Transport and Archive pages are based on Aeron as of late 2023; Cluster pages on Aeron 1.47.0 (early 2025). The site is an unofficial, internals-focused description by Chris Smith.

## How to answer (protocol)
1. Find the answer in the CORE section below first (cheat-sheets of every chapter). If it is there and the question is simple, answer from it.
2. Otherwise read the relevant chapter from `references/` (routing table below). Chapters are lossless, organised by topic and end with an Expert FAQ (30-50 Q&As) - grep the FAQ first. For broad or architectural questions, read the whole chapter(s); the user wants depth and the context budget is intended to be spent.
3. File index: `references/INDEX-source-pages.md`. NOTE: chapters are 55-190 KB and exceed the Read tool's single-read limit - read them in chunks with offset/limit (or grep the FAQ/headings first). For exact wording, tables, hexdumps, or when a chapter says UNVERIFIED/DERIVED/garbled, read the verbatim page in `references/source-pages/<section>__<page>.md` (path segments joined by `__`; e.g. aeron-transport/log-buffers -> `aeron-transport__log-buffers.md`). Source GitHub links per page are in `references/source-links/`.
4. Distinguish clearly in your answer between: (a) stated by the site, (b) DERIVED (arithmetic/inference from the site), (c) OUTSIDE-SOURCE (from other knowledge or the aergo Go code) and (d) not covered. Never present (b)-(d) as (a). Quote exact numbers, names and offsets. Cite the page, e.g. [aeron-transport/log-buffers].
5. If a source statement is internally inconsistent, say so (see KNOWN SOURCE ISSUES).
6. The 4 MB raw trace of the follower-offline deep dive is not bundled; chapter 09 is its distillation. Re-fetch https://theaeronfiles.com/aeron-cluster/deep-dives/follower-offline-multiple-leadership-terms/ only if a trace detail is missing (the host must be allowed by the network).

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
| Real traced example: 3 nodes, multiple leadership terms, follower offline then catching up (actual payloads/values) | references/09-cluster-deep-dive-trace.md |

## KNOWN SOURCE ISSUES / CAVEATS (read before answering numeric questions)
- cnc.dat page says the 1 MB counters-values buffer holds "32768 counters, each 128 bytes" - arithmetic gives 8192 (1 MiB/128 B); it also says "128 bits" once for the value area. State both and flag it. Chapter 01 has the derivation.
- Ports 9001-9205 are a SAMPLE layout on the cluster overview page (page says the choice of ports does not matter); the "9000+100*member+k" formula is derived. Members string order is `id,ingress,consensus,log,catchup,archive` (archive LAST), though the sample port table lists archive first. There is no hard-coded default ingress port stated on the site beyond this sample.
- Canvass timeout: 60 s on the first CANVASS after startup (`aeron.cluster.startup.canvass.timeout`), otherwise 10 s (`aeron.cluster.leader.heartbeat.timeout`); one state-machine example page shows 10 s.
- The site gives NO byte layouts for: Archive catalog / archive mark file, cluster-mark.dat, node-state.dat, SETUP/SM/NAK/RTTM frames, SBE message header/template ids (chapter 08 fills a few from the aergo Go code, tagged OUTSIDE-SOURCE). Say so rather than guess.
- Page field order for some cluster messages differs from wire order (SessionCloseRequest, NewLeaderEvent, Challenge) - chapter 08 has a comparison.
- Stream ids are not in page text; derived from SVG ids and the trace: Log 100, Ingress 101, Egress 102 (client-chosen), Replay 103, CM->service 104, service->CM 105 (mapping of 104/105 not stated), Consensus 108, Archive control request 10 / response 20.
- Several pages are TODO stubs (Cluster Backup, snapshot process, parts of PendingServiceMessageTracker); Replay Merge and MDC pages are drafts/rough notes; Aeron Premium is not documented.
- Offsets in the cnc.dat, log-buffer metadata and frame-header tables are mostly DERIVED from the page's hexdumps/sizes, not stated; if a CORE row gives an offset without a tag, treat it as derived and say so.
- Counter ids in samples differ between pages/traces (e.g. Archive recorder 44-46 vs 46-48): they are sample ids from different AeronStat dumps, never constants.
- Stream 104 vs 105: CM<->service IPC streams; chapter 08 asserts Service(CM->service)=104 and ConsensusModule(service->CM)=105 from SVG ids, the page text does not state it.
- Chapters tag uncertain content with UNVERIFIED / DERIVED / OUTSIDE-SOURCE / (NOT IN SOURCE). Preserve those tags in answers.

# CORE KNOWLEDGE (quick-reference sections of every chapter, inlined)


# CORE 00: Overview, glossary, change log  (full chapter: references/00-overview-and-glossary.md)

(no quick reference section)


# CORE 01: Transport: memory-mapped files, log buffers, cnc.dat  (full chapter: references/01-transport-memory.md)

## Quick reference

| Item | Value |
|---|---|
| Files | `cnc.dat`, `loss-report.dat`, `publications/<regId>.logbuffer`, `images/<regId>.logbuffer` (shared memory, `/dev/shm`) |
| Log buffer layout | 3 Terms + metadata (starting at 3 x termLength); file length multiple of page size |
| Term length | 2^16 .. 2^30 (64 KB - 1 GB); max msg = termLength/8, <= 16 MB |
| Active term / id | `count % 3`; `InitialTermId + count` |
| Tail counter | 64-bit: TermId (hi 32) / term offset (lo 32) |
| Frame header | 32 bytes: 0 len(4), 4 ver(1), 5 flags(1), 6 type(2), 8 termOffset(4), 12 session(4), 16 stream(4), 20 termId(4), 24 reservedValue(8) |
| Frame alignment | 32 bytes |
| Flags | B, E, S(tream end); unfragmented = B+E (0xC0) |
| Default MTU | 1408 (payload max 1376) |
| Page size | default 4 KB, up to 1 GB |
| Metadata offsets (from section start) | 0x00 tail0, 0x08 tail1, 0x10 tail2, 0x18 activeTermCount, 0x80 EOS pos, 0x88 isConnected, 0x8C activeTransportCount, 0x100 regId(8), 0x108 initialTermId, 0x10C hdrLen, 0x110 MTU, 0x114 termLen, 0x118 pageSize, 0x140 default frame header (32B) |
| Example 64KB log file | metadata at 0x30000, file end 0x31000 |
| cnc.dat header | 48 B (aligned 128): ver, 5 lengths, liveness timeout 10 s, start ts, PID |
| Default cnc sections | to-driver 1 MB + 0x300; to-clients 1 MB + 0x80; counters meta 4 MB; counter values 1 MB; error log 1 MB; total 8,389,632 -> 8,392,704 file |
| Multi-driver check | heartbeat every 1 s, active if within 10 s; directory deleted on clean start |
| Threading modes | INVOKER 0, SHARED 1, SHARED_NETWORK 2, DEDICATED 3 (default) |
| Subscriptions | reliable by default; not thread-safe; round-robin over Images |


# CORE 02: Transport: IPC/network publications, protocol flow, MDC  (full chapter: references/02-transport-publications.md)

## Quick reference

| Item | Value |
|---|---|
| SETUP interval | 100 ms |
| Sender connection timeout (since last SM) | 5 s -> hasReceivers=false -> pub-lmt=snd-pos |
| Conductor resource timer check | every 1 s (sets isConnected=false) |
| Image liveness timeout | 10 s since last packet |
| DRAINING -> LINGER | drained + >= 1 s (5 * SM timeout; SM timeout 200 ms DERIVED) |
| Blocked tryClaim unblock | > 15 s -> PAD, UNBLOCKED_PUBLICATIONS++ |
| Default receiver window | min(128 KB, termLength/2) |
| termWindowLength | termLength/2 |
| pub-lmt network | `snd-pos + termWindowLength` (or `snd-pos` if no receivers) |
| pub-lmt IPC | `min(sub-pos) + termWindowLength` |
| snd-lmt | flow control(min(sub-pos), receiverWindowLength) |
| Publication clean point | `snd-pos - termBufferLength` (IPC: `min(sub-pos)`) |
| Image clean point | `min(sub-pos) - termLength` |
| Conductor rebuild start | `max(sub-pos)` |
| Tail counter | TermId in high 32, TermOffset in low 32; TC0 start 0x3ed00000000 for TermId 1005 |
| Frame alignment | 32 bytes; DATA header 32 bytes |
| tryClaim max | MTU - 32 |
| Counters | pub-pos, pub-lmt, snd-pos, snd-lmt, snd-bpe, rcv-pos, rcv-hwm, sub-pos, rcv-channel |
| System counters | SENDER_FLOW_CONTROL_LIMITS, UNBLOCKED_PUBLICATIONS, SHORT_SENDS |
| Files | publications/<regId>.logbuffer, images/<regId>.logbuffer, loss-report.dat, cnc.dat |
| Client->driver | PublicationMessage, SubscriptionMessage (to-driver ManyToOneRingBuffer) |
| Driver->client | PublicationBuffersReady, SubscriptionReady, ImageReady, image-unavailable (to-clients BroadcastTransmitter) |
| Frames | SETUP, DATA, PAD, SM, NAK, RTTM, heartbeat (idle) |
| PublicationImage states named | DRAINING, LINGER |
| MDC dynamic example | `aeron:udp?control=localhost:40456\|control-mode=dynamic` ; sub `aeron:udp?endpoint=localhost:40457\|control=192.168.0.1:40456\|control-mode=dynamic` |
| MDC manual example | `aeron:udp?control=localhost:40456\|control-mode=manual` ; `addDestination("aeron:udp?endpoint=localhost:30567")` |
| Replay merge threshold | add live destination within 1/4 term length |


# CORE 03: Archive  (full chapter: references/03-archive.md)

## Quick reference

| Item | Value |
|---|---|
| Segment filename | `<recordingId>-<segmentFileBasePosition>.rec` |
| Segment length | power of 2, 64 KB..1 GB inclusive, >= 1 Term, default 128 MB |
| Catalog file | `archive.catalog` (series of RecordingDescriptor, schema aeron-archive-codecs.xml) |
| Mark file | `archive-mark.dat` (MarkFileHeader + DistinctErrorLog); timestamp every 1 s; startup exits if timestamp < 10 s old |
| Default dir | `aeron-archive` under working dir |
| Sentinels | stopPosition -1 (active); stopTimestamp -1 (unset) |
| Frame alignment | 32 bytes (replayPosition multiple of 32) |
| Control defaults | UDP: enabled=true, channel empty, stream 10; IPC: `aeron:ipc`, stream 10 |
| Threading | INVOKER 0 / SHARED 1 / DEDICATED 3 (default) |
| ReplayBuffer | 1 MB (`aeron.archive.file.io.max.length`) |
| Replay connect timeout | 5 s -> INACTIVE |
| ReplaySession states | INIT -> REPLAY -> (done) ; error -> INACTIVE |
| replaySessionId | upper 32 = replayId (from 1), lower 32 = replay Publication sessionId |
| SourceLocation | LOCAL=spy (sending end), REMOTE (receiving end), NULL_VAL (IPC) |
| Recorder counters | 44 max write ns, 45 total write bytes, 46 total write ns (example ids) |
| Replayer counters | 47 max read ns, 48 total read bytes, 49 total read ns (example ids) |
| Recording events | RecordingStarted / RecordingProgress / RecordingStopped (channel disabled by default; multicast or MDC) |
| Replay Merge | MDS, `control-mode=manual`; add live when within 1/4 term length; log buffer = 3 terms |
| Session creation | AuthConnectRequest -> ControlSession(controlSessionId) -> ControlResponse(OK) |
| Recording example | TermLength 2 MB, InitialTermId 1005, segment 4 MB: `0-0.rec`, `0-4194304.rec` |


# CORE 04: Cluster architecture, Raft mapping, ports, snapshots  (full chapter: references/04-cluster-architecture.md)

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


# CORE 05: Cluster client, files on disk, counters, tools  (full chapter: references/05-cluster-client-files-counters-tools.md)

## Quick reference

| Item | Value |
|---|---|
| Client class | `io.aeron.cluster.client.AeronCluster` (Configuration, Context, AsyncConnect inner classes) |
| Egress channel example | `aeron:udp?endpoint=<client host>:0` (0 = ephemeral, resolved and sent in SessionConnectRequest) |
| Ingress channel | `aeron:udp` or multicast |
| Ingress endpoints | `0=<host>:<port>,1=<host>:<port>,2=<host>:<port>` |
| Default Ingress publication | ExclusivePublication (ConcurrentPublication configurable) |
| AsyncConnect states | CREATE_EGRESS_SUBSCRIPTION -> CREATE_INGRESS_PUBLICATIONS -> AWAIT_PUBLICATION_CONNECTED -> SEND_MESSAGE -> POLL_RESPONSE -> CONCLUDE_CONNECT |
| EventCodes handled | OK, AUTHENTICATION_REJECTED, ERROR, REDIRECT |
| Connect result | clusterSessionId, leadershipTermId, leaderMemberId |
| Auto-reconnect | No (follows leader changes only) |
| Auth default | off; empty CredentialsSupplier; no-op Authenticator |
| CM files in clusterDir | cluster-mark.dat, recording.log, node-state.dat |
| Service files | cluster-mark-service-<id>.dat |
| Transient files | cnc.dat, loss-report.dat, log buffers (deleted at Media Driver start) |
| Persistent | Archive Recordings (log segments, snapshots), archive.catalog, archive-mark.dat |
| recording.log fields | recordingId, leadershipTermId, termBaseLogPosition, logPosition, timestamp, serviceId, type, isValid, entryIndex |
| recording.log types | TERM, SNAPSHOT; serviceId -1 = null; active term logPosition = -1 |
| Example snapshot positions | 1408 (term 0), 4960 (term 1); term 0 ended at 1504 |
| Key CM counters (sample id) | Errors 55, CM state 56, election state 57, election count 58, term id 59, node role 60, commit-pos 61, control toggle 62, node control toggle 63, snapshot count 64, timed-out clients 65, max cycle 66, cycle exceeded 67, max snapshot duration 68, snapshot exceeded 69 |
| Key service counters (sample id) | errors 75, max cycle 76, cycle exceeded 77, snapshot max 78, snapshot exceeded 79 |
| Archive counters (sample id) | max cycle 41, exceeded 42, control sessions 43, recording sessions 44, replay sessions 45, recorder max write 46, write bytes 47, write time 48, replayer max read 49, read bytes 50, read time 51 |
| Heartbeat counters | 40 archive (id=1), 54 consensus-module-0-0 (id=17), 74 clustered-service-0-0 (id=37) |
| AppendPosition | Archive `rec-pos` counter (sample id 127) |
| Cycle-time threshold in sample | 1000000000 ns |
| ToggleState | SUSPEND, RESUME, SNAPSHOT (ClusterControl.java#L43) |
| ClusterTool | uses mark file's control channel + CM streamId + service streamId; IPC publication to CM, subscription on service stream; `recording-log` prints recording.log |
| Cluster Backup | undocumented in source (stub) |


# CORE 06: Consensus Module and Clustered Service  (full chapter: references/06-consensus-module-and-service.md)

## Quick reference
| Item | Value |
|---|---|
| CM slow tick | 10 ms |
| CS slow tick | 1 ms |
| Mark file update / staleness | 1 s / 10 s |
| Session timeout | 10 s (`aeron.cluster.session.timeout`, `SESSION_TIMEOUT_DEFAULT_NS`) |
| Leader heartbeat timeout | 10 s (`aeron.cluster.leader.heartbeat.timeout`) |
| Commit/AppendPosition resend | on change or 200 ms |
| Initial role | FOLLOWER; after onStart state `ConsensusModule.State.ACTIVE` |
| ClusterSession.State | INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, REJECTED, OPEN, CLOSING, INVALID, CLOSED |
| ClusterSession.Action | CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT |
| SessionEvent codes | OK, CLOSED, ERROR, REDIRECT |
| CloseReason | CLIENT_ACTION, SERVICE_ACTION, TIMEOUT (NULL_VAL when open) |
| SnapshotMarker | typeId(long: 1 CM,2 CS), logPosition(long), leadershipTermId(long), index(int,0), mark(BEGIN/SECTION/END), timeUnit(MILLIS/MICROS/NANOS), appVersion(int, 0.0.1) |
| CM snapshot | START, ConsensusModule, ClusterSession*, Timer*, PendingMessageTracker*, END |
| CS snapshot | START, ClientSession*, END, app state |
| ClientSession snapshot | clusterSessionId long, responseStreamId int, responseChannel String, encodedPrincipal byte[] |
| CM mark/other files | cluster-mark.dat, node-state.dat, recording.log |
| CS mark file | `cluster-mark-service-<id>.dat` (diagrams vary in how they abbreviate it; see chapter 05) |
| CM adapters | Consensus, Ingress, Log, ConsensusModule |
| CS adapters | BoundedLogAdapter (Log, <= commit-pos), ServiceAdapter |
| Service msgs (CM->CS) | JoinLog, ServiceTerminationPosition, RequestServiceAck |
| CS->CM msgs | SessionMessageHeader, ScheduleTimer, CancelTimer, ServiceAck, CloseSession |
| Log msgs seen by CS | SessionMessageHeader, TimerEvent, SessionOpenEvent, SessionCloseEvent, ClusterActionRequest, NewLeadershipTermEvent |
| Followers' offer | `ClientSession.MOCKED_OFFER` |


# CORE 07: Elections (full state machine)  (full chapter: references/07-elections.md)

## Quick reference

| Item | Value |
|---|---|
| Happy leader path | INIT, CANVASS, NOMINATE, CANDIDATE_BALLOT, LEADER_LOG_REPLICATION, LEADER_REPLAY, LEADER_INIT, LEADER_READY, CLOSED |
| Happy follower path | INIT, CANVASS, (NOMINATE,) FOLLOWER_BALLOT, FOLLOWER_REPLAY, FOLLOWER_LOG_INIT, FOLLOWER_LOG_AWAIT, FOLLOWER_READY, CLOSED |
| Catchup path | FOLLOWER_REPLAY -> FOLLOWER_CATCHUP_INIT -> FOLLOWER_CATCHUP_AWAIT -> FOLLOWER_CATCHUP -> FOLLOWER_LOG_INIT -> FOLLOWER_READY |
| Replication path | -> FOLLOWER_LOG_REPLICATION (1 term) -> CANVASS (repeat) |
| CanvassPosition interval | 100 ms |
| Election timeout | 1 s (`aeron.cluster.election.timeout`) |
| Nomination deadline | random <= 500 ms |
| Startup canvass timeout | 60 s (`aeron.cluster.startup.canvass.timeout`) |
| Leader heartbeat timeout | 10 s (`aeron.cluster.leader.heartbeat.timeout`) |
| Leader heartbeat interval | 200 ms (NewLeadershipTerm; CommitPosition if changed or 200 ms) |
| LEADER_READY quorum wait | 10 s |
| Catchup near | 1/4 term length of Log log buffer |
| replayChannel / replayStreamId | `aeron:ipc` / 103 |
| logStreamId | 100 |
| JoinLog role | 0 FOLLOWER (replay), 2 LEADER (live) |
| APPEND_POSITION_FLAG_CATCHUP | flags=1 |
| candidateTermId | highest seen + 1; in node-state.dat |
| Vote rules | once per candidateTermId; negative if term <=, or voter's log more recent; positive in CANVASS/NOMINATE/CANDIDATE_BALLOT/FOLLOWER_BALLOT |
| Win | unanimous at once; quorum at 1 s with no veto |
| RequestVote empty-log values | logLeadershipTermId -1, logPosition 0 |
| Messages ignored in INIT | AppendPosition, CommitPosition |
| onNewLeadershipTerm accepted in | CANVASS; FOLLOWER_BALLOT/CANDIDATE_BALLOT (same term) |
| onReplayNewLeadershipTermEvent accepted in | FOLLOWER_CATCHUP, FOLLOWER_REPLAY |
| Example positions | A=1312, B=2848, C=4064, D=6496 (moving 6592, 6656, 6880) |
| Example JoinLog ids | replay session 1448296859 (stream 103), live 1448296858 (stream 100) |
| Triggers | unexpected newer-term msgs; RecordingSignalEvent stop; leader no AppendPosition 10 s; follower no CommitPosition 10 s; Log Image closed |


# CORE 08: Cluster messages (SBE) and stream ids  (full chapter: references/08-cluster-messages.md)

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

