# Chapter 09 - Worked trace: "Follower Offline" deep dive (3-node cluster, multiple leadership terms)

Source: https://theaeronfiles.com/aeron-cluster/deep-dives/follower-offline-multiple-leadership-terms/ - a ~4 MB timestamped trace (70,917 lines, 4,109 payload blocks) of a real 3-node Aeron Cluster. The raw trace is NOT bundled (too large); this chapter is a distillation written by reading its narrative lines in full and inspecting the raw payload blocks for each distinct message type.

Scenario: start cluster (term 0: LEADER(1), FOLLOWER(0), FOLLOWER(2)); 2 clients; kill FOLLOWER(0); more activity; stop WITHOUT snapshot; restart node-1+node-2 (term 1, 60 s canvass wait for absent member 0); clients; stop; restart (term 2, leader becomes node-2); clients; stop; restart node-2+node-1 (term 3); clients; finally start node-0 which missed terms 1-3 and must catch up.

Known facts: term base log positions 0 / 2848 / 4064 / 5280 for terms 0..3. Ports in the trace: members 9001-9205 as in chapter 04. Streams: Log 100, Ingress 101, Egress 102, Replay 103, ARCHIVE_REQ 10, ARCHIVE_RESP 20, Consensus 108.
Caveats: items marked [INFERENCE] by the analysts are guesses; the property name for the 60 s wait is confirmed in chapter 07 (aeron.cluster.startup.canvass.timeout). Analyst slices were independent, so overlapping numbers should be cross-checked against chapter 07.



---

# Trace part 1: Step 1: cluster start, leadershipTermId 0

# dd1: Start the cluster (leadershipTermId 0) - analysis of trace 17:12:58.456 -> 17:13:00.077

Cast: node-0 (member 0, becomes FOLLOWER), node-1 (member 1, becomes LEADER), node-2 (member 2, FOLLOWER). Service = BasicAuctionClusteredService (io.aeron.samples.cluster.tutorial). No client messages and no snapshots appear in this slice; the 2 clients are started in a later step. All times 17:12:58.xxx unless stated.

## A. Phase-by-phase narrative

### Phase 1 - Archive connect (58.456 - 58.482), all three nodes in parallel
1. `[58.456] node-1 CM sends AuthConnectRequest (ARCHIVE_REQ) to its Archive (ConsensusModuleAgent is starting)`; node-0 at .457, node-2 at .463. Sent from ConsensusModuleAgent.onStart -> AeronArchive.connect. Stream 10, IPC channel with per-node session-id and alias `cm-archive-ctrl-req-cluster-0`; the response channel (stream 20) alias is `cm-archive-ctrl-resp-cluster-0`. Credentials: `encodedCredentials=0 bytes of raw data`.
2. Archive replies `ControlResponse (ARCHIVE_RESP) code=OK` on stream 20 (node-1 .464, node-0 .465, node-2 .468). relevantId = the new controlSessionId (node-1: 757374824).
3. The Archive client, still inside connect, sends `ArchiveIdRequest` (node-0 .466, node-1 .468, node-2 .471); reply `ControlResponse code=OK, archiveId=1` (relevantId=1) on all nodes. Each node's archive reports archiveId=1 (each node has its own archive).
4. Right after, each node sends a `KeepAliveRequest` (correlationId=-1) from AsyncConnect.transitionToDone (node-0 .467, node-1 .469, node-2 .471).
5. A SECOND Archive connection is opened per node "to replicate standby snapshots" (AuthConnectRequest node-0 .472, node-1 .473, node-2 .474) with a different session-id and correlationId=53, then ArchiveIdRequest, KeepAliveRequest, then `CloseSessionRequest (after replicating any standby snapshots)` (node-1 .479, node-0 .480, node-2 .481) and two `Client removePublication` each (driver proxy calls closing the temporary request publication/response resources; stack: StandbySnapshotReplicator.close <- ConsensusModuleAgent.replicateStandbySnapshotsForStartup). Nothing to replicate: the cluster is brand new. The first (main) Archive connection stays open (it is reused later: controlSessionId 757374824 on node-1 for StartRecording).

### Phase 2 - Recovery plan and service start (58.484 - 58.487)
- `[58.484] node-0 Create RecoveryPlan: RecoveryPlan{lastLeadershipTermId=-1, lastTermBaseLogPosition=0, appendedLogPosition=0, committedLogPosition=0, snapshots=[], log=null}, log: null` (node-1 .484, node-2 .485 identical) from RecordingLog.createRecoveryPlan <- ConsensusModuleAgent.recoverFromSnapshotAndLog. Empty RecordingLog: no snapshots, no log recording.
- `ClusteredService onStart()` (node-0 .486, node-1 .486, node-2 .487) - no snapshot image to load.
- Immediately `ClusteredService sends ServiceAck (CONS_MODULE) to CM (to say it's finished recovering state from a snapshot (if there was one))`: `Sending ServiceAck on stream 105, channel aeron:ipc?term-length=128k`, `logPosition=0|timestamp=0|ackId=0|relevantId=37|serviceId=0`. ackId=0 = first ack (start-up/snapshot-recovery ack).

### Phase 3 - Election Init -> Canvass (58.503 - 58.509)
- `Election: gracefulClosedLeaderId=-1` (node-2 .503, node-0 .505, node-1 .509) - no previous graceful leader.
- Election state change: `INIT -> CANVASS` (node-2 .507, node-0 .509, node-1 .512). State-change payload for all: `leaderId=-1 candidateTermId=-1 leadershipTermId=-1 logPosition=0 logLeadershipTermId=-1 appendPosition=0 catchupPosition=-1 reason=`.
- In CANVASS each node sends `CanvassPosition (CONSENSUS)` to each of the other two on stream 108: `logLeadershipTermId=-1, logPosition=0, leadershipTermId=-1` (all-empty logs). Note node-2 first sends only to node-0 (.508) and to node-1 at .509 (publications connecting one by one).

### Phase 4 - Nominate (58.513 - 58.515)
- node-1 is the first to move: `CANVASS -> NOMINATE` at .513 (all three of its peers' positions equal; it is the first to hit the nominate condition). node-0 and node-2 follow `CANVASS -> NOMINATE` at .514.
- In NOMINATE each node keeps re-sending `CanvassPosition` tagged `**[NOMINATE]**` (node-1 .513, node-2 .514/.515, node-0 .515).
- node-1: `NOMINATE -> CANDIDATE_BALLOT` at .524 (state payload now `candidateTermId=0`, i.e. proposes leadershipTermId 0). Only node-1 ever becomes candidate.

### Phase 5 - Ballot (58.525 - 58.527)
- node-1 `[CANDIDATE_BALLOT] CM sends RequestVote (CONSENSUS)` to node-0 and node-2 (.525): `logLeadershipTermId=-1, logPosition=0, candidateTermId=0, candidateMemberId=1`.
- node-2 `Vote ... vote=FOR` (.526, payload `vote=TRUE`) then `NOMINATE -> FOLLOWER_BALLOT`; node-0 same at .527. Vote is sent in Election.onRequestVote before the state change (Vote line precedes the state-change line).
- Quorum reached on node-1 at .533 (about 6-8 ms after the RequestVote): `CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION` (payload `leaderId=1 candidateTermId=0 leadershipTermId=0 logPosition=0 logLeadershipTermId=-1 appendPosition=0 catchupPosition=-1`). Note only the leader's own vote plus the two FOR votes.

### Phase 6 - Leader state machine, followers pulled along (58.533 - 58.547)
All in the same millisecond .533 on node-1:
- `[LEADER_LOG_REPLICATION]` sends `NewLeadershipTerm` to node-0 and node-2 (isStartup=FALSE, leaderRecordingId=-1, logSessionId=464720373) and `CommitPosition` (leadershipTermId=-1, logPosition=0).
- `LEADER_LOG_REPLICATION -> LEADER_REPLAY -> LEADER_INIT` (no log to replicate or replay, so both are instant).
- `[LEADER_REPLAY]` (.534) sends NewLeadershipTerm again (now isStartup=TRUE) and CommitPosition (leadershipTermId=-1).
- Followers: on NewLeadershipTerm both node-0 and node-2 do `FOLLOWER_BALLOT -> FOLLOWER_REPLAY` and immediately `FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT` (.535), then `FOLLOWER_LOG_INIT -> FOLLOWER_LOG_AWAIT` (node-0 .539, node-2 .540).
- Leader `[LEADER_INIT] CM sends StartRecordingRequest2 (ARCHIVE_REQ) to its Archive (to record the log)` (.535) - sourceLocation=LOCAL, channel `aeron:udp?tags=67|session-id=464720373|alias=log`, streamId=100. Archive ack ControlResponse (.539, relevantId=72 = subscriptionId) and `RecordingSignalEvent signal=START position=0` (.541, recordingId=0).
- `[LEADER_INIT] CM sends JoinLog (SERVICE)` (.541) on stream 104, `role=2` (LEADER), logChannel `aeron-spy:aeron:udp?tags=67|session-id=464720373|alias=log` - the leader's service attaches to its own log publication via a SPY subscription (no network hop), while the Archive records the same publication through the tagged `tags=67` subscription.
- node-1 service ack (.545): `ServiceAck ... logPosition=0|timestamp=0|ackId=1|relevantId=-1|serviceId=0` (ackId=1 = "joined the active log") then `ClusteredService onRoleChange(newRole: LEADER)` (.545).
- `RecordingLog.appendTerm(leadershipTermId: 0, termBaseLogPosition: 0)` (.546) called from Election.updateRecordingLog <- leaderInit.
- `LEADER_INIT -> LEADER_READY` (.547), payload now `logLeadershipTermId=0`. In LEADER_READY node-1 sends CommitPosition (leadershipTermId=0, logPosition=0) and `NewLeadershipTerm` (logLeadershipTermId=0, leaderRecordingId=0, isStartup=TRUE) to both followers (.547).

### Phase 7 - Follower log set-up (58.642 - 58.670)
Followers only start recording after a delay of ~100 ms (node-0 .642, node-2 .645) after LEADER_READY at .547 (the follower must see the leader's log publication; this is the "FOLLOWER_LOG_AWAIT" wait).
- node-0 `[FOLLOWER_LOG_AWAIT] StartRecordingRequest2` (.642): sourceLocation=REMOTE, channel `aeron:udp?tags=66,67|control-mode=manual|session-id=464720373|alias=log-cm|group=true|rejoin=false`. The follower's Archive subscribes to the leader's log (manual MDC destination added to the subscription). Archive ack (.644), `JoinLog (SERVICE)` role=0 (.645; `isStartup=FALSE`), RecordingSignalEvent START (.646).
- node-0 ServiceAck ackId=1 (.653), `RecordingLog.appendTerm(leadershipTermId: 0, termBaseLogPosition: 0)` (.654), `FOLLOWER_LOG_AWAIT -> FOLLOWER_READY` (.655), `[FOLLOWER_READY] AppendPosition` to node-1 (leadershipTermId=0, logPosition=0), then ListRecordingRequest (recordingId=0) -> RecordingDescriptor (.656), `Create RecoveryPlan: ... appendedLogPosition=-1 ... log=Log{recordingId=0, ... sessionId=464720373}` (.658), `FOLLOWER_READY -> CLOSED` (.659) = election complete.
- node-2 same sequence: .645 StartRecording, .648 Archive OK, .649 JoinLog, .650 RecordingSignalEvent START, .668 ServiceAck, .669 appendTerm, .670 FOLLOWER_READY, .675 CLOSED. Note node-2's ack takes 18 ms after JoinLog (.649 -> .668) while node-0's takes 8 ms.

### Phase 8 - Leader finishes election, first log entry (58.672 - 58.682)
- `[LEADER_READY] CM sends NewLeadershipTermEvent (LOG) to the log (leadershipTermId=0, logPosition=96)` (.672) on stream 100: the first and only event in the log; its end position is 96 bytes, so logPosition 96 is the committed point. 
- node-1 ListRecordingRequest (.673) -> RecordingDescriptor -> `Create RecoveryPlan` (.675) -> `LEADER_READY -> CLOSED` (.677). So the leader only closes the election about 130 ms after reaching LEADER_READY (.547), waiting for followers.
- Followers' AppendPosition at position 96 (node-0 .675, node-2 .675) then leader's CommitPosition 96 to both (.677).
- Each node replays/handles the log event: node-0 and node-2 `ConsensusModuleAgent.onReplayNewLeadershipTermEvent()` (.679), service `BoundedLogAdapter.onMessage(position: 96, templateId:24)` (node-1 .679, node-2 .680, node-0 .681) and `ClusteredService onNewLeadershipTermEvent(leadershipTermId:0, logPosition:96, timestamp:1737306778672, termBaseLogPosition:0, leadershipMemberId:1, logSessionId:464720373` (node-1 .680, node-2 .681, node-0 .682). The template id of NewLeadershipTermEvent in the log is 24.

### Phase 9 - Steady state heartbeat (58.875 - 17:13:00.077)
- Every ~200 ms: followers send AppendPosition (leadershipTermId=0, logPosition=96) to node-1, ~1 ms later node-1 sends CommitPosition (leadershipTermId=0, logPosition=96) to both. Timestamps: .675/.677, .875/.877, 59.076/.077, 59.276/.277, 59.476/.477, 59.676/.677, 59.876/.877, 17:13:00.076/.077. No client traffic, so positions never leave 96.
- Archive keep-alive: `ControlResponse code=OK correlationId=-1` at 59.462 (node-0, node-1) and 59.467 (node-2) (about 1 s after the KeepAliveRequests at .467-.471; see below).
- `[17:13:00.021] node-0 CM sends ClusterMembersExtendedResponse (SERVICE) to its Service` (correlationId=80): the service queried the member list (this is how the sample service learns endpoints).

## B. Message catalogue

(Examples are verbatim from raw file dd1.md; stack frames omitted.)

### Archive control protocol (CM <-> Archive, IPC)
1. AuthConnectRequest - CM -> Archive, stream 10 (ARCHIVE_REQ). Example:
`[17:12:58.456] node-1` `Sending AuthConnectRequest on stream 10, channel aeron:ipc?session-id=-607344792|term-length=64k|sparse=true|mtu=1408|alias=cm-archive-ctrl-req-cluster-0`
`payload: correlationId=44|responseStreamId=20|version=68352|responseChannel='aeron:ipc?session-id=-607344792|term-length=64k|sparse=true|mtu=1408|alias=cm-archive-ctrl-resp-cluster-0'|encodedCredentials=0 bytes of raw data`
Fields: correlationId matches the response; responseStreamId/responseChannel tell the Archive where to publish replies; version 68352 = 0x10B00 = archive protocol 1.11.0 (computed from number, not stated in trace); credentials empty.
2. ControlResponse - Archive -> CM, stream 20 (ARCHIVE_RESP). Example (connect):
`[17:12:58.464] node-1` `Sending ControlResponse on stream 20, channel aeron:ipc?mtu=1408|term-length=65536|session-id=-607344792|alias=cm-archive-ctrl-resp-cluster-0|sparse=true`
`payload: controlSessionId=757374824|correlationId=44|relevantId=757374824|code=OK|version=68352|errorMessage=''`
Fields: for connect relevantId is the new controlSessionId; for ArchiveIdRequest relevantId is archiveId (`[17:12:58.467] node-0 ... controlSessionId=274318639|correlationId=48|relevantId=1|code=OK`); for StartRecording relevantId is the subscriptionId (`[17:12:58.539] node-1 ... controlSessionId=757374824|correlationId=71|relevantId=72|code=OK`); for keep-alive `correlationId=-1|relevantId=-1` (`[17:12:59.462] node-0`).
3. ArchiveIdRequest - CM -> Archive, stream 10. `[17:12:58.466] node-0`: `payload: controlSessionId=274318639|correlationId=48` (sent by the Archive client during connect).
4. KeepAliveRequest - CM -> Archive, stream 10. `[17:12:58.467] node-0`: `payload: controlSessionId=274318639|correlationId=-1`.
5. CloseSessionRequest - CM -> Archive, stream 10. `[17:12:58.479] node-1`: `payload: controlSessionId=757374825` (the temporary standby-snapshot session, one higher than the main 757374824).
6. StartRecordingRequest2 - CM -> Archive, stream 10. Leader `[17:12:58.535] node-1`: `payload: controlSessionId=757374824|correlationId=71|streamId=100|sourceLocation=LOCAL|autoStop=TRUE|channel='aeron:udp?tags=67|session-id=464720373|alias=log'`. Follower `[17:12:58.642] node-0`: `payload: controlSessionId=274318639|correlationId=71|streamId=100|sourceLocation=REMOTE|autoStop=TRUE|channel='aeron:udp?tags=66,67|control-mode=manual|session-id=464720373|alias=log-cm|group=true|rejoin=false'`. LOCAL = recording the locally published stream, REMOTE = recording a stream arriving over the network; autoStop=TRUE stops the recording when the publication goes away.
7. RecordingSignalEvent - Archive -> CM, stream 20. `[17:12:58.541] node-1`: `payload: controlSessionId=757374824|correlationId=71|recordingId=0|subscriptionId=72|position=0|signal=START`. Confirms recordingId=0 started at position 0.
8. ListRecordingRequest - CM -> Archive, stream 10. `[17:12:58.656] node-0`: `payload: controlSessionId=274318639|correlationId=75|recordingId=0`.
9. RecordingDescriptor - Archive -> CM, stream 20. `[17:12:58.656] node-0`: `payload: controlSessionId=274318639|correlationId=75|recordingId=0|startTimestamp=1737306778644|stopTimestamp=-1|startPosition=0|stopPosition=-1|initialTermId=0|segmentFileLength=134217728|termBufferLength=2097152|mtuLength=1408|sessionId=464720373|streamId=100|strippedChannel='aeron:udp?tags=66,67|control-mode=manual|session-id=464720373|alias=log-cm|group=true|rejoin=false'|originalChannel='aeron:udp?tags=66,67|control-mode=manual|session-id=464720373|alias=log-cm|group=true|rejoin=false'|sourceIdentity='127.0.0.1:51128'`. stopPosition=-1 = still recording (hence appendedLogPosition=-1 in the recovery plan); segmentFileLength 128 MiB; term buffer 2 MiB; sourceIdentity is the leader's sender ip:port (51128).

### Consensus protocol (CM <-> CM, UDP, stream 108)
10. CanvassPosition. `[17:12:58.508] node-2`: `Sending CanvassPosition on stream 108, channel aeron:udp?endpoint=localhost:9003|term-length=64k` / `payload: logLeadershipTermId=-1|logPosition=0|leadershipTermId=-1|followerMemberId=2|protocolVersion=65536`. Each node advertises its last log term/position; sent in states CANVASS and NOMINATE. protocolVersion=65536 = 0x10000 (1.0.0).
11. RequestVote (candidate -> others). `[17:12:58.525] node-1`: `payload: logLeadershipTermId=-1|logPosition=0|candidateTermId=0|candidateMemberId=1|protocolVersion=65536` to `aeron:udp?endpoint=localhost:9003|term-length=64k`.
12. Vote. `[17:12:58.526] node-2`: `Sending Vote on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k` / `payload: candidateTermId=0|logLeadershipTermId=-1|logPosition=0|candidateMemberId=1|followerMemberId=2|vote=TRUE`.
13. NewLeadershipTerm (leader -> followers). `[17:12:58.534] node-1 [LEADER_REPLAY]`: `payload: logLeadershipTermId=-1|nextLeadershipTermId=0|nextTermBaseLogPosition=0|nextLogPosition=-1|leadershipTermId=0|termBaseLogPosition=0|logPosition=0|leaderRecordingId=-1|timestamp=1737306778533|leaderMemberId=1|logSessionId=464720373|appVersion=1|isStartup=TRUE`. Later in LEADER_READY (.547): `logLeadershipTermId=0|...|leaderRecordingId=0|timestamp=1737306778547|...|isStartup=TRUE`. logSessionId=464720373 is the sessionId of the leader's log publication that followers will join. In LEADER_LOG_REPLICATION (.533) isStartup=FALSE.
14. CommitPosition (leader -> followers). `[17:12:58.677] node-1`: `Sending CommitPosition on stream 108, channel aeron:udp?endpoint=localhost:9003|term-length=64k` / `payload: leadershipTermId=0|logPosition=96|leaderMemberId=1`. Pre-leader-ready: `leadershipTermId=-1|logPosition=0`.
15. AppendPosition (follower -> leader). `[17:12:58.675] node-0`: `Sending AppendPosition on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k` / `payload: leadershipTermId=0|logPosition=96|followerMemberId=0|flags=0`.

### Service protocol (CM <-> clustered service, IPC)
16. ServiceAck - service -> CM, stream 105 (CONS_MODULE). `[17:12:58.486] node-0`: `Sending ServiceAck on stream 105, channel aeron:ipc?term-length=128k` / `payload: logPosition=0|timestamp=0|ackId=0|relevantId=37|serviceId=0`. At join (`[17:12:58.545] node-1`): `payload: logPosition=0|timestamp=0|ackId=1|relevantId=-1|serviceId=0`.
17. JoinLog - CM -> service, stream 104 (SERVICE). Leader `[17:12:58.541] node-1`: `payload: logPosition=0|maxLogPosition=9223372036854775807|memberId=1|logSessionId=464720373|logStreamId=100|isStartup=TRUE|role=2|logChannel='aeron-spy:aeron:udp?tags=67|session-id=464720373|alias=log'`. Follower `[17:12:58.645] node-0`: `payload: logPosition=0|maxLogPosition=9223372036854775807|memberId=0|logSessionId=464720373|logStreamId=100|isStartup=FALSE|role=0|logChannel='aeron:udp?tags=66,67|control-mode=manual|session-id=464720373|alias=log-cm|group=true|rejoin=false'`. role=2 LEADER, role=0 FOLLOWER; maxLogPosition = Long.MAX_VALUE (unbounded).
18. ClusterMembersExtendedResponse - CM -> service, stream 104. `[17:13:00.021] node-0`: see section C for the full payload (all three members with endpoints; `passiveMembers=[]`, `leaderMemberId=1|memberId=0`, `currentTimeNs=1737306780021000000`, `correlationId=80`).

### Cluster log (leader -> log stream 100, replicated to followers)
19. NewLeadershipTermEvent (LOG). `[17:12:58.672] node-1`: `Sending NewLeadershipTermEvent on stream 100, channel aeron:udp?term-id=0|term-length=2m|tags=67,66|term-offset=0|control-mode=manual|ssc=false|init-term-id=0|alias=log` / `payload: leadershipTermId=0|logPosition=96|timestamp=1737306778672|termBaseLogPosition=0|leaderMemberId=1|logSessionId=464720373|timeUnit=MILLIS|appVersion=1`. Service sees it as BoundedLogAdapter templateId:24 and calls onNewLeadershipTermEvent.

### Local (non-wire) log lines
- `Client removePublication` - DriverProxy.removePublication when the temporary Archive client is closed.
- `Create RecoveryPlan: RecoveryPlan{...}` - RecordingLog.createRecoveryPlan (first with `log=null`; after election with `log=Log{recordingId=0, leadershipTermId=0, termBaseLogPosition=0, logPosition=-1, startPosition=0, stopPosition=-1, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=464720373}`).
- `Election: gracefulClosedLeaderId=-1`, `Election state change: A -> B` with payload `leaderId=.. candidateTermId=.. leadershipTermId=.. logPosition=.. logLeadershipTermId=.. appendPosition=.. catchupPosition=-1 reason=`.
- `RecordingLog.appendTerm(leadershipTermId: 0, termBaseLogPosition: 0)`.
- `ClusteredService onStart()`, `onRoleChange(newRole: LEADER)`, `onNewLeadershipTermEvent(...)`.
- `ConsensusModuleAgent.onReplayNewLeadershipTermEvent()` (followers' CM consumes the event from the log), `BoundedLogAdapter.onMessage(position: 96, templateId:24)`.

## C. Channels / streams / endpoints (exact)

| Purpose | Stream | Channel (exact) |
|---|---|---|
| CM -> Archive control request (ARCHIVE_REQ) | 10 | node-1: `aeron:ipc?session-id=-607344792\|term-length=64k\|sparse=true\|mtu=1408\|alias=cm-archive-ctrl-req-cluster-0`; node-0: `session-id=-371991905`; node-2 temp: `session-id=-600825132`; node-0 standby-snapshot conn `session-id=1606142463`; node-1 `session-id=1765408380` |
| Archive -> CM control response (ARCHIVE_RESP) | 20 | `aeron:ipc?mtu=1408\|term-length=65536\|session-id=-607344792\|alias=cm-archive-ctrl-resp-cluster-0\|sparse=true` (node-1); responseChannel in connect request: `aeron:ipc?session-id=-607344792\|term-length=64k\|sparse=true\|mtu=1408\|alias=cm-archive-ctrl-resp-cluster-0` |
| CM -> service (SERVICE) | 104 | `aeron:ipc?term-length=128k` |
| service -> CM acks (CONS_MODULE) | 105 | `aeron:ipc?term-length=128k` |
| Consensus (CONSENSUS) | 108 | `aeron:udp?endpoint=localhost:9003\|term-length=64k` (to node-0), `...localhost:9103...` (to node-1), `...localhost:9203...` (to node-2) |
| Leader log publication (LOG) | 100 | `aeron:udp?term-id=0\|term-length=2m\|tags=67,66\|term-offset=0\|control-mode=manual\|ssc=false\|init-term-id=0\|alias=log` |
| Archive recording of leader log (LOCAL) | 100 | `aeron:udp?tags=67\|session-id=464720373\|alias=log` |
| Service join on leader | 100 | `aeron-spy:aeron:udp?tags=67\|session-id=464720373\|alias=log` |
| Follower log recording + service join | 100 | `aeron:udp?tags=66,67\|control-mode=manual\|session-id=464720373\|alias=log-cm\|group=true\|rejoin=false` |

Cluster member endpoints, verbatim from ClusterMembersExtendedResponse (`[17:13:00.021] node-0`):
| member | ingress | consensus | log | catchup | archive |
|---|---|---|---|---|---|
| 0 | localhost:9002 | localhost:9003 | localhost:9004 | localhost:9005 | localhost:9001 |
| 1 | localhost:9102 | localhost:9103 | localhost:9104 | localhost:9105 | localhost:9101 |
| 2 | localhost:9202 | localhost:9203 | localhost:9204 | localhost:9205 | localhost:9201 |

Other IDs: logSessionId=464720373, recording sourceIdentity `127.0.0.1:51128`, log tags 66/67 (67 on leader publication; 66,67 on follower subscription), archive controlSessionIds node-0 274318639, node-1 757374824, node-2 (not captured above), archiveId=1 on every node, recordingId=0, subscriptionId=72, timeUnit=MILLIS, appVersion=1, termBufferLength=2097152 (2m), mtuLength=1408, segmentFileLength=134217728, initialTermId=0.

## D. Insights

- Whole bring-up (first AuthConnectRequest 58.456 to leader election CLOSED 58.677) is about 221 ms; election itself (INIT .507 -> LEADER_READY .547 on node-1) about 40 ms; leader candidate to LEADER_LOG_REPLICATION 9 ms (.524 -> .533).
- node-1 wins because it was first to leave CANVASS (.513 vs .514 for the others) and send RequestVote; no tie because all logs are identical (logLeadershipTermId=-1, logPosition=0), so candidacy is decided by timing, not by member id priority. Both followers enter NOMINATE and vote FOR after receiving RequestVote, before either starts a ballot.
- Leader vote count: it needs only the two FOR votes; it changes state about 6-8 ms after RequestVote.
- NewLeadershipTerm is sent repeatedly (LEADER_LOG_REPLICATION, LEADER_REPLAY, LEADER_READY) on an interval until followers react; first with isStartup=FALSE, later TRUE. leaderRecordingId turns from -1 to 0 once the leader's Archive has started recording (.541).
- Order of leader steps in LEADER_INIT: StartRecording (Archive) -> JoinLog (service) -> service ack (ackId=1) -> RecordingLog.appendTerm -> LEADER_READY. Leader's recording is LOCAL via the tags=67 subscription, service uses an aeron-spy of the same publication.
- Followers record REMOTE, with the log channel `control-mode=manual` + `group=true` and `rejoin=false` (they attach as manual destination on the leader's publication; their recording starts ~100 ms after LEADER_READY, so followers are the slowest part of the start up).
- Each node's service acks twice: ackId=0 (relevantId=37) after onStart (before election) and ackId=1 after joining the log. CM waits for ack before moving forward (awaitServicesReady).
- The first and only log entry at this point is NewLeadershipTermEvent at position 96 (templateId 24, bytes appended 0 -> 96). Commit position advances 0 -> 96 once followers send AppendPosition 96 (.675), 2 ms later leader sends CommitPosition 96 (.677). The leader sends the NewLeadershipTermEvent only after FOLLOWER_READY on both followers started to append (LEADER_READY at .547, event .672), so election cannot complete until a quorum is joined.
- Quorum ordering: AppendPosition from followers precedes leader CommitPosition; commit never leads append.
- Steady-state heartbeat interval is 200 ms: AppendPosition(.675,.875,59.076,59.276,59.476,59.676,59.876,00.076) and CommitPosition 1-2 ms after each.
- RecoveryPlan for followers/leader after election shows `appendedLogPosition=-1` and `stopPosition=-1` because the recording is live (-1 means "still open"), not that nothing was appended.
- Archive recording ids are equal across nodes (recordingId=0) but independent per node; log sessionId 464720373 is shared (same stream session replicated).
- Timestamps embedded in payloads: NewLeadershipTerm timestamp=1737306778533 / 1737306778547; NewLeadershipTermEvent timestamp=1737306778672 equals the wall clock of its trace line (17:12:58.672), consistent with the cluster clock = epoch millis.
- Temporary archive connections for standby snapshot replication exist at startup even when no standby is configured: the CM opens a second control session, issues AuthConnect, ArchiveId, KeepAlive, then CloseSessionRequest within ~7 ms, producing two `Client removePublication` calls.


---

# Trace part 2: Steps 2-5: clients connect, FOLLOWER(0) killed, more activity

# dd2 analysis: scenario steps 2-5 (client start, kill FOLLOWER(0), more client activity)

Source: dd2.md / dd2-events.md. Trace window 17:13:00.276 to 17:13:06.201. Cluster is `leadershipTermId=0`, members LEADER(1) node-1, FOLLOWER(0) node-0, FOLLOWER(2) node-2. The app is the Aeron sample `BasicAuctionClusteredService` / `BasicAuctionClusterClient` (from stack traces). Clients are named client-A and client-B, and the payload `customerId` is 1 for client-A and 2 for client-B.

Note: this slice does not contain "step 2" (Members line) as separate events. The slice starts at "3) Start 2 clients" and the section headers "4) Kill FOLLOWER(0)" and "5) Wait for more client activity" appear inline. The trace has no leader election, timeout, or term-change events. Everything stays in leadershipTermId=0.

---------------------------------------------------------------------
## A. NARRATIVE

### A1. Steady state before clients (17:13:00.276 - .277)
- node-0 and node-2 (followers) each send `AppendPosition` (stream 108, CONSENSUS) to node-1 with `logPosition=96`: `leadershipTermId=0|logPosition=96|followerMemberId=0|flags=0` (and `followerMemberId=2`).
- node-1 (leader) answers each follower with `CommitPosition` (stream 108) `leadershipTermId=0|logPosition=96|leaderMemberId=1`.
- Log position 96 is the position already reached by the log before any client connects. What occupies those 96 bytes was logged in slice 1, not here.

### A2. Client-A connect handshake (17:13:00.302 - .349)
1. 00.302 client-A sends `SessionConnectRequest` (INGRESS, stream 101) to **node-2**, a follower: channel `aeron:udp?endpoint=localhost:9202`. Payload: `correlationId=6|responseStreamId=102|version=768|responseChannel='aeron:udp?endpoint=localhost:63921'|encodedCredentials=0 bytes of raw data`. The client picked a member that is not the leader. Credentials are empty, so no Challenge/Authenticate exchange occurs anywhere in this slice.
2. 00.323 (21 ms later) node-2's CM sends a `SessionEvent` (EGRESS, stream 102, to client's `aeron:udp?endpoint=localhost:63921`) with `code=REDIRECT`: `clusterSessionId=-1|correlationId=6|leadershipTermId=0|leaderMemberId=1|code=REDIRECT|version=768|detail='0=localhost:9002,1=localhost:9102,2=localhost:9202'`. It came from `ConsensusModuleAgent.sendRedirects` in `slowTickWork`. `detail` is the full ingress endpoint list `memberId=host:port,...` and `leaderMemberId=1` tells the client who the leader is. node-2 then closes its temp response publication (`node-2 Client removePublication`, from `ClusterSession.close` in `sendRedirects`).
3. 00.325 client-A (in `AsyncConnect.updateMembers`) closes its existing member ingress publications (two `removePublication` lines) and re-creates them for the endpoint list.
4. 00.326 client-A sends a new `SessionConnectRequest` to **node-1** (`aeron:udp?endpoint=localhost:9102`), `correlationId=10`, same `responseChannel`.
5. 00.337 (11 ms later) node-1's CM (`processPendingSessions` -> `ClusterSession.appendSessionToLogAndSendOpen`) does two things in the same millisecond:
   - appends `SessionOpenEvent` to the log (stream 100): `leadershipTermId=0|correlationId=10|clusterSessionId=1|timestamp=1737306780337|responseStreamId=102|responseChannel='aeron:udp?endpoint=localhost:63921'|encodedPrincipal=0 bytes of raw data`
   - sends `SessionEvent` `code=OK` on egress stream 102: `clusterSessionId=1|correlationId=10|leadershipTermId=0|leaderMemberId=1|code=OK|version=768|detail=''`
   The OK is sent from the leader as soon as the open event is appended, not after commit.
6. 00.339 node-2 and 00.341 node-0 send `AppendPosition` logPosition=224 (96 -> 224, so a SessionOpenEvent frame = 128 bytes). 00.342 node-1 sends `CommitPosition` 224 to both.
7. 00.343-.345 followers' ConsensusModuleAgent logs `onReplaySessionOpen()` (the CM follows the log as a follower); every node's `BoundedLogAdapter.onMessage(position: 224, templateId:21)` runs (service side). 00.348-.349 `ClusteredService onSessionOpen(ClientSession{id=1 ...})` on all three nodes. Only node-1 (leader) has a non-null `responsePublication`; the followers have `responsePublication=null`.

### A3. Client-B connect (17:13:00.360 - .398)
Identical pattern, again hitting node-2 first: 00.360 `SessionConnectRequest` to node-2 (response endpoint `localhost:62880`), 00.378 REDIRECT (18 ms), 00.380 reconnects to node-1, 00.391 `SessionOpenEvent` (clusterSessionId=2, timestamp=1737306780391), 00.392 `SessionEvent OK`, followers append 352 (224 -> 352 = 128 bytes), commit 352 at 00.395, `onSessionOpen(id=2 ...)` on all nodes at .397-.398.

### A4. Archive housekeeping
Roughly once per second each node's Archive sends `ControlResponse` code=OK (00.463/.463/.469, 01.464/.465/.470, 02.465/.471 (node-0 absent), 03.466/.473, 04.467/.474, 05.468/.475). Payload `correlationId=-1`: unsolicited keep-alive/heartbeat-style response on the CM-Archive control channel (`ControlSession.doWork` -> `sendOkResponse`). Node-0 stops sending it after it is killed.

### A5. Ingress message flow (first bid, client-B, 17:13:00.493)
1. 00.493 client-B sends `SessionMessageHeader` (INGRESS) to node-1 with app payload `(customerId: 2, correlationId: 0, price: 109) bidsRemaining: 100`.
2. 00.493 node-1's CM (`onIngressMessage` -> `LogPublisher.appendMessage`) appends `SessionMessageHeader` to the log (stream 100): `leadershipTermId=0|clusterSessionId=2|timestamp=1737306780493`.
3. 00.494 node-2 and 00.495 node-0 send `AppendPosition 448` (352 -> 448 = 96 bytes per application message). 00.497 node-1 sends `CommitPosition 448` to both.
4. 00.498-.502 services deliver: `BoundedLogAdapter.onMessage(position: 448, templateId:1)` then `ClusteredService onSessionMessage(new position=448), payload: (customerId: 2, correlationId: 0, price: 109) - 10 ms delay` on all three nodes. node-1's runs first (00.500), node-0/2 at 00.502. Followers log `ConsensusModuleAgent.onReplaySessionMessage()`.
5. 00.514 node-1 `sends SessionMessage response to customerId: 2, payload: (correlationId: 0, bestPrice: 109, bidSucceeded: true)` and really publishes it: `SessionMessageHeader (EGRESS)` on stream 102 to `aeron:udp?endpoint=localhost:62880` (`clusterSessionId=2`). node-0/node-2 compute the same response but mark it `(mocked)` (no publication, because they are followers).
6. 00.521 client-B `Client onMessage(clusterSessionId: 2, correlationId: 0, customerId: 2, currentPrice: 109, bidSucceeded: true)`. Round trip about 28 ms.

Every bid follows the same sequence. The auction rule shown in the data: a bid only succeeds if it exceeds the current best price. Example: client-A's first bid at 01.107 (price 105) loses to 109. The node-side log line reads `payload: (correlationId: 0, bestPrice: 105, bidSucceeded: false)` while the client prints `currentPrice: 109` with `customerId: 2`. The two lines disagree on the price in the trace (the node log's bestPrice equals the submitted bid, the client shows the actual best); I did not inspect further.

### A6. Heartbeat pattern while idle
With no client traffic, each follower repeats `AppendPosition` every ~200 ms (node-0 and node-2 at 00.695, 00.895, 01.095), each followed ~2 ms later by node-1's `CommitPosition` to both followers, with unchanged `logPosition` (448 here). So AppendPosition/CommitPosition double as heartbeats (leader-to-follower and follower-to-leader liveness). Later, after node-0 dies, the cadence continues from node-2 and node-1 at 200 ms (02.753, 02.977 (node-2 and node-1 at ~224 ms gap), 03.177, 03.377, 03.943, 04.144, 04.345, 05.005, 05.462, 05.662, 05.943, 06.198).

### A7. FOLLOWER(0) killed (step 4, header at 17:13:02.231 region)
- Last events from node-0:
  - 02.231 `AppendPosition 1216`
  - 02.236 `AppendPosition 1312` (after the message at 1312 was appended)
  - 02.240-.241 onReplaySessionMessage / BoundedLogAdapter / onSessionMessage(new position=1312)
  - 02.251 mocked response for correlationId 3
- 02.257 `node-0 ClusteredService onTerminate()` (service shutdown, from `ClusteredServiceAgent.onClose`).
- 02.271 `node-0 CM sends StopRecordingSubscriptionRequest (ARCHIVE_REQ) to its Archive (because the CM is closing)`: `controlSessionId=274318639|correlationId=87|subscriptionId=72` (from `ConsensusModuleAgent.onClose` -> `tryStopLogRecording`).
- 02.272 Archive `ControlResponse` OK (`correlationId=87|relevantId=0`) plus `RecordingSignalEvent` `correlationId=71|recordingId=0|subscriptionId=72|position=1312|signal=STOP`. So node-0's archive recording of the log ended at position 1312, which matches its last AppendPosition.
- 02.273 `node-0 Client removePublication` (archive control session closed).
- This is a clean shutdown (CM close path, services terminated, archive stop-recording), not a crash with detected timeouts. node-0 emits nothing after 02.273.

### A8. After the kill: commit with quorum of 2 (02.234 - 06.201)
- No log lines show the leader detecting node-0's absence. No timeout, member-removal, or election events appear. node-1 simply keeps publishing `CommitPosition` to node-0 AND node-2 for the entire rest of the trace (e.g. 06.201 `CommitPosition ... to node-0 ... logPosition=2752`), and node-0 never replies.
- The leader commits on node-2's append alone (leader + 1 follower = 2 of 3). Evidence: the first message after node-0's last Append, client-A's bid at 02.234 -> log appended 02.235 -> node-0 and node-2 both Append 1312 at 02.236 (node-0 still alive) -> Commit 1312 at 02.239. The next message (client-B correlationId 6) is log-appended 02.352; only node-2 sends `AppendPosition 1408` (02.354), and node-1 sends `CommitPosition 1408` to both nodes at 02.357 (3 ms later). The same holds for every later position (1504, 1600, 1696, 1792, 1888, 1984 ... 2752).
- Commit latency grows slightly with one fewer follower to ack: Append->Commit is 2-3 ms in both cases, no visible degradation.
- Service execution continues on node-1 (leader) and node-2 only. From 02.240 onward no node-0 lines.
- Client traffic is uninterrupted (no REDIRECT, no reconnect, no new SessionEvent): client-A and client-B continue to send to node-1 from correlationId 3/6 onward through 06.016.

### A9. Client activity through the end (17:13:02.351 - 06.016)
Bids alternate between the two clients. Final committed position in the slice: 2752 (client-A correlationId 11, price 175, `bidSucceeded: true`; 06.016 client-A `onMessage`). Heartbeat Append/Commit at 2752 at 06.198/.201 closes the slice.

---------------------------------------------------------------------
## B. MESSAGE CATALOGUE (new in this slice)

All payload text below is verbatim from dd2.md.

### B1. SessionConnectRequest
- Direction: client -> cluster member (client-A first sends to node-2, then to node-1 after redirect).
- Channel/stream: INGRESS, stream 101, `aeron:udp?endpoint=localhost:9202` (node-2) and `aeron:udp?endpoint=localhost:9102` (node-1).
- Example (17:13:00.326, client-A):
  ```
  Sending SessionConnectRequest on stream 101, channel aeron:udp?endpoint=localhost:9102
  payload: correlationId=10|responseStreamId=102|version=768|responseChannel='aeron:udp?endpoint=localhost:63921'|encodedCredentials=0 bytes of raw data
  ```
  Stack: `AeronCluster$AsyncConnect.prepareConnectRequest` <- `awaitPublicationConnected` <- `AeronCluster.connect` <- `BasicAuctionClusterClient.main`.
- Fields: `correlationId` = client-chosen id echoed in replies (6 on the first attempt to node-2, 10 on the attempt to node-1); `responseStreamId` = stream the client subscribes to for egress; `version=768` = protocol version (0x0300, i.e. 768); `responseChannel` = client's own UDP endpoint where the cluster sends egress; `encodedCredentials` = auth data (empty).

### B2. SessionEvent (code=REDIRECT)
- Direction: node-2 CM (follower) -> client, EGRESS, stream 102, to the client's response channel.
- Example (17:13:00.323):
  ```
  Sending SessionEvent on stream 102, channel aeron:udp?endpoint=localhost:63921
  payload: clusterSessionId=-1|correlationId=6|leadershipTermId=0|leaderMemberId=1|code=REDIRECT|version=768|detail='0=localhost:9002,1=localhost:9102,2=localhost:9202'
  ```
- Fields: `clusterSessionId=-1` (no session created); `correlationId` echoes the request; `leaderMemberId=1`; `detail` = ingress endpoints of all members (memberId=endpoint).

### B3. SessionOpenEvent
- Direction: leader CM -> log (all nodes read it via the replicated log). Stream 100, channel `aeron:udp?term-id=0|term-length=2m|tags=67,66|term-offset=0|control-mode=manual|ssc=false|init-term-id=0|alias=log`. Template id 21 at the service adapter.
- Example (17:13:00.337):
  ```
  payload: leadershipTermId=0|correlationId=10|clusterSessionId=1|timestamp=1737306780337|responseStreamId=102|responseChannel='aeron:udp?endpoint=localhost:63921'|encodedPrincipal=0 bytes of raw data
  ```
- Fields: `clusterSessionId` assigned by leader (1, then 2); `timestamp` = cluster time in epoch ms (1737306780337 = 2025-01-19 17:13:00.337 UTC, which matches the trace clock); `encodedPrincipal` empty (no authenticator).

### B4. SessionEvent (code=OK)
- Direction: leader CM -> client, EGRESS, stream 102.
- Example (17:13:00.337):
  ```
  payload: clusterSessionId=1|correlationId=10|leadershipTermId=0|leaderMemberId=1|code=OK|version=768|detail=''
  ```
- Fields: as B2, but `clusterSessionId` is the newly allocated id and `detail` is empty.

### B5. SessionMessageHeader (INGRESS, client -> leader)
- Direction: client -> node-1, stream 101, channel `aeron:udp?endpoint=localhost:9102`.
- Example (17:13:00.493, client-B):
  ```
  Sending SessionMessageHeader on stream 101, channel aeron:udp?endpoint=localhost:9102
  payload: (customerId: 2, correlationId: 0, price: 109) bidsRemaining: 100
  ```
- Fields: the logged payload is the application bid (`customerId`, `correlationId` per client incrementing 0.., `price`) and a client counter `bidsRemaining`, counting down 100, 99, 98 ... The trace does not show the cluster header fields (clusterSessionId etc.) for this frame.
- Stack: `BasicAuctionClusterClient.sendBid` <- `bidInAuction` <- `main`.

### B6. SessionMessageHeader (LOG, leader CM -> log)
- Example (17:13:00.493):
  ```
  Sending SessionMessageHeader on stream 100, channel aeron:udp?term-id=0|term-length=2m|tags=67,66|term-offset=0|control-mode=manual|ssc=false|init-term-id=0|alias=log
  payload: leadershipTermId=0|clusterSessionId=2|timestamp=1737306780493
  ```
- Fields: stamps the ingress message into the log with leadership term, owning session and cluster timestamp (ms). Stack: `IngressAdapter.onMessage` -> `ConsensusModuleAgent.onIngressMessage` -> `LogPublisher.appendMessage`. Template id 1 at the service adapter. Each message advances the log by 96 bytes.

### B7. SessionMessageHeader (EGRESS, service -> client)
- Direction: leader's ClusteredService -> client (via `ContainerClientSession.offer`), stream 102 to the client's response channel.
- Example (17:13:00.514):
  ```
  Sending SessionMessageHeader on stream 102, channel aeron:udp?endpoint=localhost:62880
  payload: leadershipTermId=0|clusterSessionId=2|timestamp=1737306780493
  ```
- Fields: the timestamp equals the timestamp of the ingress log entry (1737306780493), i.e. cluster time, not wall time at egress. Followers do not publish (they log `(mocked)`).

### B8. Application log lines (not wire messages, but the service-visible events)
- `BoundedLogAdapter.onMessage(position: 448, templateId:1)`: service reads next committed fragment (bounded by commit position). Example (17:13:00.498 node-1).
- `ClusteredService onSessionMessage(new position=448), payload: (customerId: 2, correlationId: 0, price: 109) - 10 ms delay` (17:13:00.500 node-1): 'new position' = log position after the fragment.
- `ClusteredService sends SessionMessage response to customerId: 2, payload: (correlationId: 0, bestPrice: 109, bidSucceeded: true)` (17:13:00.514 node-1; followers append `(mocked)`).
- `Client onMessage(clusterSessionId: 2, correlationId: 0, customerId: 2, currentPrice: 109, bidSucceeded: true)` (17:13:00.521 client-B). `customerId` and `currentPrice` here are the current best bidder and price; they can differ from the requester (e.g. 17:13:01.129 client-A receives `customerId: 2, currentPrice: 109, bidSucceeded: false`).
- `ConsensusModuleAgent.onReplaySessionOpen()` / `onReplaySessionMessage()`: follower CM applies the log entry to its own session state.
- `ClusteredService onSessionOpen(ClientSession{id=1, responseStreamId=102, responseChannel='aeron:udp?endpoint=localhost:63921', encodedPrincipal=[], responsePublication=Publication{originalRegistrationId=78, registrationId=79, isClosed=false, isConnected=true, initialTermId=2054929763, termBufferLength=1048576, sessionId=464720374, streamId=102, channel='aeron:udp?endpoint=localhost:63921', position=96}, isClosing=false})` (17:13:00.348 node-1). Followers show `responsePublication=null`. For session 2: `originalRegistrationId=81, registrationId=82, initialTermId=1420398428, sessionId=464720376`.
- `ClusteredService onTerminate()` (17:13:02.257 node-0).

### B9. AppendPosition (CONSENSUS) - known from earlier slice, listed for field detail
- Example (17:13:00.276, node-0 -> node-1):
  ```
  Sending AppendPosition on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k
  payload: leadershipTermId=0|logPosition=96|followerMemberId=0|flags=0
  ```
- Stack: `ConsensusModuleAgent.consensusWork` -> `updateFollowerPosition` -> `ConsensusPublisher.appendPosition`. Reports how far the follower has appended to its local log.

### B10. CommitPosition (CONSENSUS)
- Example (17:13:00.277, node-1 -> node-0):
  ```
  Sending CommitPosition on stream 108, channel aeron:udp?endpoint=localhost:9003|term-length=64k
  payload: leadershipTermId=0|logPosition=96|leaderMemberId=1
  ```
- Stack: `consensusWork` -> `updateLeaderPosition` -> `publishCommitPosition`. Leader's quorum-agreed commit position; services only consume up to it.

### B11. Archive ControlResponse (periodic, correlationId=-1)
- Example (17:13:00.463, node-0): stream 20, channel `aeron:ipc?mtu=1408|term-length=65536|session-id=-371991905|alias=cm-archive-ctrl-resp-cluster-0|sparse=true`
  ```
  payload: controlSessionId=274318639|correlationId=-1|relevantId=-1|code=OK|version=68352|errorMessage=''
  ```
- Fields: `correlationId=-1` = not tied to a request; `version=68352` = archive protocol version.

### B12. StopRecordingSubscriptionRequest, ControlResponse and RecordingSignalEvent (node-0 shutdown)
- 17:13:02.271 request (stream 10, `aeron:ipc?session-id=-371991905|term-length=64k|sparse=true|mtu=1408|alias=cm-archive-ctrl-req-cluster-0`): `controlSessionId=274318639|correlationId=87|subscriptionId=72`
- 17:13:02.272 response: `controlSessionId=274318639|correlationId=87|relevantId=0|code=OK|version=68352|errorMessage=''`
- 17:13:02.272 signal: `controlSessionId=274318639|correlationId=71|recordingId=0|subscriptionId=72|position=1312|signal=STOP`
- Meaning: node-0's log recording (recordingId=0) stopped at position 1312. `correlationId=71` is the correlation of the original start-recording request.

---------------------------------------------------------------------
## C. CHANNELS / STREAMS / ENDPOINTS (quoted)

| Purpose | Stream | Channel / endpoint | Seen |
|---|---|---|---|
| Ingress (client -> member), node-0 | 101 | `localhost:9002` (only in REDIRECT `detail`) | `detail='0=localhost:9002,1=localhost:9102,2=localhost:9202'` |
| Ingress, node-1 (leader) | 101 | `aeron:udp?endpoint=localhost:9102` | client SessionConnectRequest and every bid |
| Ingress, node-2 | 101 | `aeron:udp?endpoint=localhost:9202` | first connect attempts |
| Egress to client-A | 102 | `aeron:udp?endpoint=localhost:63921` (`responseStreamId=102`) | SessionEvent, SessionMessageHeader (clusterSessionId=1) |
| Egress to client-B | 102 | `aeron:udp?endpoint=localhost:62880` | clusterSessionId=2 |
| Log | 100 | `aeron:udp?term-id=0\|term-length=2m\|tags=67,66\|term-offset=0\|control-mode=manual\|ssc=false\|init-term-id=0\|alias=log` | SessionOpenEvent, SessionMessageHeader |
| Consensus to node-1 | 108 | `aeron:udp?endpoint=localhost:9103\|term-length=64k` | AppendPosition |
| Consensus to node-0 | 108 | `aeron:udp?endpoint=localhost:9003\|term-length=64k` | CommitPosition |
| Consensus to node-2 | 108 | `aeron:udp?endpoint=localhost:9203\|term-length=64k` | CommitPosition |
| Archive control request | 10 | `aeron:ipc?session-id=-371991905\|term-length=64k\|sparse=true\|mtu=1408\|alias=cm-archive-ctrl-req-cluster-0` | node-0 stop recording |
| Archive control response | 20 | `aeron:ipc?mtu=1408\|term-length=65536\|session-id=-371991905\|alias=cm-archive-ctrl-resp-cluster-0\|sparse=true` | ControlResponse, RecordingSignalEvent |

Other constants: `version=768` (cluster client protocol), `version=68352` (archive). Member-id to port scheme (derived from endpoints): ingress 9002/9102/9202, consensus 9003/9103/9203 for members 0/1/2. Client response ports (63921, 62880) are ephemeral.

---------------------------------------------------------------------
## D. INSIGHTS

1. **Redirect cost.** Clients try member node-2 (a follower) first. The redirect takes 21 ms (client-A: 00.302 -> 00.323) and 18 ms (client-B: 00.360 -> .378), driven by the follower's `slowTickWork`, not an immediate reply. Total connect time to OK: 35 ms for client-A (00.302 -> 00.337) and 32 ms for client-B (00.360 -> .392). The REDIRECT carries correlationId=6 for both clients and the leader open carries correlationId=10 for both; ids are per-client counters, not cluster-wide.
2. **Session ids are allocated by the leader** in the log (clusterSessionId 1, 2) and the open event is the log entry that the whole cluster applies. The OK is sent immediately, in the same millisecond as the log append, before replication/commit. Session-open commit completed 5 ms later (CommitPosition 224 at 00.342).
3. **Byte accounting of the log.** 96 -> 224 -> 352 are SessionOpenEvents (+128 each). 352 -> 448 -> 544 ... are application messages (+96 each; final slice position 2752 = 352 + 25 x 96). Consistent: 25 bids visible in the slice after open (client-A 12, client-B 13 incl. correlationIds 0-12 and 0-11).
4. **Latency per message** (client-B bid at 00.493): log append in the same ms, follower appends +1-2 ms, commit +4 ms, services process at +5-9 ms, response published +21 ms, client receives +28 ms. Of this, ~10-14 ms is the sample service's deliberate "10 ms delay". Leader's own service runs first (it sees the commit one tick earlier).
5. **Ordering.** All three nodes see identical `position:` and `templateId` for each fragment; every node executes `onSessionMessage` for the same positions in order. Services never run ahead of CommitPosition; node-1's service starts ~1 ms after it sends CommitPosition. Only the leader emits egress; followers run the same code with the response suppressed `(mocked)`. This also means a new leader already has identical service state.
6. **Quorum with FOLLOWER(0) gone.** After 02.257, a majority (2/3) is node-1 + node-2. The commit position still advances with only node-2's AppendPosition, with the same ~3 ms Append->Commit latency, and clients see no disruption. The leader never stops addressing node-0: CommitPosition keeps being sent to node-0 for the remaining ~4 s with no visible error handling in the trace.
7. **Idle heartbeats are periodic ~200 ms** (AppendPosition from each follower, CommitPosition reply ~2 ms later), carrying the unchanged position. After the kill, the same cadence continues from node-2 alone; the node-0 slot is silently absent (one Append instead of two per cycle).
8. **node-0 termination was orderly**: ClusteredService.onTerminate (02.257), then CM close tells the archive to stop recording (02.271), archive reports `signal=STOP position=1312` (02.272). The stop position 1312 is the last position node-0 had appended; node-0 therefore is behind the cluster by every message from 1408 onward (final cluster commit 2752 = 15 missed messages: (2752 - 1312)/96 = 15). This is the gap the later "rejoin and catch up" steps must close.
9. **Identical numbers across nodes** (e.g. publication `position=96` on the open for both sessions, initialTermId differing per egress publication, sessionId 464720374 vs 464720376) indicate each client gets its own exclusive-ish egress Publication on stream 102 created by the leader only; followers hold `responsePublication=null`, so on a leader change the new leader must create it (not visible in this slice).
10. **cluster time.** `timestamp` in SessionOpenEvent / log header equals the wall-clock epoch ms of the append (1737306780337 = 17:13:00.337 UTC), and the EGRESS header re-uses the original ingress timestamp (1737306780493), so the client can correlate egress to the log entry it created.
11. **Caveat.** This slice has no explicit timeout/leader-detection events (those would be logged elsewhere or are internal and not traced). The statement that the leader makes no change is only an observation of absent events, not proof of internal state.


---

# Trace part 3: Steps 6-11: restart node-1/node-2 at term 1, 60 s canvass, new clients, stop

# dd3: steps 6-11 (stop without snapshot, restart node-1/node-2 at leadershipTermId 1, 60s canvass wait, 2 clients, stop)

Source: dd3.md / dd3-events.md. Every value below is quoted from the trace; items marked [INFERENCE] are not stated in the trace. Times are 17:13:06 to 17:14:14 on the trace clock. Node-0 is offline throughout. Ports seen in the payload channels: node-0 = localhost:9003, node-1 = localhost:9103 (shown as the target of node-2's messages), node-2 = localhost:9203 (shown as the target of node-1's messages). All consensus traffic is on stream 108 with `term-length=64k`.

---------------------------------------------------------------------
## A. NARRATIVE
---------------------------------------------------------------------

### A1. Steady state just before shutdown (leadershipTermId=0)
- 17:13:06.378 node-1 appends client-B's bid (customerId 2, correlationId 13, price 169) to the LOG.
- 17:13:06.380 `node-2 CM sends AppendPosition (CONSENSUS) to node-1 (leadershipTermId=0, logPosition=2848)`
- 17:13:06.383 `node-1 CM sends CommitPosition (CONSENSUS) to node-0 (leadershipTermId=0, logPosition=2848)` and the same to node-2.
  - Note that the leader still sends CommitPosition to the dead node-0 (`channel aeron:udp?endpoint=localhost:9003`).
  - 2848 is the last log position of the old term. It is both the append and commit position.
- The follower only delivers the message to its service after the CommitPosition arrives (BoundedLogAdapter.onMessage(position: 2848, templateId:1) at 06.384 on node-1, and at 06.386 on node-2).

### A2. Shutdown without snapshot (cluster termination)
Triggered by the cluster control toggle. The stack trace shows `ConsensusModuleAgent.checkClusterControlToggle` -> `ClusterTermination.terminationPosition`, called from `slowTickWork`. The trace does not name the toggle or the tool.

| Time | Who | Event | Payload |
|---|---|---|---|
| 06.428 | node-1 (leader) | TerminationPosition (CONSENSUS) to node-0 | `leadershipTermId=0\|logPosition=2848` |
| 06.429 | node-1 | TerminationPosition to node-2 | `leadershipTermId=0\|logPosition=2848` |
| 06.429 | node-1 | ServiceTerminationPosition (SERVICE, stream 104, `aeron:ipc?term-length=128k`) | `logPosition=2848` |
| 06.429 | node-1 service | onTerminate(), then ServiceAck (stream 105) | `logPosition=2848\|timestamp=1737306786378\|ackId=2\|relevantId=-1\|serviceId=0` |
| 06.430 | node-2 | ServiceTerminationPosition to its own service | (derived from the received TerminationPosition) |
| 06.432 | node-2 service | onTerminate() and ServiceAck, `logPosition=2848` | |
| 06.432 | node-2 | `TerminationAck (CONSENSUS) to node-1` | `leadershipTermId=0\|logPosition=2848\|memberId=2` |
| 06.432 | node-2 | `RecordingLog.commitLogPosition(leadershipTermId: 0, logPosition: 2848)` | |
| 06.433-.435 | node-2 | StopRecordingSubscriptionRequest ("terminateOnServiceAck"), then StopRecordingByIdentityRequest | Archive replies RecordingSignalEvent `position=2848, signal=STOP` |
| 06.442-.443 | node-1 | StopRecordingSubscriptionRequest ("because the CM is closing"), Archive signal `position=2848, signal=STOP` | |

What is recorded:
- The termination position equals the commit/append position (2848). No snapshot is taken, so there is no Snapshot request, and `snapshots=[]` appears later in the RecoveryPlan.
- The follower (node-2) writes the final commit position into its RecordingLog, `commitLogPosition(0, 2848)`, and sends `TerminationAck`.
- The trace shows no `RecordingLog.commitLogPosition` line for node-1 at shutdown. Node-1 closes the CM without receiving a TerminationAck in the trace (there is no TerminationAck from node-0, which is down). This matches the asymmetry in the recovery plans below (`committedLogPosition=0` for node-1, `=2848` for node-2). The trace does not state the cause [INFERENCE].
- Clients keep sending ingress (e.g. 06.706 client-B correlationId 14) with no cluster to answer.

### A3. Restart (step 7) - recovery on each node
node-1 starts at 17:13:08.998 and node-2 at 17:13:09.061. Both run, in order:
1. `AuthConnectRequest` to their Archive ("ConsensusModuleAgent is starting"), `ArchiveIdRequest` (archiveId=1), `KeepAliveRequest`, and `StopRecordingByIdentityRequest` (to clean up any stale recording).
2. A second Archive connection "to replicate standby snapshots", closed with `CloseSessionRequest` ("after replicating any standby snapshots").
3. `ListRecordingRequest` to the Archive, which returns `RecordingDescriptor (recordingId=0)`.
4. `Create RecoveryPlan` (stack: `RecordingLog.createRecoveryPlan` <- `ConsensusModuleAgent.recoverFromSnapshotAndLog` <- `onStart`).

RecoveryPlan, node-1 (17:13:09.038), verbatim:
```
RecoveryPlan{lastLeadershipTermId=0, lastTermBaseLogPosition=0, appendedLogPosition=2848, committedLogPosition=0, snapshots=[], log=Log{recordingId=0, leadershipTermId=0, termBaseLogPosition=0, logPosition=-1, startPosition=0, stopPosition=2848, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=464720373}}
```
RecoveryPlan, node-2 (17:13:09.102), verbatim:
```
RecoveryPlan{lastLeadershipTermId=0, lastTermBaseLogPosition=0, appendedLogPosition=2848, committedLogPosition=2848, snapshots=[], log=Log{recordingId=0, leadershipTermId=0, termBaseLogPosition=0, logPosition=2848, startPosition=0, stopPosition=2848, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=464720373}}
```
Field meaning, from the values:
- `lastLeadershipTermId=0`, `lastTermBaseLogPosition=0`: the last term recorded in the RecordingLog is term 0, which began at log position 0.
- `appendedLogPosition=2848`: derived from the Archive recording's stopPosition (2848). The same on both nodes.
- `committedLogPosition`: from the RecordingLog commit entry. 0 on node-1, 2848 on node-2.
- `snapshots=[]`: no snapshot, so the whole log has to be replayed from position 0.
- `log.logPosition`: -1 on node-1, 2848 on node-2. It follows the RecordingLog term entry's logPosition, which node-2 committed at 06.432 and node-1 did not. Both Logs show `stopPosition=2848`.
- The Log descriptor carries the recording's stream parameters: `initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=464720373`. That sessionId (464720373) is the original term-0 log session.

Then `ClusteredService onStart()` and `ServiceAck` ("finished recovering state from a snapshot (if there was one)"). With no snapshot the service starts empty.

`Election: gracefulClosedLeaderId=-1` is logged from the Election constructor on each node (node-1 17:13:09.067, node-2 09.125).

### A4. Election with only 2 of 3 members
All state-change lines have the stack `Election.logStateChange` <- `Election.state` and carry `leaderId candidateTermId leadershipTermId logPosition logLeadershipTermId appendPosition catchupPosition reason`.

**Node-1**

| Time | Transition | State fields at that moment | Trigger (stack) |
|---|---|---|---|
| 17:13:09.072 | INIT -> CANVASS | `leaderId=-1 candidateTermId=0 leadershipTermId=0 logPosition=0 logLeadershipTermId=0 appendPosition=2848 catchupPosition=-1` | `Election.init` (from `ConsensusModuleAgent.onStart`) |
| 17:14:09.068 | CANVASS -> NOMINATE | `leaderId=-1 candidateTermId=0 ... appendPosition=2848` | `Election.canvass` (Election.java:674) |
| 17:14:09.308 | NOMINATE -> CANDIDATE_BALLOT | `leaderId=-1 candidateTermId=1 leadershipTermId=0 ...` | `Election.nominate` (Election.java:688). candidateTermId goes 0 -> 1 here. |
| 17:14:10.311 | CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION | `leaderId=1 candidateTermId=1 leadershipTermId=1 logPosition=0 logLeadershipTermId=0 appendPosition=2848` | `Election.candidateBallot` (Election.java:720). leadershipTermId becomes 1 here. |
| 17:14:10.312 | LEADER_LOG_REPLICATION -> LEADER_REPLAY | `leaderId=1 candidateTermId=1 leadershipTermId=1 logPosition=0 logLeadershipTermId=0 appendPosition=2848` | `Election.leaderLogReplication` (:771) |
| 17:14:10.336 | LEADER_REPLAY -> LEADER_INIT | `... logPosition=2848 logLeadershipTermId=0 appendPosition=2848` | `Election.leaderReplay` (:804). Replay finished, `logAdapter.position()=2848`. |
| 17:14:10.656 | LEADER_INIT -> LEADER_READY | `... logPosition=2848 logLeadershipTermId=1 appendPosition=2848` | `Election.leaderInit` (:818) |
| 17:14:10.660 | LEADER_READY -> CLOSED | same | `Election.leaderReady` (:835). Election over. |

**Node-2**

| Time | Transition | State fields | Trigger |
|---|---|---|---|
| 17:13:09.129 | INIT -> CANVASS | | |
| 17:14:09.126 | CANVASS -> NOMINATE | `candidateTermId=0 leadershipTermId=0 logPosition=0 logLeadershipTermId=0 appendPosition=2848` | `Election.canvass` (:674), its own canvass timeout (about 60 s after entering CANVASS) |
| 17:14:09.315 | NOMINATE -> FOLLOWER_BALLOT | `leaderId=-1 candidateTermId=1 leadershipTermId=0 ...` | `Election.onRequestVote` (:365). It received node-1's RequestVote and voted. |
| 17:14:10.314 | FOLLOWER_BALLOT -> FOLLOWER_REPLAY | `leaderId=1 candidateTermId=1 leadershipTermId=1 logPosition=0 logLeadershipTermId=0 appendPosition=2848` | `Election.onNewLeadershipTerm` (:497). It received NewLeadershipTerm from node-1. |
| 17:14:10.333 | FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT | `... logPosition=2848 logLeadershipTermId=0` | `Election.followerReplay` (:929) |
| 17:14:10.335 | FOLLOWER_LOG_INIT -> FOLLOWER_LOG_AWAIT | same | `Election.followerLogInit` (:1039) |
| 17:14:10.655 | FOLLOWER_LOG_AWAIT -> FOLLOWER_READY | `... leadershipTermId=1 logPosition=2848 logLeadershipTermId=1` | `Election.followerLogAwait` (:1063) |
| 17:14:10.656 | FOLLOWER_READY -> CLOSED | same | `Election.followerReady` (:1090) |

Timing and timeouts, computed from the timestamps:
- CANVASS lasts 59.996 s on node-1 (09.072 -> 14:09.068) and 59.997 s on node-2 (09.129 -> 14:09.126). This is the "wait 60 seconds ... timeout waiting for FOLLOWER(0)". While in CANVASS each node sends CanvassPosition about every 100 ms, alternating (09.073, 09.172, 09.277, ... on node-1; 09.130, 09.229, 09.330, ... on node-2). Over 60 s that is the "some time later" image gap in the page, from 17:13:11.537 to 17:14:08.590.
- The trace does not give the property name of the canvass timeout. [INFERENCE from Aeron knowledge, not in the trace: this is the startup canvass timeout, `aeron.cluster.startup.canvass.timeout`, default 60 s. The sequence below is consistent with it.]
- Because node-0 never replies, node-1 and node-2 never see all 3 members' canvass positions. Only after the timeout do they move on, with a 2-of-3 majority.
- NOMINATE lasts 240 ms on node-1 (14:09.068 -> 09.308). During it node-1 keeps sending CanvassPosition (09.069, 09.169, 09.269). Node-2 also entered NOMINATE (09.126, with a CanvassPosition at 09.127 and 09.227) but node-1 reached CANDIDATE_BALLOT first, so node-2 became a follower voter. [INFERENCE: the nomination delay is random so that members do not nominate at the same moment. The trace shows only that node-1's expired first.]
- CANDIDATE_BALLOT lasts 1003 ms on node-1 (09.308 -> 10.311), even though node-2's Vote(TRUE) arrived at 09.314 (6 ms after the RequestVote). A 1 s wait, rather than an immediate win, is consistent with the candidate waiting out the ballot timeout because node-0's vote never arrives. A majority (2 of 3) is enough once the timeout passes. [INFERENCE: the property is not named in the trace.]

### A5. Leadership term increments
- Both nodes have `leadershipTermId=0` and `logLeadershipTermId=0` after recovery (the last term in the RecordingLog is 0).
- node-1 becomes a candidate and sets `candidateTermId=1`. That is lastTerm+1 (RequestVote `candidateTermId=1`).
- On winning (CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION) node-1's `leadershipTermId` becomes 1. It is still 0 in `logLeadershipTermId` (the term of the last log entry on disk).
- The new term is written to the RecordingLog only later: `RecordingLog.appendTerm(leadershipTermId: 1, termBaseLogPosition: 2848)`, node-2 at 17:14:10.654 and node-1 at 17:14:10.656. At the same time `commitLogPosition(leadershipTermId: 0, logPosition: 2848)` is written for term 0 (see A6).

### A6. What the new leader writes
Messages node-1 sends:
1. `NewLeadershipTerm` during LEADER_LOG_REPLICATION (14:10.311), `isStartup=FALSE`, then again in LEADER_REPLAY (10.319 and 10.336), `isStartup=TRUE`, and again in LEADER_READY (10.656), now with `logLeadershipTermId=1`.
2. `CommitPosition` with `leadershipTermId=-1|logPosition=2848` (during LEADER_LOG_REPLICATION, 10.312). The -1 is the real value in the payload.
3. In LEADER_INIT: `ExtendRecordingRequest2` to the Archive (`recordingId=0|streamId=100|sourceLocation=LOCAL|autoStop=TRUE|channel='aeron:udp?tags=68|session-id=1884081998|alias=log'`). The new log is recorded as an extension of recording 0, continuing after position 2848. The Archive acknowledges with `RecordingSignalEvent (position=2848, signal=EXTEND)` (10.341). The new log session id is 1884081998.
4. In LEADER_INIT: `JoinLog` to its service (`joinAsLeaderlogPosition=2848, logSessionId=1884081998, alias=log', isStartup=TRUE`), payload `logPosition=2848|maxLogPosition=9223372036854775807|memberId=1|logSessionId=1884081998|logStreamId=100|isStartup=TRUE|role=2|logChannel='aeron-spy:aeron:udp?...'`. `role=2` is the leader (`onRoleChange(newRole: LEADER)` at 10.655).
5. In LEADER_READY (10.656): `CommitPosition(leadershipTermId=1, logPosition=2848)`, `NewLeadershipTerm`, and the log entry **NewLeadershipTermEvent (LOG)**: `leadershipTermId=1|logPosition=2944|timestamp=1737306850656|termBaseLogPosition=2848|leaderMemberId=1|logSessionId=1884081998|timeUnit=MILLIS|appVersion=1`.
   - The new term starts at `termBaseLogPosition=2848`, exactly where term 0 ended. The event itself is 96 bytes (header and body) and ends at `logPosition=2944` (2848+96).
6. At 14:10.666 it appends two `SessionCloseEvent (LOG)` (closeReason=TIMEOUT, e.g. `leadershipTermId=1|clusterSessionId=2|timestamp=1737306850666|closeReason=TIMEOUT`) for the old client sessions 2 and 1, at log positions 3040 and 3136. The old clients never reconnected within the session timeout, so the new leader terminates their sessions in the new term.
7. After that, AppendPosition(1, 3136) from node-2 and CommitPosition(1, 3136) from node-1 repeat about every 200 ms (heartbeat).

### A7. Replay of the old log
- Both nodes replay the whole old log, 0 to 2848, because there is no snapshot.
- ReplayRequest (ARCHIVE_REQ), node-1 at 10.313: `recordingId=0|position=0|length=2848|replayStreamId=103|fileIoMaxLength=-1|replayToken=-1|replayChannel='aeron:ipc'` ("in newLogReplay()"). Node-2 sends the same at 10.314 (correlationId=67).
- Replay sessionIds: node-1 `1884081999`, node-2 `-1647325423`. They are different from the later live log session 1884081998.
- Replay is a LogReplay with trace lines "Replay - branch1" (busy-loop waiting for the replay image, hundreds of lines at ~1 µs resolution, `isDone: false, logAdapter.position()=0`) then "now has an image with logSessionId ...", then `awaitServicesReady, startPosition=0, stopPosition=2848`.
- `JoinLog (SERVICE)`: node-1 `logPosition=0|maxLogPosition=2848|memberId=1|logSessionId=1884081999|logStreamId=103|isStartup=TRUE|role=0|logChannel='aeron:ipc?session-id=1884081999'`.
- The services ack the join (`logPosition=0`), then "Replay - branch2" runs. The CM replays the log events into its own state via `onReplayNewLeadershipTermEvent`, `onReplaySessionOpen` x2, `onReplaySessionMessage` x ~26 (the 26 bids in the old log).
- Replay ends: `Replay - isDone: true, logAdapter.position()=2848` (node-2 at 10.333, node-1 at 10.336).
- Meanwhile each service receives the old log via BoundedLogAdapter: `NewLeadershipTermEvent` (template 24, position 96, `onNewLeadershipTermEvent(leadershipTermId:0, logPosition:96, timestamp:1737306778672, termBaseLogPosition:0, leadershipMemberId:1, logSessionId:464720373`), two `onSessionOpen` (position 352 and 448 for sessions 1 and 2, template 21), then the session messages, each with positions 448, 544, ... 2848 (template 1). The service re-processes every bid (responses are "(mocked)" on node-2 and also on node-1 during replay). It ends with "BoundedLogAdapter is done because image.position() >= maxLogPosition: 2848 >= 2848".
- The service acks `joined the active log, logPosition=2848` at 10.653/10.654, which unblocks the election's FOLLOWER_LOG_AWAIT and LEADER_INIT steps.

### A8. Follower side of joining the live log
- FOLLOWER_LOG_AWAIT: node-2 sends `ExtendRecordingRequest2` (`sourceLocation=REMOTE|autoStop=TRUE|channel='aeron:udp?tags=73,74|control-mode=manual|session-id=1884081998|alias=log-cm|group=true|rejoin=false'`) "in tryJoinLogAsFollower()" and `JoinLog` with `joinAsFollower logPosition=2848, logSessionId=1884081998, alias=log-cm, isStartup=FALSE`, payload `memberId=2|...|role=0`. Archive signals EXTEND at position 2848 (10.427).
- FOLLOWER_READY: AppendPosition `leadershipTermId=1|logPosition=2848|followerMemberId=2|flags=0`, plus a `ListRecordingRequest` and a new RecoveryPlan (below).

New RecoveryPlan right after the election (node-2 17:14:10.655 and node-1 .658), verbatim:
```
RecoveryPlan{lastLeadershipTermId=1, lastTermBaseLogPosition=2848, appendedLogPosition=-1, committedLogPosition=0, snapshots=[], log=Log{recordingId=0, leadershipTermId=1, termBaseLogPosition=2848, logPosition=-1, startPosition=0, stopPosition=-1, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=1884081998}}
```
`stopPosition=-1` shows that the recording is live (still being extended). `termBaseLogPosition=2848` and `leadershipTermId=1` are the new term. `sessionId=1884081998` is the new log.

### A9. Readiness and normal operation
- Node-2: election CLOSED at 10.656. It starts reporting `AppendPosition(leadershipTermId=1, logPosition=2944)` then 3136 and keeps heartbeating.
- Node-1: `ClusterMembersExtendedResponse (SERVICE)` at 14:11.720, then "9) Members: LEADER(1), FOLLOWER(2)".
- Step 10: clients connect. client-A first hits node-2 (`SessionConnectRequest`), node-2 replies `SessionEvent code=REDIRECT`, and the client reconnects to node-1, the leader (14:12.010). `SessionOpenEvent (LOG) (leadershipTermId=1, clusterSessionId=3)` and then session 4 for client-B. New session ids continue after the old ones (1, 2 -> 3, 4). Log positions continue: 3264, 3392 (session opens), then bids at 3488, 3584, 3680...
- Step 11, second shutdown at 14:14.021: node-1 TerminationPosition to node-2 only (no node-0 this time, the trace shows only node-2) with `logPosition=4064` (ServiceAck `logPosition=4064`), node-2 TerminationAck and `RecordingLog.commitLogPosition(leadershipTermId: 1, logPosition: 4064)`. Archive STOP signals at `position=4064`. Clients keep sending ingress into the void (14:14.169 on).

---------------------------------------------------------------------
## B. MESSAGE CATALOGUE (election / consensus)
---------------------------------------------------------------------
All on stream 108, channel `aeron:udp?endpoint=localhost:<port>|term-length=64k`, with the destination member's port (9003 = node-0, 9103 = node-1, 9203 = node-2).

### B1. CanvassPosition
- Direction: any member -> all other members. The trace shows node-1 <-> node-2, with node-0 offline.
- Sent in CANVASS (`Election.canvass` -> `publishCanvassPosition`, about every 100 ms) and in NOMINATE (`Election.nominate`).
- Real example, 17:13:09.073, node-1 -> node-2, stream 108, `aeron:udp?endpoint=localhost:9203|term-length=64k`:
  `logLeadershipTermId=0|logPosition=2848|leadershipTermId=0|followerMemberId=1|protocolVersion=65536`
- Fields:
  - `logLeadershipTermId`: the term of the last entry in the sender's log (0).
  - `logPosition`: the sender's append position (2848).
  - `leadershipTermId`: the highest term the sender knows (0).
  - `followerMemberId`: the sender's member id (1).
  - `protocolVersion`: 65536 (= 1.0.0, consensus protocol version) [the decoding of 65536 is inference].
- Meaning: "this is how far my log goes". Each member compares all canvassed positions to decide who is most up to date.

### B2. RequestVote
- Direction: candidate -> other members (node-1 -> node-2). Sent in CANDIDATE_BALLOT (`Election.candidateBallot`).
- Real example, 17:14:09.309, node-1 -> node-2:
  `logLeadershipTermId=0|logPosition=2848|candidateTermId=1|candidateMemberId=1|protocolVersion=65536`
- Fields:
  - `logLeadershipTermId=0`, `logPosition=2848`: the candidate's last log term and position (so voters can check the candidate is at least as up to date as they are).
  - `candidateTermId=1`: the proposed new leadership term.
  - `candidateMemberId=1`: who is asking.

### B3. Vote
- Direction: voter -> candidate (node-2 -> node-1). Sent from `Election.onRequestVote` -> `placeVote`.
- Real example, 17:14:09.314, node-2 -> node-1 (`aeron:udp?endpoint=localhost:9103|term-length=64k`):
  `candidateTermId=1|logLeadershipTermId=0|logPosition=2848|candidateMemberId=1|followerMemberId=2|vote=TRUE`
- Fields:
  - `candidateTermId`, `candidateMemberId`: echo of the request being answered.
  - `logLeadershipTermId`, `logPosition`: the voter's own log term and position (0, 2848).
  - `followerMemberId=2`: the voter.
  - `vote=TRUE`: granted (trace text: "vote=FOR it becoming leader").
- Node-2 moves NOMINATE -> FOLLOWER_BALLOT in the same call (1 ms later).

### B4. NewLeadershipTerm
- Direction: new leader -> followers (node-1 -> node-2). Sent repeatedly on an interval (`publishNewLeadershipTermOnInterval`) from LEADER_LOG_REPLICATION, LEADER_REPLAY and LEADER_READY.
- Real example, 17:14:10.311, node-1 -> node-2, state LEADER_LOG_REPLICATION:
  `logLeadershipTermId=0|nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=-1|leadershipTermId=1|termBaseLogPosition=2848|logPosition=2848|leaderRecordingId=0|timestamp=1737306850311|leaderMemberId=1|logSessionId=1884081998|appVersion=1|isStartup=FALSE`
- Fields:
  - `logLeadershipTermId=0`: the leader's last term that has log content on disk.
  - `nextLeadershipTermId=1`, `nextTermBaseLogPosition=2848`, `nextLogPosition=-1`: describes the term after `logLeadershipTermId` (it starts at 2848; -1 means "no end yet / open").
  - `leadershipTermId=1`: the new term. `termBaseLogPosition=2848`: where it begins in the log. `logPosition=2848`: the leader's position now.
  - `leaderRecordingId=0`: the archive recording id of the leader's log.
  - `timestamp`: epoch ms (1737306850311). `leaderMemberId=1`.
  - `logSessionId=1884081998`: the session id of the live log publication the followers should join.
  - `appVersion=1`, `isStartup`.
- `isStartup` is FALSE in LEADER_LOG_REPLICATION and TRUE in LEADER_REPLAY and LEADER_READY (the later two are the same startup election after the leader has replayed). The LEADER_READY copy at 10.656 has `logLeadershipTermId=1` (the log now includes term 1) and `timestamp=1737306850656`, with the other fields identical.

### B5. AppendPosition
- Direction: follower -> leader (node-2 -> node-1). Sent in normal operation (about every 200 ms as a heartbeat, e.g. 14:10.870, 11.070, 11.270, 11.471, 11.671), when the follower appends, and at FOLLOWER_READY.
- Real examples:
  - 17:13:06.380, node-2 -> node-1: `leadershipTermId=0|logPosition=2848|followerMemberId=2|flags=0`
  - 17:14:10.655 (`FOLLOWER_READY`, `Election.followerReady`): `leadershipTermId=1|logPosition=2848|followerMemberId=2|flags=0`
- Fields: the follower's term, how far its log is appended (it is the quorum input), the follower's member id, and flags.

### B6. CommitPosition
- Direction: leader -> all members (including the dead node-0 before shutdown). Sent after the quorum of append positions advances, and on an interval.
- Real examples:
  - 17:13:06.383, node-1 -> node-0: `leadershipTermId=0|logPosition=2848|leaderMemberId=1`
  - 17:14:10.312 (LEADER_LOG_REPLICATION): `leadershipTermId=-1|logPosition=2848|leaderMemberId=1`
  - 17:14:10.656 (LEADER_READY): `leadershipTermId=1|logPosition=2848|leaderMemberId=1`
- Fields: term, committed log position, and the leader's id. Services only consume the log up to the commit position.
- `leadershipTermId=-1` in LEADER_LOG_REPLICATION is odd (see C).

### B7. TerminationPosition
- Direction: leader -> followers, at cluster shutdown (`ClusterTermination.terminationPosition`).
- Real example, 17:13:06.428, node-1 -> node-0 (and .429 to node-2): `leadershipTermId=0|logPosition=2848`
- Fields: the term and the log position at which every node must stop. Followers do not stop immediately: they stop when they have applied the log up to this position.

### B8. TerminationAck
- Direction: follower -> leader.
- Real example, 17:13:06.432, node-2 -> node-1: `leadershipTermId=0|logPosition=2848|memberId=2`
- Fields: term, final log position the follower reached, the acker's id. It comes from `terminateOnServiceAck`, i.e. after its service has acked termination.

### B9. Related, non-consensus (stream names as in the trace)
- ServiceTerminationPosition (SERVICE, stream 104, `aeron:ipc?term-length=128k`): `logPosition=2848`. The CM tells its own service where to stop.
- ServiceAck (CONS_MODULE, stream 105): `logPosition=2848|timestamp=1737306786378|ackId=2|relevantId=-1|serviceId=0`. The service confirms (here: termination at that position).
- JoinLog (SERVICE, stream 104). Leader startup replay: `logPosition=0|maxLogPosition=2848|memberId=1|logSessionId=1884081999|logStreamId=103|isStartup=TRUE|role=0|logChannel='aeron:ipc?session-id=1884081999'`. Live leader: `logPosition=2848|maxLogPosition=9223372036854775807|memberId=1|logSessionId=1884081998|logStreamId=100|isStartup=TRUE|role=2|logChannel='aeron-spy:aeron:udp?tags=68|session-id=1884081998|alias=log'`. Follower: `logPosition=2848|maxLogPosition=9223372036854775807|memberId=2|logSessionId=1884081998|logStreamId=100|isStartup=FALSE|role=0|logChannel='aeron:udp?tags=73,74|control-mode=manual|session-id=1884081998|alias=log-cm|group=true|rejoin=false'`.
- ReplayRequest (ARCHIVE_REQ, stream 10): `controlSessionId=1048788558|correlationId=72|recordingId=0|position=0|length=2848|replayStreamId=103|fileIoMaxLength=-1|replayToken=-1|replayChannel='aeron:ipc'`.
- ExtendRecordingRequest2 (ARCHIVE_REQ, stream 10), leader: `controlSessionId=1048788558|correlationId=78|recordingId=0|streamId=100|sourceLocation=LOCAL|autoStop=TRUE|channel='aeron:udp?tags=68|session-id=1884081998|alias=log'`; follower: `sourceLocation=REMOTE|...|alias=log-cm|group=true|rejoin=false`.
- NewLeadershipTermEvent (LOG, stream 100): `leadershipTermId=1|logPosition=2944|timestamp=1737306850656|termBaseLogPosition=2848|leaderMemberId=1|logSessionId=1884081998|timeUnit=MILLIS|appVersion=1` (17:14:10.656; the log is `aeron:udp?term-id=0|term-length=2097152|tags=68,67|mtu=1408|term-offset=2848|control-mode=manual|ssc=false|init-term-id=0|alias=log`, so the new term is appended in the existing term buffer at term-offset 2848).

---------------------------------------------------------------------
## C. INSIGHTS
---------------------------------------------------------------------

### C1. How the term/position fields relate (all values from this trace)
- `logPosition` is a byte offset in the single logical log, counted from 0 across all terms. Here 2848 is the end of term 0. Term 1 then starts at 2848, and each message is a multiple of 32 bytes (session messages are 96 bytes: 448 -> 544 -> 640).
- `leadershipTermId` = the term of the sender or the term being announced. `logLeadershipTermId` = the term of the last entry in the sender's log. After recovery both are 0. Only after the election finishes does `logLeadershipTermId` become 1 (see state changes: `leadershipTermId=1 ... logLeadershipTermId=0` at LEADER_LOG_REPLICATION and LEADER_INIT; `logLeadershipTermId=1` at LEADER_READY / FOLLOWER_READY).
- `candidateTermId` = the term being voted on. It is only in RequestVote/Vote and the election state dump: 0 until NOMINATE finishes, then 1. (0 at CANVASS and NOMINATE; 1 at CANDIDATE_BALLOT onward.)
- `termBaseLogPosition` = the log position at which a leadership term begins. Term 0: 0. Term 1: 2848. It equals the last log position of the previous term, which is the committed position at shutdown (2848).
- In the NewLeadershipTerm message the pair `(logLeadershipTermId, nextLeadershipTermId, nextTermBaseLogPosition, nextLogPosition)` tells a follower how to get from its last term to the new one: its term 0 ends at `nextTermBaseLogPosition=2848`. A follower whose log is at 2848 needs no catch-up.
- So: new term id = old term id + 1 (0 -> 1), and the new term's base position = old log end (2848). One more term appears after the second run (the trace has `leadershipTermId=1` writing positions 2848 -> 4064, then the next restart would be term 2, step 12).

### C2. What the 60 s wait is
- It is the CANVASS state. On startup every node's Election begins in CANVASS (INIT -> CANVASS) and keeps broadcasting CanvassPosition to find out the others' log positions. A node cannot safely nominate itself until it knows the positions of all members or a timeout has passed. With node-0 down, the other two never hear from it, so they wait until the canvass timeout: CANVASS lasts 59.996 s (node-1) and 59.997 s (node-2). This is the 60 s in the scenario outline.
- Property name: not in the trace [INFERENCE: startup canvass timeout, `aeron.cluster.startup.canvass.timeout`, default 60 s].
- During this time the cluster is unavailable: clients' ingress at 17:13:08-17:14:08 got no response, and the trace shows client messages (correlationId 16 to 22 onward) going to node-1 without any `ClusteredService` or `onMessage` response lines.
- Would be shorter if node-0 were up: not shown in this slice.

### C3. The ballot timing
- After the canvass timeout, the nomination takes 240 ms (node-1). Once RequestVote and Vote have been exchanged (6 ms), the candidate still sits in CANDIDATE_BALLOT for 1003 ms before LEADER_LOG_REPLICATION. [INFERENCE: it is waiting for all the votes, because node-0 never answers, until the ballot/election timeout of ~1 s expires, and then it takes the majority.]
- Election complete (CLOSED) is at 17:14:10.656-.660, so from the end of canvass to a working leader is about 1.6 s.

### C4. Surprising or easy-to-miss things
1. The 2-member startup requires waiting out the full 60 s even though 2 of 3 is a majority. There is no shortcut with a missing member.
2. `CommitPosition` with `leadershipTermId=-1` in LEADER_LOG_REPLICATION (14:10.312): the leader sends a commit with a sentinel term. Verbatim: `leadershipTermId=-1|logPosition=2848|leaderMemberId=1`.
3. Both nodes replay the whole log from position 0 (`position=0, length=2848`) via a separate Archive replay (stream 103, `aeron:ipc`, own session id `1884081999` / `-1647325423`), because there is no snapshot. All 26 bids are re-executed by the service (node-2 logs the responses "(mocked)", and node-1 as well in replay).
4. The live log continues the SAME recording (`ExtendRecordingRequest2` on recordingId=0, `signal=EXTEND position=2848`), with a new session id (1884081998). It is not a new recording. `startPosition=0, stopPosition=-1` in the recovery plan.
5. `NewLeadershipTermEvent` is the first thing in the new term (position 2848 -> 2944, 96 bytes) and it is how the services learn the term change: `onNewLeadershipTermEvent(leadershipTermId:1, logPosition:2944, timestamp:1737306850656, termBaseLogPosition:2848, leadershipMemberId:1, logSessionId:1884081998`.
6. Old client sessions 1 and 2 are closed with `closeReason: TIMEOUT` (the new leader writes SessionCloseEvent at log positions 3040 and 3136, 10.666) because the old clients (from before shutdown) did not reconnect. New clients get ids 3 and 4.
7. Before shutdown the leader sends CommitPosition and TerminationPosition even to node-0, which is offline. After restart the RecoveryPlans differ between the nodes (`committedLogPosition=0` node-1 vs `2848` node-2, and `logPosition=-1` vs `2848`), yet the election outcome is the same, because the election uses appendPosition (2848 on both).
8. A client that connects first to the follower (node-2) gets `SessionEvent code=REDIRECT` and is sent to the leader node-1.
9. Both nodes sent `AppendPosition leadershipTermId=1 logPosition=2848` only at FOLLOWER_READY. The follower's RecordingLog then gets `appendTerm(1, 2848)` and `commitLogPosition(0, 2848)`: the term-0 entry is closed with commit 2848 at the same moment the term-1 entry is created.
10. The second shutdown (step 11) happens at logPosition 4064 with leadershipTermId=1 and only node-2 acks (`TerminationAck ... leadershipTermId=1|logPosition=4064` is implied by `RecordingLog.commitLogPosition(leadershipTermId: 1, logPosition: 4064)` on node-2 at 14:14.023). The raw TerminationAck for 4064 was not inspected.


---

# Trace part 4: Steps 13-16: restart at term 2 (leader flips to node-2)

# dd4 slice: steps 13-16 (+ header of 17) -- restart at leadershipTermId 2, leader flips to node-2

Scope note: dd4.md starts at the heading "13)" and ends at the heading "17) Start node-2 and node-1 (leadershipTermId 3)" with NO events under 17 (nor 18). So the slice really covers: 13 (restart, wait 60s, election, node-2 becomes leader), 14 (Members: LEADER(2), FOLLOWER(1)), 15 (2 clients), 16 (stop without snapshot). Step 12 (the restart command itself) is not in the file; the restart is visible from the first lines (17:14:16.573). The leadershipTermId 3 restart and its 60s wait are NOT in this slice, so the table has no term-3 data. node-0 is never started; no trace line is ever sent to or from node-0 in this slice.

---------------------------------------------------------------------
## A. Narrative (in order; times 17:14-17:15)

### A1. Startup of node-1 then node-2 (17:14:16.573 - 17:14:16.639)
- Both ConsensusModuleAgents start the usual way: AuthConnectRequest / ArchiveIdRequest / KeepAliveRequest / StopRecordingByIdentityRequest to their own Archive, a second Archive connection "to replicate standby snapshots", CloseSessionRequest, then ListRecordingRequest -> RecordingDescriptor(recordingId=0).
- Each builds a RecoveryPlan from the RecordingLog + recording (exact text below, section A3). `ClusteredService onStart()` and `ServiceAck` follow ("finished recovering state from a snapshot (if there was one)" - there is none: `snapshots=[]`).
- `Election: gracefulClosedLeaderId=-1` (logged by node-1 at 17:14:16.614; no leader had closed gracefully), then `Election state change: INIT -> CANVASS` (node-1 17:14:16.616, node-2 17:14:16.639).
- The previous leader was node-1 (the replayed term-1 NewLeadershipTermEvent has leadershipMemberId:1). Note the two nodes do not start with identical recovery data: node-1 plan has committedLogPosition=0 and log.logPosition=-1, node-2 plan has committedLogPosition=4064 and log.logPosition=4064. Both have appendedLogPosition=4064, so on the wire both canvass with the same position (4064) and the commit difference is irrelevant to the election.

### A2. The 60-second CANVASS (17:14:16.617 - 17:15:16.615)
- Each node sends CanvassPosition to the other roughly every 100 ms for the whole minute (node-1 at :16.617, :16.717, :16.817 ...; node-2 at :16.640, :16.740 ...), always `(logLeadershipTermId=1, logPosition=4064, leadershipTermId=1)`. Nothing is ever sent to node-0 (member 0 is down). With 2 of 3 members up and no leader, canvass cannot finish early, because (by trace) there is no CANVASS -> something transition until the timeout.
- During this minute clients A and B keep firing `SessionMessageHeader (INGRESS)` at node-1 (e.g. 17:14:16.523, 17:14:16.681 ... 17:14:19.124); no response lines appear, i.e. the old sessions get no service. A trace image "some time later" marks the elided part; the log resumes at 17:15:16.235.
- Timeout: node-1 INIT->CANVASS at 17:14:16.616; CANVASS->NOMINATE at 17:15:16.615 (59.999 s later). node-2 INIT->CANVASS at 17:14:16.639; CANVASS->NOMINATE at 17:15:16.637 (59.998 s later). This is the "wait 60 seconds ... timeout waiting for FOLLOWER(0)".

### A3. Why node-2 becomes leader (17:15:16.615 - 17:15:17.688)
Sequence:
1. 17:15:16.615 node-1 CANVASS -> NOMINATE (state dump: `leaderId=-1 candidateTermId=1 leadershipTermId=1 logPosition=0 logLeadershipTermId=1 appendPosition=4064`). It sends one more CanvassPosition tagged [NOMINATE].
2. 17:15:16.637 node-2 CANVASS -> NOMINATE (same dump), sends [NOMINATE] CanvassPosition at .638.
3. 17:15:16.684 node-2 NOMINATE -> CANDIDATE_BALLOT; state dump now `candidateTermId=2` (term incremented from 1 to 2 at this point; stack: `Election.nominate`). 
4. 17:15:16.685 node-2 sends RequestVote(logLeadershipTermId=1, logPosition=4064, candidateTermId=2, candidateMemberId=2).
5. 17:15:16.689 node-1 (still in NOMINATE) answers Vote vote=FOR; 17:15:16.690 node-1 NOMINATE -> FOLLOWER_BALLOT (stack: `Election.onRequestVote`).
6. 17:15:17.688 node-2 CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION (state dump `leaderId=2 candidateTermId=2 leadershipTermId=2`). That is 1.004 s after it sent RequestVote, and node-1 goes FOLLOWER_BALLOT -> FOLLOWER_REPLAY 1.000 s after its vote (17:15:17.690). Node-2 had 2 of 3 votes (its own + node-1) and node-0 never answered.

What the trace shows about WHY node-2: it is not about log position -- both nodes have logPosition=4064 / logLeadershipTermId=1 (tie). It is simply who reaches CANDIDATE_BALLOT first. node-1 entered NOMINATE 22 ms before node-2, but node-2 left NOMINATE 69 ms later (.684) before node-1 did anything further; node-1's own `nominate` step never produced a RequestVote in the trace -- once node-2's RequestVote arrived (.685), node-1 voted FOR and dropped to FOLLOWER_BALLOT. The trace does not print the reason for the timing difference (the Aeron Election uses a randomised nomination delay, which is general Aeron knowledge, not shown here). The point for the reader: in a tie on (logLeadershipTermId, logPosition), any member can win; leadership is NOT sticky to the previous leader (node-1 led term 1, node-2 leads term 2).

### A4. LEADER_LOG_REPLICATION -> LEADER_REPLAY (node-2) and FOLLOWER_REPLAY (node-1) (17:15:17.688 - 17:15:17.723)
- node-2 17:15:17.688: sends NewLeadershipTerm to node-1 (`isStartup=FALSE`, in LEADER_LOG_REPLICATION) and CommitPosition(leadershipTermId=-1, logPosition=4064). Then immediately LEADER_LOG_REPLICATION -> LEADER_REPLAY (no log replication needed: node-1 is at 4064 = leader).
- node-2 sends ReplayRequest to its Archive: `recordingId=0 position=0 length=4064 replayStreamId=103 replayChannel='aeron:ipc'` ("in newLogReplay()"). node-1, on receiving the NewLeadershipTerm, goes FOLLOWER_BALLOT -> FOLLOWER_REPLAY and sends an identical ReplayRequest (position=0, length=4064) to its own Archive. This replay is the key difference from the "single-term" first restart: the replay length 4064 spans MORE THAN ONE leadership term (see A5).
- node-2 sends a second NewLeadershipTerm at 17:15:17.693 and a third at 17:15:17.701, now with `isStartup=TRUE` (still in LEADER_REPLAY; resent on an interval).
- Replay mechanics: the log shows `Replay ctor - Archive replay started with sessionId -2066487223` (node-2) / `151129122` (node-1), "Replay - branch1" (waiting for the image; node-1 polls ~100 times with `isDone: false, logAdapter.position()=0`), `awaitServicesReady, startPosition=0, stopPosition=4064`, and `JoinLog (SERVICE)` with `logPosition=0, maxLogPosition=4064, isStartup=TRUE` (node-2: leaderReplay, logSessionId=-2066487223) / `followerReplaylogPosition=0` (node-1, logSessionId=151129122). ServiceAck "joined the active log, logPosition=0". Then "Replay - branch2" and the replay callbacks start.

### A5. How MULTIPLE leadership-term entries are replayed (17:15:17.698 - 17:15:18.081)
Node-2 consensus-module replay (CM side, from the recording, one pass over positions 0..4064):
- `onReplayNewLeadershipTermEvent()` (1st: term 0) -> 2x `onReplaySessionOpen` -> 13 x `onReplaySessionMessage` -> (a few more polls) -> 13 more `onReplaySessionMessage` -> `onReplayNewLeadershipTermEvent()` (2nd: term 1) at 17:15:17.700 -> 2x `onReplaySessionClose` -> 2x `onReplaySessionOpen` -> 7 x `onReplaySessionMessage` -> `Replay - isDone: true, logAdapter.position()=4064`.
- So a single recording (recordingId=0, startPosition=0, stopPosition=4064) contains BOTH term 0 and term 1 back-to-back, separated by a NewLeadershipTermEvent. node-1's CM replay (17:15:17.720 - .723) follows the same pattern: 2 NewLeadershipTermEvent callbacks, SessionClose x2, SessionOpen x2, ending `isDone: true, logAdapter.position()=4064`.
- Service-side replay (BoundedLogAdapter, templateId 24=NewLeadershipTermEvent, 21=SessionOpen, 22=SessionClose, 1=SessionMessage) on node-2, the service delivering each message with "- 10 ms delay":
  - position 96, templateId 24: `onNewLeadershipTermEvent(leadershipTermId:0, logPosition:96, timestamp:1737306778672, termBaseLogPosition:0, leadershipMemberId:1, logSessionId:464720373`
  - 224 / 352 (21): onSessionOpen id=1, id=2; 448 .. 2848 (1): session messages (e.g. 448 `customerId: 2, correlationId: 0, price: 109`)
  - position 2944, templateId 24: `onNewLeadershipTermEvent(leadershipTermId:1, logPosition:2944, timestamp:1737306850656, termBaseLogPosition:2848, leadershipMemberId:1, logSessionId:1884081998`
  - 3040 / 3136 (22): onSessionClose id=2, id=1 with `closeReason: TIMEOUT` (the term-0 clients timed out while the cluster was restarting)
  - 3264 / 3392 (21): onSessionOpen id=3 (`localhost:61147`), id=4 (`localhost:49460`)
  - 3488 .. 4064 (1): session messages
- node-1's service does the same replay later (events at 17:15:18.030-.031: the same NewLeadershipTermEvent(1), SessionClose x2 TIMEOUT, SessionOpen id=3,4) because it only receives JoinLog(logPosition=0, maxLogPosition=4064) after its CM replay.
- Observation: the RecoveryPlan contained only ONE log entry (the last term), yet the replay walks both terms: the log entry's `startPosition=0, stopPosition=4064` covers the whole recording, and the term boundaries come from NewLeadershipTermEvents embedded in the log itself.

### A6. Leader init / follower log join / new term 2 (17:15:17.701 - 17:15:18.137)
- node-2: LEADER_REPLAY -> LEADER_INIT at 17:15:17.701. [LEADER_INIT] ExtendRecordingRequest2 to Archive (`recordingId=0|streamId=100|sourceLocation=LOCAL|autoStop=TRUE|channel='aeron:udp?tags=68|session-id=-2066487224|alias=log'`) -- the existing recording 0 is EXTENDED (same recording, new session-id -2066487224), signalled by RecordingSignalEvent `position=4064, signal=EXTEND` (17:15:17.706). [LEADER_INIT] JoinLog (SERVICE): `logPosition=4064, maxLogPosition=9223372036854775807, memberId=2, logSessionId=-2066487224, isStartup=TRUE, role=2`.
- node-1: FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT (17:15:17.723; dump `leaderId=2 candidateTermId=2 leadershipTermId=2 logPosition=4064 logLeadershipTermId=1 appendPosition=4064`) -> FOLLOWER_LOG_AWAIT (17:15:17.726). At 17:15:17.801 [FOLLOWER_LOG_AWAIT] ExtendRecordingRequest2 (`sourceLocation=REMOTE`, `session-id=-2066487224`, `alias=log-cm`) and at .803 JoinLog (`logPosition=4064, memberId=1, isStartup=FALSE, role=0`, `logChannel='aeron:udp?tags=73,74|control-mode=manual|...|alias=log-cm|group=true|rejoin=false'`); RecordingSignalEvent EXTEND position=4064.
- The services are still replaying (10 ms per message): node-2's service finishes at 17:15:18.081 (position 4064) and acks at 17:15:18.110 `joined the active log, logPosition=4064`, then `onRoleChange(newRole: LEADER)`.
- 17:15:18.111 node-2: `RecordingLog.appendTerm(leadershipTermId: 2, termBaseLogPosition: 4064)` and `RecordingLog.commitLogPosition(leadershipTermId: 1, logPosition: 4064)` (closing term 1 at 4064), LEADER_INIT -> LEADER_READY; sends CommitPosition(leadershipTermId=2, logPosition=0) and NewLeadershipTerm (with `logLeadershipTermId=2`, `isStartup=TRUE`).
- 17:15:18.119-.121 node-1: ServiceAck, RecordingLog.commitLogPosition(1, 4064), RecordingLog.appendTerm(2, 4064), commit again, FOLLOWER_LOG_AWAIT -> FOLLOWER_READY, AppendPosition(leadershipTermId=2, logPosition=4064).
- Second RecoveryPlan (built after the election at both nodes, text in table B / below): `lastLeadershipTermId=2, lastTermBaseLogPosition=4064, appendedLogPosition=-1, committedLogPosition=0`, log with `stopPosition=-1` (recording still open for appending). Then FOLLOWER_READY -> CLOSED (node-1 17:15:18.123) and LEADER_READY -> CLOSED (node-2 17:15:18.125): election over.
- 17:15:18.124 node-2 appends NewLeadershipTermEvent to the log (`leadershipTermId=2, logPosition=4160`) -> log position 4064 + 96 = 4160. Services: `onNewLeadershipTermEvent(leadershipTermId:2, logPosition:4160, timestamp:1737306918124, termBaseLogPosition:4064, leadershipMemberId:2, logSessionId:-2066487224` (node-2 17:15:18.128, node-1 .131; node-1's CM also gets onReplayNewLeadershipTermEvent at .130).
- 17:15:18.132 node-2 appends SessionCloseEvent x2 (clusterSessionId=4 and 3, closeReason=TIMEOUT) at the start of term 2: sessions 3 and 4 (the clients opened in term 1) are timed out; service onSessionClose at 17:15:18.137 (node-2) / .138 (node-1). So every restart closes the previous term's client sessions as TIMEOUT -- the clients have to reconnect.
- Steady state afterwards: node-1 sends AppendPosition (every ~200 ms, plus on change) and node-2 answers CommitPosition ~3 ms later.

### A7. Step 14-15: LEADER(2), FOLLOWER(1); two new clients (17:15:19.309 - 17:15:21.5)
- 17:15:19.309 node-1 ClusterMembersExtendedResponse shows leaderMemberId=2, memberId=1, with member 0 `leadershipTermId=-1|logPosition=-1`, members 1 and 2 still `leadershipTermId=1|logPosition=4064|timeOfLastAppendNs=-1` (stale cached values, not yet updated on this node).
- 17:15:19.570 client-A connects to NODE-2 (`SessionConnectRequest ... localhost:9202`) -- clients now target the new leader. node-2 appends SessionOpenEvent(leadershipTermId=2, clusterSessionId=5), replies SessionEvent code=OK (`leaderMemberId=2`, `leadershipTermId=2`). client-B -> session 6 at 17:15:19.606/.624. Session ids continue from the previous terms (1,2 | 3,4 | 5,6).
- Bids flow (client-B first bid correlationId 0, price 109; ends with `correlationId: 3 ... currentPrice: 204`), log positions advance 4160 -> 4352 (sessions closes) -> 4480 -> 4608 -> 4704 -> 4800 -> 4896 -> 4992 -> 5088 -> 5184 -> 5280.

### A8. Step 16: stop without snapshot (17:15:21.544 - 17:15:21.616)
- Last AppendPosition(term 2, 5280) at 17:15:21.544; CommitPosition 5280 at .546. node-2 (leader) sends TerminationPosition(leadershipTermId=2, logPosition=5280) at 17:15:21.610, ServiceTerminationPosition, `onTerminate()` and ServiceAck "acking the termination, logPosition=5280". node-1: same, `TerminationAck(leadershipTermId=2, logPosition=5280, memberId=1)` at .615, `RecordingLog.commitLogPosition(leadershipTermId: 2, logPosition: 5280)`, StopRecordingSubscriptionRequest, RecordingSignalEvent `position=5280, signal=STOP` (.616). No snapshot is taken (no snapshot messages).
- So at shutdown the RecordingLog will contain: term 0 (base 0), term 1 (base 2848), term 2 (base 4064, committed 5280), all in recording 0 -- this is the state the next restart (leadershipTermId 3, not in this slice) will have to recover from.

---------------------------------------------------------------------
## B. Tracking table

RecoveryPlan{...} contents, exactly as logged ("Create RecoveryPlan:"):

1. node-1, 17:14:16.599 (restart for term 2):
   `RecoveryPlan{lastLeadershipTermId=1, lastTermBaseLogPosition=2848, appendedLogPosition=4064, committedLogPosition=0, snapshots=[], log=Log{recordingId=0, leadershipTermId=1, termBaseLogPosition=2848, logPosition=-1, startPosition=0, stopPosition=4064, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=1884081998}}`
2. node-2, 17:14:16.622:
   `RecoveryPlan{lastLeadershipTermId=1, lastTermBaseLogPosition=2848, appendedLogPosition=4064, committedLogPosition=4064, snapshots=[], log=Log{recordingId=0, leadershipTermId=1, termBaseLogPosition=2848, logPosition=4064, startPosition=0, stopPosition=4064, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=1884081998}}`
3. node-1, 17:15:18.122 (after election, term 2):
   `RecoveryPlan{lastLeadershipTermId=2, lastTermBaseLogPosition=4064, appendedLogPosition=-1, committedLogPosition=0, snapshots=[], log=Log{recordingId=0, leadershipTermId=2, termBaseLogPosition=4064, logPosition=-1, startPosition=0, stopPosition=-1, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=-2066487224}}`
4. node-2, 17:15:18.125: identical to #3 (`...lastLeadershipTermId=2, lastTermBaseLogPosition=4064, appendedLogPosition=-1, committedLogPosition=0, ... sessionId=-2066487224}}`).
(All four: `snapshots=[]`, `recordingId=0`, `initialTermId=0`, `termBufferLength=2097152`, `mtuLength=1408`.) Note recordingId stays 0 throughout: the same recording is extended, never a new one per term.

Positions over time:

| Time | Event | leadershipTermId | Leader | termBaseLogPosition | logPosition / appended | committed |
|---|---|---|---|---|---|---|
| 17:14:16.599 | node-1 RecoveryPlan (restart for term 2) | last=1 | (none, was node-1) | 2848 | appended 4064 (log.logPosition=-1, stop 4064) | 0 |
| 17:14:16.622 | node-2 RecoveryPlan | last=1 | (none) | 2848 | appended 4064 (log.logPosition=4064, stop 4064) | 4064 |
| 17:14:16.617 - 17:15:16.636 | both CanvassPosition | logLeadershipTermId=1, leadershipTermId=1 | none (leaderId=-1) | - | logPosition=4064 | - |
| 17:15:16.615 / .637 | NOMINATE (node-1 / node-2) | candidateTermId=1 | none | - | appendPosition=4064 | - |
| 17:15:16.684 | node-2 CANDIDATE_BALLOT | candidateTermId=2 | none | - | appendPosition=4064 | - |
| 17:15:17.688 | node-2 NewLeadershipTerm / CommitPosition | leadershipTermId=2 (CommitPosition: -1) | node-2 | 4064 | logPosition=4064 (nextLogPosition=-1) | CommitPosition 4064 |
| 17:15:17.689 | ReplayRequest both nodes | replay recording 0 | node-2 | - | position=0, length=4064 | - |
| 17:15:18.111 | node-2 appendTerm(2, 4064), commitLogPosition(1, 4064) | 2 | node-2 | 4064 | CommitPosition(2, 0) | term 1 committed at 4064 |
| 17:15:18.121 | node-1 AppendPosition | 2 | node-2 | 4064 | 4064 | - |
| 17:15:18.122 / .125 | RecoveryPlan node-1 / node-2 | last=2 | node-2 | 4064 | appended -1 (stop -1) | 0 |
| 17:15:18.124 | NewLeadershipTermEvent (LOG) | 2 | node-2 | 4064 | logPosition=4160 | CommitPosition 4064 -> 4160 (.128) |
| 17:15:18.134 | node-1 AppendPosition | 2 | node-2 | 4064 | 4352 | CommitPosition 4352 (.137) |
| 17:15:19.592 / 19.627 | session 5 / 6 opened | 2 | node-2 | 4064 | 4480 / 4608 | 4480 / 4608 |
| 17:15:20.252, .556, .609 | bids | 2 | node-2 | 4064 | 4800, 4896, 4992 | same |
| 17:15:21.403, .433, .544 | bids | 2 | node-2 | 4064 | 5088, 5184, 5280 | 5088, 5184, 5280 |
| 17:15:21.610-.615 | stop: TerminationPosition / TerminationAck | 2 | node-2 | 4064 | 5280 | node-1 `commitLogPosition(2, 5280)` |

Term boundaries derived from the replayed log: term 0 = termBase 0 (event logPosition 96); term 1 = termBase 2848 (event logPosition 2944); term 2 = termBase 4064 (event logPosition 4160). Each term's event is 96 bytes after its base (0+96, 2848+96, 4064+96).

Leader per term: term 0 node-1 (logSessionId 464720373), term 1 node-1 (logSessionId 1884081998), term 2 node-2 (logSessionId -2066487224).

---------------------------------------------------------------------
## C. Message catalogue additions

Standard election/ArchiveReq messages not repeated. Streams from the stack-trace "Sending X on stream N" lines: consensus = stream 108 over `aeron:udp?endpoint=localhost:910x/920x|term-length=64k`; archive control request = 10; response = 20; service = 104 (ipc); log = 100; ingress = 101; egress = 102.

1. CanvassPosition (CONSENSUS, stream 108) node-1 -> node-2 (and symmetrically). [17:15:16.615, in NOMINATE]
   `logLeadershipTermId=1|logPosition=4064|leadershipTermId=1|followerMemberId=1|protocolVersion=65536`
   Meaning: "this is the end of my log: last leadership term I know (logLeadershipTermId), my append position, and the term I think current". Sent every ~100 ms by both nodes during CANVASS and still while in NOMINATE. Identical values on both nodes = tie.
2. RequestVote (CONSENSUS) node-2 -> node-1 [17:15:16.685, CANDIDATE_BALLOT]
   `logLeadershipTermId=1|logPosition=4064|candidateTermId=2|candidateMemberId=2|protocolVersion=65536`
   Candidate proves its log (term 1, pos 4064) and asks for votes for NEW term 2 (candidateTermId = old term + 1).
3. Vote (CONSENSUS) node-1 -> node-2 [17:15:16.689]
   `candidateTermId=2|logLeadershipTermId=1|logPosition=4064|candidateMemberId=2|followerMemberId=1|vote=TRUE`
   Voter echoes the candidate's term and its own log position; `vote=TRUE` = FOR.
4. NewLeadershipTerm (CONSENSUS) node-2 -> node-1 [17:15:17.688, LEADER_LOG_REPLICATION]
   `logLeadershipTermId=1|nextLeadershipTermId=2|nextTermBaseLogPosition=4064|nextLogPosition=-1|leadershipTermId=2|termBaseLogPosition=4064|logPosition=4064|leaderRecordingId=0|timestamp=1737306917688|leaderMemberId=2|logSessionId=-2066487224|appVersion=1|isStartup=FALSE`
   This is the multi-term-aware message: (logLeadershipTermId, nextLeadershipTermId, nextTermBaseLogPosition, nextLogPosition) describe the term the follower last knew (1) and where it ENDS / the next begins (next term 2 starts at base 4064; nextLogPosition=-1 = the next-next term is not closed/unknown) so the follower can compute which terms it must replay/catch up; (leadershipTermId, termBaseLogPosition, logPosition) describe the new term; leaderRecordingId=0 = recording to replicate from; logSessionId is the new log's session. Resent at 17:15:17.693 and .701 with `isStartup=TRUE` (replaying from startup log) and timestamps 1737306917688 / 1737306917698.
   Later, in LEADER_READY [17:15:18.111] with `logLeadershipTermId=2|nextLeadershipTermId=2|...|timestamp=1737306918111|...|isStartup=TRUE` -- once logLeadershipTermId==leadershipTermId the follower has caught up on term history.
5. CommitPosition (CONSENSUS) node-2 -> node-1
   `leadershipTermId=-1|logPosition=4064|leaderMemberId=2` [17:15:17.688] -- during replication, term -1 = not yet in a term; then `leadershipTermId=2|logPosition=0|leaderMemberId=2` [17:15:18.111]; then `leadershipTermId=2|logPosition=4064` [.124/.125], 4160, 4352, ... up to 5280.
   Meaning: leader's commit position (position that a quorum has appended).
6. AppendPosition (CONSENSUS) node-1 -> node-2 [17:15:18.121]
   `leadershipTermId=2|logPosition=4064|followerMemberId=1|flags=0`
   Follower reports its appended position in the current term; sent ~every 200 ms and on change (4352, 4480, ... 5280).
7. ReplayRequest (ARCHIVE_REQ, stream 10) both nodes [17:15:17.689 node-2; .690 node-1]
   `controlSessionId=1357835389|correlationId=72|recordingId=0|position=0|length=4064|replayStreamId=103|fileIoMaxLength=-1|replayToken=-1|replayChannel='aeron:ipc'`
   Replays recordingId 0 from 0 for 4064 bytes (covering term 0 and term 1) on stream 103 over IPC; the replay is what rebuilds ConsensusModule + service state after a restart without snapshots.
8. ExtendRecordingRequest2 (ARCHIVE_REQ) node-2 [17:15:17.702, LEADER_INIT]
   `controlSessionId=1357835389|correlationId=78|recordingId=0|streamId=100|sourceLocation=LOCAL|autoStop=TRUE|channel='aeron:udp?tags=68|session-id=-2066487224|alias=log'`
   Resume recording into the SAME recordingId 0 with a new stream session (new term's log); follower variant [17:15:17.801] uses `sourceLocation=REMOTE` and `alias=log-cm|group=true|rejoin=false`.
9. RecordingSignalEvent (ARCHIVE_RESP, stream 20) [17:15:17.706]
   `controlSessionId=1357835389|correlationId=78|recordingId=0|subscriptionId=79|position=4064|signal=EXTEND`
   Archive confirms the extension began at position 4064; at shutdown `signal=STOP` `position=5280` [17:15:21.616 node-1].
10. JoinLog (SERVICE, stream 104)
   Replay form (isStartup=TRUE), leader [17:15:17.693]: log line `logPosition=0, maxLogPosition=4064, logSessionId=-2066487223`. Live form [17:15:17.705]:
   `logPosition=4064|maxLogPosition=9223372036854775807|memberId=2|logSessionId=-2066487224|logStreamId=100|isStartup=TRUE|role=2|logChannel='aeron-spy:aeron:udp?tags=68|session-id=-2066487224|alias=log'`
   Follower [17:15:17.803]: `...memberId=1|...|isStartup=FALSE|role=0|logChannel='aeron:udp?tags=73,74|control-mode=manual|session-id=-2066487224|alias=log-cm|group=true|rejoin=false'`. maxLogPosition bounds a replay join; Long.MAX = live. role=2 leader, 0 follower.
11. NewLeadershipTermEvent (LOG, stream 100) node-2 [17:15:18.124]
   `leadershipTermId=2|logPosition=4160|timestamp=1737306918124|termBaseLogPosition=4064|leaderMemberId=2|logSessionId=-2066487224|timeUnit=MILLIS|appVersion=1`
   The in-log marker of a term boundary: written into the log itself (so replays of the recording reveal each term), logPosition = termBase + 96. Delivered to the service as `onNewLeadershipTermEvent(...)` and to the CM replay as `onReplayNewLeadershipTermEvent()`.
12. SessionCloseEvent (LOG) [17:15:18.132]
   `leadershipTermId=2|clusterSessionId=4|timestamp=1737306918132|closeReason=TIMEOUT`
   New leader closes the sessions inherited from the previous term (ids 4 and 3) that did not survive.
13. SessionOpenEvent (LOG) [17:15:19.590]
   `leadershipTermId=2|correlationId=6|clusterSessionId=5|timestamp=1737306919589|responseStreamId=102|responseChannel='aeron:udp?endpoint=localhost:59938'|encodedPrincipal=0 bytes of raw data`
14. SessionConnectRequest (INGRESS 101) [17:15:19.570] to node-2: `correlationId=6|responseStreamId=102|version=768|responseChannel='aeron:udp?endpoint=localhost:59938'|encodedCredentials=0 bytes of raw data`; reply SessionEvent (EGRESS 102) [17:15:19.590]: `clusterSessionId=5|correlationId=6|leadershipTermId=2|leaderMemberId=2|code=OK|version=768|detail=''` (tells the client the new leader and term).
15. ClusterMembersExtendedResponse (SERVICE) node-1 [17:15:19.309]
   `correlationId=88|currentTimeNs=1737306919309000000|leaderMemberId=2|memberId=1|activeMembers=[(leadershipTermId=-1|logPosition=-1|timeOfLastAppendNs=-1|memberId=0|...),(leadershipTermId=1|logPosition=4064|timeOfLastAppendNs=-1|memberId=1|...),(leadershipTermId=1|logPosition=4064|timeOfLastAppendNs=-1|memberId=2|...)]|passiveMembers=[]`
   Service's view of membership; at the end [17:15:21.566] node-2's view: members 1 and 2 `leadershipTermId=2|logPosition=5280|timeOfLastAppendNs=1737306921546000000` / `...566000000`, member 0 still `leadershipTermId=-1|logPosition=-1`.
16. TerminationPosition (CONSENSUS) node-2 -> node-1 [17:15:21.610]: `leadershipTermId=2|logPosition=5280`; ServiceTerminationPosition (SERVICE) [.611] `logPosition=5280`; TerminationAck (CONSENSUS) node-1 -> node-2 [.615] `leadershipTermId=2|logPosition=5280|memberId=1`. This is how a "stop without snapshot" ensures all nodes stop at the same log position.
17. Local (non-wire) log lines worth cataloguing: `RecordingLog.appendTerm(leadershipTermId: 2, termBaseLogPosition: 4064)`, `RecordingLog.commitLogPosition(leadershipTermId: 1, logPosition: 4064)` (term closed), `ConsensusModuleAgent.onReplayNewLeadershipTermEvent()/onReplaySessionOpen/Message/Close()`, `ClusteredService onRoleChange(newRole: LEADER)`.

Election states passed through: node-1: INIT -> CANVASS -> NOMINATE -> FOLLOWER_BALLOT -> FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT -> FOLLOWER_LOG_AWAIT -> FOLLOWER_READY -> CLOSED. node-2: INIT -> CANVASS -> NOMINATE -> CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION -> LEADER_REPLAY -> LEADER_INIT -> LEADER_READY -> CLOSED.
Timeouts seen: canvass ~60 s (59.999 / 59.998 s); candidate-ballot wait ~1.004 s and follower-ballot ~1.000 s; canvass resend ~100 ms; Append/Commit heartbeat ~200 ms.

---------------------------------------------------------------------
## D. Insights -- why multiple leadership terms matter for a follower that was offline across them

(Only points visible in this slice; node-0 never starts here, so the actual catch-up is the next dd chunk.)
1. The log is a single recording with term markers. After three terms (0, 1 starting at 2848, 2 starting at 4064) everything still lives in recordingId=0; each term is delimited by an in-log NewLeadershipTermEvent. A follower must therefore be told, for each term it missed, WHERE the term started and ended; NewLeadershipTerm carries `logLeadershipTermId / nextLeadershipTermId / nextTermBaseLogPosition / nextLogPosition` for this purpose. Node-0 (offline since term 0) has `leadershipTermId=-1, logPosition=-1` in every ClusterMembersExtendedResponse and would have to be advanced across term 1 and term 2.
2. RecoveryPlan only describes the LAST term (`lastLeadershipTermId`, `lastTermBaseLogPosition`, `log=Log{...}`), but replay length is the whole recording (`ReplayRequest position=0 length=4064` crossing term 0 and 1). With no snapshot, restart cost grows with total log history, and replay re-executes session opens, closes (with TIMEOUT) and messages of all earlier terms (visible in the BoundedLogAdapter sequence 96..4064).
3. Each leader change can change who leads: node-1 led terms 0 and 1; node-2 leads term 2. The only criterion in the trace is a tie in (logLeadershipTermId=1, logPosition=4064) won by whichever member reaches CANDIDATE_BALLOT first. A returning follower therefore may find a leader that is not the one it last followed, and has to follow term history it never saw (term boundaries 2848 and 4064).
4. In this election the candidate term advances from 1 to 2 even though no client data was accepted. After winning, the new leader starts leadership term 2 and writes a NewLeadershipTermEvent and RecordingLog term entries. Retries can advance the candidate term without starting a leadership term. Term 1 was closed with `commitLogPosition(1, 4064)` exactly at the start of term 2 (termBase 4064). A follower offline across several terms must have each previous term's commit position to know the boundaries (in this trace the RecordingLog commit of term 1 is logged at 4064 on both nodes).
5. Restart side effects accumulate: every restart times out the old client sessions (session 1,2 closed at position 3040/3136 in term 1; 3,4 closed at 4256/4352 in term 2) and new sessions get fresh ids (5,6). A late-joining node has to replay all of these open/close events too to reach identical service state.
6. Quorum: with node-0 absent, node-2 became leader with only node-1's vote (2 of 3). A full minute of canvassing is spent before this, because the cluster waits for the third member until the canvass timeout, which repeats on every restart (60 s per restart in this scenario).
7. Observed asymmetry worth noting for readers: at the second restart node-1's RecoveryPlan has committedLogPosition=0 / log.logPosition=-1 while node-2's has 4064 / 4064; both advertise appended position 4064, which is all the election uses.


---

# Trace part 5: Steps 17-20: restart node-1/node-2 at term 3

# dd5a: first half of final section (steps 18-22), node-1/node-2 restart at leadershipTermId 3

IMPORTANT SCOPE NOTE: the dd5a slice (17:15:23.853 to 17:16:29.336) contains NO node-0 activity (the single "node-0" grep hit is the heading text "Start node-0 (leadershipTermId 3)" at step 21, line 868 of dd5a-events.md, which is followed only by node-1/node-2/client lines until the slice ends at 17:16:29.336). Everything about node-0 actually rejoining (RecoveryPlan, canvass, catch-up) must come from dd5b. What dd5a DOES show is: (a) the restart of node-2 and node-1 into leadershipTermId 3 after a full-cluster stop with no snapshot, including the 60 s wait in CANVASS because member 0 is absent; (b) what the 2-node cluster's state looks like (the "before" picture) when node-0 is about to arrive: log position 6400, term 3, termBaseLogPosition 5280, and what node-0 is missing (terms 0,1,2,3 worth of log).

Step headings in this slice: "18) Wait 60 seconds for node-2 and node-1 to timeout waiting for FOLLOWER(0)", "19) Members: LEADER(1), FOLLOWER(2)", "20) Start 2 clients", "21) Start node-0 (leadershipTermId 3)", "22) Wait 5 secs for it to join and catch up".

---------------------------------------------------------------------
## A. NARRATIVE (in event order)

### A1. Prior state carried in (step 18 start, 17:15:23.853)
- client-A is still sending bids to node-2 at 17:15:23.853 (`customerId: 1, correlationId: 5, price: 209, bidsRemaining: 95`, INGRESS to node-2 on `aeron:udp?endpoint=localhost:9202`). Those clients were from the previous term; node-2 is about to be restarted.
- The previous run (leadershipTermId 2, leader = node-2, per `onNewLeadershipTermEvent(leadershipTermId:2 ... leadershipMemberId:2 ...)` seen later in replay) was stopped without a snapshot. The Archive recording 0 is therefore the ONLY recovery source: no snapshots.

### A2. node-2 starts (17:15:24.170 - 17:15:24.213)
Sequence on node-2's consensus module (CM) start-up (ConsensusModuleAgent.onStart):
1. 17:15:24.170 `AuthConnectRequest` to its Archive (correlationId=45, "ConsensusModuleAgent is starting"); 24.177 Archive replies `ControlResponse code=OK`.
2. 24.179 `ArchiveIdRequest` (sent automatically by the Archive client on connect), reply `archiveId=1`.
3. 24.180 `KeepAliveRequest`; 24.181 `StopRecordingByIdentityRequest` (recordingId=0, correlationId=51) - the CM stops the old log recording left running/unclean; reply OK.
4. 24.184 - 24.189: a second Archive connection ("a new Archive connection to replicate standby snapshots"), ArchiveId, KeepAlive, then `CloseSessionRequest` "after replicating any standby snapshots" (none exist: no standby).
5. 24.190 `ListRecordingRequest` (recordingId=0, correlationId=59) from `RecordingLog.planRecovery`; 24.191 Archive returns `RecordingDescriptor`.
6. 24.195 **RecoveryPlan**:
   `RecoveryPlan{lastLeadershipTermId=2, lastTermBaseLogPosition=4064, appendedLogPosition=5280, committedLogPosition=0, snapshots=[], log=Log{recordingId=0, leadershipTermId=2, termBaseLogPosition=4064, logPosition=-1, startPosition=0, stopPosition=5280, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=-2066487224}}`
   Note `committedLogPosition=0` on node-2 and `logPosition=-1` in the Log (node-2 was the previous leader and had no persisted end-of-term marker at restart).
7. 24.197 `ClusteredService onStart()` then `ServiceAck` "finished recovering state from a snapshot (if there was one)".
8. 24.213 `Election: gracefulClosedLeaderId=-1` (no leader announced a graceful close), 24.216 `Election state change: INIT -> CANVASS`. The state-change payload: `leaderId=-1 candidateTermId=2 leadershipTermId=2 logPosition=0 logLeadershipTermId=2 appendPosition=5280 catchupPosition=-1`.
9. 24.216 first `CanvassPosition` to node-1: `logLeadershipTermId=2, logPosition=5280, leadershipTermId=2`.

### A3. node-1 starts (17:15:24.203 - 24.245)
Same pattern, ~30 ms behind node-2: AuthConnect 24.203, ArchiveId 24.214, StopRecordingByIdentity 24.216, `ListRecordingRequest` 24.223, RecoveryPlan at 24.227:
`RecoveryPlan{lastLeadershipTermId=2, lastTermBaseLogPosition=4064, appendedLogPosition=5280, committedLogPosition=5280, snapshots=[], log=Log{recordingId=0, leadershipTermId=2, termBaseLogPosition=4064, logPosition=5280, startPosition=0, stopPosition=5280, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=-2066487224}}`
Difference vs node-2: node-1's plan has `committedLogPosition=5280` and `Log.logPosition=5280` (node-1 knew the commit), node-2 has 0 / -1. Both have the same appendedLogPosition 5280. node-1 goes INIT -> CANVASS at 24.244 and sends its first CanvassPosition at 24.245 (same values, `followerMemberId=1`).

### A4. The 60-second CANVASS wait (17:15:24.216 -> 17:16:24.213)
- Both nodes send `CanvassPosition` to each other every ~100 ms each (node-2 at :x16/:x18/:x19..., i.e. 24.216, 24.316, 24.417, 24.517, 24.618, 24.718, 24.819, 24.918, 25.018, 25.119, ...; node-1 at 24.245, 24.345, 24.445, ...). Every message carries identical values: `logLeadershipTermId=2, logPosition=5280, leadershipTermId=2`. No node-0 CanvassPosition is ever received because node-0 is down. A leader cannot be nominated while the canvass has not heard from all members and the startup canvass timeout has not elapsed.
- Interleaved: ARCHIVE `ControlResponse code=OK` with `correlationId=-1` every ~1 s from each Archive (keepalive-style responses; e.g. node-2 25.176, 26.178; node-1 25.207, 26.208).
- Clients (A, B) keep sending ingress bids to node-2 during this window (e.g. 24.465 client-B customerId 2 corr 7 price 207 bidsRemaining 93; 24.799 client-A corr 6; 24.926 client-B corr 8; 25.298 client-A corr 7 ...). These are stale clients from the previous term; no cluster is available so they are never answered (no log appends in this window).
- The trace compresses the wait with an image "some time later". The next lines are at 17:16:23.792 so the visible wait is 24.216 -> 24.213 one minute later = **~59.997 s (the 60 s startupCanvassTimeout)**. Last canvass messages: node-1 23.792, node-2 23.841, ... node-1 24.194.

### A5. CANVASS -> NOMINATE (17:16:24.213)
- node-2: `Election state change: CANVASS -> NOMINATE` at 17:16:24.213 (payload: `leaderId=-1 candidateTermId=2 leadershipTermId=2 logPosition=0 logLeadershipTermId=2 appendPosition=5280`). It keeps sending CanvassPosition from the NOMINATE state (24.214, 24.314).
- node-1: CANVASS -> NOMINATE at 24.244, also keeps sending CanvassPosition (24.244, 24.344).
- Because the 60 s canvass timeout expired with only {1,2} having canvassed, the quorum (2 of 3) is satisfied by the two present members.

### A6. Vote: NOMINATE -> CANDIDATE_BALLOT (node-1) / FOLLOWER_BALLOT (node-2)
- 17:16:24.370 node-1 `NOMINATE -> CANDIDATE_BALLOT` (`candidateTermId=3`, i.e. the new term = 3). It sends `RequestVote`: `logLeadershipTermId=2|logPosition=5280|candidateTermId=3|candidateMemberId=1|protocolVersion=65536`.
- 17:16:24.375 node-2 sends `Vote`: `candidateTermId=3|logLeadershipTermId=2|logPosition=5280|candidateMemberId=1|followerMemberId=2|vote=TRUE` and, 24.376, node-2 `NOMINATE -> FOLLOWER_BALLOT` (triggered inside `Election.onRequestVote`).
- Node-1 wins with its own vote + node-2's vote (a 2-of-3 majority; node-0 never votes). Why node-1 and not node-2: node-1's nomination timer fired first (24.244 vs 24.213 is node-2 NOMINATE entry, but node-1 progressed to CANDIDATE_BALLOT at 24.370 first; node-2 had not yet gone to its own candidate ballot, and so granted the vote). The trace does not show the nomination-delay randomisation values, only the order.
- Ballot hold time: 24.370 -> 25.374, i.e. ~1.004 s in CANDIDATE_BALLOT before the leader moves on. (Archive keepalive responses at 25.249/25.283 occur in between.)

### A7. Leader: CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION -> LEADER_REPLAY -> LEADER_INIT -> LEADER_READY -> CLOSED (node-1)
- 17:16:25.374 `CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION` (`leaderId=1 candidateTermId=3 leadershipTermId=3 logPosition=0 logLeadershipTermId=2 appendPosition=5280`). Immediately (same ms):
  - `NewLeadershipTerm` to node-2 with `isStartup=FALSE`: `logLeadershipTermId=2|nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1|leadershipTermId=3|termBaseLogPosition=5280|logPosition=5280|leaderRecordingId=0|timestamp=1737306985374|leaderMemberId=1|logSessionId=1115055142|appVersion=1|isStartup=FALSE`
  - `CommitPosition` to node-2: `leadershipTermId=-1|logPosition=5280|leaderMemberId=1`
  - `LEADER_LOG_REPLICATION -> LEADER_REPLAY` (no log replication needed: the leader is already at the max appendPosition 5280, and the only follower node-2 is also at 5280).
- 25.374 `ReplayRequest` to its own Archive "in newLogReplay(), position=0, length=5280" (`recordingId=0|position=0|length=5280|replayStreamId=103|replayChannel='aeron:ipc'`). Note: the whole existing log (all of terms 0, 1 and 2) is replayed from position 0 to 5280 through the CM and the service, because there is no snapshot. Replay session id 1115055143 (25.377 "Replay ctor - Archive replay started with sessionId 1115055143").
- 25.378 second `NewLeadershipTerm` to node-2, now `isStartup=TRUE`, same payload (timestamp 1737306985374), then 25.388 a third (timestamp=1737306985388, isStartup=TRUE) when LEADER_REPLAY -> LEADER_INIT.
- 25.378 `JoinLog` to service: `logPosition=0|maxLogPosition=9223372036854775807|...` in trace line: "(for leaderReplaylogPosition=0, maxLogPosition=5280, logSessionId=1115055143, isStartup=TRUE)".
- 25.378 - 25.388 replay of the log through `ConsensusModuleAgent.onReplayNewLeadershipTermEvent / onReplaySessionOpen / onReplaySessionMessage / onReplaySessionClose` callbacks (CM rebuilds its session state): 3 NewLeadershipTermEvents visible (terms 0, 1, 2), consistent with the three previous terms. `Replay - isDone: true, logAdapter.position()=5280` at 25.388 (first `isDone: false ... position()=4992` at 25.388).
- 25.388 `LEADER_REPLAY -> LEADER_INIT`; 25.389 `ExtendRecordingRequest2` (recordingId=0, streamId=100, sourceLocation=LOCAL, autoStop=TRUE, channel='aeron:udp?tags=68|session-id=1115055142|alias=log'); 25.393 Archive `RecordingSignalEvent (position=5280, signal=EXTEND)`; 25.393 `JoinLog` with `isStartup=TRUE` "joinAsLeader logPosition=5280, logSessionId=1115055142, alias=log'", role=2 (LEADER).
- Concurrently the *service* on node-1 replays the old log via BoundedLogAdapter (25.389 position 96 templateId 24 = NewLeadershipTermEvent; 25.390 `onNewLeadershipTermEvent(leadershipTermId:0, logPosition:96, ..., leadershipMemberId:1, logSessionId:464720373)`) and re-applies every bid ("- 10 ms delay" per message), with responses marked "(mocked)" since they are replays. It processes the full log up to `5280` (25.836) then 25.848 "BoundedLogAdapter is done because image.position() >= maxLogPosition: 5280 >= 5280".
- 25.860 `ServiceAck` "joined the active log, logPosition=5280"; `ClusteredService onRoleChange(newRole: LEADER)`; `RecordingLog.appendTerm(leadershipTermId: 3, termBaseLogPosition: 5280)`; `RecordingLog.commitLogPosition(leadershipTermId: 2, logPosition: 5280)`.
- 25.861 `LEADER_INIT -> LEADER_READY`; `CommitPosition(leadershipTermId=3, logPosition=0)` then `NewLeadershipTerm` (this time `logLeadershipTermId=3` - the leader now also *is* in term 3 for its log: `logLeadershipTermId=3|nextLeadershipTermId=3|...|logPosition=5280|isStartup=TRUE`).
- 25.903 `CommitPosition(leadershipTermId=3, logPosition=5280)`, then the leader appends `NewLeadershipTermEvent (LOG)` to the log: `leadershipTermId=3|logPosition=5376|timestamp=1737306985903|termBaseLogPosition=5280|leaderMemberId=1|logSessionId=1115055142|timeUnit=MILLIS|appVersion=1` - the log grows 5280 -> 5376 (96 bytes: header+event).
- 25.906 `LEADER_READY -> CLOSED` (election over) and node-1 then publishes `CommitPosition(leadershipTermId=3, logPosition=5376)`.

### A8. Follower: FOLLOWER_BALLOT -> FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT -> FOLLOWER_LOG_AWAIT -> FOLLOWER_READY -> CLOSED (node-2)
- 17:16:25.374 `FOLLOWER_BALLOT -> FOLLOWER_REPLAY` triggered by `onNewLeadershipTerm` (payload: `leaderId=1 candidateTermId=3 leadershipTermId=3 logPosition=0 logLeadershipTermId=2 appendPosition=5280`). A follower whose log is already at the leader's `logPosition` 5280 does NOT go to a catch-up state (FOLLOWER_CATCHUP_INIT/AWAIT) or FOLLOWER_LOG_REPLICATION; it goes straight to replay of its own local log.
- 25.375 node-2's own `ReplayRequest` position=0 length=5280; 25.380 "Replay ctor - Archive replay started with sessionId -1127059234". The replay of node-2 is slower to start (its `isDone: false, logAdapter.position()=0` repeated ~50 times between 25.380 and 25.391 while it waits for the image).
- 25.391 `JoinLog` to its service "for followerReplaylogPosition=0, maxLogPosition=5280, logSessionId=-1127059234, isStartup=TRUE"; 25.410 service Ack; 25.410-25.413 same sequence of `onReplayNewLeadershipTermEvent` (3 times), session open/close/messages; 25.413 `Replay - isDone: true, logAdapter.position()=5280`.
- 25.413 `FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT` (`logPosition=5280`), then 25.415 `FOLLOWER_LOG_INIT -> FOLLOWER_LOG_AWAIT`.
- 25.483 (FOLLOWER_LOG_AWAIT) `ExtendRecordingRequest2` with `sourceLocation=REMOTE`, `channel='aeron:udp?tags=73,74|control-mode=manual|session-id=1115055142|alias=log-cm|group=true|rejoin=false'` "in tryJoinLogAsFollower()"; 25.487 `RecordingSignalEvent (position=5280, signal=EXTEND)`; 25.486 `JoinLog` "joinAsFollower logPosition=5280, logSessionId=1115055142, alias=log-cm, isStartup=FALSE", role=0 (FOLLOWER).
- 25.899 `RecordingLog.commitLogPosition(leadershipTermId: 2, logPosition: 5280)`, `RecordingLog.appendTerm(leadershipTermId: 3, termBaseLogPosition: 5280)` (and a second commit for term 2).
- 25.900 `FOLLOWER_LOG_AWAIT -> FOLLOWER_READY`; node-2 sends `AppendPosition(leadershipTermId=3, logPosition=5280)`; a new RecoveryPlan (lastLeadershipTermId=3, lastTermBaseLogPosition=5280, appendedLogPosition=-1, ...); 25.902 `FOLLOWER_READY -> CLOSED`.
- 25.906 node-2 `AppendPosition(3, 5376)`; the leader's NewLeadershipTermEvent arrives through the log (25.907-25.908 `onNewLeadershipTermEvent(leadershipTermId:3, logPosition:5376, timestamp:1737306985903, termBaseLogPosition:5280, leadershipMemberId:1, logSessionId:1115055142)` on both nodes). End-to-end election: node-2 INIT 24.216 -> CLOSED 25.902 (~61.7 s, of which ~60 s is the canvass timeout); node-1 INIT 24.244 -> CLOSED 25.906.

Timeline summary of the 2-node election (all 17:15-17:16):
| time | node-1 | node-2 |
| 24.216/24.244 | INIT->CANVASS | INIT->CANVASS |
| 24.213 (+1 min) / 24.244 | CANVASS->NOMINATE | CANVASS->NOMINATE |
| 24.370 | NOMINATE->CANDIDATE_BALLOT | |
| 24.376 | | NOMINATE->FOLLOWER_BALLOT |
| 25.374 | CANDIDATE_BALLOT->LEADER_LOG_REPLICATION->LEADER_REPLAY | FOLLOWER_BALLOT->FOLLOWER_REPLAY |
| 25.388 | LEADER_REPLAY->LEADER_INIT | |
| 25.413 | | FOLLOWER_REPLAY->FOLLOWER_LOG_INIT |
| 25.415 | | FOLLOWER_LOG_INIT->FOLLOWER_LOG_AWAIT |
| 25.861 | LEADER_INIT->LEADER_READY | |
| 25.900 | | FOLLOWER_LOG_AWAIT->FOLLOWER_READY |
| 25.902 / 25.906 | LEADER_READY->CLOSED (25.906) | FOLLOWER_READY->CLOSED (25.902) |

### A9. Steady state after the election (17:16:25.9 - 17:16:29.3), step 18 end
- Session timeouts replayed from old terms: the log contains old client sessions; after the new term the leader checks sessions and appends `SessionCloseEvent (LOG)` for session ids 5 and 6 (25.912): `leadershipTermId=3|clusterSessionId=6|timestamp=1737306985912|closeReason=TIMEOUT`. Services show `onSessionClose(... closeReason: TIMEOUT)` for ids 6 and 5 at logPosition 5472 and 5568 (templateId:22). Earlier replay also showed TIMEOUT closes of sessions 2,1 (position 3040/3136, term 1) and 4,3 (4256/4352, term 2): each previous leadership term started with the stale clients being timed out (new term events at logPositions 2944 and 4160, `termBaseLogPosition` 2848 and 4064).
- Heartbeat pattern: node-2 `AppendPosition(3, 5568)` every 200 ms (25.915, 26.115, 26.315 ... 26.915); node-1 `CommitPosition(3, 5568)` ~2-3 ms after each. This is the steady-state consensus heartbeat (leader's CommitPosition answers follower AppendPosition).
- 26.861 node-2 sends `ClusterMembersExtendedResponse` (to its service, a members query). It shows member 0 with `leadershipTermId=-1|logPosition=-1|timeOfLastAppendNs=-1` (never heard from), members 1 and 2 at `leadershipTermId=2|logPosition=5280` (stale values in the snapshot of the member table) and `leaderMemberId=1|memberId=2`, `passiveMembers=[]`. This is the clearest picture in the slice of member-0 being absent. Endpoints: member 0 `ingress localhost:9002, consensus :9003, log :9004, catchup :9005, archive :9001`; member 1 `9102/9103/9104/9105/9101`; member 2 `9202/9203/9204/9205/9201`.

### A10. Steps 19-20 clients (17:16:27.116 - 17:16:29.020)
- "19) Members: LEADER(1), FOLLOWER(2)". "20) Start 2 clients".
- 27.116 client-A `SessionConnectRequest` to node-2 (ingress 9202; a follower) with `responseChannel='aeron:udp?endpoint=localhost:56020'` -> 27.131 node-2 `SessionEvent code=REDIRECT`, `detail='0=localhost:9002,1=localhost:9102,2=localhost:9202'`, `leaderMemberId=1`, `leadershipTermId=3`, `clusterSessionId=-1`, `correlationId=6`. Client reconnects to node-1 (27.137), node-1 appends `SessionOpenEvent (LOG) leadershipTermId=3, clusterSessionId=7` (27.145) at log position 5568->5696 and responds `SessionEvent code=OK`. client-B same: REDIRECT 27.174, `clusterSessionId=8` at 27.190 (log 5824).
- node-2 `AppendPosition` 5696 (27.148) and 5824 (27.192); node-1 `CommitPosition` 5696/5824.
- Bids: client-A bid `(customerId: 1, correlationId: 0, price: 106)` 27.310 -> LOG append at 5920 (27.311) -> service on both nodes (node-1 real response, node-2 "(mocked)") ... client-B 27.468 -> 6016; client-B 28.010 -> 6112; client-A 28.232 -> 6208; client-A 28.965 -> 6304; client-B 28.997 -> 6400 (`clusterSessionId=8, correlationId 2, price 214, bidSucceeded: false` since best is 218).
- Final state seen in slice: leadershipTermId=3, log position 6400 both nodes (`AppendPosition(3, 6400)` from node-2 at 29.003 and 29.203; `CommitPosition(3, 6400)` from node-1 at 29.005 and 29.205). The leader's AppendPosition heartbeat interval during idle is 200 ms.

### A11. Step 21/22 markers
- "21) Start node-0 (leadershipTermId 3)" is printed between 17:16:29.000 (node-1 SessionMessageHeader LOG append) and 17:16:29.003. "22) Wait 5 secs for it to join and catch up" is printed after 17:16:29.020 and before 17:16:29.203. The slice ends with client-B corr 3 price 220 at 29.336. So at the moment node-0 is started the cluster state is exactly: leader node-1, follower node-2, leadershipTermId=3, termBaseLogPosition=5280, commit/append position=6400, log recording 0 with terms 0(base 0), 1(base 2848), 2(base 4064), 3(base 5280).

---------------------------------------------------------------------
## B. MESSAGE CATALOGUE (new message types in this slice, verbatim payloads from dd5.md)

Format: timestamp, line, stream/channel, payload.

### B1. CanvassPosition (CONSENSUS, stream 108)
`[17:15:24.216] node-2 **[CANVASS]** CM sends CanvassPosition (CONSENSUS) to node-1 (logLeadershipTermId=2, logPosition=5280, leadershipTermId=2)`
```
Sending CanvassPosition on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k
payload: logLeadershipTermId=2|logPosition=5280|leadershipTermId=2|followerMemberId=2|protocolVersion=65536
```
Fields: logLeadershipTermId = term of the last entry in the sender's local log; logPosition = sender's appended log position; leadershipTermId = latest term the sender knows of; followerMemberId = sender's member id; protocolVersion=65536 (1.0.0). Sent repeatedly (~every 100 ms per node, 24.216, 24.316 ...) until a leader/election outcome exists. node-1's variant at 17:15:24.245 has `followerMemberId=1`, channel `localhost:9203`. Also sent from the NOMINATE state (17:16:24.214, `**[NOMINATE]**`).

### B2. Election state change log line (not a wire message; shows election variables)
`[17:15:24.216] node-2 Election state change: INIT -> CANVASS`
```
leaderId=-1 candidateTermId=2 leadershipTermId=2 logPosition=0 logLeadershipTermId=2 appendPosition=5280 catchupPosition=-1 reason=
    at io.aeron.cluster.Election.logStateChange(Election.java:1470) ...
```
Another: `[17:16:25.374] node-2 Election state change: FOLLOWER_BALLOT -> FOLLOWER_REPLAY`: `leaderId=1 candidateTermId=3 leadershipTermId=3 logPosition=0 logLeadershipTermId=2 appendPosition=5280 catchupPosition=-1` (stack: `Election.onNewLeadershipTerm`). And `[17:16:25.413] node-2 ... FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT`: `leaderId=1 candidateTermId=3 leadershipTermId=3 logPosition=5280 logLeadershipTermId=2 appendPosition=5280 catchupPosition=-1` (stack `Election.followerReplay`). `catchupPosition=-1` throughout: no catch-up phase was needed.

### B3. RequestVote (CONSENSUS, stream 108)
`[17:16:24.370] node-1 **[CANDIDATE_BALLOT]** CM sends RequestVote (CONSENSUS) to node-2 (logLeadershipTermId=2, logPosition=5280, candidateTermId=3, candidateMemberId=1)`
```
Sending RequestVote on stream 108, channel aeron:udp?endpoint=localhost:9203|term-length=64k
payload: logLeadershipTermId=2|logPosition=5280|candidateTermId=3|candidateMemberId=1|protocolVersion=65536
```
candidateTermId = the new term being proposed (3 = last known 2 + 1); log fields let voters reject candidates with a shorter/older log.

### B4. Vote (CONSENSUS)
`[17:16:24.375] node-2 CM sends Vote (CONSENSUS) to node-1 (vote=FOR it becoming leader)`
```
Sending Vote on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k
payload: candidateTermId=3|logLeadershipTermId=2|logPosition=5280|candidateMemberId=1|followerMemberId=2|vote=TRUE
```
Echoes the candidate's term and the voter's own log tuple.

### B5. NewLeadershipTerm (CONSENSUS) - several variants in this slice
`[17:16:25.374] node-1 **[LEADER_LOG_REPLICATION]** CM sends NewLeadershipTerm (CONSENSUS) to node-2`
```
Sending NewLeadershipTerm on stream 108, channel aeron:udp?endpoint=localhost:9203|term-length=64k
payload: logLeadershipTermId=2|nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1|leadershipTermId=3|termBaseLogPosition=5280|logPosition=5280|leaderRecordingId=0|timestamp=1737306985374|leaderMemberId=1|logSessionId=1115055142|appVersion=1|isStartup=FALSE
```
Fields: logLeadershipTermId=2 (the term the leader's log was in *before* the new term), nextLeadershipTermId=3 / nextTermBaseLogPosition=5280 / nextLogPosition=-1 (describes the next term the follower must advance to: term 3 starts at 5280; -1 = open-ended), leadershipTermId=3 + termBaseLogPosition=5280 + logPosition=5280 (the current term and the leader's append position), leaderRecordingId=0 (leader's Archive recording of the log), logSessionId=1115055142 (the Aeron session id of the live log publication followers must join), leaderMemberId=1, appVersion=1, isStartup.
Variants: 25.378 `isStartup=TRUE` (same values); 25.388 `isStartup=TRUE` timestamp=1737306985388; 25.861 `[LEADER_READY]`: `logLeadershipTermId=3|nextLeadershipTermId=3|...|isStartup=TRUE|timestamp=1737306985861` (leader now in term 3 itself). NOTE: this single message is the mechanism that carries "which terms exist and where they start" to a lagging node: the nextLeadershipTermId/nextTermBaseLogPosition pair is how a follower learns the boundary of its own last term (see C).

### B6. CommitPosition (CONSENSUS)
`[17:16:25.374] node-1 **[LEADER_LOG_REPLICATION]** CM sends CommitPosition (CONSENSUS) to node-2 (leadershipTermId=-1, logPosition=5280)`
```
payload: leadershipTermId=-1|logPosition=5280|leaderMemberId=1
```
`[17:16:25.861] node-1 **[LEADER_READY]** ... CommitPosition ... (leadershipTermId=3, logPosition=0)`
`payload: leadershipTermId=3|logPosition=0|leaderMemberId=1`
`[17:16:25.903] ... CommitPosition (leadershipTermId=3, logPosition=5280)`; `[17:16:25.906] ... (3, 5376)`; steady state e.g. `[17:16:26.118] node-1 ... (leadershipTermId=3, logPosition=5568)`. leadershipTermId=-1 here is the election-time commit before the leader's term was established.

### B7. AppendPosition (CONSENSUS)
`[17:16:25.900] node-2 **[FOLLOWER_READY]** CM sends AppendPosition (CONSENSUS) to node-1 (leadershipTermId=3, logPosition=5280)`
```
Sending AppendPosition on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k
payload: leadershipTermId=3|logPosition=5280|followerMemberId=2|flags=0
```
Sent from the Election (followerReady) and then periodically from `ConsensusModuleAgent.updateFollowerPosition` (every 200 ms idle, immediately on log growth: 5376 at 25.906, 5568 at 25.915, 5696 at 27.148, 5824 at 27.192, 5920 at 27.315, 6016 at 27.471, 6112 at 28.016, 6208 at 28.237, 6304 at 28.968, 6400 at 29.003).

### B8. NewLeadershipTermEvent (LOG, stream 100) - the new term marker in the replicated log
`[17:16:25.903] node-1 **[LEADER_READY]** CM sends NewLeadershipTermEvent (LOG) to the log (leadershipTermId=3, logPosition=5376)`
```
Sending NewLeadershipTermEvent on stream 100, channel aeron:udp?term-id=0|term-length=2097152|tags=68,67|mtu=1408|term-offset=5280|control-mode=manual|ssc=false|init-term-id=0|alias=log
payload: leadershipTermId=3|logPosition=5376|timestamp=1737306985903|termBaseLogPosition=5280|leaderMemberId=1|logSessionId=1115055142|timeUnit=MILLIS|appVersion=1
```
`term-offset=5280` shows the log publication was created positioned at 5280 (continuing the recorded log). Service sees: `ClusteredService onNewLeadershipTermEvent(leadershipTermId:3, logPosition:5376, timestamp:1737306985903, termBaseLogPosition:5280, leadershipMemberId:1, logSessionId:1115055142`. Earlier terms seen on replay: term 1 `logPosition:2944, termBaseLogPosition:2848, leadershipMemberId:1, logSessionId:1884081998`; term 2 `logPosition:4160, termBaseLogPosition:4064, leadershipMemberId:2, logSessionId:-2066487224`; term 0 `logPosition:96, termBaseLogPosition:0, leadershipMemberId:1, logSessionId:464720373`. (Each term event is 96 bytes: 2848+96=2944, 4064+96=4160.)

### B9. ClusterMembersExtendedResponse (SERVICE, stream 104)
`[17:16:26.861] node-2 CM sends ClusterMembersExtendedResponse (SERVICE) to its Service`
```
payload: correlationId=88|currentTimeNs=1737306986861000000|leaderMemberId=1|memberId=2|activeMembers=[(leadershipTermId=-1|logPosition=-1|timeOfLastAppendNs=-1|memberId=0|ingressEndpoint='localhost:9002'|consensusEndpoint='localhost:9003'|logEndpoint='localhost:9004'|catchupEndpoint='localhost:9005'|archiveEndpoint='localhost:9001'),(leadershipTermId=2|logPosition=5280|timeOfLastAppendNs=-1|memberId=1|ingressEndpoint='localhost:9102'|consensusEndpoint='localhost:9103'|logEndpoint='localhost:9104'|catchupEndpoint='localhost:9105'|archiveEndpoint='localhost:9101'),(leadershipTermId=2|logPosition=5280|timeOfLastAppendNs=-1|memberId=2|ingressEndpoint='localhost:9202'|consensusEndpoint='localhost:9203'|logEndpoint='localhost:9204'|catchupEndpoint='localhost:9205'|archiveEndpoint='localhost:9201')]|passiveMembers=[]
```

### B10. JoinLog (SERVICE, stream 104) - three variants
- leader replay (25.378): "(for leaderReplaylogPosition=0, maxLogPosition=5280, logSessionId=1115055143, isStartup=TRUE)"
- leader live (25.393) `[LEADER_INIT]`:
```
payload: logPosition=5280|maxLogPosition=9223372036854775807|memberId=1|logSessionId=1115055142|logStreamId=100|isStartup=TRUE|role=2|logChannel='aeron-spy:aeron:udp?tags=68|session-id=1115055142|alias=log'
```
(leader's service spies the log publication locally.)
- follower live (25.486) `[FOLLOWER_LOG_AWAIT]`:
```
payload: logPosition=5280|maxLogPosition=9223372036854775807|memberId=2|logSessionId=1115055142|logStreamId=100|isStartup=FALSE|role=0|logChannel='aeron:udp?tags=73,74|control-mode=manual|session-id=1115055142|alias=log-cm|group=true|rejoin=false'
```
- follower replay (25.391): "(for followerReplaylogPosition=0, maxLogPosition=5280, logSessionId=-1127059234, isStartup=TRUE)".
Note: maxLogPosition=5280 (bounded) during replay and 9223372036854775807 (Long.MAX) when joining the live log. role=2 is LEADER, role=0 FOLLOWER.

### B11. ServiceAck (CONS_MODULE, stream 105)
`[17:16:25.383] node-1 ClusteredService sends ServiceAck (CONSENSUS_MODULE) ... logPosition=0`
```
Sending ServiceAck on stream 105, channel aeron:ipc?term-length=128k
payload: logPosition=0|timestamp=0|ackId=1|relevantId=-1|serviceId=0
```

### B12. ReplayRequest (ARCHIVE_REQ)
`[17:16:25.374] node-1 **[LEADER_REPLAY]** CM sends ReplayRequest (ARCHIVE_REQ) to its Archive (in newLogReplay(), position=0, length=5280)`
```
Sending ReplayRequest on stream 10, channel aeron:ipc?session-id=-233903212|term-length=64k|sparse=true|mtu=1408|alias=cm-archive-ctrl-req-cluster-0
payload: controlSessionId=190436536|correlationId=72|recordingId=0|position=0|length=5280|replayStreamId=103|fileIoMaxLength=-1|replayToken=-1|replayChannel='aeron:ipc'
```

### B13. ExtendRecordingRequest2 (ARCHIVE_REQ) + RecordingSignalEvent (ARCHIVE_RESP)
`[17:16:25.389] node-1 **[LEADER_INIT]** ... ExtendRecordingRequest2`
```
payload: controlSessionId=190436536|correlationId=78|recordingId=0|streamId=100|sourceLocation=LOCAL|autoStop=TRUE|channel='aeron:udp?tags=68|session-id=1115055142|alias=log'
```
Follower (`[17:16:25.483] node-2`): `controlSessionId=146801730|correlationId=78|recordingId=0|streamId=100|sourceLocation=REMOTE|autoStop=TRUE|channel='aeron:udp?tags=73,74|control-mode=manual|session-id=1115055142|alias=log-cm|group=true|rejoin=false'`.
`[17:16:25.393] node-1 Archive sends RecordingSignalEvent (ARCHIVE_RESP) ... (position=5280, signal=EXTEND)`
```
payload: controlSessionId=190436536|correlationId=78|recordingId=0|subscriptionId=79|position=5280|signal=EXTEND
```

### B14. Archive start-up/recovery messages
- `[17:15:24.170] node-2 AuthConnectRequest`: `correlationId=45|responseStreamId=20|version=68352|responseChannel='aeron:ipc?session-id=1877147384|term-length=64k|sparse=true|mtu=1408|alias=cm-archive-ctrl-resp-cluster-0'|encodedCredentials=0 bytes of raw data` (stream 10)
- `[17:15:24.177] ControlResponse`: `controlSessionId=146801730|correlationId=45|relevantId=146801730|code=OK|version=68352|errorMessage=''`
- `[17:15:24.179] ArchiveIdRequest`: `controlSessionId=146801730|correlationId=50`; reply `archiveId=1`
- `[17:15:24.181] StopRecordingByIdentityRequest`: `controlSessionId=146801730|correlationId=51|recordingId=0`
- `[17:15:24.190] ListRecordingRequest`: `controlSessionId=146801730|correlationId=59|recordingId=0`
- `[17:15:24.191] RecordingDescriptor`: `controlSessionId=146801730|correlationId=59|recordingId=0|startTimestamp=1737306778648|stopTimestamp=1737306921616|startPosition=0|stopPosition=5280|initialTermId=0|segmentFileLength=134217728|termBufferLength=2097152|mtuLength=1408|sessionId=-2066487224|streamId=100|strippedChannel='aeron:udp?tags=66,67|control-mode=manual|session-id=464720373|alias=log-cm|group=true|rejoin=false'|originalChannel=<same>|sourceIdentity='127.0.0.1:51128'`
- Periodic `[17:16:24.248] node-2 ControlResponse`: `controlSessionId=146801730|correlationId=-1|relevantId=-1|code=OK|version=68352|errorMessage=''` (~1 s keepalive-style ack; every second from both Archives).

### B15. Client ingress / egress
- `SessionConnectRequest` `[17:16:27.137] client-A`: `Sending SessionConnectRequest on stream 101, channel aeron:udp?endpoint=localhost:9102` `payload: correlationId=10|responseStreamId=102|version=768|responseChannel='aeron:udp?endpoint=localhost:56020'|encodedCredentials=0 bytes of raw data`
- `SessionEvent REDIRECT` `[17:16:27.131] node-2` to `aeron:udp?endpoint=localhost:56020`: `clusterSessionId=-1|correlationId=6|leadershipTermId=3|leaderMemberId=1|code=REDIRECT|version=768|detail='0=localhost:9002,1=localhost:9102,2=localhost:9202'`
- `SessionOpenEvent` `[17:16:27.145] node-1` (LOG): `leadershipTermId=3|correlationId=10|clusterSessionId=7|timestamp=1737306987145|responseStreamId=102|responseChannel='aeron:udp?endpoint=localhost:56020'|encodedPrincipal=0 bytes of raw data`
- `SessionCloseEvent` `[17:16:25.912] node-1` (LOG): `leadershipTermId=3|clusterSessionId=6|timestamp=1737306985912|closeReason=TIMEOUT`
- `SessionMessageHeader (LOG)` `[17:16:27.311] node-1`: `leadershipTermId=3|clusterSessionId=7|timestamp=1737306987311`. Egress (service->client) `[17:16:27.330]`: `leadershipTermId=3|clusterSessionId=7|timestamp=1737306987311` on stream 102.

### B16. TafLogger debug lines (from the author's instrumented build; no wire payload)
`Replay - branch1`, `Replay - isDone: false, logAdapter.position()=0`, `Replay ctor - Archive replay started with sessionId 1115055143`, `ConsensusModuleAgent.onReplaySessionOpen/Message/Close/NewLeadershipTermEvent()`, `BoundedLogAdapter.onMessage(position: 96, templateId:24)`, `RecordingLog.appendTerm(leadershipTermId: 3, termBaseLogPosition: 5280)`, `RecordingLog.commitLogPosition(leadershipTermId: 2, logPosition: 5280)`. templateIds seen: 24 = NewLeadershipTermEvent, 21 = SessionOpenEvent, 22 = SessionCloseEvent, 1 = SessionMessage. The stack frame for the RecoveryPlan is `RecordingLog.createRecoveryPlan -> ConsensusModuleAgent.recoverFromSnapshotAndLog -> onStart`.

---------------------------------------------------------------------
## C. INSIGHTS

1. This slice has no lagging-node catch-up in it. It shows a different but important scenario: a full 2-node restart after node-0 has been gone for several terms. What it shows about the multi-term gap is indirect: while node-0 is absent, terms 1, 2 and 3 were created by node-1/node-2 alone (term 1 base 2848, term 2 base 4064, term 3 base 5280), each started by a `NewLeadershipTermEvent` of 96 bytes written into the log. node-0, which was killed during term 0, therefore will have to learn about three term boundaries (2848, 4064, 5280) when it rejoins (details in dd5b).
2. Quorum math: a 3-node cluster elects a leader with only 2 members, but only after the startup canvass timeout (60 s in this trace: CANVASS began 17:15:24.216 and NOMINATE began 17:16:24.213). The 60 s is the price of one absent member at cold start; the cluster could not serve clients during it (client bids at 24.465, 24.799, ... were never processed; no log appends between 24.2 and 25.9).
3. Election outcome is determined by log tuples (logLeadershipTermId=2, logPosition=5280), identical on both nodes, so the winner is determined by timing of the nominate -> candidate ballot, not by log length. Here node-1 won.
4. In this restart, both members replay the full local log (position 0..5280) through both the CM (`onReplay*` callbacks: rebuilds sessions) and the service (`BoundedLogAdapter`, bounded by `maxLogPosition=5280`) because there is no snapshot (`snapshots=[]`). The replay produces "(mocked)" responses (not delivered to clients) while the service re-executes every bid. Replay duration for 5280 bytes of log: leader 25.378 -> 25.848 (~0.47 s, throttled by the sample service's "10 ms delay" per message), follower node-2 25.391 -> 25.885. This highlights why snapshots matter: recovery time scales with log length.
5. A follower whose Archive already contains the log up to the leader's logPosition (node-2: 5280 = 5280) skips catch-up/log-replication states: FOLLOWER_BALLOT -> FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT -> FOLLOWER_LOG_AWAIT -> FOLLOWER_READY -> CLOSED, and the leader skips replication: LEADER_LOG_REPLICATION is immediately followed by LEADER_REPLAY in the same millisecond (25.374) because no follower is behind. Contrast with node-0 later (dd5b), which is expected to need the catch-up path. The state `catchupPosition=-1` in every election log line here is the marker for "no catch-up".
6. Archive use: (a) startup: AuthConnect/ArchiveId/KeepAlive/StopRecordingByIdentity(0)/ListRecording(0) to build the RecoveryPlan; (b) `ReplayRequest` of recording 0 from position 0 for 5280 bytes on `aeron:ipc` replayStreamId=103; (c) `ExtendRecordingRequest2` on the same recordingId=0 (autoStop=TRUE; LOCAL source for the leader, REMOTE for the follower) to append the new live log to the same recording: signals `RecordingSignalEvent signal=EXTEND position=5280`. So one Archive recording (id 0, sessionId originally 464720373) carries all 4 terms; the recording's descriptor shows `stopPosition=5280` before extension.
7. RecoveryPlan asymmetry: node-1 `committedLogPosition=5280` vs node-2 `committedLogPosition=0` with the same `appendedLogPosition=5280`. The previous leader, node-2, had reached 5280 in live consensus but had no persisted term-2 commit marker. The previous follower, node-1, had persisted it. After the election, with roles reversed, node-2 logs `RecordingLog.commitLogPosition(leadershipTermId: 2, logPosition: 5280)` at 25.899. The trace does not establish why the previous leader closed without logging that marker.
8. RecordingLog bookkeeping at term change: `appendTerm(leadershipTermId: 3, termBaseLogPosition: 5280)` plus `commitLogPosition(leadershipTermId: 2, logPosition: 5280)` - closing the previous term's commit position at the new term's base position (term 2: base 4064 -> commit 5280; term 3: base 5280). This pair is what lets a lagging node later be told "your last term ended at X".
9. Message sizes: log entries are multiples of 32 bytes; session messages 96 bytes each in this app (positions step by 96: 5824 -> 5920 -> 6016 -> 6112 -> 6208 -> 6304 -> 6400); SessionOpenEvent 128 bytes (5568 -> 5696 -> 5824); NewLeadershipTermEvent 96 (5280 -> 5376); SessionCloseEvent 96/... (5376->5472->5568).
10. Timing summary: node start to CANVASS ~46 ms (node-2 24.170 -> 24.216); canvass wait 60.0 s; NOMINATE -> CANDIDATE_BALLOT 126 ms (node-1: 24.244 -> 24.370), ballot ~1.0 s (24.370 -> 25.374); leader election-to-CLOSED 0.53 s (25.374 -> 25.906) of which replay 0.47 s; follower 0.53 s. Idle heartbeats: AppendPosition every 200 ms (follower), CommitPosition +2-3 ms after (leader).
11. Before node-0 starts (step 21), the system is serving traffic at term 3 position 6400. Step 22's "wait 5s for it to join and catch up" starts at 17:16:29.0 and the slice ends 17:16:29.336; the node-0 events are all in dd5b.


---

# Trace part 6: Steps 21-22: node-0 rejoins at term 3 and catches up; steady state

# dd5b — second half of final section (17:16:29.338 -> 17:16:33.888)

Scope note: the slice opens with the 3-node cluster running with only LEADER(1) + FOLLOWER(2) (log at 6496), then node-0 is STARTed at 17:16:29.515 and is brought up to date. The slice ends at 17:16:33.888 (about 4.37 s after node-0 started; the "wait 5s" window is not fully included). Log positions advance in steps of 96 bytes per application message (6496 -> 6592 -> 6688 -> 6784 -> 6880 -> 6976 -> 7072 ...), with the two-client auction (customerId 1 = client-A, session 7; customerId 2 = client-B, session 8).

## A. NARRATIVE (in event order)

### A1. 17:16:29.338-.359 — steady state with 2 members, last bid before node-0 appears
- 17:16:29.338 node-1 (LEADER) appends a client-B bid to the log: `SessionMessageHeader (LOG)`.
- .341 node-2 sends `AppendPosition` leadershipTermId=3, logPosition=6496 to node-1. 2 ms later (.343) node-1 sends `CommitPosition` leadershipTermId=3, logPosition=6496 to node-2.
- .344 node-1 `BoundedLogAdapter.onMessage(position: 6496, templateId:1)` -> `ClusteredService onSessionMessage(new position=6496), payload: (customerId: 2, correlationId: 3, price: 220) - 10 ms delay`.
- .346/.347 node-2 does the same (`ConsensusModuleAgent.onReplaySessionMessage()` then BoundedLogAdapter/ClusteredService at position 6496).
- .356 node-1 service builds the response `(correlationId: 3, bestPrice: 220, bidSucceeded: true)`; .357 it is sent as `SessionMessageHeader (EGRESS)` to `aeron:udp?endpoint=localhost:59330 (clusterSessionId=8)`. node-2's service "sends" the same response but tagged `(mocked)` (followers do not really publish). .359 client-B `onMessage(clusterSessionId: 8, correlationId: 3, customerId: 2, currentPrice: 220, bidSucceeded: true)`.
- Latency of that bid: ingress (before .338) -> client-B callback at .359; service handling = ~10-12 ms (the sample service sleeps/delays 10 ms: ".344 -> .356").

### A2. 17:16:29.515-.536 — node-0 process starts (ConsensusModuleAgent is starting)
Sequence on node-0's CM <-> its local Archive (all code=OK):
1. .515 `AuthConnectRequest` ("ConsensusModuleAgent is starting") -> .519 ControlResponse OK.
2. .521 `ArchiveIdRequest` -> .522 ControlResponse `archiveId=1`.
3. .523 `KeepAliveRequest`; .523 `StopRecordingByIdentityRequest` -> .523 ControlResponse OK.
4. .525 second `AuthConnectRequest` ("a new Archive connection to replicate standby snapshots") -> .526 OK; .527 `ArchiveIdRequest` -> .528 `archiveId=1`; .529 `KeepAliveRequest`; .530 `CloseSessionRequest` ("after replicating any standby snapshots").
5. .530/.531 two `Client removePublication`.
6. .531 `ListRecordingRequest` -> .531 `RecordingDescriptor (recordingId=0)`.
7. .535 `Create RecoveryPlan: RecoveryPlan{lastLeadershipTermId=0, lastTermBaseLogPosition=0, appendedLogPosition=1312, committedLogPosition=0, snapshots=[], log=Log{recordingId=0, leadershipTermId=0, termBaseLogPosition=0, logPosition=-1, startPosition=0, stopPosition=1312, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=464720373}}` — i.e. node-0's own durable log only reaches 1312 (what it had before it was killed in term 0); no snapshots.
8. .536 `ClusteredService onStart()` and `ServiceAck` (ackId=0, "finished recovering state from a snapshot (if there was one)").
9. .548 `Election: gracefulClosedLeaderId=-1`.

Meanwhile (.541, .543) node-2/node-1 continue their normal AppendPosition/CommitPosition at 6496 (no change, ~200 ms heartbeat cadence).

### A3. Election on node-0: CANVASS / FOLLOWER_LOG_REPLICATION loop, 3 times (one per missing leadership term)
node-0's election states, each with exact times:
- .550 `INIT -> CANVASS`. Sends `CanvassPosition` to node-1 and node-2 (logLeadershipTermId=0, logPosition=1312, leadershipTermId=0). Resent at .650 (100 ms later, identical values).
- .652 node-1 (leader) answers with `NewLeadershipTerm` ("in response to a CanvassPosition") describing the entire gap: logLeadershipTermId=0, nextLeadershipTermId=1, nextTermBaseLogPosition=2848, nextLogPosition=4064, leadershipTermId=3, termBaseLogPosition=5280, logPosition=6496 (full payload in B). node-2 never answers — only the leader responds to canvass.
- .655 `CANVASS -> FOLLOWER_LOG_REPLICATION`. .656 node-0 CM sends `ReplicateRequest2` to its own Archive (stopPosition=2848) — the Archive replicates term 0's remainder (1312 -> 2848) from the leader's Archive. This is performed by an Archive `ReplicationSession`, which connects to the leader's Archive: .661 `AuthConnectRequest`, .664 `ArchiveIdRequest`, .664 `KeepAliveRequest`, .665 `ListRecordingRequest` (node-1 answers `RecordingDescriptor recordingId=0`), .667 `ReplayRequest (position=1312, length=1536)`, .669 node-1 OK. .673 node-0 Archive `RecordingSignalEvent position=1312, signal=EXTEND`; node-0 CM sends `AppendPosition` (leadershipTermId=3, logPosition=1312). .676 `CloseSessionRequest`, `RecordingSignalEvent position=-1, signal=REPLICATE_END`, `RecordingSignalEvent position=2848, signal=STOP`, and `AppendPosition` logPosition=2848.
- .741 node-2 AppendPosition 6496 -> .743 node-1 sends `CommitPosition` 6496 to node-0 AND node-2 (first time node-0 gets a CommitPosition). Same ms (.743) node-0 does `RecordingLog.commitLogPosition(leadershipTermId: 0, logPosition: 2848)` and `FOLLOWER_LOG_REPLICATION -> CANVASS`.
- .744 `CanvassPosition` (logLeadershipTermId=0, logPosition=2848, leadershipTermId=3) to node-1 and node-2; node-1 sends `NewLeadershipTerm` again (.744, same payload shape, timestamp=1737306989744); .745 `CANVASS -> FOLLOWER_LOG_REPLICATION`; .745 `ReplicateRequest2 (stopPosition=4064)`; replication session again (.748 Auth, .751 ArchiveId, .752 KeepAlive/ListRecording, `ReplayRequest position=2848, length=1216`); .755 EXTEND signal position=2848, `AppendPosition` 2848, CloseSession, REPLICATE_END; .756 `AppendPosition` 4064 and `RecordingSignalEvent position=4064, signal=STOP`.
- .941/.943 node-2 AppendPosition 6496 / node-1 CommitPosition 6496 (to node-0 and node-2). .944 node-0: `RecordingLog.appendTerm(leadershipTermId: 1, termBaseLogPosition: 2848)`, `commitLogPosition(0, 2848)`, `commitLogPosition(1, 4064)`, `FOLLOWER_LOG_REPLICATION -> CANVASS`; `CanvassPosition` (logLeadershipTermId=1, logPosition=4064, leadershipTermId=3) to node-1 (.944) and node-2 (.945). .946 `NewLeadershipTerm` from node-1; .947 `CANVASS -> FOLLOWER_LOG_REPLICATION`; `ReplicateRequest2 (stopPosition=5280)`; `ReplayRequest position=4064, length=1216`; .956 EXTEND/REPLICATE_END; .957 STOP position=5280; AppendPosition 4064 then 5280 sent to node-1.
- .964 client-A bids (`customerId: 1, correlationId: 3, price: 218`, bidsRemaining: 97) — normal traffic continues throughout node-0's recovery; appended at 6592 (see A5).
- .970-.972 node-2 AppendPosition 6592; node-1 CommitPosition 6592 to node-0 and node-2. .973 node-0: `appendTerm(leadershipTermId: 2, termBaseLogPosition: 4064)`, `commitLogPosition(1, 4064)`, `commitLogPosition(2, 5280)`, `FOLLOWER_LOG_REPLICATION -> CANVASS`; CanvassPosition (logLeadershipTermId=2, logPosition=5280, leadershipTermId=3) to node-1 and node-2.
- .974 node-1 `NewLeadershipTerm`: logLeadershipTermId=2, nextLeadershipTermId=3, nextTermBaseLogPosition=5280, nextLogPosition=-1, leadershipTermId=3, termBaseLogPosition=5280, logPosition=6592 (now node-0 is only missing the current term, so no more replication; nextLogPosition=-1 means the next term is still open).

Observation: each LOG_REPLICATION -> CANVASS transition lines up in time with a CommitPosition from node-1 (.743, .943, .972); the replication itself finished ~190 ms earlier in rounds 2 and 3 (.756 / .957 STOP) — the wait is for the next commit/heartbeat. Total from INIT (.550) to replicated through 5280 (.957): ~407 ms; to FOLLOWER_REPLAY (.976): 426 ms.

### A4. FOLLOWER_REPLAY, FOLLOWER_CATCHUP_INIT/AWAIT/CATCHUP, FOLLOWER_READY, CLOSED
- .976 `CANVASS -> FOLLOWER_REPLAY`; `ReplayRequest` (in newLogReplay(), position=0, length=5280) to its own Archive on replayStreamId=103, replayChannel='aeron:ipc'. .979 OK; .980 "Replay ctor - Archive replay started with sessionId 747487815".
- .980-.991 the `Replay - branch1` / `Replay - isDone: false, logAdapter.position()=0` pair loops ~110 times (about 14 ms) spinning until the replay image appears. .991 "branch1 now has an image with logSessionId 747487815", "awaitServicesReady, startPosition=0, stopPosition=5280" and CM sends `JoinLog (SERVICE)` (logPosition=0, maxLogPosition=5280, logSessionId=747487815, logStreamId=103, isStartup=TRUE).
- .983-.988 (concurrent leader/follower traffic) node-2 and node-1 respond to the 6592 message: node-2 mocked response (.983), node-1 real response + EGRESS to localhost:56020 session 7 (.985), client-A prints at .988: `correlationId: 3, customerId: 2, currentPrice: 220, bidSucceeded: false`.
- 30.009 node-0 service `ServiceAck` (logPosition=0, ackId=1) "joined the active log"; 30.011 awaitServicesReady done, branch2. 30.011-30.014 CM replays the 5280-byte local log in-process: ~60 `onReplaySessionMessage`, plus `onReplayNewLeadershipTermEvent` x3, `onReplaySessionOpen`/`Close` pairs for session ids 1-2, 3-4, 5-6 (the clients of terms 0, 1, 2). 30.014 `Replay - isDone: true, logAdapter.position()=5280` (replay of the CM-side state took ~34 ms from the request, ~3 ms after the service acked).
- 30.014 `FOLLOWER_REPLAY -> FOLLOWER_CATCHUP_INIT`. 30.015 first service message processed: `BoundedLogAdapter.onMessage(position: 96, templateId:24)`.
- 30.016 `CatchupPosition` to node-1 (leadershipTermId=3, logPosition=5280, followerMemberId=0, catchupEndpoint='localhost:9005'), `FOLLOWER_CATCHUP_INIT -> FOLLOWER_CATCHUP_AWAIT`.
- 30.018 node-1 CM `ReplayRequest` to its own Archive (in onCatchupPosition(), position=5280, length=9223372036854775807 i.e. Long.MAX, unbounded) with replayChannel to endpoint=localhost:9005 session-id=1115055142; .020 OK.
- 30.021 node-0 `ExtendRecordingRequest2` (recordingId=0, streamId=100, sourceLocation=REMOTE, autoStop=TRUE, channel alias=log-cm); 30.022 OK; .022 `JoinLog (SERVICE)` logPosition=5280, logSessionId=1115055142, alias=log-cm, isStartup=FALSE; .023 `RecordingSignalEvent position=5280, signal=EXTEND`.
- The node-0 *service* meanwhile is working through the old log from the replay stream (in parallel with the CM catching up): see A6.
- 30.504 `BoundedLogAdapter is done because image.position() >= maxLogPosition: 5280 >= 5280 ...`; 30.512 service `ServiceAck` (logPosition=5280, ackId=2) "joined the active log"; 30.513 `FOLLOWER_CATCHUP_AWAIT -> FOLLOWER_CATCHUP`. CM replays its own copy of the catch-up log it received since 5280: `RecordingLog.appendTerm(leadershipTermId: 3, termBaseLogPosition: 5280)`, `commitLogPosition(leadershipTermId: 2, logPosition: 5280)`, `onReplaySessionClose` x2, `onReplaySessionOpen` x2, 12 x `onReplaySessionMessage` (the 12 messages 5920..6976? i.e. everything the leader appended in term 3 up to 6976).
- 30.514 node-0 `AppendPosition` (leadershipTermId=3, logPosition=6976, followerMemberId=0, **flags=1**) — the "caught up" signal from FOLLOWER_CATCHUP. Service sees `templateId:24` (NewLeadershipTermEvent, position 5376, leadershipTermId:3, termBaseLogPosition:5280, leadershipMemberId:1, logSessionId:1115055142), session close for 6 and 5 (TIMEOUT), session open for 7 (localhost:56020) and 8 (localhost:59330).
- 30.515 node-1 CM `StopReplayRequest` ("stops the replay because the follower sent an AppendPosition that showed it has caught up"); .516 `StopCatchup` (CONSENSUS) to node-0; .517 OK; .518 node-0 OK.
- 30.519 `FOLLOWER_CATCHUP -> FOLLOWER_LOG_INIT -> FOLLOWER_READY` (same ms); `AppendPosition` logPosition=6976 flags=0; `ListRecordingRequest` -> `RecordingDescriptor recordingId=0`; `Create RecoveryPlan: RecoveryPlan{lastLeadershipTermId=3, lastTermBaseLogPosition=5280, appendedLogPosition=-1, committedLogPosition=0, snapshots=[], log=Log{recordingId=0, leadershipTermId=3, termBaseLogPosition=5280, logPosition=-1, startPosition=0, stopPosition=-1, initialTermId=0, termBufferLength=2097152, mtuLength=1408, sessionId=1115055142}}` (stopPosition=-1 => recording is open/live). 30.520 `FOLLOWER_READY -> CLOSED`. CLOSED = election finished; node-0 is now an ordinary live follower.
- Election total (INIT .550 -> CLOSED 30.520): 1,970 ms. From process start (.515): 2,005 ms.

### A5. Application traffic during node-0's election (the cluster is not paused)
node-1 + node-2 keep serving clients while node-0 is electing: bids at 29.964 (client-A, price 218, log pos 6592), 30.155 (client-A, 224, pos 6688), 30.293 (client-B, 220, pos 6784), 30.310 (client-A, 230, pos 6880), 30.452 (client-B, 226, pos 6976). Quorum was always node-1 + node-2 (see C). Each bid: client INGRESS -> LOG append at node-1 within 2-3 ms (e.g. .964 -> .967; .155 -> .157; .293 -> .295) -> node-2 AppendPosition 4-6 ms after the INGRESS (.970, .158, .298) -> CommitPosition ~1-2 ms later (.972, .159, .300) -> services apply the message ~1 ms later (.973, .160, .300) -> response 10-12 ms later.

### A6. node-0's service replays 5,280 bytes of old log and then live traffic
- Starting 30.017 the node-0 service handles the old terms in order. Examples: `onNewLeadershipTermEvent(leadershipTermId:0, logPosition:96, timestamp:1737306778672, termBaseLogPosition:0, leadershipMemberId:1, logSessionId:464720373`; `onSessionOpen(ClientSession{id=1, ... responseChannel='aeron:udp?endpoint=localhost:63921' ...})`, id=2 ('...:62880'); then 12 ms per message (10 ms service delay + ~2 ms): position 448 (30.018) -> 544 (.032) -> 640 (.045) -> ... -> 1504 (.155) -> ... -> 2560 (.287).
- Term 1 starts at service position 2944 (30.333: `onNewLeadershipTermEvent(leadershipTermId:1, logPosition:2944, timestamp:1737306850656, termBaseLogPosition:2848, leadershipMemberId:1, logSessionId:1884081998`); session 2 and 1 closed `closeReason: TIMEOUT`; sessions 3 (localhost:61147) and 4 (localhost:49460) opened.
- Term 2 starts at 4160 (30.417: `leadershipTermId:2, logPosition:4160, timestamp:1737306918124, termBaseLogPosition:4064, leadershipMemberId:2, logSessionId:-2066487224`); sessions 4 and 3 closed TIMEOUT, 5 (localhost:59938) and 6 (localhost:60634) opened.
- Term 3 at 5376 (30.514, `leadershipTermId:3 ... timestamp:1737306985903, termBaseLogPosition:5280, leadershipMemberId:1, logSessionId:1115055142`); sessions 6 and 5 closed TIMEOUT; sessions 7 (localhost:56020) and 8 (localhost:59330) opened = the two currently-live clients A and B.
- Then 30.515 onward: messages 5920 ... 6976 at ~12 ms each; the service processes position 6976 at 30.647, response (mocked) at 30.659. So the service reached the live head 6976 about 140 ms after the CM went CLOSED (30.520).
- Service-level catch-up speed: 26 + 3 term events/session opens/closes ... it processed ~71 application messages (positions 448 -> 6976 in 96-byte steps, = (6976-448)/96 + 1 = 69 messages in 30.018 -> 30.647 ~ 629 ms): ~9 ms-12 ms each, serialised by the 10 ms delay. node-0's service therefore was always behind its CM; "logPosition 6976" is only caught by the service ~140 ms after CM CLOSED. (Counts computed from positions; the trace only lists positions.)
- Note node-0's replayed responses to customers use `(mocked)` (not sent to clients) and use bestPrice values from the historical bids (e.g. 30.032 `(correlationId: 0, bestPrice: 109 ...)`), distinct from the live prices (e.g. 220/224).

### A7. Steady state with 3 members (30.659 -> 33.888)
- 30.657 node-2 `AppendPosition` 6976 -> 30.659 node-1 `CommitPosition` 6976 to node-0 and node-2 (first CommitPosition after node-0 is CLOSED, now three AppendPosition senders).
- 30.719 node-0's first idle `AppendPosition` (leadershipTermId=3, logPosition=6976, flags=0) — node-0 is now reporting like node-2.
- Idle heartbeat rhythm (all three nodes at logPosition 6976, then 7168, 7264, 7648, 7840, 8128): node-2 AppendPosition at 30.657, .856; node-0 at 30.719, .920 ...; then node-0 + node-2 both at ~200 ms intervals: 31.134 (both), 31.337 (both), 31.537 (both), 32.039 (both), 32.239 (both), 32.581 (both), 32.937 (both), 33.137 (both), 33.337 (both), 33.886 (both). Each is followed 1-2 ms later by node-1 CommitPosition to node-0 AND node-2 with the same logPosition (e.g. 31.337 -> .338; 32.039 -> .041; 33.886 -> .888).
- Application bids after node-0 is CLOSED (all INGRESS -> node-1): 30.917 A (233, #6, bidsRemaining 94, log 7072), 30.929 B (239, #6, bidsRemaining 94, log 7168), 31.134 A (237, #7, 93, log 7264), 31.589 B (245, #7, 93, 7360), 31.714 B (250, #8, 92, 7456), 31.783 A (242, #8, 92, 7552), 31.836 B (257, #9, 91, 7648), 32.376 B (258, #10, 90, 7744), 32.732 A (256, #9, 91, 7840), 33.357 B (262, #11, 89, 7936), 33.496 A (264, #10, 90, 8032), 33.680 A (266, #11, 89, 8128).
- Per-bid pattern with 3 members, e.g. client-A bid at 30.917: INGRESS .917 -> node-1 LOG append .918 -> node-0 AppendPosition 6976, then 7072 at .920 (in the same ms as node-2 AppendPosition 7072) -> node-1 CommitPosition 7072 to node-0 and node-2 at .920 -> `onReplaySessionMessage` on node-0 .921, node-2 .921, then BoundedLogAdapter/Service on node-0 (.921), node-2 (.921), node-1 (.922) -> responses: node-0 mocked .932, node-2 mocked .933, node-1 real .934 plus EGRESS .934 -> client-A `onMessage` .936 (end-to-end 19 ms from INGRESS .917).
- Second bid pattern at 30.929 (client-B 239): LOG .932, AppendPosition 7168 from node-0/.934 and node-2/.934, CommitPosition .935 to both, applied .936-.937 on all three, response .948-.949, client-B prints .950 (21 ms).
- Observed variation: apply order across nodes is not fixed (e.g. 7744: node-1 BoundedLogAdapter .384, node-0 .385, node-2 .386; 7936: node-1 .363, node-0/node-2 .364).
- Note a rule visible in the log: when node-1 sends CommitPosition the services on all three process the message within 1-3 ms. node-1 also applies (service) *before* node-2/node-0 in most cases because it is the leader and the commit position is local.
- Archive heartbeat: unrelated periodic `Archive sends ControlResponse (code=OK)` responses at: node-2 31.255, 32.256, 33.258 (~1.0 s); node-1 31.289, 32.290, 33.291 (~1.0 s); node-0 31.519, 32.521, 33.522 (~1.0 s) — these are responses to the CM's once-per-second KeepAliveRequest to its own Archive (the request itself is not printed in this slice, and 30.254/30.288 for node-2/node-1 are the earlier ticks of the same 1 s cycle). node-0's cycle is aligned to its start (.519, .520 etc., i.e. started at .515).
- Last events: 33.701/33.702 responses to bid #11 (266) from node-1 (real, EGRESS to session 7), node-2, node-0 (mocked); 33.702 client-A prints `correlationId: 11, customerId: 1, currentPrice: 266, bidSucceeded: true`. 33.886 final AppendPosition at 8128 from node-0 and node-2, 33.888 CommitPosition 8128 to both.

### A8. Final state as shown by the trace (at 33.888)
- node-1 = LEADER, leadershipTermId=3, logSessionId=1115055142, term base 5280, commit position 8128 (published to node-0 and node-2 at 33.888).
- node-2 = FOLLOWER, appending the live log, AppendPosition 8128.
- node-0 = FOLLOWER, election CLOSED at 30.520, live on the log since then, AppendPosition 8128, service applying messages in lock step with node-1/node-2.
- Active clients: client-A (session 7, endpoint localhost:56020, customerId 1, bidsRemaining 89) and client-B (session 8, endpoint localhost:59330, customerId 2, bidsRemaining 89). Both ingress to node-1.
- Terms recorded in node-0's RecordingLog: 0 (0-2848), 1 (2848-4064), 2 (4064-5280), 3 (5280-open).

## B. MESSAGE CATALOGUE (verbatim payloads from dd5.md)

Plain bids / commit / append (ordinary) are summarised only where new fields matter.

1. AppendPosition (follower -> leader), normal. `[17:16:29.341] node-2` Sending AppendPosition on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k
   `payload: leadershipTermId=3|logPosition=6496|followerMemberId=2|flags=0`
   Fields: leadershipTermId = term of the log; logPosition = the follower's appended (written to its recording) position; followerMemberId; flags=0 normal. Sent to the leader's consensus endpoint (localhost:9103 is node-1's; node-0 uses the same endpoint when it sends to node-1).
2. AppendPosition during catchup. `[17:16:30.514] node-0 **[FOLLOWER_CATCHUP]**`
   `payload: leadershipTermId=3|logPosition=6976|followerMemberId=0|flags=1`  (stack: Election.followerCatchup -> catchupPoll -> updateFollowerPosition). flags=1 is the CATCHUP flag; the leader reacts with StopReplayRequest + StopCatchup within 1-2 ms. (Only one flags=1 line appears in the whole dd5 file.)
   Also `[17:16:30.519] FOLLOWER_READY` AppendPosition: `leadershipTermId=3|logPosition=6976|followerMemberId=0|flags=0`.
3. CommitPosition (leader -> followers): `[17:16:29.343] node-1` Sending CommitPosition on stream 108, channel aeron:udp?endpoint=localhost:9203|term-length=64k
   `payload: leadershipTermId=3|logPosition=6496|leaderMemberId=1`. To node-0 the channel is localhost:9003 (`[17:16:29.743]` ... `channel aeron:udp?endpoint=localhost:9003`). logPosition = quorum-committed position; stack: updateLeaderPosition -> publishCommitPosition, called from consensusWork.
4. CanvassPosition `[17:16:29.550] node-0 **[CANVASS]**` Sending CanvassPosition on stream 108, channel aeron:udp?endpoint=localhost:9103|term-length=64k
   `payload: logLeadershipTermId=0|logPosition=1312|leadershipTermId=0|followerMemberId=0|protocolVersion=65536`
   Fields: logLeadershipTermId = term of the last entry in the node's own log; logPosition = its end of log; leadershipTermId = the latest term it knows of (0 at first, 3 after the first NewLeadershipTerm); protocolVersion=65536 (= 1.0.0). Later: `[17:16:29.944]` `logLeadershipTermId=1|logPosition=4064|leadershipTermId=3|followerMemberId=0|protocolVersion=65536`.
5. NewLeadershipTerm (leader -> node-0 in reply to canvass) `[17:16:29.652] node-1` stream 108, channel aeron:udp?endpoint=localhost:9003|term-length=64k
   `payload: logLeadershipTermId=0|nextLeadershipTermId=1|nextTermBaseLogPosition=2848|nextLogPosition=4064|leadershipTermId=3|termBaseLogPosition=5280|logPosition=6496|leaderRecordingId=0|timestamp=1737306989652|leaderMemberId=1|logSessionId=1115055142|appVersion=1|isStartup=FALSE`
   Fields: (logLeadershipTermId, nextLeadershipTermId, nextTermBaseLogPosition, nextLogPosition) describe the follower's *next* missing term (term 0 ends where term 1 starts at 2848, term 1 ends at 4064); (leadershipTermId, termBaseLogPosition, logPosition) describe the leader's *current* term (3, base 5280, now at 6496); leaderRecordingId=0; timestamp (epoch ms); logSessionId=1115055142 (the live log publication session); isStartup=FALSE.
   Third reply `[17:16:29.974]`: `logLeadershipTermId=2|nextLeadershipTermId=3|nextTermBaseLogPosition=5280|nextLogPosition=-1|leadershipTermId=3|termBaseLogPosition=5280|logPosition=6592|leaderRecordingId=0|timestamp=1737306989974|leaderMemberId=1|logSessionId=1115055142|appVersion=1|isStartup=FALSE`.
6. ReplicateRequest2 (CM -> own Archive) `[17:16:29.656] node-0` stream 10, channel aeron:ipc?session-id=-535542002|term-length=64k|sparse=true|mtu=1408|alias=cm-archive-ctrl-req-cluster-0
   `payload: controlSessionId=537541647|correlationId=69|srcRecordingId=0|dstRecordingId=0|stopPosition=2848|channelTagId=-1|subscriptionTagId=-1|srcControlStreamId=10|fileIoMaxLength=-1|replicationSessionId=68|srcControlChannel='aeron:udp?endpoint=localhost:9101'|liveDestination=''|replicationChannel='aeron:udp?endpoint=localhost:0'|encodedCredentials=0 bytes of raw data|srcResponseChannel=''`
   Meaning: replicate recording 0 from the leader's Archive (srcControlChannel localhost:9101) into local recording 0 until stopPosition; liveDestination empty = replicate only, no merge to live. Stack: RecordingReplication.<init> from ConsensusModuleAgent.newLogReplication from Election.followerLogReplication.
7. ReplayRequest by the ReplicationSession `[17:16:29.667] node-0` stream 10, channel aeron:udp?endpoint=localhost:9101|session-id=1276664328|term-length=65536|sparse=true|mtu=1408
   `payload: controlSessionId=190436538|correlationId=77|recordingId=0|position=1312|length=1536|replayStreamId=100|fileIoMaxLength=-1|replayToken=-1|replayChannel='aeron:udp?session-id=68|endpoint=localhost:49946'`  (length=1536 = 2848-1312). Later rounds: position=2848,length=1216; position=4064,length=1216.
8. RecordingSignalEvent `[17:16:29.673] node-0` stream 20, channel aeron:ipc?mtu=1408|term-length=65536|session-id=-535542002|alias=cm-archive-ctrl-resp-cluster-0|sparse=true
   `payload: controlSessionId=537541647|correlationId=537541649|recordingId=0|subscriptionId=76|position=1312|signal=EXTEND`; at `[17:16:29.676]` `...|position=2848|signal=STOP` (also position=-1 signal=REPLICATE_END). Asynchronous Archive->CM notification for recording lifecycle; EXTEND = replicated recording extended from position; STOP = recording stopped at position.
9. ReplayRequest by the CM (local replay for CM state) `[17:16:29.976] node-0 **[FOLLOWER_REPLAY]**` stream 10
   `payload: controlSessionId=537541647|correlationId=116|recordingId=0|position=0|length=5280|replayStreamId=103|fileIoMaxLength=-1|replayToken=-1|replayChannel='aeron:ipc'`
10. JoinLog (CM -> service) `[17:16:29.991] node-0` Sending JoinLog on stream 104, channel aeron:ipc?term-length=128k
   `payload: logPosition=0|maxLogPosition=5280|memberId=0|logSessionId=747487815|logStreamId=103|isStartup=TRUE|role=0|logChannel='aeron:ipc?session-id=747487815'`
   And `[17:16:30.022]` (live): `logPosition=5280|maxLogPosition=9223372036854775807|memberId=0|logSessionId=1115055142|logStreamId=100|isStartup=FALSE|role=0|logChannel='aeron:udp?tags=122,123|control-mode=manual|session-id=1115055142|alias=log-cm|group=true|rejoin=false'`. role=0 = FOLLOWER; maxLogPosition bound for replay vs Long.MAX for live.
11. ServiceAck (service -> CM) stream 105: `[17:16:29.536] payload: logPosition=0|timestamp=0|ackId=0|relevantId=37|serviceId=0`; `[17:16:30.009]` `logPosition=0|timestamp=0|ackId=1|relevantId=-1|serviceId=0`; `[17:16:30.512]` `logPosition=5280|timestamp=1737306921540|ackId=2|relevantId=-1|serviceId=0`. ackId counts the CM<->service handshakes (recover, join replay log, join active log).
12. CatchupPosition (follower -> leader) `[17:16:30.016] node-0` stream 108, channel aeron:udp?endpoint=localhost:9103
   `payload: leadershipTermId=3|logPosition=5280|followerMemberId=0|catchupEndpoint='localhost:9005'` — tells leader: stream the live log to me from 5280 to localhost:9005.
13. Leader's ReplayRequest for catchup `[17:16:30.018] node-1`
   `payload: controlSessionId=190436536|correlationId=107|recordingId=0|position=5280|length=9223372036854775807|replayStreamId=100|fileIoMaxLength=-1|replayToken=-1|replayChannel='aeron:udp?session-id=1115055142|eos=false|linger=0|endpoint=localhost:9005'`
14. ExtendRecordingRequest2 (follower records catchup + live) `[17:16:30.021] node-0`
   `payload: controlSessionId=537541647|correlationId=127|recordingId=0|streamId=100|sourceLocation=REMOTE|autoStop=TRUE|channel='aeron:udp?tags=122,123|control-mode=manual|session-id=1115055142|alias=log-cm|group=true|rejoin=false'`
15. StopReplayRequest `[17:16:30.515] node-1` `payload: controlSessionId=190436536|correlationId=109|replaySessionId=22589891622`; StopCatchup `[17:16:30.516] node-1` stream 108, channel aeron:udp?endpoint=localhost:9003 `payload: leadershipTermId=3|followerMemberId=0`.
16. SessionMessageHeader INGRESS `[17:16:30.917] client-A` stream 101, channel aeron:udp?endpoint=localhost:9102
   `payload: (customerId: 1, correlationId: 6, price: 233) bidsRemaining: 94` (application payload; the client chooses node-1 endpoint localhost:9102).
17. SessionMessageHeader LOG `[17:16:30.918] node-1` stream 100, channel aeron:udp?term-id=0|term-length=2097152|tags=68,67|mtu=1408|term-offset=5280|control-mode=manual|ssc=false|init-term-id=0|alias=log
   `payload: leadershipTermId=3|clusterSessionId=7|timestamp=1737306990918`  (header only: SBE SessionMessageHeader with timestamp; application payload follows in the same log fragment).
18. SessionMessageHeader EGRESS `[17:16:30.313] node-1` stream 102, channel aeron:udp?endpoint=localhost:59330
   `payload: leadershipTermId=3|clusterSessionId=8|timestamp=1737306990295`.
19. Service `onSessionMessage` / `BoundedLogAdapter.onMessage(position: N, templateId:1)`: templateId 1 = SessionMessage; 21 = SessionOpen, 22 = SessionClose, 24 = NewLeadershipTermEvent (these appear on node-0's replay: `position: 96, templateId:24`; `224/352 templateId:21`; `3040/3136 templateId:22`). Log record of a message is 96 bytes; open events 128, closes 96-128.
20. RecoveryPlan and RecordingLog events as plain text trace lines (no wire payload): quoted in A2 and A4.
21. Cluster events with no SBE payload: `Replay - branch1/branch2/isDone`, `ConsensusModuleAgent.onReplayNewLeadershipTermEvent/onReplaySessionOpen/onReplaySessionMessage/onReplaySessionClose`, `Election state change: X -> Y`, `RecordingLog.appendTerm(leadershipTermId: 1, termBaseLogPosition: 2848)`, `RecordingLog.commitLogPosition(leadershipTermId: 1, logPosition: 4064)`.

## C. INSIGHTS

1. Rejoin sequence for a node many terms behind (node-0, local log ends at 1312 in term 0; cluster at term 3, position 6496): a node-0 election runs one CANVASS -> FOLLOWER_LOG_REPLICATION cycle per missing term (3 cycles: terms 0, 1, 2), each fetching only one term's missing tail through its own Archive from the leader's Archive (1312->2848, 2848->4064, 4064->5280). Then FOLLOWER_REPLAY (local replay of 0->5280 to rebuild CM and service state), then FOLLOWER_CATCHUP_INIT/AWAIT/CATCHUP (leader streams from 5280 until the follower reports caught up with flags=1), FOLLOWER_LOG_INIT, FOLLOWER_READY, CLOSED. All timestamps listed in A3-A4. Only the leader answers a CanvassPosition.
2. Time budget: INIT .550 -> CLOSED 30.520 = 1.97 s. Replication phase (3 cycles) .550 -> .976 = 0.43 s; FOLLOWER_REPLAY .976 -> 30.014 = 38 ms; catch-up 30.016 -> 30.519 = 0.50 s (the follower's *service* is the bottleneck: it handles one message each 12 ms because the sample service has a 10 ms delay per message).
3. The node-0 service lags the CM: the service reaches the live head (6976) at 30.647 while the CM finished at 30.520. The cluster cannot be blocked by this because commit quorum is computed from AppendPosition (log durability), not from service processing.
4. Commit quorum with 3 members: in the whole slice, the leader publishes `CommitPosition` equal to the AppendPosition value reported by node-2 (before node-0 is caught up) with node-0 still absent — e.g. 29.341 node-2 AppendPosition 6496 -> 29.343 CommitPosition 6496; node-0 reported only up to 5280 at 29.957 yet CommitPosition 6592 was published at 29.972 after node-2's AppendPosition 6592 (.970). So committing 2 of 3 members (leader + one follower) is sufficient, and the lagging node-0 did not delay commits. After node-0 CLOSED, node-0 and node-2 AppendPositions arrive within 0-3 ms of each other, and CommitPosition is published within 1-3 ms of the first matching one (e.g. 31.836 bid: node-0 and node-2 AppendPosition both at 31.839; CommitPosition at 31.841). A case where node-2 is first: 30.912... (e.g. bid at 30.917: node-2 7072 at .920 same ms as node-0). In the busy case at 31.783 bid: node-0 AppendPosition 7552 at .787, CommitPosition .788, node-2 AppendPosition 7552 only at .788 — here commit followed node-0's AppendPosition, i.e. node-0 completed the quorum (leader's own append + node-0). Likewise 32.736 node-2 7840 first, node-0 .737, commit .738. Therefore whichever follower acks first completes the majority.
5. Cadence: 
   - AppendPosition: sent per follower (node-0, node-2) immediately after each new log append (usually 3-8 ms after the leader's LOG append), and otherwise as an idle heartbeat about every 200 ms (observed gaps: 31.134 -> 31.337 -> 31.537 (203, 200 ms); 32.039 -> 32.239 (200); 32.937 -> 33.137 -> 33.337 (200, 200); 33.886; with a bid, the 200 ms heartbeat counter restarts: e.g. 31.839 -> 32.039).
   - CommitPosition: leader sends to both followers after each AppendPosition that advances commit, and also repeats the unchanged value as heartbeat (e.g. 31.138 7264, 31.338 7264, 31.538 7264 — one pair per follower AppendPosition cycle). Per cycle with 3 members: 2 AppendPositions (node-0 -> node-1, node-2 -> node-1) + 2 CommitPositions (node-1 -> node-0, node-1 -> node-2) = 4 consensus messages every ~200 ms idle.
   - Archive KeepAlive: one ControlResponse per node about every 1.0 s.
   - Clients: bids from both clients every ~0.1-0.7 s, 12 bids in 2.8 s (30.917 -> 33.680).
6. Who sends what to whom: clients -> node-1 only (INGRESS, leader's endpoint localhost:9102); node-1 -> log (stream 100, multicast-style manual-control-mode channel tags=68,67 to both followers' log recordings); followers -> node-1 (AppendPosition, stream 108); node-1 -> followers (CommitPosition, NewLeadershipTerm, StopCatchup); only node-1 sends EGRESS to the clients (stream 102, one per client session: session 7 -> localhost:56020, session 8 -> localhost:59330); follower services show `(mocked)` responses so no duplicate responses reach clients.
7. Per-bid timeline on the leader (typical): client INGRESS t; LOG append t+1-3 ms; follower AppendPosition t+3-8 ms; CommitPosition t+4-9 ms; service apply t+4-10 ms; 10 ms service delay; response/EGRESS t+16-21 ms; client callback t+18-22 ms.
8. Follower catch-up detail: the leader stops the catch-up replay as soon as the follower's AppendPosition carries flags=1 AND its position equals the leader's current one (6976): leader sent StopReplayRequest 1 ms after receiving it and StopCatchup 1 ms after that.
9. Leader's NewLeadershipTerm tells the follower about the whole term chain (next term base 2848, next log position 4064, then current term 3 / base 5280), enabling node-0 to ask for exactly the missing byte ranges.
10. Sessions: after replay node-0 sees exactly 8 historical session ids, but only 7 and 8 remain active; sessions 1-6 all closed with `closeReason: TIMEOUT` when the new leadership term events were applied — i.e. client sessions do not survive a cluster stop/restart without clients reconnecting, and every restart (term) is followed by 2 new sessions.
11. Final state at 33.888: leader node-1, followers node-0 and node-2, leadershipTermId=3, all three at logPosition 8128 (committed 8128), terms 0-3 present in node-0's RecordingLog, clients A and B at bidsRemaining 89, and the trace does not show any further election state change after node-0's CLOSED at 30.520.
