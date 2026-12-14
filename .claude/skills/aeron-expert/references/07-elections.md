# Chapter 07 - Aeron Cluster: Elections, full state machine (verified against official source @1.47.0)

Scope: the `io.aeron.cluster.Election` state machine and everything it drives (`ConsensusModuleAgent`, `ClusterMember`, `LogReplay`, `RecordingReplication`, the JoinLog hand-off to the Clustered Service). All Cluster facts are as of tag **1.47.0**; where master (1.55.0-SNAPSHOT) differs it is marked `[master: ...]` and collected in section 9. Source paths below are relative to `aeron-cluster/src/main/java/io/aeron/cluster/` unless stated.

Provenance tags: `[official: File.java:line @1.47.0]` = read in the code; `[wiki: ...]` = official wiki; `[derived]` = arithmetic/inference from official facts (shown); `[master: ...]` = master (1.55.0-SNAPSHOT) behaviour. The unofficial-site worked examples (positions A/B/C/D) are kept as illustrations and are consistent with the code paths described here.

Abbreviations: **CM** = Consensus Module; **NLT** = `NewLeadershipTerm` message; **NLTE** = `NewLeadershipTermEvent` Log message; **LLTI** = `logLeadershipTermId`; **LTI** = `leadershipTermId`; **CTI** = `candidateTermId`.

---

## 1. What an Election is (concepts)

**What this is:** An Election is a state machine object (`Election`, 18 states) that a CM creates when it starts and whenever it loses its place in the cluster. It is more than choosing a leader: it chooses a leader that holds every Committed entry AND it brings at least a majority of members to the leader's Log position before the Ingress is opened.

- **Why recovery of a majority is part of it:** when the leader opens the Ingress and starts appending to the Log it needs a majority already in step so that consensus on new messages is possible immediately. The Election therefore "coordinates the recovery of at least a majority of the members, before completing. Only then can the Ingress be opened." [site: elections] Code evidence: LEADER_LOG_REPLICATION waits for `quorumPosition >= appendPosition`, LEADER_READY waits for voters/quorum to reach the leader's `logPosition`, and `connectIngress()` is called only in `electionComplete` [official: Election.java:760-770, 822-840; ConsensusModuleAgent.java:1826-1861 @1.47.0].
- **Raft constraint:** elections compare log term then byte position to protect entries that have reached a quorum. Archive recording progress and physical disk synchronization are distinct (see chapter 04).
- **Leadership term:** a term established when a leader is elected or another member accepts its leadership. Nomination raises and persists `candidateTermId`; a failed ballot can consume that candidate term without establishing a leadership term. Election messages such as RequestVote and NewLeadershipTerm carry term information. Other consensus-stream messages, including BackupQuery and HeartbeatRequest, serve different roles and can omit it. [official: Election.java:447–453,680–726; cluster schema @1.47.0]
- **Where Elections fit:** at start the CM loads its latest snapshot (if any; `logPosition` = snapshot position, else 0), builds a `RecoveryPlan`, then creates an `Election(isNodeStartup=true, ...)` [official: ConsensusModuleAgent.java:290-327]. If the other members are at the same stage a real election takes place; if the member is behind a running cluster, the leader answers its `CanvassPosition` with a `NewLeadershipTerm` that tells it how to rejoin as a follower (replication of old terms, replay, catchup).
- **During replay no Egress is connected**, so replayed (old) messages never produce duplicate responses: the JoinLog used for replay always carries `role=FOLLOWER` and `isStartup=true` [official: LogReplay.java:73-80 @1.47.0] and the service only connects egress for `Role.LEADER` with `!isStartup` [official: service/ClusteredServiceAgent.java:802-870 @1.47.0].

### 1.1 Election implementation (agent/object relationship)

- `ConsensusModuleAgent` owns at most one `Election` (`election` field; `enterElection` throws `IllegalStateException("election in progress")` if one exists). In `doWork`: after polling the consensus channel (`consensusAdapter.poll()`), `if (null != election) election.doWork(nowNs) else consensusWork(...)` - i.e. **while an Election exists, normal leader/follower work (ingress, timers, log polling, commit-position publication) is suspended**; the Election does its own log polling (replay/catchup) [official: ConsensusModuleAgent.java:342-385].
- Consensus messages (CanvassPosition, RequestVote, Vote, NewLeadershipTerm, AppendPosition, CommitPosition) are dispatched to the Election if present; `CatchupPosition`, `StopCatchup`, `TerminationPosition/Ack` are always handled by the agent (a leader that is not in an Election must serve catch-up requests).
- Any exception thrown by the Election (or by the agent while an Election exists) is caught in `doWork`: `election.handleError(nowNs, ex)` increments the error counter, sets `logPosition = commitPositionCounter`, and moves the Election to **INIT** (`AgentTerminationException`/`InterruptedException` are rethrown) [official: Election.java:252-262; ConsensusModuleAgent.java:370-386 @1.47.0]. Archive error responses received while an Election exists also go to `handleError` [official: ConsensusModuleAgent.java:2010-2013].
- On completion the agent calls `electionComplete(nowNs)` and sets `election = null`.
- Every state change goes through `Election.state(newState, nowNs, reason)`: it (a) clears `isExtendedCanvass` when leaving CANVASS, (b) applies the role/side effects of the new state (section 3.2), (c) writes the new ordinal to the **election-state counter**, (d) sets `timeOfLastStateChangeNs = now`, (e) resets `timeOfLastUpdateNs` and `timeOfLastCommitPositionUpdateNs` to "one day ago" so interval-driven publications (CanvassPosition, NewLeadershipTerm, CommitPosition) fire on the first cycle in every state [official: Election.java:1275-1311 @1.47.0]. A state change to the same state is a no-op (so the 1 s FOLLOWER_BALLOT timer is not restarted by a repeated positive vote).
- Counters: "Cluster election state" (type id **207**, value = state ordinal, `ElectionState.get(counter)` returns CLOSED if the counter is closed) and "Cluster election count" (type id **238**, incremented in the Election constructor) [official: aeron-client AeronCounters.java:293,487; ConsensusModule.java:1796-1805; Election.java:104-105].

### 1.2 Election triggers (all sources)

An Election is created when the CM **starts** (`isNodeStartup=true`) and from `enterElection(isLogEndOfStream, reason)` (`isNodeStartup=false`) in these places [official: ConsensusModuleAgent.java:920-1070, 1995-2030, 2300-2345, 2380-2396, 3220-3262 @1.47.0]:

| # | Trigger | Where / reason string |
|---|---|---|
| 1 | Unexpected `RequestVote` with `candidateTermId > leadershipTermId` while no Election | `onRequestVote` -> "unexpected vote request" |
| 2 | `NewLeadershipTerm` with `leadershipTermId > this.leadershipTermId` while no Election (follower or any role) | `onNewLeadershipTerm` -> "unexpected new leadership term event" |
| 3 | `CommitPosition` with `leadershipTermId > this.leadershipTermId` while no Election | `onCommitPosition` -> "unexpected commit position from new leader" |
| 4 | Archive `RecordingSignalEvent` STOP for the Log recording while `State.ACTIVE` and no Election | "log recording stopped: eos=<bool>" (`isEos` derived from `logAdapter.isLogEndOfStreamAt(position)`) |
| 5 | **Leader** has no active quorum: `!ClusterMember.hasActiveQuorum(activeMembers, now, leaderHeartbeatTimeoutNs)` (state ACTIVE) | "inactive follower quorum" |
| 6 | **Follower** (ACTIVE or SUSPENDED): `now >= timeOfLastLogUpdateNs + leaderHeartbeatTimeoutNs` and `terminationPosition == NULL_POSITION` | "leader heartbeat timeout" (`timeOfLastLogUpdateNs` is refreshed by the leader's NewLeadershipTerm and CommitPosition) |
| 7 | **Follower's Log image closed** (`logAdapter.poll` returned 0 and `isImageClosed()`) | "log disconnected from leader: eos=<bool>" (EOS=true means the leader closed the stream cleanly) |

`enterElection` also: sets role FOLLOWER; records the error counter with `ClusterEvent(reason)`; builds the Election with `leadershipTermId = agent LTI`, `termBaseLogPosition` from the recording log entry of that term (or `recoveryPlan.lastTermBaseLogPosition`), `logPosition = commit-pos counter`, `appendPosition = appendPosition counter` (or `max(recoveryPlan.appendedLogPosition, logRecordingStopPosition)` if the recording is gone), and `gracefulClosedLeaderId = isLogEndOfStream ? leaderMember.id() : NULL_VALUE`; then calls `election.doWork` once [official: ConsensusModuleAgent.java:3220-3262].

**Correction (site):** the site lists "leader hasn't received AppendPosition from enough followers in 10 s" and "follower hasn't received CommitPosition in 10 s". Both are right in effect, but the exact timers are `timeOfLastAppendPositionNs` per member (leader; the leader itself always counts) and `timeOfLastLogUpdateNs` (follower; refreshed by NewLeadershipTerm and CommitPosition) - and the 10 s *is* the property `aeron.cluster.leader.heartbeat.timeout` [official: ClusterMember.java:837-852; ConsensusModule.java:678-684].

### 1.3 Gracefully closed leader (`gracefulClosedLeaderId`)

If the Election was created because the follower's Log image ended with **end-of-stream** (trigger 4 or 7 with `isEos`), the leader is known to have shut down cleanly. Its id is stored as `gracefulClosedLeaderId` and:
- it is **excluded from the unanimity counts** (`isUnanimousCandidate`, `isUnanimousLeader`) but still counts toward quorum thresholds, so the remaining members need not wait for a leader that told them it is gone;
- it is cleared (set to `NULL_VALUE`) as soon as that member sends a CanvassPosition or NewLeadershipTerm (it is back) [official: Election.java:279-295, 397-425 @1.47.0].

### 1.4 Passive members and appointed leader

- A **passive member** (this member is not in `clusterMembers` of the active set; `isPassiveMember()`) ignores RequestVote (no voting) and never becomes a candidate in CANVASS [official: Election.java:325-335, 648-662 @1.47.0]. `[master: the passive-member checks were removed from Election; see section 9]`.
- **Appointed leader** `aeron.cluster.appointed.leader.id` (default -1 = none): in CANVASS a member whose id differs from the appointed id returns early and never nominates itself, so only the appointed member can become a candidate [official: Election.java:648-662; ConsensusModule.java:418-425].

## 2. Timeouts, intervals and properties

[official: Election.java:647–680 and state(); ConsensusModule.Configuration @1.47.0] On startup the extended deadline is measured from CANVASS entry and stays in effect until the election first leaves CANVASS. Subsequent canvasses use the last leader-update time plus the leader heartbeat timeout. Unanimity can proceed before either deadline. Heartbeat-based waits for catch-up initiation, arrival, log join and final position notification use the configured leader heartbeat timeout.

| Name / property | Value | Where used | Source |
|---|---|---|---|
| `aeron.cluster.election.status.interval` | 100 ms | CANVASS and NOMINATE status broadcasts | Election.canvass / nominate |
| Election timeout `aeron.cluster.election.timeout` | **1 second** | CANDIDATE_BALLOT (wait for unanimous, then check quorum), FOLLOWER_BALLOT (wait for NewLeadershipTerm); also base for nomination deadline | canvass, candidate-ballot, follower-ballot |
| Nomination deadline | random, **up to half the election timeout = up to 500 ms** | set in CANVASS, waited out in NOMINATE | canvass, nominate |
| Startup canvass timeout `aeron.cluster.startup.canvass.timeout` | **60 seconds** since entering CANVASS | *first* CANVASS after startup: time before a quorum (not all heard-from) candidate may proceed | canvass |
| Leader heartbeat timeout `aeron.cluster.leader.heartbeat.timeout` | **10 seconds** (`leaderHeartbeatTimeoutNs`) | all other CANVASS times: 10 s since the last NewLeadershipTerm or CommitPosition from the leader; also `replicationDeadlineNs` reset in FOLLOWER_LOG_REPLICATION; the inactive-quorum and leader-heartbeat triggers above | canvass, message-handling, elections |
| `aeron.cluster.leader.heartbeat.interval` | 200 ms | Leader new-term and commit retransmission and follower position heartbeats | Election and ConsensusModuleAgent |
| LEADER_READY quorum wait | 10 s by default | After the deadline a quorum at the required position suffices. The earlier check considers members with recorded ballots. | Election.leaderReady |
| Catchup live join | min(term length / 4, 32 MiB) | Compare the image position with max(catchup join, catchup commit) | ConsensusModuleAgent |
| `replayChannel` (ConsensusModule) | default **`aeron:ipc`** | LEADER_REPLAY / FOLLOWER_REPLAY | leader-replay |
| `replayStreamId` (ConsensusModule) | default **103** | LEADER_REPLAY / FOLLOWER_REPLAY | leader-replay |
| `logStreamId` | **100** | the live Log stream (LEADER_INIT, also replay of Log in replication example `replayStreamId=100`) | leader-init, state-machine |
| Archive control request stream in example | `srcControlStreamId=10` | ReplicateRequest2 example | state-machine |
| `protocolVersion` in example CanvassPosition | 65536 | example only | state-machine |

---

## 3. State inventory and the state machine

**What this is:** The Election is one state machine with 18 states (including CLOSED). Cluster roles during the Election: Follower, Candidate, Leader (the diagram key). [src: elections/state-machine]

States (names as in the diagram, CamelCase, vs. constants, UPPER_SNAKE): Init (INIT), Canvass (CANVASS), Nominate (NOMINATE), CandidateBallot (CANDIDATE_BALLOT), FollowerBallot (FOLLOWER_BALLOT), LeaderLogReplication (LEADER_LOG_REPLICATION), LeaderReplay (LEADER_REPLAY), LeaderInit (LEADER_INIT), LeaderReady (LEADER_READY), FollowerLogReplication (FOLLOWER_LOG_REPLICATION), FollowerReplay (FOLLOWER_REPLAY), FollowerCatchupInit (FOLLOWER_CATCHUP_INIT), FollowerCatchupAwait (FOLLOWER_CATCHUP_AWAIT), FollowerCatchup (FOLLOWER_CATCHUP), FollowerLogInit (FOLLOWER_LOG_INIT), FollowerLogAwait (FOLLOWER_LOG_AWAIT), FollowerReady (FOLLOWER_READY), Closed (CLOSED).

### Election counter values

[official: ElectionState.java:30–123 @1.47.0]

| Code | ElectionState |
|---:|---|
| 0 | INIT |
| 1 | CANVASS |
| 2 | NOMINATE |
| 3 | CANDIDATE_BALLOT |
| 4 | FOLLOWER_BALLOT |
| 5 | LEADER_LOG_REPLICATION |
| 6 | LEADER_REPLAY |
| 7 | LEADER_INIT |
| 8 | LEADER_READY |
| 9 | FOLLOWER_LOG_REPLICATION |
| 10 | FOLLOWER_REPLAY |
| 11 | FOLLOWER_CATCHUP_INIT |
| 12 | FOLLOWER_CATCHUP_AWAIT |
| 13 | FOLLOWER_CATCHUP |
| 14 | FOLLOWER_LOG_INIT |
| 15 | FOLLOWER_LOG_AWAIT |
| 16 | FOLLOWER_READY |
| 17 | CLOSED |

### 3.1 Overall shape
- **Canvass column** (left-most) = the happy path for a leader. **FollowerBallot column** = the happy path for a follower. **FollowerLogReplication column** = the states for Archive Replication and Catchup (back-filling missing Log entries). Each state in the diagram is clickable to its page. [src: elections/state-machine]
- Leader path: `INIT -> CANVASS -> NOMINATE -> CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION -> LEADER_REPLAY -> LEADER_INIT -> LEADER_READY -> CLOSED`. (single-node: `INIT -> LEADER_LOG_REPLICATION` directly)
- Follower happy path: `INIT -> CANVASS -> (NOMINATE ->) FOLLOWER_BALLOT -> FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT -> FOLLOWER_LOG_AWAIT -> FOLLOWER_READY -> CLOSED`.
- Follower needing old terms: `... -> FOLLOWER_LOG_REPLICATION -> CANVASS (repeat per term) -> ... -> FOLLOWER_REPLAY`.
- Follower needing current-term catchup: `... FOLLOWER_REPLAY -> FOLLOWER_CATCHUP_INIT -> FOLLOWER_CATCHUP_AWAIT -> FOLLOWER_CATCHUP -> FOLLOWER_LOG_INIT -> FOLLOWER_READY -> CLOSED` (log subscription already exists so LOG_INIT skips LOG_AWAIT).

### 3.2 ASCII rebuild of the printable state machine (DERIVED from the node + edge labels)
```
                         (FOLLOWER column)                              (LEADER column)

  Init --multi node--> Canvass --(become) candidate--> Nominate --election timeout/deadline--> CandidateBallot --become leader--> LeaderLogReplication
   |                    ^  |  ^                          |                |                                                       |
   |single node         |  |  |[on NewLeadershipTerm     |[on RequestVote  |timeout (election timeout) -> Canvass                 v
   +-------------------------------------------------> LeaderLogReplication   |  for a different logLeadershipTermId]            LeaderReplay
                        |  |                              | and voted for them]                                                    |
                        |  +--[on RequestVote & voted]--> FollowerBallot <---+                                                       v
                        |                                    | timeout -> Canvass                                                 LeaderInit
                        |   [on NewLeadershipTerm,           | [on NewLeadershipTerm, needs to replicate old term]                  |
                        |    needs to replicate old term]    v                                                                       v
                        +<---- done ---- FollowerLogReplication                                                                 LeaderReady
                                                                                                                                   | election done / connect ingress
          [on NewLeadershipTerm, no Log to replicate]                                                                              v
   FollowerBallot/Canvass/CandidateBallot ----------------> FollowerReplay                                                       Closed
                                              | need to catch up in current leadership term      | current leadership term not started yet
                                              v                                                  v
                                        FollowerCatchupInit -> FollowerCatchupAwait -> FollowerCatchup --done--> FollowerLogInit
                                                                                                                 | already exists ("created Log Subscription" edge = not exists)
                                                                                                                 |-- already exists --> FollowerReady --election done/connect ingress--> Closed
                                                                                                                 |-- (create sub) ----> FollowerLogAwait --> FollowerReady
```
The ASCII is a convenience; the authoritative content is tables 3.3 and 5. Role colours (key): Follower, Leader, Candidate.

### 3.3 Printable state machine rebuilt as a table (node text paired with node)
The flattened SVG text lists, for the leader-side nodes, the description *before* the node name (so descriptions appear shifted by one node in the raw text). I pair them using the individual state pages. (DERIVED)

| State | Diagram description text | Role during state |
|---|---|---|
| Init | "clear the decks" | Follower (INIT moves to FOLLOWER role) |
| Canvass | "exchange AppendPositions, decide if candidate" | Follower |
| Nominate | "wait for random nomination deadline" | Follower until deadline; Candidate role set on expiry |
| CandidateBallot | "request votes, await votes, check if won" | Candidate |
| FollowerBallot | "follower awaits election result" | Follower |
| LeaderLogReplication | "await AppendPosition quorum" | Leader |
| LeaderReplay | "replay and process Log to AppendPosition" | Leader |
| LeaderInit | "start recording live Log and subscribe to it" | Leader |
| LeaderReady | "wait for followers to catch up" | Leader |
| FollowerLogReplication | "replicate missing entries from old leadership term" | Follower |
| FollowerReplay | "replay and process Log to AppendPosition" | Follower |
| FollowerCatchupInit | "request catchup from start of leadership term" | Follower |
| FollowerCatchupAwait | "wait for leader to connect, then record and join Log" | Follower |
| FollowerCatchup | "process catchup messages, merge to live Log when near" | Follower |
| FollowerLogInit | "ensure Log Subscription exists with live endpoint" | Follower |
| FollowerLogAwait | "wait for leader to connect, then record and join Log" | Follower |
| FollowerReady | edges "election done" / "connect ingress" | Follower |
| Closed | (none) | - |

Edge labels in the diagram (verbatim): `multi node`, `single node`, `election timeout`, `become candidate`, `possible candidate`, `become leader`, `need to catch up in current leadership term`, `current leadership term not started yet`, `already exists`, `timeout`, `done`, `[on RequestVote and voted for them]`, `[on NewLeadershipTerm, needs to replicate an old leadership term]`, `[on NewLeadershipTerm for a different logLeadershipTermId]`, `[on NewLeadershipTerm, no Log to replicate]`, `created Log Subscription`, `election done`, `connect ingress`. The page does not label which edge each text belongs to; mapping in section 5 is DERIVED from state pages. The page-order mapping: "multi node"/"single node" = INIT exits; "possible candidate"/"become candidate" = CANVASS->NOMINATE; "election timeout" = timeouts back to CANVASS (CANDIDATE_BALLOT, FOLLOWER_BALLOT) and nomination expiry; "become leader" = CANDIDATE_BALLOT->LEADER_LOG_REPLICATION; "need to catch up in current leadership term" = FOLLOWER_REPLAY->FOLLOWER_CATCHUP_INIT; "current leadership term not started yet" = FOLLOWER_REPLAY->FOLLOWER_LOG_INIT; "already exists" = FOLLOWER_LOG_INIT->FOLLOWER_READY; "created Log Subscription" = FOLLOWER_LOG_INIT->FOLLOWER_LOG_AWAIT. (DERIVED)

---

## 4. Voting rules (how a leader is chosen)

**What this is:** the rules in CANVASS, NOMINATE, CANDIDATE_BALLOT and onRequestVote that decide who becomes leader. They implement Raft's election restriction. [src: canvass, nominate, candidate-ballot, message-handling]

### 4.1 Eligibility to be a candidate (CANVASS)
- Each member records every other member's `logLeadershipTermId` and `logPosition` from received CanvassPositions in its `ClusterMember` objects.
- An immediate nomination must compare favorably with each participating member under the unanimity rule. After the deadline, the quorum check counts known member logs that are at most as recent as the candidate’s. A member with a newer log may later vote against it. [official: ClusterMember.java:1145–1189 @1.47.0]
- **Unanimous candidate**: every member except the gracefully closed leader has supplied a non-null log position and the candidate’s (log leadership term, position) is at least as recent. The number compared must meet the quorum threshold. It can nominate immediately.
- **Quorum candidate**: at least a quorum of members with known positions have logs no more recent than the candidate’s. Unknown members do not contribute. After the applicable deadline this candidate can nominate. An appointed leader setting can exclude other members.
- A candidate sets a **random nomination deadline up to half the election timeout (1 s => up to 500 ms)** (`aeron.cluster.election.timeout`) and moves to NOMINATE at once. [src: canvass]

### 4.2 candidateTermId lifecycle
- Stored in **`node-state.dat`** on each member. Each member tracks the highest value seen across the cluster so it can propose next-highest. [src: nominate]
- **INIT:** reads the persisted candidate term and chooses the maximum of that term and the current leadership term. INIT does not write the result back. The candidate persists a raised term when nominating.
- **NOMINATE on deadline expiry:** `candidateTermId` = highest candidateTermId seen **+ 1**; written to node-state.dat **with the current logPosition (position where the next term will start) and the current time as timestamp**. [src: nominate]
- **onRequestVote:** a member that grants a positive vote also **updates the candidateTermId in node-state.dat** with the message's value. [src: message-handling, nominate]
- On winning (CANDIDATE_BALLOT): `leadershipTermId = candidateTermId`. [src: candidate-ballot]
- A failed ballot consumes a candidate term. A leadership term is established when a candidate wins or a member accepts a leader.

### 4.3 What makes a vote granted (onRequestVote decision list, in order)
1. `msg.candidateTermId <= own candidateTermId` -> **negative Vote**.
2. If the candidate term is new but the voter has a more recent log, persist the higher candidate term, vote against it and, if the voter is already the leader, publish NewLeadershipTerm to the candidate.
3. else, if current state is **CANVASS, NOMINATE, CANDIDATE_BALLOT or FOLLOWER_BALLOT**: update node-state.dat candidateTermId, send **positive Vote**, move to **FOLLOWER_BALLOT**.
4. The positive reply can be sent in CANVASS, NOMINATE, CANDIDATE_BALLOT or FOLLOWER_BALLOT. Negative replies for a stale candidate term or a less recent log can occur in other states. INIT, a passive member, and a vote request from self are ignored. [official: Election.java:332–365 @1.47.0]

Votes are one-per-leadershipTerm (candidateTermId). A Vote can be FOR or AGAINST (veto/negative). [src: candidate-ballot]

### 4.4 Counting votes (CANDIDATE_BALLOT)
- Votes recorded in the **ClusterMember of the sender** by onVote, only if (a) the receiver is in CANDIDATE_BALLOT, (b) `msg.candidateTermId` equals own, and (c) `msg.candidateMemberId` is this member. Both positive and negative are recorded. [src: message-handling]
- When every member except the gracefully closed leader has voted TRUE in this term, and those votes meet quorum, the candidate wins immediately.
- At the ballot deadline, a quorum of matching-term TRUE votes wins if there is no matching-term FALSE vote. A missing vote is not a veto.
- 3-node example: candidate votes for itself and needs one more vote. [src: state-machine]
- Won: `leadershipTermId = candidateTermId` -> LEADER_LOG_REPLICATION. Not won by timeout -> CANVASS. A NewLeadershipTerm from another winner -> follower path (FOLLOWER_LOG_REPLICATION or FOLLOWER_REPLAY). [src: candidate-ballot]

### 4.5 Startup vs standard elections (DERIVED comparison from the pages)

| Aspect | Startup (whole cluster starting / `isStartup=TRUE`) | Standard (election while running) |
|---|---|---|
| CANVASS quorum-candidate timeout | 60 s since entering CANVASS (`aeron.cluster.startup.canvass.timeout`) | 10 s since last NewLeadershipTerm/CommitPosition (`aeron.cluster.leader.heartbeat.timeout`) |
| LEADER_READY client sessions | all sessions marked closing with TIMEOUT reason, not reconnected (clients may be long gone) | sessions OPEN before the Election are reconnected, flagged NewLeaderEvent pending; clients reconnect to new leader |
| JoinLog `isStartup` | TRUE | FALSE -> after joining, Clustered Service creates Egress Publications for each client session (LEADER_INIT) |
| Trigger | member start | the 5 triggers in 1.2 |
| Followers' `NewLeadershipTerm.isStartup` in the example | - | FALSE |

### 4.6 Split votes and single node
- A split ballot can return the election to CANVASS. A later nomination can raise the candidate term again without an intervening leader.
- The random nomination deadline reduces the chance of several candidates proceeding at once (Raft). [src: nominate]
- A one-member cluster bypasses CANVASS and voting and enters LEADER_LOG_REPLICATION through the explicit single-member path. Its quorum is one.

---

## 5. State-by-state reference

For each state: entry, entry actions, per-duty-cycle work, transitions (with guard and governing timeout/property), messages sent/received, publications/subscriptions/counters touched.

### 5.1 INIT

[official: Election.java:607–646 @1.47.0] The first INIT on node startup skips `prepareForNewLeadership`. On later entries INIT first stops log replication and catch-up, runs that preparation, resets the log session id, stops replay and closes the log subscription. Preparation closes ingress/log resources, clears or disconnects sessions, restores uncommitted state and waits for the old recording-position counter to disappear. Entry to CANVASS resets member positions and role. Single-member elections bypass voting.
Title: *clear any old state, disconnect everything, and prepare for a new Election.* [src: init]
- **Entry:** member start, or something triggers a new Election while running (cleanup needed), or **an error during an Election** (`handleError()` returns it to INIT). [src: init, message-handling]
- **Entry actions** (`Election.init()` [L607](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L607); "some or all"):
  - move to the **FOLLOWER** cluster role
  - close the **Ingress Subscription**
  - remove the **Catchup / Live Log destinations** from the Log Subscription
  - if the `LogAdapter` has an Image, close it
  - if the `LogPublisher` has a Publication, close it
  - switch the **Cluster Control Toggle to INACTIVE** (so it can't be asked to do e.g. SNAPSHOT)
  - stop the **Archive recording the Log**
  - create a **new RecoveryPlan**
  - close any cluster sessions
  - if it was in FOLLOWER_LOG_REPLICATION, stop replicating the Log from the leader
  - if it was leader and its Archive was replaying to a catchup session on a follower, tell the Archive to stop that replay
  - if a `LogReplay` was in progress (replaying its own Log to itself), stop it
  - then set `candidateTermId = max(leadershipTermId, node-state.dat candidateTermId)`.
- The example narrative (state-machine page) summarises: closes the Ingress and any Egress connections; stops any Catchup or Replication; moves to CANVASS (multi node) or LEADER_LOG_REPLICATION (single node).
- **Transitions:** multi node -> **CANVASS**; single node -> **LEADER_LOG_REPLICATION**.
- **Messages:** none sent. Messages `AppendPosition`, `CommitPosition` are **ignored** while in INIT. [src: message-handling]

### 5.2 CANVASS
Title: *exchange append positions with other members, then assess whether this member is eligible to become a candidate.* [src: canvass]
- **Entry:** from INIT (multi node), or from another state that needs to restart the Election (FOLLOWER_BALLOT timeout, CANDIDATE_BALLOT timeout, FOLLOWER_LOG_REPLICATION done, mismatched NewLeadershipTerm).
- **Per duty cycle:** publish **CanvassPosition every 100 ms** to all other members; tells them the member is online, is in CANVASS, and its Log Recording's last entry. Fields: `logPosition` (append position of last entry), `logLeadershipTermId` (term of last entry), `leadershipTermId` (sender's current term - "isn't actually used - what matters is the state on disk"; but in replication example it is set to the leader's term 2 while log is behind), `followerMemberId`, `protocolVersion` (65536 in example). Evaluate candidacy (4.1).
- **Received:** `CanvassPosition` (records sender positions; leader replies NewLeadershipTerm if sender log term < leader term), `RequestVote` (may vote -> FOLLOWER_BALLOT), `NewLeadershipTerm` (processed in CANVASS).
- **Scenario 1 (whole cluster starts):** members wait for each other, exchanging CanvassPositions, building a picture of append positions; each evaluates candidacy.
- **Scenario 2 (one member restarts into a running cluster):** the member doesn't know others are running; sends CanvassPosition; the **leader replies with a NewLeadershipTerm** (leader's `leadershipTermId`, current `logPosition`); handling is in onNewLeadershipTerm (5.x / section 7).
- **Exit routes (4):**
  1. Decided it is a candidate -> **NOMINATE** (nomination deadline already set).
  2. Received a **RequestVote** and voted for the sender -> **FOLLOWER_BALLOT**.
  3. Received a **general** NewLeadershipTerm (sent to all) whose `logLeadershipTermId` doesn't match its own -> back to **CANVASS**; it sends another CanvassPosition and the leader replies **directly** with a matching NewLeadershipTerm.
  4. Received a **direct** NewLeadershipTerm for this member -> **FOLLOWER_LOG_REPLICATION** or **FOLLOWER_REPLAY**.
- A NewLeadershipTerm with a different log leadership term returns the accepted paths to CANVASS so that peers exchange positions in the applicable term.
- Also: follower-log-replication page says entry to FOLLOWER_LOG_REPLICATION is possible from CANVASS, FOLLOWER_BALLOT or CANDIDATE_BALLOT.

### 5.3 NOMINATE
Title: *wait for nomination deadline to expire. If expiry is reached, this member becomes a candidate - calculates candidateTermId, clears voting records, moves to CANDIDATE_BALLOT. If another candidate gets there first, moves to FOLLOWER_BALLOT.* [src: nominate]
- **Entry:** from CANVASS after setting a random deadline (<= 500 ms).
- **Per duty cycle:** keep publishing **CanvassPosition every 100 ms** (others may be starting up).
- **On deadline expiry:** (a) `candidateTermId` = highest seen + 1; (b) store it in `node-state.dat` with current logPosition (where the next term will start) and current time; (c) clear voting records for other members and record a vote for itself for that candidateTermId; (d) move to **CANDIDATE role**; (e) go to **CANDIDATE_BALLOT** (which sends RequestVote).
- A qualifying RequestVote can end NOMINATE before the deadline and enter FOLLOWER_BALLOT. NewLeadershipTerm is acted on from CANVASS or a matching-term ballot, so it does not move NOMINATE to another state.
- **Exits:** CANDIDATE_BALLOT, FOLLOWER_BALLOT.

### 5.4 CANDIDATE_BALLOT

[official: Election.java:709–740; ClusterMember.java:981–1064 @1.47.0] The candidate marks its own ballot sent and votes for itself. Each duty cycle before a win or timeout offers RequestVote to unsent members. Failed offers are retried. Unanimity requires all members except a gracefully closed leader to have voted TRUE in this term and at least a quorum of TRUE votes. Quorum voting counts only matching-term TRUE votes and fails if any matching vote is FALSE.
Title: *candidate requests votes and waits for them, moves to LEADER_LOG_REPLICATION if won, otherwise back to CANVASS.* [src: candidate-ballot]
- **Entry:** from NOMINATE (deadline expired).
- During the ballot, offer RequestVote with the local log term (−1 when empty), append position (0 when empty), candidate term, candidate member id and consensus protocol version.
- **Per duty cycle:** check `isUnanimousLeader`; at election timeout (1 s) check `isQuorumLeader`.
- **Received:** `Vote` (onVote, recorded in sender's ClusterMember), `NewLeadershipTerm` (same term), `RequestVote` from others (can still be positive-voted per onRequestVote rule 3 if their candidateTermId is higher and log not less recent), `CanvassPosition` (recorded).
- **Exits:** won -> **LEADER_LOG_REPLICATION** (sets `leadershipTermId = candidateTermId`); NewLeadershipTerm from other winner -> follower (FOLLOWER_LOG_REPLICATION or FOLLOWER_REPLAY; role becomes follower); election timeout without win -> **CANVASS**.

### 5.5 FOLLOWER_BALLOT
Title: *member has voted for a candidate and awaits the result.* [src: follower-ballot]
- **Entry:** in onRequestVote after a positive Vote (from CANVASS, NOMINATE, CANDIDATE_BALLOT, or already FOLLOWER_BALLOT).
- **Per duty cycle:** wait up to the election timeout (**1 s**) for **NewLeadershipTerm** from the new leader.
- **On NewLeadershipTerm before timeout:** check the Log Recording: if it lacks entries up to the start of the new leadership term -> **FOLLOWER_LOG_REPLICATION**; if it contains them -> **FOLLOWER_REPLAY**. (Full logic in onNewLeadershipTerm, section 7.)
- **Timeout** -> **CANVASS**.
- Role: follower. Another RequestVote may also be positively voted in this state (rule 3).

### 5.6 LEADER_LOG_REPLICATION
Title: *wait for enough followers to replicate missing Log entries up to the leader's Log position, so consensus can be achieved at that position.* [src: leader-log-replication]
- **Entry:** after winning CANDIDATE_BALLOT, or directly through the explicit single-member shortcut that persists its raised candidate term. A one-member cluster reaches quorum on its own append position.
- **Entry actions - Log Publication:** move to **LEADER role**; create the **Log Publication**. If the RecoveryPlan has a record of a previous Log, initial position = `appendPosition` (= Log Recording stop position), else 0. If the Log channel is **MDC** (UDP with no `endpoint` parameter), the other members' **Log endpoints are added as destinations** of the Log Publication.
- **Per duty cycle:** compute **quorumPosition** ([ClusterMember L874](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterMember.java#L874): the append position a majority has reached); publish **NewLeadershipTerm every 200 ms** (leader heartbeat interval); publish **CommitPosition** (logPosition = quorumPosition) on change or every 200 ms. The example also says it sends a NewLeadershipTerm to the follower to proclaim its win and publishes CommitPosition periodically for the entire term.
- **Received:** `AppendPosition` from followers (replicating or ready), `CanvassPosition` (records; replies NewLeadershipTerm to lower-term senders; **throws** if sender's logLeadershipTermId > own leadershipTermId - "a new election has been started during the current election"), `RequestVote`.
- **Guard to exit:** `quorumPosition >= leader appendPosition` (majority has a copy of the Log up to the leader's append position) -> **LEADER_REPLAY**. A minority may still be replicating or down; leader moves on regardless.
- Note: nobody has processed the Log yet; members are only ensuring enough have a matching Log Recording. Single-node cluster passes through because the Log Publication needs setting up (its Archive records from it; Clustered Service receives messages from it).
- Vote carries the candidate term, voter log leadership term, voter position, candidate member id, follower member id and the int32 BooleanType vote. [official: cluster schema 111 v12, template 52 @1.47.0]

### 5.7 LEADER_REPLAY
Title: *leader replays any unprocessed entries from the end of its Log to itself, ensuring the whole Log has been processed.* [src: leader-replay]
- **Entry:** from LEADER_LOG_REPLICATION after the leader has prepared the recording and a quorum has reached its append position.
- **Decision on entry:** `logPosition` = snapshot position if loaded else 0; `appendPosition` = end of Log Recording. If `logPosition < appendPosition` replay `[logPosition, appendPosition)`. If equal (no snapshot and no Log, or shutdown after snapshot with no later entries) -> straight to **LEADER_INIT**.
- Log replay mechanics: see section 8.1 (Consensus Module thread, Clustered Service thread, Replay Publication).
- **Per duty cycle (after setup):** publish NewLeadershipTerm "on an interval" (no value on this page; 200 ms elsewhere) and CommitPosition (from quorumPosition) on change or interval. quorumPosition is computed from `ClusterMember.logPosition` values, **not** the commit-pos Counter; leader's already = appendPosition; followers set when they send AppendPosition. A majority already match so quorumPosition = end of leader's Log Recording once followers' AppendPositions arrive.
- **Entry side effect:** reset every `ClusterMember.logPosition` to `NULL_POSITION` and restore the leader’s current position. Later readiness checks use fresh positions for members with recorded ballots or for a quorum after the timeout.
- **Exit:** once the LogAdapter reaches `stopPosition` and the CM is outside SNAPSHOT, close LogReplay, set `logPosition = appendPosition` and enter **LEADER_INIT**. With no replay range, proceed directly. The service can continue consuming behind the CM.

### 5.8 LEADER_INIT
Title: *start recording the Log Publication, ask ClusteredService to Subscribe to it.* [src: leader-init]
- **Entry:** from LEADER_REPLAY (Clustered Service may still be replaying).
- **Actions** (details in 8.2): `joinLogAsLeader` ([ConsensusModuleAgent L1651](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1651)): StartRecordingRequest2 (no existing recording in RecordingLog) or ExtendRecordingRequest2 (existing), Log channel + logStreamId **100** + `logSessionId` + `SourceLocation.LOCAL`; wait for `rec-pos` Counter (label contains logSessionId) -> read-only view = AppendPosition Counter; then wait for services ([L1726](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1726)): send JoinLog (logPosition = appendPosition, maxLogPosition = Long.MAX_VALUE) and wait for ServiceAck.
- **Exit guard:** ServiceAck received -> **LEADER_READY**.

### 5.9 LEADER_READY

[official: Election.java:822–840; ClusterMember.java:923–959 @1.47.0] The leader can finish when members with a non-null ballot vote reach the required log position and term, or after the leader heartbeat timeout if a quorum has done so. It then tries to append NewLeadershipTermEvent. Back pressure keeps it in LEADER_READY for a retry.
Title: *wait for followers to reach the leader's append position, then closes the Election.* [src: leader-ready]
- **Entry:** from LEADER_INIT (leader processed to end of Recording, Log Publication created and being recorded, Clustered Service subscribed).
- **Entry/each-cycle actions:** consensus module "update leader position" ([ConsensusModuleAgent L3066](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L3066)): set leader's `ClusterMember.logPosition = appendPosition` (also refreshes its last-updated timestamp; used for quorumPosition); `commitPosition = min(quorumPosition, appendPosition)`, publish CommitPosition if changed or not sent for **200 ms**; set commit-pos counter = commitPosition; sweep uncommitted entries up to commitPosition (clears temporary Consensus Module state). Publish **NewLeadershipTerm every 200 ms**.
- **Received:** AppendPosition from followers (update ClusterMember). `CommitPosition` with a higher leadershipTermId than expected -> **exception** (new leader detected). `CanvassPosition` with higher logLeadershipTermId -> exception.
- **Exit guard:** members with recorded non-null votes must reach the required term and position. After the leader heartbeat deadline, a quorum at that term and position is sufficient. The leader retries appending NewLeadershipTermEvent under back pressure before closing the election. [official: Election.java:822–840; ClusterMember.java:923–958 @1.47.0]
- **Exit actions:** append **NewLeadershipTermEvent** to the Log (Log message, not the consensus NewLeadershipTerm; so term state is recreated at the right position on replay); notify ConsensusModuleAgent "election is complete" ([L1826](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1826)): prepare client sessions (startup: mark all closing with **TIMEOUT**, don't reconnect; else reconnect sessions that were OPEN, flag NewLeaderEvent pending, sent later in duty cycle [L2840](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2840), clients then reconnect to new leader); Cluster Control Toggle -> **NEUTRAL**; new RecoveryPlan; **connect Ingress** ([L3540](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L3540)); agent sets `election = null`.
- Move to **CLOSED**.

### 5.10 FOLLOWER_LOG_REPLICATION

[official: Election.java:842–903 @1.47.0]

1. logReplication==null: if appendPosition < replicationStopPosition create `agent.newLogReplication(leader.archiveEndpoint(), leader.archiveResponseEndpoint(), leaderRecordingId, replicationStopPosition, now)`, set `replicationDeadlineNs = now+leaderHeartbeatTimeout`; else (already there) `updateRecordingLogForReplication(...)` → CANVASS.
2. Else poll archive events + logReplication.poll; `replicationDone = hasReplicationEnded && hasStopped`; publish AppendPosition(leadershipTermId, replicationPosition) if position advanced, or equal and 200 ms elapsed.
3. On done: if `replicationCommitPosition >= appendPosition` → record, `appendPosition = logReplication.position()`, stopLogReplication, updateRecordingLogForReplication(replicationLeadershipTermId, replicationTermBaseLogPosition, replicationStopPosition) → CANVASS; else if now >= replicationDeadlineNs → TimeoutException("timeout awaiting commit position") → INIT.
4. Deadline refreshed by CommitPosition from leader AND by NewLeadershipTerm from the leader while in this state. RecordingSignal events are fed to logReplication unless INIT.
Title: *use Archive Replication to copy one missing leadership term (in part or whole) from the leader's Archive, then move back to CANVASS.* [src: follower-log-replication]
- **Entry:** from FOLLOWER_BALLOT, CANDIDATE_BALLOT or CANVASS on NewLeadershipTerm where the member is missing entries from before the start of the current leadership term (e.g. it died in an earlier term and the rest ran an Election).
- **Replication bounds:** replicationLeadershipTermId selects the term, replicationStopPosition is the required end of this copy, and replicationTermBaseLogPosition is set when starting at the next term’s base. At that base, a missing nextLogPosition leaves the member waiting for a usable stop. [official: Election.java:448–502 @1.47.0]
- **Action:** replicate from current AppendPosition (end of local Log Recording) to `replicationStopPosition`, **one term at a time**; full mechanics in 8.3.
- **Per duty cycle:** Election sends **AppendPosition** to the leader periodically with the current replication position; watches `replicationCommitPosition` / `replicationDeadlineNs`.
- **Received:** `CommitPosition` from expected leader -> `replicationCommitPosition = logPosition` (if higher) and **`replicationDeadlineNs = now + leaderHeartbeatTimeoutNs (10 s)`**.
- **Exit:** replication done, apparatus torn down -> **CANVASS** (repeat per further term). INIT also stops replication if re-entered.

### 5.11 FOLLOWER_REPLAY
Title: *follower replays any unprocessed entries from the end of its Log to itself.* [src: follower-replay]
- **Entry:** from CANVASS or an eligible ballot if the member reaches the term base and needs no earlier-term copy. Aeron 1.47.0 replays from logPosition through its local append position. A later release line explicitly bounds follower replay by the leader-notified commit position.
- **Behaviour:** identical to LEADER_REPLAY (section 8.1) **except** it does **not** publish NewLeadershipTerm or CommitPosition periodically, and exits differently. In the replication example it replays from position 0 (no snapshot) to `length=4064` over `aeron:ipc`, `replayStreamId=103`, into a temporary subscription (not the Log).
- Messages processed during it: `NewLeadershipTermEvent` Log message (onReplayNewLeadershipTermEvent) - adds new term to recording log, remembers logPosition, sets logLeadershipTermId.
- **Exit:** CM has replayed to end of Log Recording; Clustered Service continues in background; commit-pos Counter = end of Recording. If **`catchupJoinPosition` is set** (leader already appending in the current term) -> **FOLLOWER_CATCHUP_INIT**; else -> **FOLLOWER_LOG_INIT**. Edge labels: "need to catch up in current leadership term" / "current leadership term not started yet".

### 5.12 FOLLOWER_CATCHUP_INIT
Title: *creates its Log Subscription and adds the Catchup endpoint (not the Log endpoint); tells the leader to start Catchup; -> FOLLOWER_CATCHUP_AWAIT.* [src: follower-catchup-init]
- **Entry:** from FOLLOWER_REPLAY when `catchupJoinPosition` set. Log has all entries up to start of current term; CM processed them; Clustered Service may still be processing.
- **Actions:**
  1. Create the **Log Subscription** if absent: an **MDC Subscription with manual control** (no automatic publication connections; no destinations initially).
  2. Add the **Catchup endpoint** as a destination (follower just listens; does not tell the leader). Two destinations will eventually be used: Catchup first, then Log (live) endpoint when nearly caught up (see Cluster Member Endpoints / Replay Merge).
  3. **Resolve** the Catchup endpoint (if configured port 0, resolve the ephemeral port) - example `localhost:9005`.
  4. Send **CatchupPosition** to the leader (resolved Catchup endpoint + log position to catch up from; example logPosition=4064 = start of current term C).
- **Exit:** -> **FOLLOWER_CATCHUP_AWAIT**; subscription has one destination, CatchupPosition sent, no response yet.

### 5.13 FOLLOWER_CATCHUP_AWAIT
Title: *wait for the leader's Archive to connect to the Catchup endpoint, start recording the Log Subscription and ask the Clustered Service to join the Log.* [src: follower-catchup-await]
- **Leader side:** on CatchupPosition the leader asks its Archive to replay the Log Recording to the follower's Catchup endpoint (onCatchupPosition).
- **Follower waits** for the Log Subscription to get an **Image** (the leader's Archive Replay session connected). Verifies the Image starts at the follower's Log position (end of its Log Recording).
- Then `joinLogAsFollower` ([ConsensusModuleAgent L1696](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1696)) - same as LEADER_INIT's: start recording the Log Subscription; wait for the `rec-pos` counter and use it as AppendPosition Counter; send **JoinLog** to Clustered Service and wait for **ServiceAck**.
- **Exit:** -> **FOLLOWER_CATCHUP**. State at exit: leader Archive connected to Catchup endpoint; follower's Archive recording; Clustered Service subscribed.

### 5.14 FOLLOWER_CATCHUP
Title: *catch up to the leader on the Catchup endpoint until the live Log endpoint can be added and merged.* [src: follower-catchup]
- **Entry:** from FOLLOWER_CATCHUP_AWAIT. Catchup messages arrive in the follower's Log log buffer and are processed like live Log messages.
- **Variables:** catchupJoinPosition is derived from the leader’s publication position if it is ahead. catchupCommitPosition is the maximum accepted current-term leader commit position during this catch-up.
- **Each invocation:**
  1. `catchupPoll()` ([L1893](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1893)) up to `catchupCommitPosition`: (a) poll the LogAdapter/Log Subscription up to **min(AppendPosition, catchupCommitPosition)** - polling makes the agent process Log messages (tracks client sessions); (b) send **AppendPosition with `APPEND_POSITION_FLAG_CATCHUP`** to the leader (guard the leader uses for completion); (c) set its **commit-pos Counter** (used as limit by the Clustered Service polling the Log Subscription on its own thread).
  2. Add the live destination when `image.position >= max(catchupJoinPosition, catchupCommitPosition) − min(termLength / 4, 32 MiB)`. The follower adds it locally to its subscription.
  3. Enter FOLLOWER_LOG_INIT when local committed position reaches both catch-up bounds, the catch-up destination is removed, and the Consensus Module is outside SNAPSHOT state.
- **Leader side:** a tracked replay session or a CATCHUP flag identifies a catching-up follower. When its position reaches the leader publication position, stop the Archive replay if present, then offer StopCatchup. Retry offers as needed. [official: ConsensusModuleAgent.trackCatchupCompletion @1.47.0]
- **Exit state:** Catchup endpoint removed; receiving live Log via Log endpoint; leader's Archive Replay stopped.
- `CommitPosition` handling: if same leadershipTermId, follower has catchupJoinPosition, and from expected leader -> `catchupCommitPosition = max(catchupCommitPosition, logPosition)`.
- `NewLeadershipTermEvent` Log messages seen during catchup are processed (onReplayNewLeadershipTermEvent).

### 5.15 FOLLOWER_LOG_INIT
Title: *if the Log Subscription already exists, -> FOLLOWER_READY, otherwise create it, add the Log endpoint as destination, -> FOLLOWER_LOG_AWAIT.* [src: follower-log-init]
- **Entry:** from FOLLOWER_REPLAY (no catchup needed) or FOLLOWER_CATCHUP. Log Recording is in sync with leader; ready to process live Log.
- Logic: subscription exists (catchup was done) -> **FOLLOWER_READY**; else create it, add Log endpoint destination -> **FOLLOWER_LOG_AWAIT**. (Page's Description/On Exit sections only repeat this.) The example: "If it hasn't already created a Log Subscription (as in this example), it creates it."

### 5.16 FOLLOWER_LOG_AWAIT
Title: *wait for the leader to connect to the Log Subscription and get the Clustered Service to start listening to it.* [src: follower-log-await]
- **Entry:** from FOLLOWER_LOG_INIT (after creating subscription + live endpoint).
- Wait for the leader to connect (Image) -> ask ConsensusModuleAgent to join the Log as follower ([L1696](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1696); start recording Log Subscription, rec-pos -> AppendPosition counter, JoinLog + ServiceAck). After joining it **updates its `recording.log` file** -> **FOLLOWER_READY**.

### 5.17 FOLLOWER_READY
Title: *publish AppendPosition to leader, then close the Election.* [src: follower-ready]
- **Entry:** from FOLLOWER_LOG_INIT or FOLLOWER_LOG_AWAIT.
- Offer AppendPosition with flags 0. On success, complete the election, activate the node control toggle, rebuild the RecoveryPlan and connect ingress. Only the leader activates the cluster-wide control toggle.
- **Exit:** CLOSED on a successful AppendPosition offer. Failure to offer before the leader heartbeat timeout causes an election error.

### 5.18 CLOSED
"the end." Moved to for completeness; the Consensus Module discards the Election, so it isn't invoked again; if it were, it would do nothing. [src: closed]

---

## 6. Full transition table

| # | From | To | Guard / trigger | Governing timeout / property | Source |
|---|---|---|---|---|---|
| 1 | (agent start / any trigger) | INIT | member start or one of 5 triggers | - | init, elections |
| 2 | any (on exception) | INIT | `handleError()` after an exception (e.g. truncation in onNewLeadershipTerm, "new election started during current election", new leader detected in LEADER_READY) | - | message-handling |
| 3 | INIT | CANVASS | multi node cluster | - | init |
| 4 | INIT | LEADER_LOG_REPLICATION | single node cluster (skips voting) | - | init |
| 5 | CANVASS | NOMINATE | Unanimity under the recent-log rule, or a quorum of eligible known logs after the deadline. Set random nomination delay. | Startup canvass or leader heartbeat deadline | Election.canvass |
| 6 | CANVASS | FOLLOWER_BALLOT | RequestVote received and voted FOR | - | canvass, message-handling |
| 7 | CANVASS | CANVASS | general NewLeadershipTerm with `logLeadershipTermId` != own | re-sends CanvassPosition (100 ms) | canvass, message-handling |
| 8 | CANVASS | FOLLOWER_LOG_REPLICATION | direct NewLeadershipTerm; `appendPosition < termBaseLogPosition` (missing earlier term entries) | - | canvass, message-handling |
| 9 | CANVASS | FOLLOWER_REPLAY | Accepted NewLeadershipTerm, matching log term, appendPosition ≥ termBaseLogPosition | — | Election.onNewLeadershipTerm |
| 10 | NOMINATE | CANDIDATE_BALLOT | nomination deadline expired (candidateTermId = highest+1 stored in node-state.dat, self-vote recorded, role CANDIDATE) | deadline <= 500 ms | nominate |
| 11 | NOMINATE | FOLLOWER_BALLOT | RequestVote received before deadline and voted FOR | - | nominate, message-handling |
| 12 | CANDIDATE_BALLOT | LEADER_LOG_REPLICATION | Matching-term unanimity (with graceful-leader exception and quorum), or a quorum without a negative vote at the deadline; set leadershipTermId | 1 s default ballot timeout | Election.candidateBallot |
| 13 | CANDIDATE_BALLOT | CANVASS | election timeout without win | 1 s | candidate-ballot |
| 14 | CANDIDATE_BALLOT | FOLLOWER_LOG_REPLICATION / FOLLOWER_REPLAY | NewLeadershipTerm from another member that became leader (same term) | - | candidate-ballot |
| 15 | CANDIDATE_BALLOT | FOLLOWER_BALLOT | (DERIVED) RequestVote with higher candidateTermId and acceptable log -> positive Vote | - | message-handling |
| 16 | FOLLOWER_BALLOT | FOLLOWER_LOG_REPLICATION | NewLeadershipTerm; Log Recording lacks entries up to start of new term | within 1 s | follower-ballot |
| 17 | FOLLOWER_BALLOT | FOLLOWER_REPLAY | NewLeadershipTerm; Log Recording contains entries up to start of new term | within 1 s | follower-ballot |
| 18 | FOLLOWER_BALLOT | CANVASS | timed out waiting for NewLeadershipTerm; or NewLeadershipTerm with mismatched logLeadershipTermId | 1 s | follower-ballot, message-handling |
| 19 | LEADER_LOG_REPLICATION | LEADER_REPLAY | `quorumPosition >= appendPosition` | NewLeadershipTerm/CommitPosition every 200 ms meanwhile | leader-log-replication |
| 20 | LEADER_REPLAY | LEADER_INIT | LogAdapter reaches `stopPosition` and CM is outside SNAPSHOT, or no replay range on entry | - | leader-replay |
| 21 | LEADER_INIT | LEADER_READY | ServiceAck received (Clustered Service subscribed to Log at startPosition) after rec-pos counter exists | - | leader-init |
| 22 | LEADER_READY | CLOSED | All members with non-null ballots reach the term and position, or a quorum reaches them after the heartbeat deadline. Append NewLeadershipTermEvent before completing. | 10 s default quorum wait | Election.leaderReady |
| 23 | FOLLOWER_LOG_REPLICATION | CANVASS | No bytes needed, or replication ended and stopped with a sufficient commit position | Deadline refreshed by expected leader | Election.followerLogReplication |
| 24 | FOLLOWER_REPLAY | FOLLOWER_CATCHUP_INIT | replay done and `catchupJoinPosition` set | - | follower-replay |
| 25 | FOLLOWER_REPLAY | FOLLOWER_LOG_INIT | replay done and `catchupJoinPosition` not set | - | follower-replay |
| 26 | FOLLOWER_CATCHUP_INIT | FOLLOWER_CATCHUP_AWAIT | Log Subscription + Catchup destination created, endpoint resolved, CatchupPosition sent | - | follower-catchup-init |
| 27 | FOLLOWER_CATCHUP_AWAIT | FOLLOWER_CATCHUP | Image connected at follower's log position; recording started; rec-pos counter found; JoinLog ServiceAck | - | follower-catchup-await |
| 28 | FOLLOWER_CATCHUP | FOLLOWER_LOG_INIT | Both catch-up bounds reached, catch-up destination removed, and CM outside SNAPSHOT | Live join bound is min(term length / 4, 32 MiB) | Election.followerCatchup |
| 29 | FOLLOWER_LOG_INIT | FOLLOWER_READY | Log Subscription already exists | - | follower-log-init |
| 30 | FOLLOWER_LOG_INIT | FOLLOWER_LOG_AWAIT | Log Subscription absent: create it + add Log endpoint ("created Log Subscription") | - | follower-log-init |
| 31 | FOLLOWER_LOG_AWAIT | FOLLOWER_READY | leader connected; joined Log as follower; recording.log updated | - | follower-log-await |
| 32 | FOLLOWER_READY | CLOSED | AppendPosition published; election complete; ingress connected | - | follower-ready |

---

## 7. Consensus message handling (message x state matrix)

**What this is:** the Election handlers for each consensus message. Messages arrive on the Consensus channel; the agent forwards them to the Election if one exists. The handling is described per-message because some messages can be received in several states or when not expected. [src: elections/message-handling]

Handlers: `onCanvassPosition` ([Election L279](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L279)), `onRequestVote` ([L325](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L325)), `onVote` ([L368](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L368)), `onNewLeadershipTerm` ([L397](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L397)), `onTruncateLogEntry()` ([L582](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L582)), `handleError()` ([L252](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L252)), `onAppendPosition` ([L511](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L511)), `onCommitPosition` ([L537](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L537)), `onReplayNewLeadershipTermEvent` ([L562](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L562)), `ConsensusModuleAgent.onCatchupPosition` ([L1072](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1072)), `ConsensusModuleAgent.onStopCatchup` ([L1094](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1094)).

### 7.1 Message handling by state

[official: Election.java:275–577 and ConsensusModuleAgent.java:856–1135 @1.47.0]

The agent dispatches election-scoped messages to Election while one exists. Dashes indicate no transition in the named state. The last column describes steady-state agent handling. Catch-up requests and termination remain agent-level.

| Message | INIT | CANVASS | NOMINATE | CAND_BALLOT | FOLL_BALLOT | LEADER_LOG_REPL | LEADER_REPLAY/INIT | LEADER_READY | FOLL_LOG_REPL | FOLL_REPLAY | FOLL_CATCHUP_* | FOLL_LOG_INIT/AWAIT/READY | no election (agent) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| CanvassPosition | ignore | record member (term,pos); clear gracefulClosedLeader if sender; leader reply if msg term < own | same | same | same | same + THROW ClusterEvent if msg term > own | record/reply only | same + THROW | record/reply | record/reply | record/reply | record/reply | LEADER: reply NewLeadershipTerm if msg term <= own (stop its catchup replay first); else ignore |
| RequestVote | ignore (also ignored if passive or self-candidate) | neg if cand<=own; neg(+node-state, +NLT if leader) if own log more recent; else positive -> FOLLOWER_BALLOT | same | same | same (stays) | first two rules apply (negative), no positive | same | same | same | same | same | same | `candidateTermId > leadershipTermId` -> enterElection |
| Vote | ignore | - | - | records (needs candidateTermId==own, candidateMemberId==self) | - | - | - | - | - | - | - | - | ignore |
| NewLeadershipTerm | ignore | handles the matching log-term path below; mismatched logLeadershipTermId -> CANVASS | no-op | processed if leadershipTermId==candidateTermId | processed if ==candidateTermId | refresh nothing (ignored; guard: ignored if leader==self same term) | ignored | ignored | refresh replicationDeadline if from current leader | ignored | ignored | ignored | FOLLOWER+same term+same leader: notifiedCommitPosition=max, timeOfLastLogUpdate; term > own -> enterElection; also timeOfLastLeaderUpdate if term >= own; version check -> unexpectedTermination if incompatible |
| AppendPosition | ignore | if msg term <= own: set follower term/logPosition/timeOfLastAppendPosition; trackCatchupCompletion | same | same | same | same (this is how quorum is built) | same | same | same | same | same | same | LEADER and msg term <= own: same |
| CommitPosition | ignore | (nothing) | - | - | - | - | - | THROW if msg term > own | FOLL_LOG_REPL & from leader: replicationCommitPosition=max; deadline refresh | - | FOLL_CATCHUP & same term & catchupJoinPosition set & from leader: catchupCommitPosition=max | - | FOLLOWER same term same leader -> notifiedCommitPosition; term > own -> enterElection; timeOfLastLeaderUpdate if term >= own |
| NewLeadershipTermEvent (log, replayed) | ignore | - | - | - | - | - | - | - | - | process | process (FOLLOWER_CATCHUP only) | - | agent handles live |
| CatchupPosition | agent | | | | | | | | | | | | LEADER, msg term <= own, follower has no catchup replay session: archive.startReplay(logRecordingId, msg.logPosition, Long.MAX_VALUE, followerCatchupChannel+endpoint/session-id/linger=0/eos=false, logStreamId); stores sessionId+correlationId (ConsensusModuleAgent.java:1072-1092). Note: runs also DURING election because the agent handler is unconditional |
| StopCatchup | agent | | | | | | | | | | | | if msg term == agent leadershipTermId and followerMemberId==self: async remove catchupLogDestination (:1094-1105) |
| TerminationPosition / TerminationAck | agent only; TerminationPosition: FOLLOWER & same term sets terminationPosition and (blocks heartbeat election trigger); TerminationAck: LEADER, same term, logPosition>=terminationPosition (:1107-1135) | | | | | | | | | | | | |
| RecordingSignalEvent | ignored in INIT | passed to logReplication if non-null | | | | | | | log replication progress | | | | STOP for logRecordingId while ACTIVE & no election -> enterElection("log recording stopped", eos flag) |

### 7.2 onCanvassPosition (`CanvassPosition`)
1. Record the other member's `logLeadershipTermId` and `logPosition` in its `ClusterMember`.
2. If current member is **leader** and other's `logLeadershipTermId < current leadershipTermId` -> send **NewLeadershipTerm** to the other member.
3. If other's `logLeadershipTermId > current leadershipTermId` and current member is in **LEADER_LOG_REPLICATION or LEADER_READY** -> **throw exception** (a new election started during the current election). [src: message-handling]

### 7.3 onRequestVote (`RequestVote`) - see 4.3.

### 7.4 onVote (`Vote`) - see 4.4. Recorded only if (CANDIDATE_BALLOT) and (candidateTermId matches) and (candidateMemberId is me). Recorded positive or negative in the sender's ClusterMember.

### 7.5 onNewLeadershipTerm (`NewLeadershipTerm`) - detailed algorithm

[official: Election.java:411–508 @1.47.0] CANVASS or a matching candidate-term ballot can accept a new term from a known leader. A mismatched log term re-enters CANVASS. Otherwise a non-null next term base below this member's append position triggers truncation and a retry from INIT. Set the catch-up join position if the leader is ahead. When the local append position is below the leader’s term base, the follower needs a valid next term. It replicates up to the next term base when still in the earlier term, or through the next term’s known stop if already at its base. Without a usable stop or base in that branch it keeps waiting. An append position at or beyond the leader’s term base takes the replay path.
Processed **only if** the member is (a) in FOLLOWER_BALLOT or CANDIDATE_BALLOT **for the same leadership term** (waiting on the outcome the leader now announces), or (b) in CANVASS (probably just started; message tells it the leader and the current term). [src: message-handling]
1. **Log term:** a directed reply uses the reported follower log term as the basis for the next-term fields. If the received log term differs from this follower’s log term, it returns to CANVASS and advertises its own.
2. **Truncation:** with a matching log term, a non-null next term base below the follower’s append position indicates a conflicting tail. The follower truncates there and throws a ClusterEvent, which returns the election to INIT.
3. **Record values**, most importantly `catchupJoinPosition`: if message `logPosition` (leader) > follower's `appendPosition`, the leader has entries in the *current* term (logLeadershipTermId matches) not on the follower (leader already started appending without it) -> `catchupJoinPosition = logPosition`; used later to check whether Catchup is required and as a test for "nearly caught up".
4. **Replication:** when the follower’s append position is below the leader’s current term base, an absent next term id is an error. Below the next term base, replicate the earlier term’s tail. At the next term base with a known next stop, replicate the next term. In the other cases in this branch, await another NewLeadershipTerm.
5. At or above the current term base the follower enters FOLLOWER_REPLAY.

#### NewLeadershipTerm fields (from examples) [src: state-machine]
`logLeadershipTermId` (echoed from CanvassPosition), `nextLeadershipTermId`, `nextTermBaseLogPosition`, `nextLogPosition` (-1 = not ended / still appending), then current-term fields: `leadershipTermId`, `termBaseLogPosition`, `logPosition` (leader's current position), `leaderRecordingId` (recordingId to replicate), `timestamp`, `leaderMemberId`, `logSessionId`, `appVersion`, `isStartup`. For directed replies, the first block is relative to the reported follower log term; the second is about the current term.

### 7.6 onAppendPosition (`AppendPosition`)
- Assumes only followers send AppendPosition to the new leader. Ignored in INIT.
- If `msg.leadershipTermId <= own leadershipTermId`: record sender's leadershipTermId and appendPosition in ClusterMember; call `consensusModuleAgent.trackCatchupCompletion()`.
- The leader tracks completion when a replay session exists or the CATCHUP flag is set, and the follower log position reaches the publication position. When necessary it stops the replay, then offers StopCatchup carrying the term from the follower report.
- AppendPosition fields: `leadershipTermId`, `logPosition`, `followerMemberId`, `flags` (flags=1 = `APPEND_POSITION_FLAG_CATCHUP` = catchup mode). [src: state-machine, follower-catchup]

### 7.7 onCommitPosition (`CommitPosition`, leader -> followers)
Ignored in INIT.
- **FOLLOWER_CATCHUP:** if same `leadershipTermId`, follower has `catchupJoinPosition`, and message is from the expected leader -> `catchupCommitPosition = max(catchupCommitPosition, logPosition)`.
- **FOLLOWER_LOG_REPLICATION:** if from expected leader -> `replicationCommitPosition = logPosition` (if higher); `replicationDeadlineNs = now + leaderHeartbeatTimeoutNs (10 s)`.
- **LEADER_READY:** if `leadershipTermId` is higher than expected -> **exception** (new leader detected).
- Fields: `leadershipTermId`, `logPosition` (consensus position = minimum position written to Log Recording across a majority), `leaderMemberId`.

### 7.8 onReplayNewLeadershipTermEvent (Log message `NewLeadershipTermEvent`)
Two variants of "new leadership term" exist: **NewLeadershipTerm** (Consensus message between members during an Election, or outside one if a member starts while others are in a term) and **NewLeadershipTermEvent** (Log message, written at the end of an Election in LEADER_READY). This handler is for the Log version, invoked during an Election when the Log is replayed; it indicates there was an Election at that point so a new term starts. **Processed only in FOLLOWER_CATCHUP and FOLLOWER_REPLAY.** Actions: add the new leadership term to the recording log; remember `logPosition`; set `logLeadershipTermId = leadershipTermId` from the message. [src: message-handling]

### 7.9 onCatchupPosition (`CatchupPosition`) - `ConsensusModuleAgent`
Handled in the agent, not Election, because the leader handles it when not in an Election. Leader looks up the follower's `ClusterMember`, checks it is **not already replaying**, asks its Archive to start a **Replay session** replaying the **Log Recording to the Catchup endpoint in the message from the `logPosition` in the message**, and stores the replay **sessionId in the ClusterMember**. Fields: `leadershipTermId`, `logPosition`, `followerMemberId`, `catchupEndpoint`.

### 7.10 onStopCatchup (`StopCatchup`) - `ConsensusModuleAgent`
StopCatchup carries the leadership term from the follower’s AppendPosition and the target follower id. The CM removes the catch-up destination only when both the term and member id match. The concrete identifiers in the worked trace are trace values. [official: ConsensusModuleAgent.java:1094–1105,1863–1885 @1.47.0]

---

## 8. Log replay, replication, catch-up mechanics

[official: LogReplay.java, RecordingReplication.java, Election.java, ConsensusModuleAgent.java:3056–3081 @1.47.0] LogReplay delivers a bounded Archive replay through the log adapter and coordinates service join. RecordingReplication obtains a stopped recorded range from the leader’s Archive. The quorum position is the threshold-th highest member position. The steady-state leader caps it at its own append position when publishing commit progress.

The follower joins replay or live log at the expected position and waits for service acknowledgments. A local image arriving at a different position raises a ClusterEvent. An errored channel or timed-out join restarts via INIT. On election completion the agent updates its recovery plan, leader member information and commit counters, and reconnects ingress.

### 8.1 Log Replay (LEADER_REPLAY and FOLLOWER_REPLAY) [src: leader-replay, follower-replay]
Replaying the Log = using Archive Replay to replay the unprocessed part of the Log Recording into the Consensus Module and Clustered Service (different threads), via a **private local IPC channel**, not the Log Publication (no publishing to followers, no re-recording). The CM also processes the Log because it maintains state like client sessions that must be rebuilt.

**Consensus Module thread:**
1. Create a `LogReplay` ([LogReplay.java](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/LogReplay.java)) object with: `logPosition` (start), `appendPosition` (end), a client for the local Archive, the Log Recording id, the `LogAdapter` (handler for replayed messages).
2. LogReplay sends a **ReplayRequest** using ConsensusModule `replayChannel` (default `aeron:ipc`) and `replayStreamId` (default **103**). Archive starts a **ReplaySession** that creates a Publication on that channel/stream; the Archive client returns its `sessionId` = `logSessionId`.
3. LogReplay adds a **Subscription** for (replayChannel, replayStreamId, logSessionId).
4. During initial leader replay, reset member log positions to NULL_POSITION. LEADER_READY later checks the members with ballots or the quorum fallback.
5. Election repeatedly invokes the LogReplay: check ReplaySession connected (Subscription has an Image with logSessionId). On Image: (a) give it to the ConsensusModuleAgent's `LogAdapter` (polls the Image, replays into the agent); (b) ask the agent to send **JoinLog** to the Clustered Service (replayChannel, replayStreamId, logSessionId, startPosition, stopPosition); (c) **wait for ServiceAck** (Clustered Service subscription connected and at startPosition) - without this, a fast CM could finish and disconnect so the Replay Publication closes before the Clustered Service subscribes.
6. Then LogReplay asks the agent to poll replay messages: LogAdapter reads them and calls `onReplayXXX()` methods such as `onReplaySessionOpen()` ([L1492](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1492)). After each poll the agent updates the **commit-pos Counter** to the new Log position, **gating** the ClusteredService so it doesn't get ahead.
7. Replay completes when the LogAdapter reaches stopPosition and the CM is outside SNAPSHOT. Close the replay subscription. A leader then goes to LEADER_INIT. [official: LogReplay.java:98–102 @1.47.0]
8. Leader only, each duty cycle: NewLeadershipTerm on an interval; CommitPosition from quorum position on change/interval (quorum from ClusterMember.logPosition, not commit-pos).

**Clustered Service thread (parallel):**
1. ClusteredServiceAgent polls its `ServiceAdapter` (Service stream); it reads JoinLog and calls back into ClusteredServiceAgent.
2. Sets its `BoundedLogAdapter` `maxPosition` to JoinLog `logPosition` (start) so existing processing stops where JoinLog starts.
3. Captures all JoinLog values in an [`ActiveLogEvent`](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/service/ActiveLogEvent.java) stored in a field.
4. After polling ServiceAdapter, checks for an ActiveLogEvent and that BoundedLogAdapter has no image (isn't processing). Then subscribes to channel/streamId of the ActiveLogEvent (replayChannel/replayStreamId), waits for the Image with logSessionId.
5. Gives Image to BoundedLogAdapter; sets BoundedLogAdapter's `maxLogPosition` = `ActiveLogEvent.maxLogPosition` (stop position of the Log Recording).
6. Sends **ServiceAck** to ConsensusModule: connected at `ActiveLogEvent.logPosition` (start).
7. The JoinLog role is **hardcoded to FOLLOWER for replay** (role=0) so the leader's Clustered Service does not connect Egress sessions.
8. Processes from BoundedLogAdapter in its own duty cycle, unsynchronised with the CM.

**Replay publication:** the CM creates a subscription and coordinates each configured service’s join. With zero services it skips the service wait. The Archive replay session completes when publication advances to the replay limit. It does not wait for all consumers to reach the end. [official: LogReplay.java:48–85; ConsensusModuleAgent.java:1726–1755; ReplaySession.java:431–440 @1.47.0]

**Follower variant (FOLLOWER_REPLAY):** same, no NewLeadershipTerm/CommitPosition publishing; exits via catchupJoinPosition test. Example ReplayRequest (member 0 CM -> its own Archive): `controlSessionId=537541647, correlationId=116, recordingId=0, position=0 (no snapshot), length=4064 (stop at C), replayStreamId=103, fileIoMaxLength=-1, replayToken=-1, replayChannel='aeron:ipc'`.

### 8.2 JoinLog / leader join mechanics (LEADER_INIT) [src: leader-init]
- `joinLogAsLeader`: passes Election's `logSessionId` (= sessionId of the Log Publication created in LEADER_LOG_REPLICATION; the single session, "extra security").
- RecordingLog has no recording -> **StartRecordingRequest2**; existing -> **ExtendRecordingRequest2** (record at end). Args: Log channel, `logStreamId` (**100**), `logSessionId`, **SourceLocation.LOCAL** (leader is the sending end of UDP; Archive reads sending log buffer directly via a **Spy subscription** instead of round-tripping via UDP).
- Archive creates **RecordingPos (`rec-pos`) Counter** with `logSessionId` in the label. CM waits for it, creates a read-only view = **AppendPosition Counter**.
- CM sends JoinLog (logPosition = appendPosition, i.e. end of the Log where the new Recording starts; maxLogPosition = Long.MAX_VALUE); waits for ServiceAck.
- The leader CM does **not subscribe** to the Log itself: it appends to the Log as it processes live messages (client session tracking, no consensus needed).
- **JoinLog payload comparison:**

| logPosition | maxLogPosition | memberId | logSessionId | logStreamId | isStartup | role | logChannel |
|---|---|---|---|---|---|---|---|
| 0 (LEADER_REPLAY) | 1312 | 0 | 1448296859 | 103 | TRUE | 0 (FOLLOWER) | `aeron:ipc?session-id=1448296859` |
| 1312 (LEADER_INIT) | Long.MAX_VALUE | 0 | 1448296858 | 100 | TRUE | 2 (LEADER) | `aeron-spy:aeron:udp?tags=69\|session-id=1448296858\|alias=log` |

- LEADER_REPLAY row: connect to Archive over IPC with replay stream 103, replay from `logPosition` 0 (could be a snapshot position) to `maxLogPosition` 1312 (end of Recording); role hardcoded FOLLOWER (0).
- LEADER_INIT row: connect to own Log Publication at current position 1312; logChannel is the UDP channel followers subscribe to but via **Spy subscription** because the service is on the sending machine; logStreamId 100; role LEADER (2).
- Clustered Service side: captures values into ActiveLogEvent; if still reading an Image for LogReplay, does nothing until complete; then subscribes at start position, waits for Image, sends ServiceAck; if `isStartup=false` (election during running cluster, e.g. leader died and this member won), then creates **Egress Publications** for each client session.
- Cluster.Role codes are FOLLOWER 0, CANDIDATE 1 and LEADER 2. [official: Cluster.java:56–66 @1.47.0]

### 8.3 Archive Replication (FOLLOWER_LOG_REPLICATION) [src: follower-log-replication, state-machine, elections]
- Used for terms **earlier than the current term** (leader's Archive replays Log Recording straight into the follower's Archive; no processing). One Replication session per term: e.g. A->B then B->C. When Recording reaches the start of the current term (C) the follower replays (processes) A->C, then Catchup for C->D.
- **Steps:** (Election asks CM for [new Log replication, Election L850](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L850), up to start of `nextLeadershipTermId` (position B), passing: leader's Archive control endpoint (ReplayRequest target); follower's Archive endpoint the leader's Archive connects to (`replicationChannel`, cf. [BasicAuctionClusteredServiceNode L182](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-samples/src/main/java/io/aeron/samples/cluster/tutorial/BasicAuctionClusteredServiceNode.java#L182)); `leaderRecordingId`; `replicationStopPosition`.)
  1. CM creates a [`RecordingReplication`](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/RecordingReplication.java) with those parameters; it sends **ReplicateRequest2** to its own Archive.
  2. Archive finds its own recording's stop position (A) and creates a **ReplicationSession** (coordinates on the follower).
  3. ReplicationSession asks the Archive to **extend the Log Recording** (open for append) -> creates a **RecordingSession** with a Subscription on `replicationChannel` (Image log buffer not created until the Publication connects); it appends incoming data to the end of the Log Recording.
  4. ReplicationSession uses an ArchiveClient to connect to the leader's Archive (UDP Control Request channel) and sends a **ReplayRequest** containing the follower's replication channel.
  5. Leader's Archive creates a **ReplaySession** (A->B) and connects to the follower's replication channel; follower's RecordingSession appends entries.
  6. ReplicationSession sends **RecordingSignalEvent** messages to the CM (Control Response channel), forwarded to RecordingReplication to track progress. Election sends AppendPosition to leader periodically with the replication position.
  7. On completion everything is torn down; follower -> CANVASS and repeats for the next term. The diagram is "Use Case 2 (steps 6 and 7)" of the Aeron Archive Detailed Overview, with tab steps Step 1..Step 7; it shows follower and leader hosts, consensus-module/service/Clustered Service, control-request-0 / control-response, consensus0-1 etc. channels, log recording terms 0/1/2 with positions A, B, C, D, ReplaySession/RecordingSession (`replication-1`, `log`, `log-replay`, `live`, `catchup` streams), snapshot1/snapshot2, archive.catalog, Conductor/Receiver/Sender, Replayer/Recorder. (Graphics order not recoverable.)
- **Key principle:** each replication covers one term only; positions come from NewLeadershipTerm's `next*` block.

### 8.4 Catchup / replay merge (current term) [src: elections, follower-catchup*, state-machine]
- The leader’s Archive replays into the follower’s log image. The live destination is added when the image reaches max(catchupJoinPosition, catchupCommitPosition) minus min(term length / 4, 32 MiB). The two sources can then fill the same image.
- A follower restarted in the **same leadership term** skips Archive Replication and goes straight to Catchup.
- If there is no catch-up target the follower can join the live subscription directly after local replay. The leader can finish LEADER_READY with a quorum after the leader heartbeat timeout.

---

## 9. Worked examples (verbatim values)

### 9.1 Happy-path Election, 2 of 3 members [src: state-machine "Example Election"]

| Step | Member | State | What happens |
|---|---|---|---|
| 1 | M1 | INIT | clears previous state; closes Ingress and any Egress; stops Catchup/Replication; multi node -> CANVASS |
| 2 | M2 | INIT | same -> CANVASS |
| 3 | M1 | CANVASS | periodically sends CanvassPosition (term + position of last entry); waits for others or for NewLeadershipTerm (a leader may already exist) |
| 4 | M2 | CANVASS | sends CanvassPosition; on receiving M1's evaluates own Log vs. all; waits for each other member's CanvassPosition or a timeout ("10 seconds") then re-evaluates for consensus |
| 5 | M2 | CANVASS | both equal -> candidate, random nomination deadline -> NOMINATE |
| 6 | M2 | NOMINATE | Keeps broadcasting CanvassPosition while awaiting the nomination deadline or a qualifying RequestVote. |
| 7 | M1 | CANVASS | receives M2's CanvassPosition; also a candidate; sets deadline -> NOMINATE |
| 8 | M1 | NOMINATE | deadline expires first: clears votes, votes for self (3-node: needs one more) -> CANDIDATE_BALLOT |
| 9 | M1 | CANDIDATE_BALLOT | sends RequestVote, awaits Vote (FOR/AGAINST) |
| 10 | M2 (Follower) | NOMINATE | gets RequestVote before deadline; sends Vote FOR; becomes follower -> FOLLOWER_BALLOT |
| 11 | Follower | FOLLOWER_BALLOT | Awaits a matching-term leader announcement; a timeout returns to CANVASS. |
| 12 | M1 | CANDIDATE_BALLOT | records Vote, wins ("landslide") -> LEADER_LOG_REPLICATION (if timed out -> CANVASS) |
| 13 | Leader | LEADER_LOG_REPLICATION | sends NewLeadershipTerm to follower; periodic CommitPosition for whole term; creates Log Publication; waits for quorum at same position; followers have same entries -> LEADER_REPLAY |
| 14 | Leader | LEADER_REPLAY | Archive replays Log Recording from snapshot position (or start) to CM and Clustered Service (CM only tracks client sessions); periodic NewLeadershipTerm + CommitPosition (changes or periodic); when done -> LEADER_INIT |
| 15 | Follower | FOLLOWER_BALLOT | gets NewLeadershipTerm: M1 won; no missing entries -> FOLLOWER_REPLAY |
| 16 | Follower | FOLLOWER_REPLAY | replays Log to itself -> FOLLOWER_LOG_INIT |
| 17 | Leader | LEADER_INIT | Archive records Log Publication; Clustered Service listens -> LEADER_READY |
| 18 | Follower | FOLLOWER_LOG_INIT | creates Log Subscription (not yet existing) -> FOLLOWER_LOG_AWAIT (if catchup had been done, subscription exists -> FOLLOWER_READY) |
| 19 | Follower | FOLLOWER_LOG_AWAIT | Archive records the Log Subscription; Clustered Service listens -> FOLLOWER_READY |
| 20 | Leader | LEADER_READY | Awaits the position of members with ballots, or a quorum after the timeout, while publishing commit and leadership updates. |
| 21 | Follower | FOLLOWER_READY | publishes AppendPosition; election complete; connects Ingress -> CLOSED, discarded |
| 22 | Leader | LEADER_READY | gets AppendPosition; follower at correct position; election complete; Ingress -> CLOSED |

### 9.2 Replication + Catchup, member 0 rejoins (3 members, leader member 1, current term 2) [src: state-machine "Replication and Catchup Details"; scenario also in elections]
**Positions:** A = **1312** (end of member 0's Log, in term 0); B = **2848** (start of term 1); C = **4064** (start of term 2 = end of term 1); D = **6496** (moving: 6592, 6656, 6880 in later messages). Terms: term 0 leader member 1 (M1 wins), term 1 leader member 2 (M2 wins), term 2 leader member 1 (M1 wins; current). Member 0 died at A; it doesn't know it is behind.

Overview diagram text (rebuilt): top row = log of members 1 & 2 with Term 0 (leader member 1, "M1 wins" VOTE), Term 1 (leader member 2, "M2 wins" VOTE), Term 2 (leader member 1, "M1 wins" VOTE), positions B, C, D; bottom row = Member 0's log ending at A in Term 0; arrows labelled Replication (A->B), Replication (B->C), Catchup (C->D). [src: elections diagram text; exact arrows not recoverable]

**Round 1**
`1st CanvassPosition` (M0 -> others): `logLeadershipTermId=0` (log ends in term 0), `logPosition=1312` (A), `leadershipTermId=0`, `followerMemberId=0`, `protocolVersion=65536`. Leader is in a higher term so this does not trigger an election; it replies with NewLeadershipTerm.
`1st NewLeadershipTerm`: `logLeadershipTermId=0`, `nextLeadershipTermId=1`, `nextTermBaseLogPosition=2848` (B), `nextLogPosition=4064` (C), `leadershipTermId=2`, `termBaseLogPosition=4064` (C), `logPosition=6496` (D), `leaderRecordingId=0`, `timestamp=1737306989652`, `leaderMemberId=1`, `logSessionId=1115055142`, `appVersion=1`, `isStartup=FALSE`.
M0 -> FOLLOWER_LOG_REPLICATION (replicates A->B, only the rest of term 0).
`1st ReplicateRequest2` (M0 CM -> M0 Archive): `controlSessionId=537541647, correlationId=69, srcRecordingId=0 (leaderRecordingId), dstRecordingId=0 (local Log Recording), stopPosition=2848 (B; Archive starts at A), channelTagId=-1, subscriptionTagId=-1, srcControlStreamId=10, fileIoMaxLength=-1, replicationSessionId=68, srcControlChannel='aeron:udp?endpoint=localhost:9101', liveDestination='', replicationChannel='aeron:udp?endpoint=localhost:0', encodedCredentials=0 bytes of raw data, srcResponseChannel=''`.
`1st ReplayRequest` (M0 Archive -> leader's Archive): `controlSessionId=190436538, correlationId=77, recordingId=0, position=1312 (A), length=1536 (A to B), replayStreamId=100, fileIoMaxLength=-1, replayToken=-1, replayChannel='aeron:udp?session-id=68|endpoint=localhost:49946'`.

**Round 2** (M0 back to CANVASS)
`2nd CanvassPosition`: `logLeadershipTermId=0, logPosition=2848 (B), leadershipTermId=2` ("I'm in term 2 because I will join the new leader"), `followerMemberId=0, protocolVersion=65536`.
`2nd NewLeadershipTerm`: identical to 1st except `logPosition=6592`, `timestamp=1737306989744`. M0 -> FOLLOWER_LOG_REPLICATION (term 1, B->C).
`2nd ReplicateRequest2`: `controlSessionId=537541647, correlationId=85, srcRecordingId=0, dstRecordingId=0, stopPosition=4064 (C), channelTagId=-1, subscriptionTagId=-1, srcControlStreamId=10, fileIoMaxLength=-1, replicationSessionId=84, srcControlChannel='aeron:udp?endpoint=localhost:9101', liveDestination='', replicationChannel='aeron:udp?endpoint=localhost:0', encodedCredentials=0 bytes, srcResponseChannel=''`.
`2nd ReplayRequest`: `controlSessionId=190436539, correlationId=93, recordingId=0, position=2848 (B), length=1216 (B to C), replayStreamId=100, fileIoMaxLength=-1, replayToken=-1, replayChannel='aeron:udp?session-id=84|endpoint=localhost:54958'`.

**Round 3**
`3rd CanvassPosition`: `logLeadershipTermId=1, logPosition=4064 (C), leadershipTermId=2, followerMemberId=0, protocolVersion=65536`.
`3rd NewLeadershipTerm`: `logLeadershipTermId=1, nextLeadershipTermId=2, nextTermBaseLogPosition=4064 (C), nextLogPosition=-1 (hasn't ended, still being appended), leadershipTermId=2, termBaseLogPosition=4064, logPosition=6656, leaderRecordingId=0, timestamp=1737306989974, leaderMemberId=1, logSessionId=1115055142, appVersion=1, isStartup=FALSE`.
M0 is behind **within the current term** -> must Catchup; first it must process what it has: -> FOLLOWER_REPLAY (no snapshot: replay from beginning, A->C i.e. 0..4064, Archive Replay from its own Archive into a *temporary Subscription, not the Log*; CM + Clustered Service listen; connection closed when complete). ReplayRequest (member 0 CM -> member 0 Archive): `controlSessionId=537541647, correlationId=116, recordingId=0, position=0, length=4064, replayStreamId=103, fileIoMaxLength=-1, replayToken=-1, replayChannel='aeron:ipc'`.
Then FOLLOWER_CATCHUP_INIT: adds a Catchup destination to its Log Subscription (a different endpoint/port from the live Log endpoint) - start of replay merge - then sends CatchupPosition: `leadershipTermId=2, logPosition=4064 (replay from C), followerMemberId=0, catchupEndpoint='localhost:9005'`.
FOLLOWER_CATCHUP_AWAIT: waits for leader's Archive to connect; starts recording the Log Subscription; asks Clustered Service to process new messages. FOLLOWER_CATCHUP: receives Log messages on Catchup endpoint, processes them, sends AppendPosition `leadershipTermId=2, logPosition=5280 (position written into Log Recording), followerMemberId=0, flags=1 (catchup mode)`. Receives CommitPosition `leadershipTermId=2, logPosition=6880 (position D = consensus position, the minimum position written to Log Recording across a majority), leaderMemberId=1`.
When the image reaches the live-join threshold near D M0 adds the live Log destination: two sources (Catchup & Live) write into its Log log buffer; they overlap when Catchup entries reach the start of Log-stream entries. When the leader gets an AppendPosition confirming catch-up to the leader's Log end, it stops the Archive replay on the Catchup stream and sends `StopCatchup { leadershipTermId=3, followerMemberId=0 }` (the 3 vs 2 is an unexplained inconsistency on the page; UNVERIFIED).
StopCatchup triggers M0 to remove the Catchup destination; replay merge complete; -> FOLLOWER_LOG_INIT; Election quickly steps through the last few states and closes; M0 is a working member.

### 9.3 Deep Dives page (Follower offline scenario) [src: deep-dives]
The author added logging to his copy of Aeron: every Cluster and Archive message logged plus key points such as Election state changes, each line with a stack trace; a post-processor produces a markdown file (not released; "needs tidying"). One scenario is provided on the next page (generated page except an inserted image; every log line is click-expandable showing message contents and call stack). Scenario: starts a 3 node cluster, **kills one follower, doesn't restart it until a few leadership terms later**; on start it **replicates 2 or 3 leadership terms, then uses catchup on the latest leadership term**. (Scenario's own page is not part of this chapter's sources.)

---

## 10. Messages exchanged in Elections (quick catalogue)

| Message | Direction | Fields shown in source | Sent by / when |
|---|---|---|---|
| CanvassPosition | any member -> all (and to leader) | `logLeadershipTermId, logPosition, leadershipTermId, followerMemberId, protocolVersion` | CANVASS and NOMINATE, every 100 ms |
| RequestVote | candidate → all | logLeadershipTermId, logPosition, candidateTermId, candidateMemberId, protocolVersion | Retried in the CANDIDATE_BALLOT cycle |
| Vote | member → candidate | candidateTermId, logLeadershipTermId, logPosition, candidateMemberId, followerMemberId, BooleanType vote | Reply to RequestVote |
| NewLeadershipTerm | leader -> follower(s) | see 7.5 | on win (LEADER_LOG_REPLICATION), every 200 ms (LEADER_LOG_REPLICATION/REPLAY/READY), in reply to a CanvassPosition with lower term, to a negative-voted candidate |
| AppendPosition | follower -> leader | `leadershipTermId, logPosition, followerMemberId, flags` (1 = CATCHUP) | FOLLOWER_LOG_REPLICATION (periodic), FOLLOWER_CATCHUP (each poll), FOLLOWER_READY (final) |
| CommitPosition | leader -> followers | `leadershipTermId, logPosition (quorum/consensus position), leaderMemberId` | on change or every 200 ms |
| CatchupPosition | follower -> leader | `leadershipTermId, logPosition, followerMemberId, catchupEndpoint` | FOLLOWER_CATCHUP_INIT |
| StopCatchup | leader -> follower | `leadershipTermId, followerMemberId` | leader's trackCatchupCompletion |
| NewLeadershipTermEvent | Log message | `leadershipTermId`, logPosition, ... | appended in LEADER_READY |
| JoinLog | CM -> Clustered Service | `logPosition, maxLogPosition, memberId, logSessionId, logStreamId, isStartup, role, logChannel` | LEADER_REPLAY/FOLLOWER_REPLAY, LEADER_INIT, FOLLOWER_CATCHUP_AWAIT, FOLLOWER_LOG_AWAIT |
| ServiceAck | Clustered Service -> CM | position at start | after subscription connected |
| ReplicateRequest2 / ReplayRequest / StartRecordingRequest2 / ExtendRecordingRequest2 / RecordingSignalEvent | Archive control protocol | see 8.2, 8.3, 9.2 | |

---

## 11. Key objects, files, counters

| Item | Meaning | Source |
|---|---|---|
| `node-state.dat` | per-member file with `candidateTermId`, `logPosition`, timestamp (written at NOMINATE; updated on positive vote) | nominate, message-handling |
| `recording.log` | updated by FOLLOWER_LOG_AWAIT after joining Log; replay of NewLeadershipTermEvent adds terms | follower-log-await, message-handling |
| RecoveryPlan | created in INIT and again when election completes (LEADER_READY / FOLLOWER_READY); contents not defined; consulted in LEADER_LOG_REPLICATION for previous Log | init, leader-log-replication |
| Cluster Control Toggle | INACTIVE in INIT; NEUTRAL at election completion | init, follower-ready |
| `rec-pos` (RecordingPos counter) | label contains `logSessionId`; read-only view = AppendPosition Counter | leader-init |
| commit-pos Counter | gating limit for Clustered Service polling; set to end of Recording after replay; set in catchupPoll | leader-replay, follower-catchup |
| ClusterMember | per-member state: logPosition, logLeadershipTermId, votes, last-updated timestamp, catchup replay sessionId and correlation id | message-handling, leader-ready |
| Log Subscription (follower) | MDC subscription with manual control; destinations: Catchup endpoint, then Log (live) endpoint | follower-catchup-init |
| Log Publication (leader) | created in LEADER_LOG_REPLICATION; if MDC (UDP without `endpoint`), followers' Log endpoints added as destinations | leader-log-replication |
| LogAdapter / BoundedLogAdapter | CM adapter polling replay/live Image; service adapter limited by maxPosition/maxLogPosition | leader-replay |

---

## 12. Changes after 1.47.0

[master: Election.java; ClusterMember.java; aeron-cluster-codecs.xml] Later source consolidates the replication/catch-up position into `notifiedCommitPosition`, carried in NewLeadershipTerm as well as CommitPosition. Follower replay is bounded by that position and may return to CANVASS. LEADER_READY examines a time-bounded quorum at position. Check the sender schema and the deployed tag before interpreting later logs using the 1.47.0 state descriptions.

## Expert FAQ

1. **What triggers an Election?** Agent start, plus: unexpected RequestVote/NewLeadershipTerm/CommitPosition from a newer term; RecordingSignalEvent saying the Archive unexpectedly stopped recording the Log; leader hasn't received AppendPosition from enough followers in 10 s; follower hasn't received CommitPosition in 10 s; follower's Log Image closes.
2. **What is INIT for?** It selects the maximum of the local leadership term and the persisted candidate term. It prepares old resources for replacement on a non-startup election and cleans up replay, replication and catch-up when retried. The first node-startup initialization skips that cleanup path.
3. **How does a single-node cluster elect itself?** The special case goes straight to LEADER_LOG_REPLICATION. Quorum is one and quorum progress is the member’s own append position.
4. **How often are CanvassPositions sent?** Every 100 ms in CANVASS and NOMINATE.
5. **What are the canvass timeouts?** 60 s since entering CANVASS for the first CANVASS after startup (`aeron.cluster.startup.canvass.timeout`); otherwise 10 s since last NewLeadershipTerm/CommitPosition from the leader (`aeron.cluster.leader.heartbeat.timeout`). They apply to becoming a quorum candidate when not all members were heard from.
6. **What is the election timeout and where is it used?** 1 s (`aeron.cluster.election.timeout`): CANDIDATE_BALLOT unanimous->quorum check and fail-to-CANVASS timeout; FOLLOWER_BALLOT wait for NewLeadershipTerm; nomination deadline is random up to half of it (500 ms).
7. **What is a unanimous versus quorum candidate?** Unanimity compares the logs of every member except a gracefully closed leader and requires known positions for at least a quorum. After the deadline, matching or outranking at least a quorum of known member logs is sufficient.
8. **What is the Raft election restriction in Aeron terms?** A member compares log leadership term first and position second. A voter with a newer log rejects the candidate. Which members must have reached a compatible position during canvass depends on whether the election is starting early or after the canvass deadline.
9. **When is a Vote negative?** If `candidateTermId <= own candidateTermId`, or the voter has more recent log entries (higher term or equal term and higher position). A leader voter also sends the candidate a NewLeadershipTerm.
10. **In which states can a member give a positive vote?** CANVASS, NOMINATE, CANDIDATE_BALLOT, FOLLOWER_BALLOT (after passing the two negative checks); it then updates node-state.dat and goes to FOLLOWER_BALLOT.
11. **What does a candidate send and what do the fields mean?** RequestVote: `logLeadershipTermId` (-1 if empty), `logPosition` (Archive appendPosition, 0 if empty), `candidateTermId` (highest seen + 1).
12. **How is candidateTermId chosen and stored?** NOMINATE: highest seen +1, stored in node-state.dat with logPosition and timestamp; voters also store the value from a RequestVote they accept.
13. **When does a candidate win?** Immediately with matching-term unanimity, allowing the gracefully closed leader exception and requiring quorum. At the ballot deadline a matching-term quorum suffices if no matching-term vote was negative.
14. **What if the vote splits?** An unsuccessful ballot returns to CANVASS at the deadline. It consumes a candidate term. The next nomination uses a randomized delay and can raise the candidate term again.
15. **Does one veto block a quorum win?** Yes - quorum leader requires a majority with no votes against; a vote against prevents isQuorumLeader (unanimity is impossible too).
16. **What does a follower do on NewLeadershipTerm?** In CANVASS or a matching ballot, it can truncate when the matching log term has a known next-term base below its local append position. Below the announced term base, it starts replication when the next-term bounds permit it. A missing next-term ID in that case is an error. At or beyond the announced term base it enters FOLLOWER_REPLAY. A log-term mismatch takes it to CANVASS.
17. **What is catchupJoinPosition and how does it decide the exit of FOLLOWER_REPLAY?** The leader's `logPosition` from NewLeadershipTerm if greater than follower's appendPosition. Set -> FOLLOWER_CATCHUP_INIT; unset -> FOLLOWER_LOG_INIT.
18. **How many leadership terms does FOLLOWER_LOG_REPLICATION copy at once?** One (whole or tail). It returns to CANVASS and re-enters for each further term.
19. **What are `replicationStopPosition` and `replicationTermBaseLogPosition`?** Stop = end of the term to replicate (always set). TermBase = start of that term if replicating from its start, else NULL_VALUE; only used to update the Recording Log afterwards.
20. **How does Archive replication work between hosts?** CM -> ReplicateRequest2 -> own Archive -> ReplicationSession -> extends Log Recording via RecordingSession on replicationChannel -> ArchiveClient sends ReplayRequest (with the replication channel) to leader Archive -> ReplaySession streams A->B; RecordingSignalEvents go back to CM/RecordingReplication; Election sends AppendPosition periodically.
21. **What is `leaderRecordingId`?** The Archive recording id of the leader's Log; used as `srcRecordingId` in ReplicateRequest2 (example 0).
22. **Why is the replay done through `aeron:ipc` stream 103?** It is the ConsensusModule's `replayChannel`/`replayStreamId` defaults: private local replay not touching the Log Publication (no publishing to followers, no re-recording).
23. **Why does the CM wait for ServiceAck in replay?** So the ReplaySession's Publication doesn't close before the Clustered Service subscribes (CM could process the replay fast and disconnect).
24. **Why is JoinLog role hardcoded to FOLLOWER (0) in replay?** So the leader's Clustered Service doesn't connect Egress sessions during replay; duplicates aren't published.
25. **How does JoinLog differ in LEADER_REPLAY and LEADER_INIT?** Replay: logPosition 0 (or snapshot), maxLogPosition 1312 (end of Recording), logStreamId 103, role 0, channel `aeron:ipc?session-id=...`. Init: logPosition 1312, maxLogPosition Long.MAX_VALUE, logStreamId 100, role 2 (LEADER), channel `aeron-spy:aeron:udp?tags=69|session-id=...|alias=log`.
26. **Why SourceLocation.LOCAL for the leader's recording?** The leader is the sending end of the Log UDP channel; the Archive uses a Spy subscription to read the local sending log buffer rather than looping through UDP.
27. **StartRecordingRequest2 vs ExtendRecordingRequest2?** Start when the RecordingLog has no existing recording; Extend when one exists (append at its end).
28. **How does the CM learn the Log recording position?** Archive creates `rec-pos` counter labelled with logSessionId; CM finds it and uses a read-only view as the AppendPosition Counter.
29. **What does the leader wait for in LEADER_LOG_REPLICATION?** quorumPosition (append position a majority has reached) to reach its appendPosition. Minority stragglers are left behind.
30. **How often does the leader send NewLeadershipTerm and CommitPosition?** NewLeadershipTerm every 200 ms (leader heartbeat interval); CommitPosition when it changes or every 200 ms.
31. **What does LEADER_READY wait for?** Members with non-null votes must reach its log position in its term. After the leader heartbeat deadline, a quorum at that position suffices. The leader also needs a successful offer of NewLeadershipTermEvent.
32. **What happens at Election completion?** Leader appends NewLeadershipTermEvent; sessions prepared (startup: all closed with TIMEOUT; otherwise reconnect OPEN ones with pending NewLeaderEvent); Control Toggle NEUTRAL; new RecoveryPlan; Ingress connected; `election = null`.
33. **What completes FOLLOWER_READY?** A successful AppendPosition offer to the leader. Both roles activate their node control toggle when the election completes. Only the leader activates the cluster-wide toggle.
34. **What is the difference between NewLeadershipTerm and NewLeadershipTermEvent?** Former = Consensus message between members; latter = Log message appended in LEADER_READY and handled (only in FOLLOWER_CATCHUP and FOLLOWER_REPLAY) by onReplayNewLeadershipTermEvent to rebuild term state when replaying.
35. **When does catch-up add the live destination?** When the image is within min(term length / 4, 32 MiB) of the greater of catchupJoinPosition and catchupCommitPosition.
36. **What does the Catchup flag do?** `APPEND_POSITION_FLAG_CATCHUP` (flags=1) in AppendPosition marks catchup mode; the leader uses it as a guard for trackCatchupCompletion.
37. **How does catch-up end?** The leader stops replay and sends StopCatchup after the follower reaches the live publication. The follower applies through both catch-up bounds, removes the catch-up destination, and exits once outside SNAPSHOT.
38. **Why does FOLLOWER_CATCHUP_INIT resolve the Catchup endpoint?** If configured with port 0 the ephemeral port is only known after binding; it must be sent to the leader in CatchupPosition (example localhost:9005).
39. **Why is the Log Subscription MDC with manual control?** So no publications connect automatically; destinations (Catchup, then live Log) are added explicitly.
40. **When does the follower truncate?** An accepted matching-log-term NewLeadershipTerm with a non-null next-term base below the local append position triggers truncation and an election retry through INIT.
41. **What if a leader gets a CanvassPosition from a member with a higher logLeadershipTermId while in LEADER_LOG_REPLICATION or LEADER_READY?** Exception: a new election started; handleError -> INIT.
42. **What does FOLLOWER_LOG_REPLICATION do with CommitPosition?** Raises replicationCommitPosition and pushes replicationDeadlineNs to now+10 s, so the replication won't time out while the leader is alive.
43. **Does CLOSED do anything?** No; Election is discarded by the agent.
44. **Where are the CM and Clustered Service synchronised in replay?** Via ServiceAck at start and the commit-pos Counter (CM updates it after each poll; the service is gated by it); otherwise they run unsynchronised on separate threads.
45. **Why does the leader's CM not subscribe to the Log in LEADER_INIT?** It is the appender: it processes messages as it appends them (client session tracking needs no consensus); only the Clustered Service subscribes.
46. **How do I debug a stuck election?** Check state with respect to the transition table: which timeout governs it (1 s ballots, 10 s/60 s canvass, 10 s LEADER_READY, 10 s replicationDeadline); check CanvassPositions every 100 ms are flowing; check whether the member has a matching logLeadershipTermId (otherwise CANVASS loop); check node-state.dat candidateTermId; check rec-pos counter existence for LEADER_INIT/FOLLOWER_*_AWAIT; check ServiceAck.
47. **Why does member 0's CanvassPosition show leadershipTermId=2 when its log is in term 0?** It sets the term it will join; the page says the field isn't really used, disk state matters.
48. **What are the Archive control values in replication examples?** `srcControlStreamId=10`, `srcControlChannel='aeron:udp?endpoint=localhost:9101'`, `replicationChannel='aeron:udp?endpoint=localhost:0'`, `replayStreamId=100`, `fileIoMaxLength=-1`, `replayToken=-1`, `channelTagId=-1`, `subscriptionTagId=-1`.

---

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
