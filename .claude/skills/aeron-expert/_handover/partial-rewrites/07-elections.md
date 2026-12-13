# Chapter 07 - Aeron Cluster: Elections, full state machine (verified against official source @1.47.0)

Scope: the `io.aeron.cluster.Election` state machine and everything it drives (`ConsensusModuleAgent`, `ClusterMember`, `LogReplay`, `RecordingReplication`, the JoinLog hand-off to the Clustered Service). All Cluster facts are as of tag **1.47.0**; where master (1.55.0-SNAPSHOT) differs it is marked `[master: ...]` and collected in section 9. Source paths below are relative to `aeron-cluster/src/main/java/io/aeron/cluster/` unless stated.

Provenance tags: `[official: File.java:line @1.47.0]` = read in the code; `[wiki: ...]` = official wiki; `[derived]` = arithmetic/inference from official facts (shown); `[master: ...]` = master (1.55.0-SNAPSHOT) behaviour. The unofficial-site worked examples (positions A/B/C/D) are kept as illustrations and are consistent with the code paths described here.

Abbreviations: **CM** = Consensus Module; **NLT** = `NewLeadershipTerm` message; **NLTE** = `NewLeadershipTermEvent` Log message; **LLTI** = `logLeadershipTermId`; **LTI** = `leadershipTermId`; **CTI** = `candidateTermId`.

---

## 1. What an Election is (concepts)

**What this is:** An Election is a state machine object (`Election`, 18 states) that a CM creates when it starts and whenever it loses its place in the cluster. It is more than choosing a leader: it chooses a leader that holds every Committed entry AND it brings at least a majority of members to the leader's Log position before the Ingress is opened.

- **Why recovery of a majority is part of it:** when the leader opens the Ingress and starts appending to the Log it needs a majority already in step so that consensus on new messages is possible immediately. The Election therefore "coordinates the recovery of at least a majority of the members, before completing. Only then can the Ingress be opened." [site: elections] Code evidence: LEADER_LOG_REPLICATION waits for `quorumPosition >= appendPosition`, LEADER_READY waits for voters/quorum to reach the leader's `logPosition`, and `connectIngress()` is called only in `electionComplete` [official: Election.java:760-770, 822-840; ConsensusModuleAgent.java:1826-1861 @1.47.0].
- **Raft constraint:** a Log entry confirmed on disk on a majority is Committed and must never be lost, so the elected leader must contain all Committed entries. Aeron implements Raft's election restriction through `compareLog` (term first, then position), section 4.
- **Leadership term:** the period from one Election to the next; an integer id (= election number). **Each Election creates a new term id even if it fails (split vote)**, because the candidate bumps `candidateTermId` (stored in `node-state.dat`) before asking for votes. The term id is carried in every consensus message so stale members are recognisable. Members vote at most once per candidate term id.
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
