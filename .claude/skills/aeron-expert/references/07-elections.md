# Aeron Cluster - Elections (full state machine)

Source: theaeronfiles.com, Aeron Cluster section "Elections" (22 pages) + "Deep Dives" page. Cluster content is based on Aeron **1.47.0**. Java class under discussion: `io.aeron.cluster.Election` ([Election.java](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/Election.java)), driven by `ConsensusModuleAgent`. Line-number links below are to tag 1.47.0.

Tag conventions: `[src: aeron-cluster/elections/<page>]` = page of origin. `(DERIVED)` = my reconstruction from the source (e.g. rebuilt table rows). `(UNVERIFIED)` = source itself flags doubt or is silent. `(OUTSIDE-SOURCE: ...)` = not from the pages.

---

## 1. What an Election is (concepts)

**What this is:** An Election is the process (a state machine object) by which a cluster member rejoins/forms the cluster. It is more than choosing a leader: it chooses a leader holding every Committed entry AND recovers at least a majority of members to the leader's Log position before the Ingress is opened. [src: elections]

- **Why recovery of a majority is part of it:** when the leader opens the Ingress and starts appending new messages to the Log, it needs the majority of members ready so it can achieve consensus on them immediately. So an Election "coordinates the recovery of at least a majority of the members, before completing. Only then can the Ingress be opened." [src: elections]
- **Raft constraint:** once a Log message (entry) is confirmed on disk on a majority of members, Raft considers it **Committed**. Committed entries are eligible to be processed (business decisions may have been made on them) so they cannot be lost. The cluster commits to never losing Committed entries. When all members start, some may have fewer entries than others; the Election must choose a leader that contains all Committed entries. [src: elections]
- **Leadership term:** a logical concept = the period from one Election until the next. Integer id, equivalent to an Election number. **Each Election creates a new leadership term, even if it fails to elect a leader (e.g. split vote).** The current leadership term id is passed in **every consensus message**, so stale members (or a member itself being stale) are easy to spot. A vote request is for a given term; **members vote only once within it**. A successful Election needs a majority to agree on the leader for the term; that leader leads until the next Election (term). [src: elections]
- **Where Elections fit:** when a member starts it first loads its latest snapshot if any. If one was loaded, its `logPosition` = snapshot position, else 0. When it later processes the Log it processes from `logPosition`. After loading the snapshot the member "enters an Election" - which only means it runs through its Election state machine. If other members are at the same stage they interact and hold a real election; if the member is behind and others already had an Election, the others need not stop: **the leader tells it how to get back up to speed and it rejoins as a follower.** [src: elections]
- **Elections can also be triggered while running** - most obviously leader death: followers time out waiting for it and hold an Election. [src: elections]
- **Reloading state:** after a leader is elected each member replays its Log from `logPosition` to rebuild state. A late-joining member replays its Log before joining the cluster. During replay **no Egress connections are connected, so duplicate messages are not published.** [src: elections]

### 1.1 Election implementation (agent/object relationship)
- The member's `ConsensusModuleAgent` creates an `Election` object when it wants to enter an Election; a lot of state is injected into it, and it can send Consensus messages to the other members. [src: elections]
- In the agent's duty cycle, if it has an Election object it calls `doWork()` on it. [src: elections]
- When the agent receives certain Consensus messages (on the Consensus channel from another member) it forwards them to the Election object (if one exists). [src: elections, message-handling]
- When the Election is complete, the agent discards it and sets its `election` field to `null`. [src: elections]
- Exceptions thrown inside the Election handlers are caught in the ConsensusModuleAgent duty cycle, which calls `handleError()` on the Election; that moves the Election back to INIT ([Election.handleError()](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L252)). [src: elections/message-handling]
- Two handlers (`onCatchupPosition`, `onStopCatchup`) live in `ConsensusModuleAgent`, not `Election`, because they must work when the leader is *not* in an Election. [src: elections/message-handling]

### 1.2 Election triggers (all five + startup)
An Election is triggered when a ConsensusModuleAgent **starts**, and in these other places: [src: elections]
1. A member receives an **unexpected `RequestVote`, `NewLeadershipTerm` or `CommitPosition`** message in a **newer leadership term** than its own.
2. A member receives a **`RecordingSignalEvent`** from its Archive saying it has **unexpectedly stopped recording the Log**.
3. The **leader** hasn't received an `AppendPosition` from enough followers in the last **10 seconds** to achieve consensus.
4. A **follower** hasn't received a `CommitPosition` from the leader in the last **10 seconds**.
5. A follower **loses its connection to the leader**, i.e. its **Log Image closes**.

(The 10 s values correspond to `aeron.cluster.leader.heartbeat.timeout` in the pages' naming for the canvass timeout - see section 4; the elections overview page itself writes only "10 seconds".)

---

## 2. Timeouts, intervals and properties (all values in the source)

| Name / property | Value | Where used | Source |
|---|---|---|---|
| CanvassPosition publish interval | **100 ms** | CANVASS and NOMINATE (continues while waiting) | canvass, nominate |
| Election timeout `aeron.cluster.election.timeout` | **1 second** | CANDIDATE_BALLOT (wait for unanimous, then check quorum), FOLLOWER_BALLOT (wait for NewLeadershipTerm); also base for nomination deadline | canvass, candidate-ballot, follower-ballot |
| Nomination deadline | random, **up to half the election timeout = up to 500 ms** | set in CANVASS, waited out in NOMINATE | canvass, nominate |
| Startup canvass timeout `aeron.cluster.startup.canvass.timeout` | **60 seconds** since entering CANVASS | *first* CANVASS after startup: time before a quorum (not all heard-from) candidate may proceed | canvass |
| Leader heartbeat timeout `aeron.cluster.leader.heartbeat.timeout` | **10 seconds** (`leaderHeartbeatTimeoutNs`) | all other CANVASS times: 10 s since the last NewLeadershipTerm or CommitPosition from the leader; also `replicationDeadlineNs` reset in FOLLOWER_LOG_REPLICATION; triggers 3 & 4 above | canvass, message-handling, elections |
| Leader heartbeat interval | **200 ms** | leader publishes NewLeadershipTerm every 200 ms (LEADER_LOG_REPLICATION, LEADER_READY, also LEADER_REPLAY "on an interval"); CommitPosition on change or every 200 ms | leader-log-replication, leader-ready |
| LEADER_READY quorum catch-up timeout | **10 seconds** (page: "after a timeout of 10 seconds"; no property named on the page) | LEADER_READY | leader-ready |
| Catchup "near" threshold | **1/4 of a term length in the Log log buffer** | FOLLOWER_CATCHUP: add live Log destination | follower-catchup, state-machine |
| `replayChannel` (ConsensusModule) | default **`aeron:ipc`** | LEADER_REPLAY / FOLLOWER_REPLAY | leader-replay |
| `replayStreamId` (ConsensusModule) | default **103** | LEADER_REPLAY / FOLLOWER_REPLAY | leader-replay |
| `logStreamId` | **100** | the live Log stream (LEADER_INIT, also replay of Log in replication example `replayStreamId=100`) | leader-init, state-machine |
| Archive control request stream in example | `srcControlStreamId=10` | ReplicateRequest2 example | state-machine |
| `protocolVersion` in example CanvassPosition | 65536 | example only | state-machine |

**Inconsistencies flagged by the source/me:**
- CANVASS timeout: canvass page says 60 s (first CANVASS after startup) vs 10 s otherwise; the "Example Election" on the state-machine page says a member waits for CanvassPosition from each other member "or wait for a timeout (10 seconds)" (probably the non-startup case; page doesn't say). (UNVERIFIED)
- The 10 s LEADER_READY timeout has no named property on its page. (UNVERIFIED)
- Whether the random nomination deadline is "up to half of election timeout" = 500 ms: page states it explicitly ("a deadline of up to 500 ms"). [src: canvass]

---

## 3. State inventory and the state machine

**What this is:** The Election is one state machine with 18 states (including CLOSED). Cluster roles during the Election: Follower, Candidate, Leader (the diagram key). [src: elections/state-machine]

States (names as in the diagram, CamelCase, vs. constants, UPPER_SNAKE): Init (INIT), Canvass (CANVASS), Nominate (NOMINATE), CandidateBallot (CANDIDATE_BALLOT), FollowerBallot (FOLLOWER_BALLOT), LeaderLogReplication (LEADER_LOG_REPLICATION), LeaderReplay (LEADER_REPLAY), LeaderInit (LEADER_INIT), LeaderReady (LEADER_READY), FollowerLogReplication (FOLLOWER_LOG_REPLICATION), FollowerReplay (FOLLOWER_REPLAY), FollowerCatchupInit (FOLLOWER_CATCHUP_INIT), FollowerCatchupAwait (FOLLOWER_CATCHUP_AWAIT), FollowerCatchup (FOLLOWER_CATCHUP), FollowerLogInit (FOLLOWER_LOG_INIT), FollowerLogAwait (FOLLOWER_LOG_AWAIT), FollowerReady (FOLLOWER_READY), Closed (CLOSED).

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
- To be a candidate: the member needs the **highest / joint-highest `logPosition` within the highest / joint-highest `logLeadershipTermId`**. Any member on a higher term, or higher position within the term, would refuse to vote for it (Raft's election restriction, ensures no Committed entries are lost). More than one candidate may exist if values are joint highest.
- **Unanimous candidate** ([ClusterMember L1145](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterMember.java#L1145)): has heard from **all** other members and holds the highest term/position. Proceeds to NOMINATE **immediately** (there can be several).
- **Quorum candidate** ([ClusterMember L1175](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterMember.java#L1175)): has not heard from all (a member is down); **after a timeout**, if it has heard from enough members for quorum (majority), it becomes a quorum candidate. Timeout: first CANVASS after startup = **60 s since entering CANVASS** (`aeron.cluster.startup.canvass.timeout`); all other times = **10 s since the last NewLeadershipTerm or CommitPosition from the leader** (`aeron.cluster.leader.heartbeat.timeout`). The extra time at startup lets members start. [src: canvass]
- A candidate sets a **random nomination deadline up to half the election timeout (1 s => up to 500 ms)** (`aeron.cluster.election.timeout`) and moves to NOMINATE at once. [src: canvass]

### 4.2 candidateTermId lifecycle
- Stored in **`node-state.dat`** on each member. Each member tracks the highest value seen across the cluster so it can propose next-highest. [src: nominate]
- **INIT:** after cleanup, `candidateTermId` (Election field) = higher of its current `leadershipTermId` and the `candidateTermId` in node-state.dat (it will be incremented before use in NOMINATE). Page does not say whether INIT writes it back. (UNVERIFIED) [src: init]
- **NOMINATE on deadline expiry:** `candidateTermId` = highest candidateTermId seen **+ 1**; written to node-state.dat **with the current logPosition (position where the next term will start) and the current time as timestamp**. [src: nominate]
- **onRequestVote:** a member that grants a positive vote also **updates the candidateTermId in node-state.dat** with the message's value. [src: message-handling, nominate]
- On winning (CANDIDATE_BALLOT): `leadershipTermId = candidateTermId`. [src: candidate-ballot]
- Remember: each Election (even failed) creates a new term id. [src: elections]

### 4.3 What makes a vote granted (onRequestVote decision list, in order)
1. `msg.candidateTermId <= own candidateTermId` -> **negative Vote**.
2. else, this member has **more recent Log entries** than the request (own leadership term higher, or equal term and own log position higher) -> **negative Vote** ("won't vote for a member that doesn't have the latest entries"). **If this member is the leader, it also publishes a NewLeadershipTerm to the sender**, which should then become a follower.
3. else, if current state is **CANVASS, NOMINATE, CANDIDATE_BALLOT or FOLLOWER_BALLOT**: update node-state.dat candidateTermId, send **positive Vote**, move to **FOLLOWER_BALLOT**.
4. (Otherwise - e.g. in other states - the page lists no action.) (UNVERIFIED) [src: message-handling]

Votes are one-per-leadershipTerm (candidateTermId). A Vote can be FOR or AGAINST (veto/negative). [src: candidate-ballot]

### 4.4 Counting votes (CANDIDATE_BALLOT)
- Votes recorded in the **ClusterMember of the sender** by onVote, only if (a) the receiver is in CANDIDATE_BALLOT, (b) `msg.candidateTermId` equals own, and (c) `msg.candidateMemberId` is this member. Both positive and negative are recorded. [src: message-handling]
- Each duty cycle: `isUnanimousLeader` ([ClusterMember L1012](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterMember.java#L1012)) = **all** members voted for it, including its own vote for itself -> wins immediately.
- If not unanimous and **election timeout (1 s)** reached: `isQuorumLeader` ([ClusterMember L1043](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterMember.java#L1043)) = **majority of votes with no votes against**. The wait gives others the chance to veto. Occurs when a minority of members is not running.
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
- Split vote: each Election creates a new term even if it fails; members start again in CANVASS, starting another leadership term. [src: elections, state-machine]
- The random nomination deadline reduces the chance of several candidates proceeding at once (Raft). [src: nominate]
- Single-node cluster: INIT skips CANVASS/voting and goes straight to LEADER_LOG_REPLICATION (no special-case code; quorum threshold 1 => quorumPosition = own appendPosition). [src: init, leader-log-replication]

---

## 5. State-by-state reference

For each state: entry, entry actions, per-duty-cycle work, transitions (with guard and governing timeout/property), messages sent/received, publications/subscriptions/counters touched.

### 5.1 INIT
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
- Author's todo: transitions are correct but the reasoning for the CANVASS->CANVASS move is not certain. (UNVERIFIED)
- Also: follower-log-replication page says entry to FOLLOWER_LOG_REPLICATION is possible from CANVASS, FOLLOWER_BALLOT or CANDIDATE_BALLOT.

### 5.3 NOMINATE
Title: *wait for nomination deadline to expire. If expiry is reached, this member becomes a candidate - calculates candidateTermId, clears voting records, moves to CANDIDATE_BALLOT. If another candidate gets there first, moves to FOLLOWER_BALLOT.* [src: nominate]
- **Entry:** from CANVASS after setting a random deadline (<= 500 ms).
- **Per duty cycle:** keep publishing **CanvassPosition every 100 ms** (others may be starting up).
- **On deadline expiry:** (a) `candidateTermId` = highest seen + 1; (b) store it in `node-state.dat` with current logPosition (where the next term will start) and current time; (c) clear voting records for other members and record a vote for itself for that candidateTermId; (d) move to **CANDIDATE role**; (e) go to **CANDIDATE_BALLOT** (which sends RequestVote).
- **RequestVote before deadline** (onRequestVote): stop waiting, vote, move to **FOLLOWER_BALLOT** (not CANDIDATE_BALLOT). The state-machine example says it waits "until the random nomination deadline expires, or it receives a NewLeadershipTerm from another member" - NOMINATE therefore can also receive NewLeadershipTerm; but message-handling says onNewLeadershipTerm is processed only in FOLLOWER_BALLOT, CANDIDATE_BALLOT or CANVASS. (UNVERIFIED conflict)
- **Exits:** CANDIDATE_BALLOT, FOLLOWER_BALLOT.

### 5.4 CANDIDATE_BALLOT
Title: *candidate requests votes and waits for them, moves to LEADER_LOG_REPLICATION if won, otherwise back to CANVASS.* [src: candidate-ballot]
- **Entry:** from NOMINATE (deadline expired).
- **Entry action:** send **RequestVote** to all others with: `logLeadershipTermId` (highest term in its Log Recording, **-1 if empty**), `logPosition` (highest position in its Log Recording = Archive appendPosition, **0 if empty**), `candidateTermId` (proposed next term). (Also carries candidate member id; onVote refers to `candidateMemberId` in the reply.)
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
- **Entry:** from CANDIDATE_BALLOT (won), or INIT (single node, de facto leader). No single-node special-casing: same code sends to zero followers; quorum threshold = 1, quorumPosition = own appendPosition, no AppendPosition needed.
- **Entry actions - Log Publication:** move to **LEADER role**; create the **Log Publication**. If the RecoveryPlan has a record of a previous Log, initial position = `appendPosition` (= Log Recording stop position), else 0. If the Log channel is **MDC** (UDP with no `endpoint` parameter), the other members' **Log endpoints are added as destinations** of the Log Publication.
- **Per duty cycle:** compute **quorumPosition** ([ClusterMember L874](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterMember.java#L874): the append position a majority has reached); publish **NewLeadershipTerm every 200 ms** (leader heartbeat interval); publish **CommitPosition** (logPosition = quorumPosition) on change or every 200 ms. The example also says it sends a NewLeadershipTerm to the follower to proclaim its win and publishes CommitPosition periodically for the entire term.
- **Received:** `AppendPosition` from followers (replicating or ready), `CanvassPosition` (records; replies NewLeadershipTerm to lower-term senders; **throws** if sender's logLeadershipTermId > own leadershipTermId - "a new election has been started during the current election"), `RequestVote`.
- **Guard to exit:** `quorumPosition >= leader appendPosition` (majority has a copy of the Log up to the leader's append position) -> **LEADER_REPLAY**. A minority may still be replicating or down; leader moves on regardless.
- Note: nobody has processed the Log yet; members are only ensuring enough have a matching Log Recording. Single-node cluster passes through because the Log Publication needs setting up (its Archive records from it; Clustered Service receives messages from it).
- Example page text: "The Followers sent their Log position in the Vote message" (Vote fields are not documented in these pages). (UNVERIFIED)

### 5.7 LEADER_REPLAY
Title: *leader replays any unprocessed entries from the end of its Log to itself, ensuring the whole Log has been processed.* [src: leader-replay]
- **Entry:** from LEADER_LOG_REPLICATION. A majority has a matching Recording, so all Recording entries are Committed.
- **Decision on entry:** `logPosition` = snapshot position if loaded else 0; `appendPosition` = end of Log Recording. If `logPosition < appendPosition` replay `[logPosition, appendPosition)`. If equal (no snapshot and no Log, or shutdown after snapshot with no later entries) -> straight to **LEADER_INIT**.
- Log replay mechanics: see section 8.1 (Consensus Module thread, Clustered Service thread, Replay Publication).
- **Per duty cycle (after setup):** publish NewLeadershipTerm "on an interval" (no value on this page; 200 ms elsewhere) and CommitPosition (from quorumPosition) on change or interval. quorumPosition is computed from `ClusterMember.logPosition` values, **not** the commit-pos Counter; leader's already = appendPosition; followers set when they send AppendPosition. A majority already match so quorumPosition = end of leader's Log Recording once followers' AppendPositions arrive.
- **Entry side effect:** reset every `ClusterMember.logPosition` to `NULL_POSITION` (LEADER_READY later needs at least one AppendPosition from each).
- **Exit:** LogReplay done when LogAdapter reaches `stopPosition` (= appendPosition) -> close LogReplay; `logPosition = appendPosition`; -> **LEADER_INIT**. commit-pos Counter = end of Recording; Clustered Service continues in background.

### 5.8 LEADER_INIT
Title: *start recording the Log Publication, ask ClusteredService to Subscribe to it.* [src: leader-init]
- **Entry:** from LEADER_REPLAY (Clustered Service may still be replaying).
- **Actions** (details in 8.2): `joinLogAsLeader` ([ConsensusModuleAgent L1651](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1651)): StartRecordingRequest2 (no existing recording in RecordingLog) or ExtendRecordingRequest2 (existing), Log channel + logStreamId **100** + `logSessionId` + `SourceLocation.LOCAL`; wait for `rec-pos` Counter (label contains logSessionId) -> read-only view = AppendPosition Counter; then wait for services ([L1726](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1726)): send JoinLog (logPosition = appendPosition, no maxLogPosition) and wait for ServiceAck.
- **Exit guard:** ServiceAck received -> **LEADER_READY**.

### 5.9 LEADER_READY
Title: *wait for followers to reach the leader's append position, then closes the Election.* [src: leader-ready]
- **Entry:** from LEADER_INIT (leader processed to end of Recording, Log Publication created and being recorded, Clustered Service subscribed).
- **Entry/each-cycle actions:** consensus module "update leader position" ([ConsensusModuleAgent L3066](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L3066)): set leader's `ClusterMember.logPosition = appendPosition` (also refreshes its last-updated timestamp; used for quorumPosition); `commitPosition = quorumPosition`, publish CommitPosition if changed or not sent for **200 ms**; set commit-pos counter = commitPosition; sweep uncommitted entries up to commitPosition (clears temporary Consensus Module state). Publish **NewLeadershipTerm every 200 ms**.
- **Received:** AppendPosition from followers (update ClusterMember). `CommitPosition` with a higher leadershipTermId than expected -> **exception** (new leader detected). `CanvassPosition` with higher logLeadershipTermId -> exception.
- **Exit guard:** the member(s) that voted for it have caught up (reached its logPosition), **or after a timeout of 10 seconds, a quorum of members has caught up**. At least one AppendPosition per follower is needed (positions were reset in LEADER_REPLAY).
- **Exit actions:** append **NewLeadershipTermEvent** to the Log (Log message, not the consensus NewLeadershipTerm; so term state is recreated at the right position on replay); notify ConsensusModuleAgent "election is complete" ([L1826](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1826)): prepare client sessions (startup: mark all closing with **TIMEOUT**, don't reconnect; else reconnect sessions that were OPEN, flag NewLeaderEvent pending, sent later in duty cycle [L2840](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L2840), clients then reconnect to new leader); Cluster Control Toggle -> **NEUTRAL**; new RecoveryPlan; **connect Ingress** ([L3540](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L3540)); agent sets `election = null`.
- Move to **CLOSED**.

### 5.10 FOLLOWER_LOG_REPLICATION
Title: *use Archive Replication to copy one missing leadership term (in part or whole) from the leader's Archive, then move back to CANVASS.* [src: follower-log-replication]
- **Entry:** from FOLLOWER_BALLOT, CANDIDATE_BALLOT or CANVASS on NewLeadershipTerm where the member is missing entries from before the start of the current leadership term (e.g. it died in an earlier term and the rest ran an Election).
- **Values captured in onNewLeadershipTerm:** `replicationLeadershipTermId` (term to replicate), `replicationStopPosition` (end of that term; always set, else Catchup would be used), `replicationTermBaseLogPosition` (start of term if replicating from the start, else `NULL_VALUE`; only used to update the Recording Log after replication).
- **Action:** replicate from current AppendPosition (end of local Log Recording) to `replicationStopPosition`, **one term at a time**; full mechanics in 8.3.
- **Per duty cycle:** Election sends **AppendPosition** to the leader periodically with the current replication position; watches `replicationCommitPosition` / `replicationDeadlineNs`.
- **Received:** `CommitPosition` from expected leader -> `replicationCommitPosition = logPosition` (if higher) and **`replicationDeadlineNs = now + leaderHeartbeatTimeoutNs (10 s)`**.
- **Exit:** replication done, apparatus torn down -> **CANVASS** (repeat per further term). INIT also stops replication if re-entered.

### 5.11 FOLLOWER_REPLAY
Title: *follower replays any unprocessed entries from the end of its Log to itself.* [src: follower-replay]
- **Entry:** from a number of states (FOLLOWER_BALLOT/CANVASS/CANDIDATE_BALLOT on NewLeadershipTerm with no replication needed; and after term replication via CANVASS). Log Recording matches leader's so all entries are Committed.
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
- **Variables:** `catchupJoinPosition` (= `logPosition` of last NewLeadershipTerm; leader's position when handled; ahead of start of current term; the thing that triggered Catchup), `catchupCommitPosition` (= `logPosition` of each CommitPosition received while in this state; moving target).
- **Each invocation:**
  1. `catchupPoll()` ([L1893](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1893)) up to `catchupCommitPosition`: (a) poll the LogAdapter/Log Subscription up to **min(AppendPosition, catchupCommitPosition)** - polling makes the agent process Log messages (tracks client sessions); (b) send **AppendPosition with `APPEND_POSITION_FLAG_CATCHUP`** to the leader (guard the leader uses for completion); (c) set its **commit-pos Counter** (used as limit by the Clustered Service polling the Log Subscription on its own thread).
  2. If position read is **"near"** `catchupCommitPosition` (**1/4 of a term length in the Log log buffer**), **add the live Log destination** (Log endpoint) to the Log Subscription. Only makes the Receiver listen on the Log endpoint; the leader isn't informed because the leader's Log Publication automatically adds all followers as destinations when created. (Author todo: "check this... haven't verified.") (UNVERIFIED)
  3. **Exit check:** commit-pos Counter has reached/passed **both** `catchupJoinPosition` and `catchupCommitPosition` **and** the Catchup endpoint has been removed (removed on StopCatchup) -> **FOLLOWER_LOG_INIT**.
- **Leader side:** on AppendPosition update ClusterMember logPosition, call `trackCatchupCompletion()` ([L1863](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1863)); if the follower has the CATCHUP flag and its logPosition has reached the position written by the LogPublisher, stop the Archive Replay session and send **StopCatchup**.
- **Exit state:** Catchup endpoint removed; receiving live Log via Log endpoint; leader's Archive Replay stopped.
- `CommitPosition` handling: if same leadershipTermId, follower has catchupJoinPosition, and from expected leader -> `catchupCommitPosition = logPosition`.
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
- Publish **AppendPosition** to the leader (position at end of its Log Recording, matching the leader's). Notify ConsensusModuleAgent "election is complete" ([L1826](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1826)), a cut-down LEADER_READY: Cluster Control Toggle -> **NEUTRAL** (was INACTIVE from INIT); new RecoveryPlan; connect Ingress ([L3540](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L3540)); `election = null`.
- **Exit:** **CLOSED**. No wait for any other condition.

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
| 5 | CANVASS | NOMINATE | member is a candidate (unanimous: heard from all & highest term/position; quorum: majority heard-from after timeout); random nomination deadline set | 60 s (first canvass after startup, `aeron.cluster.startup.canvass.timeout`) / 10 s since last leader message (`aeron.cluster.leader.heartbeat.timeout`); deadline up to 500 ms (half of `aeron.cluster.election.timeout` = 1 s) | canvass |
| 6 | CANVASS | FOLLOWER_BALLOT | RequestVote received and voted FOR | - | canvass, message-handling |
| 7 | CANVASS | CANVASS | general NewLeadershipTerm with `logLeadershipTermId` != own | re-sends CanvassPosition (100 ms) | canvass, message-handling |
| 8 | CANVASS | FOLLOWER_LOG_REPLICATION | direct NewLeadershipTerm; `appendPosition < termBaseLogPosition` (missing earlier term entries) | - | canvass, message-handling |
| 9 | CANVASS | FOLLOWER_REPLAY | direct NewLeadershipTerm; `appendPosition == termBaseLogPosition` | - | canvass, message-handling |
| 10 | NOMINATE | CANDIDATE_BALLOT | nomination deadline expired (candidateTermId = highest+1 stored in node-state.dat, self-vote recorded, role CANDIDATE) | deadline <= 500 ms | nominate |
| 11 | NOMINATE | FOLLOWER_BALLOT | RequestVote received before deadline and voted FOR | - | nominate, message-handling |
| 12 | CANDIDATE_BALLOT | LEADER_LOG_REPLICATION | `isUnanimousLeader` (all voted for it), or at election timeout `isQuorumLeader` (majority, none against); sets `leadershipTermId = candidateTermId` | 1 s election timeout | candidate-ballot |
| 13 | CANDIDATE_BALLOT | CANVASS | election timeout without win | 1 s | candidate-ballot |
| 14 | CANDIDATE_BALLOT | FOLLOWER_LOG_REPLICATION / FOLLOWER_REPLAY | NewLeadershipTerm from another member that became leader (same term) | - | candidate-ballot |
| 15 | CANDIDATE_BALLOT | FOLLOWER_BALLOT | (DERIVED) RequestVote with higher candidateTermId and acceptable log -> positive Vote | - | message-handling |
| 16 | FOLLOWER_BALLOT | FOLLOWER_LOG_REPLICATION | NewLeadershipTerm; Log Recording lacks entries up to start of new term | within 1 s | follower-ballot |
| 17 | FOLLOWER_BALLOT | FOLLOWER_REPLAY | NewLeadershipTerm; Log Recording contains entries up to start of new term | within 1 s | follower-ballot |
| 18 | FOLLOWER_BALLOT | CANVASS | timed out waiting for NewLeadershipTerm; or NewLeadershipTerm with mismatched logLeadershipTermId | 1 s | follower-ballot, message-handling |
| 19 | LEADER_LOG_REPLICATION | LEADER_REPLAY | `quorumPosition >= appendPosition` | NewLeadershipTerm/CommitPosition every 200 ms meanwhile | leader-log-replication |
| 20 | LEADER_REPLAY | LEADER_INIT | LogAdapter reached `stopPosition` (= appendPosition), or `logPosition == appendPosition` on entry | - | leader-replay |
| 21 | LEADER_INIT | LEADER_READY | ServiceAck received (Clustered Service subscribed to Log at startPosition) after rec-pos counter exists | - | leader-init |
| 22 | LEADER_READY | CLOSED | followers who voted for it caught up to its logPosition, or quorum caught up after timeout; NewLeadershipTermEvent appended; ingress connected | 10 s (quorum), 200 ms heartbeats | leader-ready |
| 23 | FOLLOWER_LOG_REPLICATION | CANVASS | replication of the one term complete | `replicationDeadlineNs` = now + 10 s refreshed by CommitPosition | follower-log-replication, message-handling |
| 24 | FOLLOWER_REPLAY | FOLLOWER_CATCHUP_INIT | replay done and `catchupJoinPosition` set | - | follower-replay |
| 25 | FOLLOWER_REPLAY | FOLLOWER_LOG_INIT | replay done and `catchupJoinPosition` not set | - | follower-replay |
| 26 | FOLLOWER_CATCHUP_INIT | FOLLOWER_CATCHUP_AWAIT | Log Subscription + Catchup destination created, endpoint resolved, CatchupPosition sent | - | follower-catchup-init |
| 27 | FOLLOWER_CATCHUP_AWAIT | FOLLOWER_CATCHUP | Image connected at follower's log position; recording started; rec-pos counter found; JoinLog ServiceAck | - | follower-catchup-await |
| 28 | FOLLOWER_CATCHUP | FOLLOWER_LOG_INIT | commit-pos Counter >= catchupJoinPosition and >= catchupCommitPosition AND Catchup endpoint removed (StopCatchup received) | `near` = 1/4 term length adds live destination | follower-catchup |
| 29 | FOLLOWER_LOG_INIT | FOLLOWER_READY | Log Subscription already exists | - | follower-log-init |
| 30 | FOLLOWER_LOG_INIT | FOLLOWER_LOG_AWAIT | Log Subscription absent: create it + add Log endpoint ("created Log Subscription") | - | follower-log-init |
| 31 | FOLLOWER_LOG_AWAIT | FOLLOWER_READY | leader connected; joined Log as follower; recording.log updated | - | follower-log-await |
| 32 | FOLLOWER_READY | CLOSED | AppendPosition published; election complete; ingress connected | - | follower-ready |

Rows 15, 7 (CANVASS->CANVASS guard in message-handling terms) and the "timeout from NOMINATE state" are (DERIVED) from combining pages. The elections overview says NewLeadershipTerm may be processed in CANVASS, FOLLOWER_BALLOT and CANDIDATE_BALLOT only.

---

## 7. Consensus message handling (message x state matrix)

**What this is:** the Election handlers for each consensus message. Messages arrive on the Consensus channel; the agent forwards them to the Election if one exists. The handling is described per-message because some messages can be received in several states or when not expected. [src: elections/message-handling]

Handlers: `onCanvassPosition` ([Election L279](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L279)), `onRequestVote` ([L325](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L325)), `onVote` ([L368](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L368)), `onNewLeadershipTerm` ([L397](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L397)), `onTruncateLogEntry()` ([L582](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L582)), `handleError()` ([L252](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L252)), `onAppendPosition` ([L511](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L511)), `onCommitPosition` ([L537](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L537)), `onReplayNewLeadershipTermEvent` ([L562](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/Election.java#L562)), `ConsensusModuleAgent.onCatchupPosition` ([L1072](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1072)), `ConsensusModuleAgent.onStopCatchup` ([L1094](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1094)).

### 7.1 Matrix (message x state -> action). Cells blank/"-" = the page lists no action for that state (UNVERIFIED that nothing happens).

| Message | INIT | CANVASS | NOMINATE | CANDIDATE_BALLOT | FOLLOWER_BALLOT | LEADER_LOG_REPLICATION | LEADER_READY | FOLLOWER_LOG_REPLICATION | FOLLOWER_CATCHUP | FOLLOWER_REPLAY |
|---|---|---|---|---|---|---|---|---|---|---|
| CanvassPosition | - | record sender term/pos; if I'm leader and sender log term < my term: send NewLeadershipTerm | same (record; leader reply) | record | record | record; **throw** if sender logLeadershipTermId > my leadershipTermId (new election started during current) | same throw | - | - | - |
| RequestVote | - | rules 1-3: maybe positive Vote -> FOLLOWER_BALLOT | positive Vote -> FOLLOWER_BALLOT (stop waiting) | may vote positive -> FOLLOWER_BALLOT | may vote positive (re-ballot) | (leader) negative Vote + NewLeadershipTerm to sender if sender log less recent | same | - | - | - |
| Vote | - | - | - | **record** if candidateTermId & candidateMemberId match | - | - | - | - | - | - |
| NewLeadershipTerm | - | **process** (tells it leader & term) | (example page says wait ends on it; handler list excludes) | **process** if same term | **process** if same term | - | - | - | - | - |
| AppendPosition (to leader) | **ignored** | record + trackCatchupCompletion if msg term <= own | same | same | same | same | same (this is how LEADER_READY learns follower positions) | same | same | same |
| CommitPosition (to follower) | **ignored** | - | - | - | - | - | **throw** if msg leadershipTermId higher than expected | replicationCommitPosition = logPosition (if higher); replicationDeadlineNs = now + 10 s | catchupCommitPosition = logPosition (same term, catchupJoinPosition set, from expected leader) | - |
| NewLeadershipTermEvent (Log msg) | - | - | - | - | - | - | - | - | **process**: add term to recording log, remember logPosition, logLeadershipTermId = leadershipTermId | **process** (same) |
| CatchupPosition | handled in agent (leader, even outside Election) | | | | | | | | | |
| StopCatchup | handled in agent (follower) | | | | | | | | | |

(DERIVED matrix: blank states for CanvassPosition/AppendPosition columns reflect that the page describes handlers generally, with explicit state conditions only where stated.)

### 7.2 onCanvassPosition (`CanvassPosition`)
1. Record the other member's `logLeadershipTermId` and `logPosition` in its `ClusterMember`.
2. If current member is **leader** and other's `logLeadershipTermId < current leadershipTermId` -> send **NewLeadershipTerm** to the other member.
3. If other's `logLeadershipTermId > current leadershipTermId` and current member is in **LEADER_LOG_REPLICATION or LEADER_READY** -> **throw exception** (a new election started during the current election). [src: message-handling]

### 7.3 onRequestVote (`RequestVote`) - see 4.3.

### 7.4 onVote (`Vote`) - see 4.4. Recorded only if (CANDIDATE_BALLOT) and (candidateTermId matches) and (candidateMemberId is me). Recorded positive or negative in the sender's ClusterMember.

### 7.5 onNewLeadershipTerm (`NewLeadershipTerm`) - detailed algorithm
Processed **only if** the member is (a) in FOLLOWER_BALLOT or CANDIDATE_BALLOT **for the same leadership term** (waiting on the outcome the leader now announces), or (b) in CANVASS (probably just started; message tells it the leader and the current term). [src: message-handling]
1. **Match check:** the message's `logLeadershipTermId` = term of the last entry in the **leader's** Log Recording; some other fields relate to that term, so it must match the follower's `logLeadershipTermId`. If not -> follower **returns to CANVASS**, sends another CanvassPosition containing its logLeadershipTermId; the leader replies **specifically** with a NewLeadershipTerm with matching logLeadershipTermId, which tells it about its next term and the current term. (After "a few more checks".)
2. **Truncation check:** `nextTermBaseLogPosition` = start of the next term after `logLeadershipTermId`. That next term **should be empty on the follower**. If not, it holds **uncommitted entries** conflicting with the leader's Log (Raft paper figures 7d and 7f - see Raft - Other Log Examples). The follower runs `onTruncateLogEntry()` which truncates the Log and throws an Exception; caught in the agent duty cycle, which calls `handleError()` on the Election -> **INIT**, starting again with the truncated Log.
3. **Record values**, most importantly `catchupJoinPosition`: if message `logPosition` (leader) > follower's `appendPosition`, the leader has entries in the *current* term (logLeadershipTermId matches) not on the follower (leader already started appending without it) -> `catchupJoinPosition = logPosition`; used later to check whether Catchup is required and as a test for "nearly caught up".
4. **Replication check:** if follower's `appendPosition` is **before the start of the current term** (`termBaseLogPosition` in message) -> needs Replication of one or more earlier terms: either the rest of its current term (stopped part-way) or the next term (stopped at the end) - one term at a time. Records replication positions (`replicationLeadershipTermId`, `replicationStopPosition`, `replicationTermBaseLogPosition`) -> **FOLLOWER_LOG_REPLICATION**.
5. If `appendPosition` is **at the start of the current term** -> no replication -> **FOLLOWER_REPLAY**.
(Page todo: "wall of text needs a diagram".)

#### NewLeadershipTerm fields (from examples) [src: state-machine]
`logLeadershipTermId` (echoed from CanvassPosition), `nextLeadershipTermId`, `nextTermBaseLogPosition`, `nextLogPosition` (-1 = not ended / still appending), then current-term fields: `leadershipTermId`, `termBaseLogPosition`, `logPosition` (leader's current position), `leaderRecordingId` (recordingId to replicate), `timestamp`, `leaderMemberId`, `logSessionId`, `appVersion`, `isStartup`. The first block is a response to a CanvassPosition; the second is about the current term.

### 7.6 onAppendPosition (`AppendPosition`)
- Assumes only followers send AppendPosition to the new leader. Ignored in INIT.
- If `msg.leadershipTermId <= own leadershipTermId`: record sender's leadershipTermId and appendPosition in ClusterMember; call `consensusModuleAgent.trackCatchupCompletion()`.
- `trackCatchupCompletion()`: if the follower **has a catchup replay session** and **its logPosition matches the leader's** and **it has a catchup replay correlation id** -> leader asks its Archive to **stop the replay** to that session, then sends **StopCatchup**; follower removes `catchupLogDestination` from the logAdapter on receipt.
- AppendPosition fields: `leadershipTermId`, `logPosition`, `followerMemberId`, `flags` (flags=1 = `APPEND_POSITION_FLAG_CATCHUP` = catchup mode). [src: state-machine, follower-catchup]

### 7.7 onCommitPosition (`CommitPosition`, leader -> followers)
Ignored in INIT.
- **FOLLOWER_CATCHUP:** if same `leadershipTermId`, follower has `catchupJoinPosition`, and message is from the expected leader -> `catchupCommitPosition = logPosition`.
- **FOLLOWER_LOG_REPLICATION:** if from expected leader -> `replicationCommitPosition = logPosition` (if higher); `replicationDeadlineNs = now + leaderHeartbeatTimeoutNs (10 s)`.
- **LEADER_READY:** if `leadershipTermId` is higher than expected -> **exception** (new leader detected).
- Fields: `leadershipTermId`, `logPosition` (consensus position = minimum position written to Log Recording across a majority), `leaderMemberId`.

### 7.8 onReplayNewLeadershipTermEvent (Log message `NewLeadershipTermEvent`)
Two variants of "new leadership term" exist: **NewLeadershipTerm** (Consensus message between members during an Election, or outside one if a member starts while others are in a term) and **NewLeadershipTermEvent** (Log message, written at the end of an Election in LEADER_READY). This handler is for the Log version, invoked during an Election when the Log is replayed; it indicates there was an Election at that point so a new term starts. **Processed only in FOLLOWER_CATCHUP and FOLLOWER_REPLAY.** Actions: add the new leadership term to the recording log; remember `logPosition`; set `logLeadershipTermId = leadershipTermId` from the message. [src: message-handling]

### 7.9 onCatchupPosition (`CatchupPosition`) - `ConsensusModuleAgent`
Handled in the agent, not Election, because the leader handles it when not in an Election. Leader looks up the follower's `ClusterMember`, checks it is **not already replaying**, asks its Archive to start a **Replay session** replaying the **Log Recording to the Catchup endpoint in the message from the `logPosition` in the message**, and stores the replay **sessionId in the ClusterMember**. Fields: `leadershipTermId`, `logPosition`, `followerMemberId`, `catchupEndpoint`.

### 7.10 onStopCatchup (`StopCatchup`) - `ConsensusModuleAgent`
Sent leader -> follower when it has caught up to live Log position; follower removes its Catchup endpoint from its Log Subscription. Doesn't interact with the Election directly. Fields: `leadershipTermId`, `followerMemberId`. (Example shows leadershipTermId=3 although term is 2 - unexplained; UNVERIFIED.)

---

## 8. Log replay, replication, catch-up mechanics

### 8.1 Log Replay (LEADER_REPLAY and FOLLOWER_REPLAY) [src: leader-replay, follower-replay]
Replaying the Log = using Archive Replay to replay the unprocessed part of the Log Recording into the Consensus Module and Clustered Service (different threads), via a **private local IPC channel**, not the Log Publication (no publishing to followers, no re-recording). The CM also processes the Log because it maintains state like client sessions that must be rebuilt.

**Consensus Module thread:**
1. Create a `LogReplay` ([LogReplay.java](https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/LogReplay.java)) object with: `logPosition` (start), `appendPosition` (end), a client for the local Archive, the Log Recording id, the `LogAdapter` (handler for replayed messages).
2. LogReplay sends a **ReplayRequest** using ConsensusModule `replayChannel` (default `aeron:ipc`) and `replayStreamId` (default **103**). Archive starts a **ReplaySession** that creates a Publication on that channel/stream; the Archive client returns its `sessionId` = `logSessionId`.
3. LogReplay adds a **Subscription** for (replayChannel, replayStreamId, logSessionId).
4. Reset each `ClusterMember.logPosition` to `NULL_POSITION` (LEADER_READY needs >=1 AppendPosition from each follower).
5. Election repeatedly invokes the LogReplay: check ReplaySession connected (Subscription has an Image with logSessionId). On Image: (a) give it to the ConsensusModuleAgent's `LogAdapter` (polls the Image, replays into the agent); (b) ask the agent to send **JoinLog** to the Clustered Service (replayChannel, replayStreamId, logSessionId, startPosition, stopPosition); (c) **wait for ServiceAck** (Clustered Service subscription connected and at startPosition) - without this, a fast CM could finish and disconnect so the Replay Publication closes before the Clustered Service subscribes.
6. Then LogReplay asks the agent to poll replay messages: LogAdapter reads them and calls `onReplayXXX()` methods such as `onReplaySessionOpen()` ([L1492](https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java#L1492)). After each poll the agent updates the **commit-pos Counter** to the new Log position, **gating** the ClusteredService so it doesn't get ahead.
7. Done when LogAdapter reaches **stopPosition** (= appendPosition). Then: close LogReplay (LogAdapter disconnects from Image, sets its logPosition to Image position, closes the Image's Subscription; Clustered Service has its own Subscription which stays open); `logPosition = appendPosition`; -> LEADER_INIT (leader).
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

**Replay Publication:** has **2 Subscriptions** (CM and Clustered Service - page doesn't name the second owner explicitly); the ReplaySession closes after both reach the end of the Replay (it has published to end position).

**Follower variant (FOLLOWER_REPLAY):** same, no NewLeadershipTerm/CommitPosition publishing; exits via catchupJoinPosition test. Example ReplayRequest (member 0 CM -> its own Archive): `controlSessionId=537541647, correlationId=116, recordingId=0, position=0 (no snapshot), length=4064 (stop at C), replayStreamId=103, fileIoMaxLength=-1, replayToken=-1, replayChannel='aeron:ipc'`.

### 8.2 JoinLog / leader join mechanics (LEADER_INIT) [src: leader-init]
- `joinLogAsLeader`: passes Election's `logSessionId` (= sessionId of the Log Publication created in LEADER_LOG_REPLICATION; the single session, "extra security").
- RecordingLog has no recording -> **StartRecordingRequest2**; existing -> **ExtendRecordingRequest2** (record at end). Args: Log channel, `logStreamId` (**100**), `logSessionId`, **SourceLocation.LOCAL** (leader is the sending end of UDP; Archive reads sending log buffer directly via a **Spy subscription** instead of round-tripping via UDP).
- Archive creates **RecordingPos (`rec-pos`) Counter** with `logSessionId` in the label. CM waits for it, creates a read-only view = **AppendPosition Counter**.
- CM sends JoinLog (logPosition = appendPosition, i.e. end of the Log where the new Recording starts; **no maxLogPosition**); waits for ServiceAck.
- The leader CM does **not subscribe** to the Log itself: it appends to the Log as it processes live messages (client session tracking, no consensus needed).
- **JoinLog payload comparison:**

| logPosition | maxLogPosition | memberId | logSessionId | logStreamId | isStartup | role | logChannel |
|---|---|---|---|---|---|---|---|
| 0 (LEADER_REPLAY) | 1312 | 0 | 1448296859 | 103 | TRUE | 0 (FOLLOWER) | `aeron:ipc?session-id=1448296859` |
| 1312 (LEADER_INIT) | Long.MAX_VALUE | 0 | 1448296858 | 100 | TRUE | 2 (LEADER) | `aeron-spy:aeron:udp?tags=69|session-id=1448296858|alias=log` |

- LEADER_REPLAY row: connect to Archive over IPC with replay stream 103, replay from `logPosition` 0 (could be a snapshot position) to `maxLogPosition` 1312 (end of Recording); role hardcoded FOLLOWER (0).
- LEADER_INIT row: connect to own Log Publication at current position 1312; logChannel is the UDP channel followers subscribe to but via **Spy subscription** because the service is on the sending machine; logStreamId 100; role LEADER (2).
- Clustered Service side: captures values into ActiveLogEvent; if still reading an Image for LogReplay, does nothing until complete; then subscribes at start position, waits for Image, sends ServiceAck; if `isStartup=false` (election during running cluster, e.g. leader died and this member won), then creates **Egress Publications** for each client session.
- Role values shown: 0 = FOLLOWER, 2 = LEADER (so 1 = CANDIDATE, DERIVED/OUTSIDE-SOURCE; the page shows only 0 and 2).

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
- Leader's Archive replays straight into the **follower's Log log buffer** (where live Log would arrive); follower processes it and its Archive appends it to the Log Recording. When "near" live position D (**1/4 of Log log buffer term length**) the follower also subscribes to the live Log -> two senders write to different parts of the same log buffer (replay from C onwards; live starts probably beyond D). When they overlap, replay is stopped and the follower processes the live stream seamlessly = **replay merge**.
- A follower restarted in the **same leadership term** skips Archive Replication and goes straight to Catchup.
- If all members start together, the leader doesn't start appending to the new term until all followers are ready -> no catchup needed (FOLLOWER_REPLAY -> FOLLOWER_LOG_INIT). [src: state-machine]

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
| 6 | M2 | NOMINATE | waits for deadline or NewLeadershipTerm; keeps sending CanvassPosition |
| 7 | M1 | CANVASS | receives M2's CanvassPosition; also a candidate; sets deadline -> NOMINATE |
| 8 | M1 | NOMINATE | deadline expires first: clears votes, votes for self (3-node: needs one more) -> CANDIDATE_BALLOT |
| 9 | M1 | CANDIDATE_BALLOT | sends RequestVote, awaits Vote (FOR/AGAINST) |
| 10 | M2 (Follower) | NOMINATE | gets RequestVote before deadline; sends Vote FOR; becomes follower -> FOLLOWER_BALLOT |
| 11 | Follower | FOLLOWER_BALLOT | waits for result (split vote -> all restart in CANVASS, new term) |
| 12 | M1 | CANDIDATE_BALLOT | records Vote, wins ("landslide") -> LEADER_LOG_REPLICATION (if timed out -> CANVASS) |
| 13 | Leader | LEADER_LOG_REPLICATION | sends NewLeadershipTerm to follower; periodic CommitPosition for whole term; creates Log Publication; waits for quorum at same position; followers have same entries -> LEADER_REPLAY |
| 14 | Leader | LEADER_REPLAY | Archive replays Log Recording from snapshot position (or start) to CM and Clustered Service (CM only tracks client sessions); periodic NewLeadershipTerm + CommitPosition (changes or periodic); when done -> LEADER_INIT |
| 15 | Follower | FOLLOWER_BALLOT | gets NewLeadershipTerm: M1 won; no missing entries -> FOLLOWER_REPLAY |
| 16 | Follower | FOLLOWER_REPLAY | replays Log to itself -> FOLLOWER_LOG_INIT |
| 17 | Leader | LEADER_INIT | Archive records Log Publication; Clustered Service listens -> LEADER_READY |
| 18 | Follower | FOLLOWER_LOG_INIT | creates Log Subscription (not yet existing) -> FOLLOWER_LOG_AWAIT (if catchup had been done, subscription exists -> FOLLOWER_READY) |
| 19 | Follower | FOLLOWER_LOG_AWAIT | Archive records the Log Subscription; Clustered Service listens -> FOLLOWER_READY |
| 20 | Leader | LEADER_READY | waits for followers at end of Leader's Log Recording (positions reset in LEADER_REPLAY: needs >=1 AppendPosition each); keeps publishing CommitPosition and NewLeadershipTerm |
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
When written amount is "near" D (quarter of Log log buffer term length) M0 adds the live Log destination: two sources (Catchup & Live) write into its Log log buffer; they overlap when Catchup entries reach the start of Log-stream entries. When the leader gets an AppendPosition confirming catch-up to the leader's Log end, it stops the Archive replay on the Catchup stream and sends `StopCatchup { leadershipTermId=3, followerMemberId=0 }` (the 3 vs 2 is an unexplained inconsistency on the page; UNVERIFIED).
StopCatchup triggers M0 to remove the Catchup destination; replay merge complete; -> FOLLOWER_LOG_INIT; Election quickly steps through the last few states and closes; M0 is a working member.

### 9.3 Deep Dives page (Follower offline scenario) [src: deep-dives]
The author added logging to his copy of Aeron: every Cluster and Archive message logged plus key points such as Election state changes, each line with a stack trace; a post-processor produces a markdown file (not released; "needs tidying"). One scenario is provided on the next page (generated page except an inserted image; every log line is click-expandable showing message contents and call stack). Scenario: starts a 3 node cluster, **kills one follower, doesn't restart it until a few leadership terms later**; on start it **replicates 2 or 3 leadership terms, then uses catchup on the latest leadership term**. (Scenario's own page is not part of this chapter's sources.)

---

## 10. Messages exchanged in Elections (quick catalogue)

| Message | Direction | Fields shown in source | Sent by / when |
|---|---|---|---|
| CanvassPosition | any member -> all (and to leader) | `logLeadershipTermId, logPosition, leadershipTermId, followerMemberId, protocolVersion` | CANVASS and NOMINATE, every 100 ms |
| RequestVote | candidate -> all | `logLeadershipTermId` (-1 if empty), `logPosition` (0 if empty), `candidateTermId` (+ candidate member id) | CANDIDATE_BALLOT entry |
| Vote | member -> candidate | `candidateTermId`, `candidateMemberId`, positive/negative (other fields not documented in these pages) | reply to RequestVote |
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

## Expert FAQ

1. **What triggers an Election?** Agent start, plus: unexpected RequestVote/NewLeadershipTerm/CommitPosition from a newer term; RecordingSignalEvent saying the Archive unexpectedly stopped recording the Log; leader hasn't received AppendPosition from enough followers in 10 s; follower hasn't received CommitPosition in 10 s; follower's Log Image closes.
2. **What is the first state and why?** INIT: clears old state (role -> FOLLOWER, close Ingress Subscription, remove Catchup/Live destinations, close LogAdapter Image and LogPublisher Publication, Cluster Control Toggle INACTIVE, stop Archive recording the Log, new RecoveryPlan, close cluster sessions, stop replication/catchup replay/LogReplay) and sets `candidateTermId = max(leadershipTermId, node-state.dat value)`.
3. **How does a single-node cluster elect itself?** INIT -> LEADER_LOG_REPLICATION directly; no special-case code; quorum threshold 1, quorumPosition = own appendPosition; it still passes through LEADER_LOG_REPLICATION to create the Log Publication.
4. **How often are CanvassPositions sent?** Every 100 ms in CANVASS and NOMINATE.
5. **What are the canvass timeouts?** 60 s since entering CANVASS for the first CANVASS after startup (`aeron.cluster.startup.canvass.timeout`); otherwise 10 s since last NewLeadershipTerm/CommitPosition from the leader (`aeron.cluster.leader.heartbeat.timeout`). They apply to becoming a quorum candidate when not all members were heard from.
6. **What is the election timeout and where is it used?** 1 s (`aeron.cluster.election.timeout`): CANDIDATE_BALLOT unanimous->quorum check and fail-to-CANVASS timeout; FOLLOWER_BALLOT wait for NewLeadershipTerm; nomination deadline is random up to half of it (500 ms).
7. **What is a unanimous vs quorum candidate?** Unanimous: heard from all, highest term/position, proceeds immediately. Quorum: not heard from all, timeout expired, heard from a majority.
8. **What is the Raft election restriction in Aeron terms?** Candidate must have highest/joint-highest logPosition within highest/joint-highest logLeadershipTermId; members with more recent entries return a negative Vote.
9. **When is a Vote negative?** If `candidateTermId <= own candidateTermId`, or the voter has more recent log entries (higher term or equal term and higher position). A leader voter also sends the candidate a NewLeadershipTerm.
10. **In which states can a member give a positive vote?** CANVASS, NOMINATE, CANDIDATE_BALLOT, FOLLOWER_BALLOT (after passing the two negative checks); it then updates node-state.dat and goes to FOLLOWER_BALLOT.
11. **What does a candidate send and what do the fields mean?** RequestVote: `logLeadershipTermId` (-1 if empty), `logPosition` (Archive appendPosition, 0 if empty), `candidateTermId` (highest seen + 1).
12. **How is candidateTermId chosen and stored?** NOMINATE: highest seen +1, stored in node-state.dat with logPosition and timestamp; voters also store the value from a RequestVote they accept.
13. **When does a candidate win?** `isUnanimousLeader` (all, including self, voted for it) immediately; else after 1 s `isQuorumLeader` (majority and no vote against). It sets `leadershipTermId = candidateTermId`.
14. **What if the vote splits?** The ballot times out (1 s) and goes back to CANVASS; a new term id is consumed; random nomination deadlines reduce repeat clashes.
15. **Does one veto block a quorum win?** Yes - quorum leader requires a majority with no votes against; a vote against prevents isQuorumLeader (unanimity is impossible too).
16. **What does a follower do on NewLeadershipTerm?** (CANVASS/FOLLOWER_BALLOT/CANDIDATE_BALLOT only) check logLeadershipTermId matches (else CANVASS), truncate+INIT if next term not empty, set catchupJoinPosition if leader's logPosition > own appendPosition, FOLLOWER_LOG_REPLICATION if appendPosition < termBaseLogPosition, else FOLLOWER_REPLAY.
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
31. **What does LEADER_READY wait for?** AppendPosition from members who voted for it showing they reached its logPosition, or after 10 s a quorum caught up. Positions were reset to NULL_POSITION in LEADER_REPLAY so at least one AppendPosition is required.
32. **What happens at Election completion?** Leader appends NewLeadershipTermEvent; sessions prepared (startup: all closed with TIMEOUT; otherwise reconnect OPEN ones with pending NewLeaderEvent); Control Toggle NEUTRAL; new RecoveryPlan; Ingress connected; `election = null`.
33. **How is a follower's completion different?** FOLLOWER_READY publishes AppendPosition, then toggles NEUTRAL, new RecoveryPlan, connects Ingress, election=null - no NewLeadershipTermEvent and no session handling.
34. **What is the difference between NewLeadershipTerm and NewLeadershipTermEvent?** Former = Consensus message between members; latter = Log message appended in LEADER_READY and handled (only in FOLLOWER_CATCHUP and FOLLOWER_REPLAY) by onReplayNewLeadershipTermEvent to rebuild term state when replaying.
35. **What is the Catchup "near" threshold?** 1/4 of a term length in the Log log buffer relative to catchupCommitPosition; then add the live Log destination.
36. **What does the Catchup flag do?** `APPEND_POSITION_FLAG_CATCHUP` (flags=1) in AppendPosition marks catchup mode; the leader uses it as a guard for trackCatchupCompletion.
37. **How does Catchup end?** Leader sees follower logPosition reached the LogPublisher position, has the catchup session id/correlation id, stops its Archive replay, sends StopCatchup; follower removes the catchup destination; follower exits FOLLOWER_CATCHUP when commit-pos >= catchupJoinPosition and catchupCommitPosition and the endpoint is removed.
38. **Why does FOLLOWER_CATCHUP_INIT resolve the Catchup endpoint?** If configured with port 0 the ephemeral port is only known after binding; it must be sent to the leader in CatchupPosition (example localhost:9005).
39. **Why is the Log Subscription MDC with manual control?** So no publications connect automatically; destinations (Catchup, then live Log) are added explicitly.
40. **What if a follower's next term isn't empty?** It has uncommitted conflicting entries (Raft figs 7d/7f); onTruncateLogEntry truncates and throws; handleError -> INIT.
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
