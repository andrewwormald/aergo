# Chapter 6 - Aeron Cluster: Consensus Module and Clustered Service

Scope: the two per-member components of an Aeron Cluster node (Aeron 1.47.0 per the source site): the **Consensus Module** (ConsensusModule / ConsensusModuleAgent: Raft-style consensus, client sessions, log append, timers, authentication) and the **Clustered Service** (ClusteredServiceContainer / ClusteredServiceAgent: runs the application state machine from the Log). Elections themselves, the wire schema of each message, and the overall snapshot procedure are covered in other chapters; this chapter only records what the assigned pages say about them.

Source tags: `[src: aeron-cluster/<page>]` = page on theaeronfiles.com. GitHub links are given as `[gh: <Class>]` with URLs in the "Source index" at the end. Pinned-line links (1.47.0) are noted where the page links them.

Conventions: "CM" = Consensus Module, "CMA" = ConsensusModuleAgent, "CSA" = ClusteredServiceAgent, "CS" = Clustered Service. "ClusteredService" (one word) = the application interface implementation; "Clustered Service" = the whole component (app + Aeron support code) [src: aeron-cluster/clustered-service].

Caveat on coverage: several things sometimes expected here (an `onRoleChange` / `onTerminate` callback, ServiceAck wire fields, CM `State` values other than ACTIVE, snapshot-taking procedure ordering across CM/services, byte offsets of the snapshot records) are **not described on the assigned pages**. Where relevant this is flagged `(NOT IN SOURCE)`. Page text mentions only the callbacks listed in section 12.

---

## 1. Big picture

A cluster member = Media Driver + Archive + Consensus Module + one or more Clustered Services (each its own container/agent/thread) [src: aeron-cluster/clustered-service].

```
                          clients (Ingress -> any member; Egress <- leader)
                                      |
   +----------------------------------v------------------------------------+
   |  Consensus Module (ConsensusModuleAgent)                                |
   |   IngressAdapter  ConsensusAdapter  LogAdapter  ConsensusModuleAdapter  |
   |   LogPublisher    ConsensusPublisher  EgressPublisher  ServiceProxy     |
   |   ClusterMember[] RecordingLog  NodeStateFile  ClusterMarkFile          |
   +-----|------------------------------------------^-----------------------+
         | service stream (IPC pub)                 | consensus-module stream (IPC)
         | JoinLog, ServiceTerminationPosition,     | ScheduleTimer, CancelTimer, CloseSession,
         | RequestServiceAck                        | ServiceAck, SessionMessageHeader (app->Log)
   +-----v------------------------------------------|-----------------------+
   |  Clustered Service (ClusteredServiceAgent)                              |
   |   ServiceAdapter  ConsensusModuleProxy  BoundedLogAdapter(Log sub, <=commit-pos)
   |   ClientSession(s) -> Egress Publication (leader only)  ClusteredService (your app)
   +-------------------------------------------------------------------------+
         ^
         | Log (leader MDC Publication -> followers' Log Subscriptions; also recorded by Archive)
```

Key design rules from the pages:
- The Clustered Service takes **all input from the Log** (not directly from clients or from the CM service channel), so every service sees the same ordered stream [src: aeron-cluster/clustered-service/message-handling].
- CM-to-service control messages (JoinLog, ServiceTerminationPosition, RequestServiceAck) are handled by the CSA and never reach the ClusteredService, so they are "not a second channel of inputs that could cause inconsistent state across the ClusteredServices" [src: aeron-cluster/clustered-service/message-handling].
- The leader has the "official" clock; the timestamp it stamps on each Ingress message becomes the cluster time seen by all [src: aeron-cluster/consensus-module/message-handling].

---

## 2. Consensus Module: construction and startup

What this is: the `ConsensusModule` class only configures/creates a `ConsensusModuleAgent` and holds a reference to the AgentRunner/AgentInvoker so it can close it on shutdown. All consensus work is in the Agrona Agent `ConsensusModuleAgent` [src: aeron-cluster/consensus-module] [gh: ConsensusModule] [gh: ConsensusModuleAgent].

### 2.1 Configuration and Context
| Item | Detail |
|---|---|
| `ConsensusModule.Configuration` | inner class: static methods reading System properties + defaults; "fairly chunky, at 1000+ lines" (1.47.0 L337) |
| `ConsensusModule.Context` | inner class: programmable config object, "huge, 3000+ lines" (1.47.0 L1440). Defaults many values from Configuration; override in code before passing to ConsensusModule |
| Other | little else in the class besides `launch(Context)` (L289) and the constructor (L235) |

### 2.2 `ConsensusModule.launch(Context)` (static)
1. Passes Context to the ConsensusModule constructor, which **concludes** the Context.
2. Passes the concluded Context to the `ConsensusModuleAgent` constructor.
3. Checks whether the ConsensusModule created an **AgentRunner** (as opposed to an **AgentInvoker**). If AgentRunner, `launch` starts a thread for it.
4. Returns the ConsensusModule.

The CM can thus be driven by an AgentRunner on its own thread, or an AgentInvoker from another thread. (The Clustered Service, in contrast, *always* uses an AgentRunner.) On shutdown, ConsensusModule closes the AgentRunner/Invoker which closes the agent. Diagram: `launch(Context)` -creates-> ConsensusModule; ConsensusModule -creates-> ConsensusModuleAgent from the concluded Context; AgentRunner -creates thread for-> calls `doWork()` [src: aeron-cluster/consensus-module].

### 2.3 `Context.conclude()` (callable once)
Builds and initialises objects for the agent (1.47.0 L1574):

| # | Object | Notes |
|---|---|---|
| 1 | `ClusterMarkFile` | create or open the CM's cluster mark file. If it exists and its timestamp was updated **within the last 10 seconds**, a CMA is already running on that cluster directory -> **exception**, CM creation stops |
| 2 | `NodeStateFile` | create/open `node-state.dat` |
| 3 | `RecordingLog` | create/open the recording log (`recording.log`), read into memory |
| 4 | Aeron Transport client | connects to Media Driver. Context configures its **Client Conductor in invoker mode** - invoked by the CMA inside its duty cycle (no extra thread) |
| 5 | Counters | "lots of Counters" including the **commit-pos** Counter the Clustered Service also uses |
| 6 | `DutyCycleStallTracker`, `SnapshotDurationTracker` | update Counters if duty cycle not invoked frequently enough / snapshot takes too long |
| 7 | Archive Context | config for the Archive client |
| 8 | `LogPublisher` | publishes to the log, **only if the member becomes leader** |
| 9 | `EgressPublisher` | stateless; encodes/sends messages to a ClusterSession (client session) |
| 10 | conclude mark file | once running, CMA updates the mark-file timestamp **once per second**; written info includes `archiveStreamId`, `serviceStreamId`, `memberId`, `clusterId` |

Diagram after conclude: Cluster.Context creates Archive.Context, EgressPublisher, LogPublisher, Transport Client (connected to cnc.dat with `<counters>`), ClusterMarkFile (`cluster-mark.dat`), RecordingLog (`recording.log`), NodeStateFile (`node-state.dat`) [src: aeron-cluster/consensus-module]. File names as drawn in the diagram: `cluster-mark.dat`, `recording.log`, `node-state.dat`.

### 2.4 ConsensusModuleAgent constructor
- populates itself from many Context values;
- **initialises to the FOLLOWER role**;
- reads the Cluster Member endpoint config for each member including itself into an array of `ClusterMember` objects;
- creates Adapter objects for the **Consensus, Ingress, Log and ConsensusModule** streams (they decode inbound messages and turn them into CMA method calls);
- creates **Subscriptions only for the Consensus and ConsensusModule streams** (Ingress/Log subscriptions come later, in the Election). No log buffers drawn for them because a Subscription's log buffer isn't created until a Publication connects;
- creates a `ServiceProxy` for the Service output stream (CM -> Clustered Service);
- creates an **IPC Publication for the Service stream** (a Publication, so it creates a log buffer);
- creates a `PendingServiceMessageTracker` **per Clustered Service**;
- creates a `ConsensusPublisher` (stateless; encodes/sends to a ConsensusPublication).
After construction AgentRunner/Invoker calls `onStart()` once, then `doWork()` repeatedly [src: aeron-cluster/consensus-module].

### 2.5 `ConsensusModuleAgent.onStart()` (1.47.0 L278), step by step
1. **Connect to Aeron Archive.** Connecting creates the Control Request log buffer; when the Archive connects back, that creates the Control Response log buffer.
2. **Replicate standby snapshots** (an *Aeron Premium* feature): latest snapshot on a standby node is replicated to the local node's Archive so it can be loaded.
3. Ask `RecordingLog` for a **RecoveryPlan** (log recording id, which snapshot if any), using Archive info.
4. Create the temporary **RecoveryState Counter** passing recovery info (snapshot Recording ids) to the Clustered Service(s).
5. While it exists: if RecoveryPlan has snapshot info, CMA **loads its own snapshot**, then sets the **CommitPosition counter to the snapshot logPosition**; with no snapshot the counter is **zero** ("this is where the log needs to be processed from").
6. CMA **waits for ServiceAck from the Clustered Service(s)** saying each reached the CommitPosition (i.e. loaded its snapshot, if any).
7. Create a **Consensus Publication for each ClusterMember other than itself** (owned by the ClusterMember, passed to ConsensusPublisher to encode/send).
8. Create an **Election** object with info from the RecoveryPlan.
9. Change state to **`ConsensusModule.State.ACTIVE`**.

The CM still has not participated in an Election; the Election adds Subscriptions/Publications for the remaining Adapters/Publishers. While an Election object exists, the duty cycle delegates to it; once complete the CMA discards it and sets field `election` to null. By end of Election: every member has an **Ingress Subscription** (IngressAdapter); followers have a **Log Subscription** (LogAdapter); the leader has an **MDC Publication** (LogPublisher). When a client connects, the member creates an **Egress Publication** for the EgressPublisher [src: aeron-cluster/consensus-module].

(Only `ConsensusModule.State.ACTIVE` is named on the assigned pages; other State values: `(NOT IN SOURCE)`. The leader/follower/candidate role is a separate concept; the page mentions "follower or candidate" and "leader" roles. Role is initialised FOLLOWER.)

### 2.6 Final structure (after Election and client connections)
- Election object gone; RecoveryPlan stays but is rarely used.
- Each member has a Consensus connection from each other member -> a consensus log buffer each.
- Every member subscribes to Ingress (Ingress Subscription).
- Client connected to leader -> a ClusterSession, an Ingress log buffer for the connection, an Egress Publication and Egress log buffer.
- Leader has a Log Publication and a **single Log log buffer** (Multi-Destination Cast sends one buffer to many followers).
- The Clustered Service created a Publication on the ConsensusModule stream -> a log buffer for the CM's ConsensusModule Subscription.
- Followers have a Log Subscription with a Log log buffer.
- Leader owns a LogAdapter but does **not** use it (it doesn't subscribe to the Log); follower uses its LogAdapter on the Log Subscription [src: aeron-cluster/consensus-module].

Diagram labels (final structure): `<counters>`, `cnc.dat`, ClusterSession (ingress/egress/log/consensus), Archive Client (ctrl-request Publication, ctrl-response Subscription), Consensus Publications, Ingress Subscription, Consensus Subscription, Consensus Module Subscription, ConsensusModuleAdapter, ConsensusAdapter, IngressAdapter, LogAdapter, ServiceProxy, ConsensusPublisher, Service Publication, ClusterMember, PendingServiceMessageTracker, EgressPublisher, LogPublisher, Transport Client, ClusterMarkFile, RecordingLog, NodeStateFile.

---

## 3. Core CM data structures

### 3.1 ClusterMember [gh: ClusterMember]
Per-member info, including the member itself (stored from *this* member's viewpoint, may be stale):
- all endpoints of the member;
- member state: `leadershipTermId`, `candidateTermId`, whether it is leader, etc.;
- how each member voted for this member in the current candidate leadership term of an Election;
- on the leader: each member's `logPosition`. Leader updates its own from the **AppendPosition counter** (updated by its Archive); each **AppendPosition message** received from a follower updates that follower's ClusterMember `logPosition`;
- the **Consensus Publication** for sending Consensus messages to that member.

Calculations across the set: candidate decides Election win with `isUnanimousLeader()` (L1012) and `isQuorumLeader()` (L1043) over stored votes; the leader computes `quorumPosition` (commit position, L874) from member logPositions [src: aeron-cluster/consensus-module].

### 3.2 PendingServiceMessageTracker (one per ClusteredService) [gh: PendingServiceMessageTracker]
- A ClusteredService can ask the CM to append a message to the Log while processing a Log message (or on a timer): via `offer()` / `tryClaim()` on the `Cluster` interface (L316 / L379; implemented by the CSA). CSA sends it to the CMA via the **ConsensusModule IPC stream**; CMA appends to the end of the Log; it goes through the same consensus process as client Ingress messages. With multiple ClusteredServices this can be used for inter-service communication.
- Edge case: a message may be appended and a Snapshot taken **before the message is Committed**, losing the uncommitted message. So messages from the ConsensusModule stream are held in the tracker until Committed, and the trackers are **included in the CM snapshot**.
- Page "todo" notes: details of the tracker and of `sweepUncommittedEntriesTo()` (1.47.0 ConsensusModuleAgent L3164) were not written up on the source pages [src: aeron-cluster/consensus-module/state-and-snapshots].

### 3.3 RecoveryPlan [gh: RecordingLog @1.47.0 L546]
Built by `RecordingLog`; `recording.log` records what the CM has stored in each Archive Recording (one Recording for the Log, others for Snapshots). RecordingLog finds the latest Snapshot and merges Log and Snapshot info with the Archive Catalog (`archive.catalog`). A Snapshot is **more than one Recording** (CM snapshot is separate from each service's snapshot); the plan's `List<Snapshot>` lists the per-component Recordings of the latest snapshot. As of 1.47.0:

```
RecoveryPlan
    long lastLeadershipTermId       most recent leadership term in the Log
    long lastTermBaseLogPosition    the position at the start of that leadership term
    long appendedLogPosition        last position written to the Log
    long committedLogPosition       last known commit (consensus) position
    List<Snapshot>                  most recent snapshots for the consensus module and services
        long recordingId            to identify the Recording in the Archive
        long leadershipTermId       in which the snapshot was taken
        long termBaseLogPosition    position of the log over leadership terms at the beginning of this term
        long logPosition            position reached when the entry was snapshot was taken
        long timestamp              when the snapshot was taken
        int serviceId               of the service that was snapshotted
    Log                             appended local log details
        long recordingId            for the recording in an archive
        long leadershipTermId       identity for the leadership term
        long termBaseLogPosition    log position at the base of the leadership term
        long logPosition            position the log has reached for the term
        long startPosition          of the recording captured in the archive
        long stopPosition           of the recording captured in the archive
        int initialTermId           of the stream captured for the recording
        int termBufferLength        of the stream captured for the recording
        int mtuLength               of the stream captured for the recording
        int sessionId               of the stream captured for the recording
```

### 3.4 RecoveryState Counter
Temporary Counter created by the CMA (in `onStart()`) to pass recovery info to the Clustered Service(s); **deleted** once the CMA and services have loaded their snapshots. Fields, in order [src: aeron-cluster/consensus-module]:
1. Leadership Term ID
2. Log position for Snapshot
3. Timestamp at beginning of Recovery
4. Cluster ID
5. Count of Services
6. Snapshot Recording ID (Service ID 0..n)

The CS waits for this counter to exist, and for the commit-pos counter (created when the CM concludes its Context) [src: aeron-cluster/clustered-service].

### 3.5 CM files
| File | Class | Purpose |
|---|---|---|
| `cluster-mark.dat` (CM) | ClusterMarkFile | liveness timestamp (1 s update; 10 s staleness check), records archiveStreamId, serviceStreamId, memberId, clusterId |
| `node-state.dat` | NodeStateFile | per-node state (contents not described on these pages) |
| `recording.log` | RecordingLog | tracks Archive Recordings of Log and Snapshots; builds RecoveryPlan |
| `archive.catalog` | (Archive) | merged by RecordingLog into the RecoveryPlan |

---

## 4. Consensus Module streams and adapters (message handling)

What this is: each inbound stream has an Adapter that only *decodes fields and calls a corresponding CMA method* ("This is all the X adapter does") [src: aeron-cluster/consensus-module/message-handling]. Dispatch rule examples: CanvassPosition -> `onCanvassPosition()` (L856); SessionConnectRequest -> `onSessionConnect()` (L653); SessionMessageHeader on Ingress -> `onIngressMessage()` (L763); SessionMessageHeader on Log -> `onReplaySessionMessage()` (L1441); ScheduleTimer -> `onScheduleTimer()` (L1395).

### 4.1 Message -> action table

| Adapter / stream | Message | Handler / action |
|---|---|---|
| **ConsensusAdapter** (Consensus Subscription; messages from other members; during an Election from all others, afterwards only leader<->follower - followers don't talk to each other) [gh: ConsensusAdapter] | CanvassPosition | `onCanvassPosition()` |
| | RequestVote, Vote, NewLeadershipTerm | Election messages (handlers not named on page) |
| | AppendPosition | follower->leader: leader updates follower ClusterMember.logPosition |
| | CommitPosition | leader->follower: carries quorum position (becomes follower `notifiedCommitPosition`) |
| | CatchupPosition, StopCatchup | catch-up messages |
| | TerminationPosition, TerminationAck | termination |
| | BackupQuery (from ClusterBackupAgent), ChallengeResponse (from ClusterBackupAgent) | backup sessions |
| | HeartbeatRequest (from Cluster Standby), StandbySnapshot (Cluster Standby) | standby |
| ignored (in schema, dynamic join removed in 1.41.0, "Deprecate cluster dynamic join feature", replaced by premium offering, PR #1519) | SnapshotRecordingQuery, AddPassiveMember, ClusterMembersChange, SnapshotRecordings, JoinCluster | ignored |
| **IngressAdapter** (Ingress Subscription; ALL members poll it) [gh: IngressAdapter] | SessionMessageHeader | `onIngressMessage()`: **ignored by follower**. Leader: look up ClusterSession by `clusterSessionId`, check it is OPEN (not closing), read cluster clock, publish **same type SessionMessageHeader to the Log** via LogPublisher copying all values but **`timestamp` = current cluster time (Ingress `timestamp` ignored)** |
| | SessionConnectRequest | `onSessionConnect()` (see section 6). Only message processed on a follower (-> redirect) |
| | SessionCloseRequest | closes session |
| | SessionKeepAlive | updates lastActivityTimestamp |
| | ChallengeResponse | `Authenticator.onChallengeResponse()` |
| | AdminRequest | response returned on session Egress (e.g. snapshot request; AdminResponse) |
| **LogAdapter** (follower live Log Subscription, or a Log Recording replay / replication buffer; **not used on leader for live log**) [gh: LogAdapter] | SessionMessageHeader | `onReplaySessionMessage()` (all handlers prefixed `onReplay`) |
| | TimerEvent | `onReplay...` (name not stated) |
| | SessionOpenEvent | `onReplaySessionOpen()` (L1492): creates a ClusterSession in `sessions` (no Egress connect) |
| | SessionCloseEvent | removes ClusterSession |
| | ClusterActionRequest | replay action |
| | NewLeadershipTermEvent | replay |
| **ConsensusModuleAdapter** (ConsensusModule Subscription; from Clustered Services; polled in regular duty cycle and several times in an Election to wait for ServiceAck) [gh: ConsensusModuleAdapter] | SessionMessageHeader (from ClusteredService) | app wants a message appended to Log -> added to that service's PendingServiceMessageTracker |
| | ScheduleTimer (from ClusteredService) | `onScheduleTimer()` (L1395): adds timer to TimerService |
| | CancelTimer (from ClusteredService) | removes timer |
| | ServiceAck (from ClusteredService) | service reached a log position (startup, snapshot, etc.) |
| | CloseSession (from ClusteredService) | `onServiceCloseSession()` (L1367); ignored on followers |
| | ClusterMembersQuery (from ClusterTool) | the one message here not from a service |

ConsensusModuleAdapter vs Consensus: "These are not to be confused with Consensus messages that are sent between Consensus Modules" [src: aeron-cluster/consensus-module/message-handling].

### 4.2 Why the leader does not use LogAdapter for its own live log
The leader does its processing *before* publishing to the Log. This doesn't violate Raft's rule (only process Log entries once quorum is reached) because CM processing is limited to client connection mechanics (new session, last-activity timestamp, etc.), not application business logic [src: aeron-cluster/consensus-module/message-handling].

### 4.3 LogAdapter polling places (3)
1. follower CMA duty cycle (live messages);
2. follower or leader Election while **replaying** a Log Recording;
3. follower Election while **catching up** from the leader's Log Recording.
Underlying buffer can be follower's Log Image or a replication log buffer.

### 4.4 Service-side streams
- **Service stream (CM -> CS)**: CM's `ServiceProxy` writes to an IPC Publication; CS `ServiceAdapter` polls its Service Subscription. Messages: JoinLog, ServiceTerminationPosition, RequestServiceAck.
- **ConsensusModule stream (CS -> CM)**: CS's `ConsensusModuleProxy` writes to a Publication ("Consensus Module Publication"); CM's ConsensusModuleAdapter polls its Consensus Module Subscription. Messages as in the table above [src: aeron-cluster/clustered-service, consensus-module/message-handling].

---

## 5. Consensus Module duty cycle

What this is: `ConsensusModuleAgent.doWork()` (1.47.0 L342). Called repeatedly by the AgentRunner after `onStart()` [src: aeron-cluster/consensus-module/duty-cycle].

### 5.1 doWork() steps in order
1. Update the CM `DutyCycleStallTracker` (counters: **Cluster max cycle time**, **Cluster work cycle time exceeded count**).
2. If the **10 ms** slow-tick deadline has passed, do `slowTickWork()` (L2276).
3. Poll the **ConsensusAdapter** (Consensus messages from other members).
4. Then **either**:
   - if an `election` object exists: call `election.doWork()` (one cycle of Election work);
   - else: `consensusWork()` (L2354).

### 5.2 slowTickWork() (every 10 ms)
Common to all roles:
1. Invoke the Aeron Transport Client Conductor (invoker mode): checks timeouts, processes Media Driver responses (e.g. Publication created / failed, new Image for a Subscription).
2. Update the cluster mark-file timestamp - **once per second**.
3. Poll for **Recording Signal** events from the Archive (error event, Recording stopped, ...).
4. Send redirects to ClusterSessions in `redirectUserSessions`.
5. Send rejections to clients in `rejectedUserSessions`.
6. Send rejections to backup clients in `rejectedBackupSessions`.

Then diverges by role.

**Leader only:**
7. Check the **Cluster control toggle Counter** (set by ClusterTool): states such as SUSPEND, RESUME, SNAPSHOT.
8. Process `pendingUserSessions` (CLIENT sessions).
9. Process `pendingBackupSessions` (non-CLIENT sessions).
10. Check all current CLIENT ClusterSessions: close if timed out (last activity > **10 s**, property `aeron.cluster.session.timeout`); retry SessionEvent if a new session hasn't yet successfully sent one on Egress; retry a pending NewLeaderEvent on Egress.
11. Check for an **active quorum of followers**: a follower is active if it sent an AppendPosition message within the last **10 s** (`aeron.cluster.leader.heartbeat.timeout`). No active quorum -> start an Election with reason **"inactive follower quorum"**.

**Follower only:**
7'. Process pending ClusterSessions with ActionType BACKUP, HEARTBEAT, STANDBY_SNAPSHOT.

**Follower or candidate:**
8'. If no message from the leader for **10 s** (`aeron.cluster.leader.heartbeat.timeout`), enter an Election with reason **"leader heartbeat timeout"**.

**All roles, last:**
9'. Check the **Node control toggle Counter** (like the Cluster control toggle but runnable on any node; currently used only to replicate standby snapshots - Aeron Premium).

### 5.3 consensusWork()
**Leader:**
1. Check **TimerService** for expired timers; for each, append a **TimerEvent** to the Log (so it goes through consensus and is processed at the same position relative to other messages on every member).
2. Poll **PendingServiceMessageTracker** (service-originated Log messages).
3. Poll **IngressAdapter** (polls each Ingress log buffer; client app messages wrapped in SessionMessageHeader -> `onIngressMessage()` which appends to the Log via LogPublisher with the current cluster time; other messages e.g. SessionConnectRequest -> `onSessionConnect()`).
4. Read the **AppendPosition Counter** (how much of the Log the Archive has written to disk); set logPosition on own ClusterMember; recompute quorum position (can change if leader's Archive is slower than a follower's, or in a single-node cluster). If commit position changed, **or after 200 ms**, send the quorum position to followers in a **CommitPosition** message. Then **sweep uncommitted entries** up to the commit position (`sweepUncommittedEntriesTo()`).

**Follower:**
1. Poll **LogAdapter** up to `notifiedCommitPosition` (L1063; from the leader's last CommitPosition message) - processes SessionOpenEvent etc. to maintain its ClusterSession list.
2. Then advance its **commit-pos Counter** to the new Log position (= `notifiedCommitPosition`), letting the Clustered Service process the Log up to that same position, *after* the CM.
3. Poll **IngressAdapter** even as follower (clients may connect to a follower while seeking the leader). The CMA checks it's leader before processing; the only message processed on a follower is SessionConnectRequest -> adds ClusterSession to `redirectUserSessions`.
4. Read its **AppendPosition Counter**; if changed, **or if no AppendPosition message sent to the leader for 200 ms**, send the value to the leader in an AppendPosition message.

**All roles, finally:** poll the **ConsensusModuleAdapter** (messages from Clustered Service(s); service-originated Log messages go into the service's PendingServiceMessageTracker).

### 5.4 Timers/timeouts in the CM (summary)
| Timer | Value | Property / constant | Role |
|---|---|---|---|
| slow tick work | every 10 ms | - | all |
| mark file timestamp update | every 1 s | - | all |
| mark file "already running" check | timestamp updated within last 10 s => exception | - | startup |
| client session inactivity | 10 s | `aeron.cluster.session.timeout`; `SESSION_TIMEOUT_DEFAULT_NS` (ConsensusModule L672) | leader |
| leader sees follower quorum active | AppendPosition within 10 s | `aeron.cluster.leader.heartbeat.timeout` | leader |
| follower/candidate leader-silence | 10 s | `aeron.cluster.leader.heartbeat.timeout` | follower/candidate |
| CommitPosition resend | on change or 200 ms | - | leader |
| AppendPosition resend | on change or 200 ms | - | follower |
| Clustered Service slow tick | every 1 ms | - | service |
| CS mark file update | every 1 s | - | service |

Diagram - CM duty cycle (leader):
```
doWork():
  stallTracker.update
  [every 10ms] slowTickWork: conductor.invoke; markfile@1s; archive signals; redirect/reject sessions;
                 LEADER: control toggle; pending client sessions; pending backup sessions;
                         session timeouts/retries; quorum-active check -> Election("inactive follower quorum")
                 FOLLOWER: pending BACKUP/HEARTBEAT/STANDBY_SNAPSHOT
                 FOLLOWER|CANDIDATE: leader silent 10s -> Election("leader heartbeat timeout")
                 ALL: node control toggle
  consensusAdapter.poll
  election != null ? election.doWork() : consensusWork():
     LEADER:   timers->TimerEvent on Log; pendingServiceMessages; ingress.poll; AppendPosition->quorum->CommitPosition (chg or 200ms); sweep
     FOLLOWER: log.poll(<=notifiedCommitPosition); commit-pos=that; ingress.poll(redirect); AppendPosition msg (chg or 200ms)
     ALL:      consensusModuleAdapter.poll
```

---

## 6. Client sessions in the Consensus Module

What this is: a client sends SessionConnectRequest on Ingress to any member; the CM connects back on Egress. Only the leader creates real sessions; followers redirect. The CM represents a session as a `ClusterSession`; the Clustered Services as a `ClientSession`; followers' CMs also hold ClusterSessions (built from SessionOpenEvent) so they can take over [src: aeron-cluster/consensus-module/clients] [gh: ClusterSession].

### 6.1 Who sends what on Egress
| Component | Messages |
|---|---|
| Consensus Module | `SessionEvent` (codes: **OK** (connected), **CLOSED**, **ERROR**, **REDIRECT**); `NewLeaderEvent` (sent by new leader after an election, to switch the client's Ingress); `Challenge` (extra authentication); `AdminResponse` (reply to snapshot request on a short-lived connection); `BackupResponse` (reply to backup request on a short-lived connection) |
| Clustered Service | `SessionMessageHeader` enveloping application messages; nothing else. It can close the Egress only through a `CloseSession` request to the CM |

### 6.2 ClusterSession enums (1.47.0: State L39, ActionType L44)
```java
enum State { INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, REJECTED, OPEN, CLOSING, INVALID, CLOSED }
enum Action { CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT }   // field called ActionType
```
Main `sessions` list (CMA field, L128) holds only CLIENT sessions. Tools (ClusterTool, backup, standby) create temporary ClusterSessions with other ActionTypes for one-off commands.

### 6.3 Uses of ClusterSessions
- all closed on CM shutdown;
- closed on client SessionCloseRequest;
- AdminRequest response sent via its Egress;
- any Ingress message (SessionMessageHeader or SessionKeepalive) updates `lastActivityTimestamp` (`timeOfLastActivityNs`), preventing timeout (10 s default);
- closed if the Clustered Service sends CloseSession;
- new leader sends NewLeaderEvent after Election;
- slow tick work checks timeouts and progresses closing sessions.

### 6.4 Connection establishment step by step
**Step A - IngressAdapter poll -> `ConsensusModuleAgent.onSessionConnect()` (L653):**
1. Create a ClusterSession; assign a `clusterSessionId` **only if leader** (followers keep it only long enough to REDIRECT and must not assign ids that might conflict with the leader's).
2. ClusterSession holds the Egress channel and streamId from the SessionConnectRequest; the CMA asks it to **start async creation of the Egress Publication**.
3. Follower: add to `redirectUserSessions`.
4. Leader: if the client version in SessionConnectRequest is not compatible with CM version, **or** the CMA already has the "maximum number" of ClusterSessions (config at ConsensusModule L660), attach an error message and add to `rejectedUserSessions`. Otherwise notify the Authenticator (`onConnectRequest`) and add to `pendingUserSessions`.

**Step B - slow tick work (every 10 ms):**
1. Invoke the Transport Client (progresses async Egress Publication creation).
2. `redirectUserSessions`: once Egress connected, send REDIRECT SessionEvent, close Egress, remove and discard. `rejectedUserSessions`: same with ERROR SessionEvent.
3. `pendingUserSessions` in `processPendingSessions()` (L2555): when Egress has connected, move session to **CONNECTED** and call `Authenticator.onConnectedSession()` (L55 in Authenticator). The DefaultAuthenticator moves it to **AUTHENTICATED** at once.
4. Next slow tick finds it AUTHENTICATED: perform its ActionType. For CLIENT: **try to append a SessionOpenEvent to the Log**.
5. On success: state -> **OPEN**; send `SessionEvent` with EventCode **OK** on Egress (contains `clusterSessionId` and `leadershipTermId`, which the client must include in all later Ingress messages); move from `pendingUserSessions` to `sessions`.
6. Ingress validation: a message whose `clusterSessionId` doesn't map to an open ClusterSession (in the ConsensusModuleAdapter, as page says) is ignored; a message whose `leadershipTermId` != current leadership term is ignored.

Result: redirected/rejected sessions dealt with; successful ones are in `sessions`, Egress connected, SessionOpenEvent on the Log.

### 6.5 Followers and Clustered Services learn of the session
- Each follower CMA polls LogAdapter; on SessionOpenEvent calls `onReplaySessionOpen()` (L1492): creates a ClusterSession from the event (has Egress info) and adds it to `sessions`. Followers do **not** connect the Egress. They also process SessionCloseEvent to remove sessions.
- Every Clustered Service reads the SessionOpenEvent from the Log at the same position relative to other events.

### 6.6 ClusterSession state diagram (as described)
```
 (SessionConnectRequest) INIT/CONNECTING --Egress connected--> CONNECTED
 CONNECTED --Authenticator.onConnectedSession: authenticate()--> AUTHENTICATED
 CONNECTED --challenge()--> CHALLENGED --ChallengeResponse + onChallengedSession: authenticate()--> AUTHENTICATED
 CHALLENGED/CONNECTED --reject()--> REJECTED
 AUTHENTICATED --SessionOpenEvent appended to Log--> OPEN (SessionEvent OK on Egress)
 OPEN --close request / timeout / service CloseSession--> CLOSING --SessionCloseEvent on Log--> CLOSED
 INVALID: listed in enum (meaning not described on the page)
```
(Transitions INIT->CONNECTING, REJECTED handling, INVALID semantics are (UNVERIFIED) - the page lists the enum and describes only CONNECTED, CHALLENGED, AUTHENTICATED, OPEN, CLOSING.)

### 6.7 Close flows
- **Service-initiated close:** ClusteredService asks to close a ClientSession (page lists "close a ClientSession" as a Cluster operation; method name NOT IN SOURCE) -> CSA sends **CloseSession** to CM -> `onServiceCloseSession()` (L1367) ignored by followers; leader marks session **closing**, publishes **SessionCloseEvent** on the Log, publishes **SessionEvent (EventCode CLOSED)** on Egress -> every CSA gets SessionCloseEvent -> CSA `onSessionClose()` (L513) removes ClientSession from `sessions`, closes its Egress Publication, calls `ClusteredService.onSessionClose(session, timestamp, closeReason)` [src: aeron-cluster/clustered-service/clients].
- **Timeout:** leader slow tick closes sessions with last activity > 10 s.
- **After restart from snapshot:** session timeout marker (-1) makes leader close them (section 9.3).

---

## 7. Authentication

What this is: an `Authenticator` interface (shared by Aeron Cluster and Archive, in `aeron-client` `io.aeron.security`) lets the CM accept, reject or challenge new ClusterSessions. Credentials are in `SessionConnectRequest.encodedCredentials`. `DefaultAuthenticator` (from `DefaultAuthenticatorSupplier`, L51) does not authenticate: it simply marks sessions authenticated. A `SampleAuthenticator` exists in aeron-samples (Archive), but "you are best to implement your own" [src: aeron-cluster/consensus-module/authentication] [gh: Authenticator] [gh: ClusterSessionProxy].

### 7.1 Authenticator interface
```java
public interface Authenticator
{
    // called when SessionConnectRequest is received, but the Egress is not yet connected
    void onConnectRequest(long sessionId, byte[] encodedCredentials, long nowMs);

    // called when ChallengeResponse received on the Ingress
    void onChallengeResponse(long sessionId, byte[] encodedCredentials, long nowMs);

    // called repeatedly from slowTickWork (every 10 ms) after SessionConnectRequest
    // and Egress connected, but Challenge has not been sent
    void onConnectedSession(SessionProxy sessionProxy, long nowMs);

    // called repeatedly from slowTickWork (every 10ms) after SessionConnectRequest
    // and Egress connected, and Challenge has been sent
    void onChallengedSession(SessionProxy sessionProxy, long nowMs);
}
```

### 7.2 SessionProxy interface (implemented by ClusterSessionProxy; wraps ClusterSession + EgressPublisher)
```java
public interface SessionProxy
{
    long sessionId();                              // session's id
    boolean challenge(byte[] encodedChallenge);    // send a Challenge to the client
    boolean authenticate(byte[] encodedPrincipal); // mark session authenticated
    void reject();                                 // mark session rejected
}
```

### 7.3 Workflow
1. **Connect:** CMA gets SessionConnectRequest on Ingress -> `Authenticator.onConnectRequest(sessionId, encodedCredentials, nowMs)`. No SessionProxy yet (Egress not connected) so it cannot challenge/authenticate/reject; the Authenticator should store the credentials keyed by sessionId.
2. **Slow tick (10 ms):** CMA checks whether the session's Egress is connected. Once so, depending on the session state it calls `onConnectedSession()` (first; with SessionProxy) or `onChallengedSession()`.
   - In `onConnectedSession()` the Authenticator may authenticate with stored credentials, or call `challenge()`: ClusterSessionProxy -> EgressPublisher `sendChallenge()` -> sets ClusterSession state **CHALLENGED**.
   - While CHALLENGED, slow tick calls `onChallengedSession()` repeatedly, giving the Authenticator a chance to **time out the challenge and reject** the session.
3. **ChallengeResponse:** client replies on Ingress -> `onChallengeResponse()` (no SessionProxy passed). Authenticator stores its decision; the *next* `onChallengedSession()` call then calls `authenticate()` or `reject()` on the SessionProxy.

Sequence diagrams (from page):
```
Connect:    CMA -> Authenticator: onConnectRequest()
Challenge:  CMA -> ClusterSession: getState();  CMA -> Authenticator: onConnectedSession();
            Authenticator -> ClusterSessionProxy: challenge(); ClusterSessionProxy -> EgressPublisher: sendChallenge();
            ClusterSessionProxy -> ClusterSession: setState(CHALLENGED);
            CMA -> ClusterSession: getState(); CMA -> Authenticator: onChallengedSession()
Response:   CMA -> Authenticator: onChallengeResponse(); CMA -> ClusterSession: getState();
            CMA -> Authenticator: onChallengedSession(); Authenticator -> ClusterSessionProxy: authenticate();
            ClusterSessionProxy -> ClusterSession: authenticate()
```
Participants: ConsensusModuleAgent, Authenticator, ClusterSessionProxy, EgressPublisher, ClusterSession.

Note: the `encodedPrincipal` passed to `authenticate()` is what later appears in the SessionOpenEvent and in the Clustered Service's ClientSession snapshot record (`encodedPrincipal`) (section 9.2 / 11; linkage DERIVED from field names).

---

## 8. How ingress becomes the Log (the replication path)

1. Client publishes `SessionMessageHeader`-wrapped app message to Ingress (must carry valid `clusterSessionId` and current `leadershipTermId` else ignored).
2. Leader IngressAdapter poll -> `onIngressMessage()` (L763). Follower ignores.
3. Leader looks up ClusterSession by `clusterSessionId`; requires state OPEN; updates last activity.
4. Reads cluster clock; LogPublisher publishes a SessionMessageHeader to the Log (MDC Publication, one log buffer for all followers) with the **timestamp overwritten by the leader's current time**. This timestamp is the cluster time delivered to `onSessionMessage(..., timestamp, ...)` on every member and on replay.
5. Archive records the Log; each member's AppendPosition counter advances as Archive writes to disk. Followers send AppendPosition messages (on change or every 200 ms).
6. Leader computes quorum position from ClusterMember logPositions; sends CommitPosition (on change or every 200 ms); leader sets commit-pos counter; followers set commit-pos to `notifiedCommitPosition` after polling their LogAdapter up to it.
7. Each Clustered Service BoundedLogAdapter polls its Log subscription **only up to commit-pos** and calls `onSessionMessage()`.
So the service only ever sees messages that are Raft-committed [src: consensus-module/duty-cycle, message-handling; clustered-service/message-handling].

Other Log entries published by the CM: SessionOpenEvent, SessionCloseEvent, TimerEvent, ClusterActionRequest (e.g. snapshot), NewLeadershipTermEvent, and service-originated SessionMessageHeader entries (via PendingServiceMessageTracker).

---

## 9. Consensus Module state and snapshots

What this is: besides the application state, the CM keeps a small state set that is written to its own snapshot (a separate Archive Recording) whenever the Clustered Service is snapshotted. `ConsensusModuleSnapshotTaker` writes; `ConsensusModuleSnapshotAdapter` loads [src: aeron-cluster/consensus-module/state-and-snapshots] [gh: ConsensusModuleSnapshotTaker] [gh: ConsensusModuleSnapshotAdapter].

### 9.1 Snapshot outline (order)
```
ConsensusModuleSnapshot {
    SnapshotMarker (START)
    ConsensusModule          // some of its state
    ClusterSession           // one for each cluster session
    Timer                    // one for each timer in the TimerService
    PendingMessageTracker    // one per ClusteredService
    SnapshotMarker (END)     // same content as the start marker
}
```

### 9.2 Records
**SnapshotMarker** (shared by CM and service snapshots)
| field | type | meaning |
|---|---|---|
| typeId | long | **1 for Consensus Module** (2 for a Clustered Service) |
| logPosition | long | Log position when snapshot taken |
| leadershipTermId | long | current leadership term at snapshot |
| index | int | currently unused (hardcoded 0) |
| mark | SnapshotMark enum | BEGIN, SECTION, END (BEGIN/END identify marker type; SECTION unused) |
| timeUnit | ClusterTimeUnit enum | MILLIS, MICROS, NANOS |
| appVersion | int | application version; semantic version, default 0.0.1 encoded into an int; app may set it **in the ConsensusModule** (Context) |

**ConsensusModule** (L2175 linked)
| field | type | meaning |
|---|---|---|
| nextSessionId | long | clusterSessionId to assign to the next new ClusterSession |
| nextServiceSessionId | long | (not explained; page: "todo") |
| logServiceSessionId | long | (not explained) |
| pendingMessageCapacity | int | capacity of a container |

**ClusterSession** (only sessions OPEN or CLOSING; temporary tool sessions not included since not in `sessions`; link L3407 "used for the snapshot")
| field | type | meaning |
|---|---|---|
| clusterSessionId | long | this session's id |
| correlationId | long | correlationId from the last Ingress message received |
| openedLogPosition | long | Log position after SessionOpenEvent was sent |
| timeOfLastActivity | long | hardcoded to NULL_VALUE (-1) |
| closeReason | CloseReason enum | CLIENT_ACTION, SERVICE_ACTION, TIMEOUT; **`CloseReason.NULL_VAL` if state is OPEN** (used to determine state on load) |
| responseStreamId | int | Egress streamId |
| responseChannel | String | Egress channel |

**Timer**
| field | type | meaning |
|---|---|---|
| correlationId | long | timer id provided by the application |
| deadline | long | expiry time (epoch time in cluster time units) |

Timers are written so they can be recreated after restart; **timers that expire while the cluster is not running fire when it next starts**. A service creates a timer by sending ScheduleTimer to its CM, which adds it to its TimerService.

**PendingMessageTracker** (one per ClusteredService)
| field | type |
|---|---|
| nextServiceSessionId | long |
| logServiceSessionId | long |
| pendingMessageCapacity | int |
| serviceId | int |
(Semantics: page "todo".)

### 9.3 Why sessions are snapshotted, and what happens on load
- During a *running* cluster, an Election makes the new leader re-establish client connections (Elections are fast; clients wait; default session timeout 10 s).
- But snapshots are loaded **only at cluster start**, and client connections are **not re-established at startup**; they are **actively closed at the end of the first Election** (L2236). Reason: the Clustered Services must be told the sessions closed, and they only read the Log, so a Log message is needed.
- Mechanism: after snapshot load + Election, the leader CMA's normal timeout check finds the CLOSING sessions inactive (`timeOfLastActivity` = -1 in snapshot), publishes a **SessionCloseEvent** to the Log for each, then discards the session.

### 9.4 Not covered
`PendingServiceMessageTracker` details and `sweepUncommittedEntriesTo()` (L3164) are "todo: write up rough notes" on the source page. Other CM State enum values, the byte layout (SBE) of snapshot records: `(NOT IN SOURCE)`.

---

## 10. Clustered Service: construction and startup

What this is: `ClusteredServiceContainer` configures/creates a `ClusteredServiceAgent` (Agrona Agent, always on its own thread via an `AgentRunner`) which bridges the Log to your `ClusteredService`. Multiple applications => multiple containers, each with own agent/thread, each consuming the same Log possibly at different rates [src: aeron-cluster/clustered-service] [gh: ClusteredServiceContainer] [gh: ClusteredServiceAgent] [gh: ClusteredService].

### 10.1 Configuration
| Item | Detail |
|---|---|
| `ClusteredServiceContainer.Configuration` | static System-property readers + defaults, "550+ lines" (1.47.0 L150) |
| `ClusteredServiceContainer.Context` | programmable config, "1500+ lines" (L707); defaults from Configuration; overridable |
| app registration | set your application on the Context as a `ClusteredService` (setter at L1631) |
| other | `launch(Context)` (L120) and constructor (L80) |

### 10.2 `launch(Context)`
Call once per application with a distinct Context. Constructor concludes Context, passes it to ClusteredServiceAgent constructor, **always creates an AgentRunner** (unlike ConsensusModule, which may use an AgentInvoker). `launch` starts the thread, returns the container. Container later closes the AgentRunner (-> closes agent) on shutdown.

### 10.3 `Context.conclude()` (once; L788)
| # | Object | Notes |
|---|---|---|
| 1 | `ClusterMarkFile` | create/open; timestamp updated within last **10 s** => already-running agent on this cluster dir => exception |
| 2 | Aeron Transport client | its Client Conductor runs on an **AgentRunner by default** (new thread), unlike the CM (invoker mode); can be configured otherwise |
| 3 | Counters | several (see Counters chapter) |
| 4 | `DutyCycleStallTracker`, `SnapshotDurationTracker` | counters if duty cycle too slow / snapshot too long |
| 5 | Archive Context | the service does **not** stay connected to the Archive (unlike the CM); it connects only to take or load snapshots, then disconnects |
| 6 | conclude mark file | agent updates timestamp **once per second**; writes `archiveStreamId`, `serviceStreamId`, `memberId`, `clusterId`, `serviceId` |

After conclude (diagram): Cluster.Context -> Archive.Context, Transport Client, ClusterMarkFile (`cluster-mark-` prefix, e.g. `service-0.dat`), with `<counters>`/`cnc.dat`. Mark file name pattern: `cluster-mark-<...>`; service example `service-0.dat` (diagram text shows "cluster-mark-" and "service-0.dat" as separate labels) (DERIVED: likely `cluster-mark-service-0.dat`; CM file shown as `cluster-mark.dat`).

### 10.4 ClusteredServiceAgent constructor
- copy values from Context (incl. the ClusteredService);
- create **BoundedLogAdapter** (polls Log only up to commit-pos);
- create **ConsensusModuleProxy** + Publication to the CM (the "ConsensusModule channel/stream");
- create **ServiceAdapter** + Subscription for messages from the CM (the "Service channel").
Then AgentRunner calls `onStart()` once, then `doWork()` repeatedly.

### 10.5 `ClusteredServiceAgent.onStart()` (L175)
1. **Wait for the commit-pos Counter** (created by the CM when it concludes its Context).
2. Recover state: **wait for the RecoveryState Counter** (created in `ConsensusModuleAgent.onStart()`).
   - If RecoveryState has a snapshot: load it from the Archive: first the agent's own state (ClientSessions etc.), then call `ClusteredService.onStart(cluster, snapshotImage)` (L49) so the app loads its state from the Image.
   - Otherwise call `ClusteredService.onStart(cluster, null)` (no snapshot Image): app initialisation.
3. Send a **ServiceAck** to the CMA acknowledging it has reached the `logPosition` in RecoveryState - either the snapshot's log position or zero. The CMA waits for this after loading its own snapshot.
4. Move to the **Active** state.
The service has not yet subscribed to the Log.

### 10.6 JoinLog and the Log subscription
Within an Election the CM connects to the CS over the Service channel and sends **JoinLog**: this is when the CSA creates the Log Subscription (JoinLog also says whether the member is leader). Each poll of the Log Subscription is bounded by the commit-pos Counter (set by the CM). Because the service only reads the Log it **cannot distinguish replayed data from live data** - there is no marker for reaching live messages [src: aeron-cluster/clustered-service].

### 10.7 Final structure of the CS
ClusteredServiceAgent owns: ServiceAdapter + Service Subscription (from CM); ConsensusModuleProxy + Consensus Module Publication (to CM); BoundedLogAdapter + Log Subscription; `sessions` list of ClientSessions with Egress Publications (leader only); Transport Client; Archive.Context; ClusterMarkFile (`service-0.dat`); your ClusteredService.

---

## 11. Clustered Service: sessions, Egress, Cluster interface

### 11.1 Session open
CM publishes SessionOpenEvent on the Log. CSA `onSessionOpen()` (L483):
1. create `ContainerClientSession` (implements `ClientSession`) [gh: ContainerClientSession] [gh: ClientSession];
2. if on the **leader**: connect the ClientSession to the client's Egress channel, creating a `ConcurrentPublication`. The CM already has its own ConcurrentPublication to the same Egress (created before it sent SessionOpenEvent); both share the **same underlying Publication log buffer**;
3. add to the agent's `sessions` list (leader and follower);
4. call `ClusteredService.onSessionOpen(ClientSession session, long timestamp)` (L57).

### 11.2 Message dispatch
When the service polls an application message from the Log, the CSA finds the ClientSession and calls (L78):
```java
void onSessionMessage(
    ClientSession session,
    long timestamp,
    DirectBuffer buffer,
    int offset,
    int length,
    Header header);
```
`timestamp` = cluster time stamped by the leader CM (section 8).

### 11.3 ClientSession interface and Egress
```java
long offer(DirectBuffer buffer, int offset, int length);
long offer(DirectBufferVector[] vectors);
long tryClaim(int length, BufferClaim bufferClaim);
```
Leader: CSA wraps the app message with a `SessionMessageHeader` and publishes via the client's Egress Publication. **Non-leader: returns `ClientSession.MOCKED_OFFER`** (constant at ClientSession L32), which counts as a successful send (followers don't connect the Egress). CM only sends session-level Egress messages (SessionEvent, NewLeaderEvent, Challenge, AdminResponse, BackupResponse); app messages come from the service.

### 11.4 Cluster interface [gh: Cluster]
Passed to `ClusteredService.onStart(Cluster cluster, Image snapshotImage)`. Implemented by the CSA. Operations:
- find the member's cluster role (look-up);
- look up a ClientSession (look-up);
- close a ClientSession;
- schedule or cancel a timer;
- publish (`offer()` L316 / `tryClaim()` L379) a message onto the Log.
Everything except the look-ups works by the CSA sending a message to the CM on the ConsensusModule channel, on both leader and follower services: CloseSession, ScheduleTimer, CancelTimer, SessionMessageHeader (for Log publish). Close example in section 6.7.

---

## 12. Clustered Service callbacks (ClusteredService interface) [gh: ClusteredService]
| Callback | When (per pages) |
|---|---|
| `void onStart(Cluster cluster, Image snapshotImage)` (L49) | once at CSA start; `snapshotImage` is null if no snapshot, else positioned after the agent's own state so the app loads its state |
| `void onSessionOpen(ClientSession session, long timestamp)` (L57) | after SessionOpenEvent read from Log, after CSA registered the session |
| `void onSessionClose(ClientSession session, long timestamp, CloseReason closeReason)` | SessionCloseEvent read from Log; session already removed from `sessions` and Egress closed |
| `void onSessionMessage(ClientSession session, long timestamp, DirectBuffer buffer, int offset, int length, Header header)` (L78) | SessionMessageHeader read from Log (<= commit-pos) |
| `onTimerEvent` | TimerEvent read from Log (BoundedLogAdapter lists TimerEvent; the callback signature is `(NOT IN SOURCE)`; OUTSIDE-SOURCE general knowledge: `onTimerEvent(long correlationId, long timestamp)`) |
| `void onTakeSnapshot(ExclusivePublication snapshotPublication)` (L104) | CSA writes its own state first, then calls this for app state; triggered by ClusterActionRequest (snapshot) from the Log, followed by CSA sending a ServiceAck |
| `doBackgroundWork()` (L159) | last step of every CSA duty cycle |
| role change / terminate callbacks | `(NOT IN SOURCE)`: pages mention only that `ServiceTerminationPosition` stops the ClusteredService at a Log position and `NewLeadershipTermEvent` is a Log message the BoundedLogAdapter handles; no callback names are given. Role can be queried via the Cluster interface |

### 12.1 BoundedLogAdapter [gh: BoundedLogAdapter]
Polls the Log Subscription (live Log Publication on leader or replay from a Log Recording during an Election - the service neither knows nor cares; the CM sets it up via JoinLog). The poll is bounded by the commit-pos counter value so uncommitted entries are never processed. Only unpacks fields and calls the matching CSA method; the CSA calls the matching ClusteredService method and may do more (e.g. ClusterActionRequest -> snapshot, then ServiceAck).
Handled: SessionMessageHeader (-> `onSessionMessage()` L460), TimerEvent, SessionOpenEvent, SessionCloseEvent, ClusterActionRequest, NewLeadershipTermEvent.

### 12.2 ServiceAdapter [gh: ServiceAdapter]
Polls the Service Subscription (CM -> CS). Handled: **JoinLog** (-> `onJoinLog()` L428; create Log subscription in an Election), **ServiceTerminationPosition** (stops the ClusteredService at a given Log position), **RequestServiceAck** (CSA replies with ServiceAck). All handled by the CSA; none reach the ClusteredService.

### 12.3 ServiceAck (what pages say)
- Sent CS -> CM on the ConsensusModule stream; handled by CMA via ConsensusModuleAdapter (also polled several times during an Election to wait for it).
- Used at startup: CS acks the logPosition from RecoveryState (snapshot position or 0) after loading; CMA waits for it after loading its own snapshot.
- Sent after a ClusterActionRequest (snapshot) is processed.
- Sent in reply to RequestServiceAck.
- Wire fields: `(NOT IN SOURCE on these pages)`; see Messages chapter.

---

## 13. Clustered Service duty cycle

`ClusteredServiceAgent.doWork()` (L226), called repeatedly by the AgentRunner after start [src: aeron-cluster/clustered-service/duty-cycle]:
1. Update the CS `DutyCycleStallTracker` (counters **Cluster container max cycle time**, **Cluster container work cycle time exceeded count**).
2. "Slow tick work" every **1 ms**.
3. If the Aeron Client Conductor is driven by an AgentInvoker, invoke it.
4. Check "various termination conditions" (not enumerated).
5. If a **1 s** deadline since last update passed, update the clustered-service mark file.
6. Poll the **ServiceAdapter** (L237) - process Service messages from the CM.
7. If the BoundedLogAdapter is connected (has an Image log buffer), poll the Log up to commit-pos (L242), passing messages to the ClusteredService.
8. Call `doBackgroundWork()` on the ClusteredService.

Diagram:
```
doWork -> stallTracker -> slowTick(1ms) -> [conductor invoker] -> termination checks -> markfile(1s)
       -> serviceAdapter.poll -> [boundedLogAdapter.poll(<= commit-pos)] -> clusteredService.doBackgroundWork()
```

---

## 14. Clustered Service state and snapshots

What this is: the CSA writes via `ServiceSnapshotTaker` and reads via `ServiceSnapshotLoader`; snapshot = agent state followed by app state [src: aeron-cluster/clustered-service/state-and-snapshots] [gh: ServiceSnapshotTaker] [gh: ServiceSnapshotLoader].

```
ClusteredServiceSnapshot {
    SnapshotMarker (START)
    ClientSession            // one for each client session
    SnapshotMarker (END)     // same content as the start marker
    ClusteredService         // application state
}
```
Note the order differs from the CM snapshot: for the CS the END marker comes **before** the application state (CM: END marker last).

**SnapshotMarker** (see section 9.2): `typeId` 2 for ClusteredService; `appVersion` is set on the **ClusteredServiceContainer** (Context, L1041 linked), default 0.0.1.

**ClientSession record**
| field | type | meaning |
|---|---|---|
| clusterSessionId | long | session id |
| responseStreamId | int | Egress streamId |
| responseChannel | String | Egress channel |
| encodedPrincipal | byte[] | from the SessionOpenEvent |
Unlike the CM (only OPEN/CLOSING sessions), the CS writes **all** of its ClientSessions.

**Take:** CSA writes its own state to `snapshotPublication`, then calls `onTakeSnapshot(ExclusivePublication snapshotPublication)` (app writes its state).
**Load:** once, at member start. CSA loads its state first, then calls `onStart(Cluster, Image snapshotImage)` with the Image positioned for the app to continue (null if none).

**App snapshot format advice (author):** free format (SBE codecs or one JSON string - Aeron doesn't care). Separate app state from snapshot representation (e.g. an Account containing its own accountId -> write a list, rebuild the map on load). Use an explicit schema-generated model (e.g. SBE) with versions, e.g. read Account v3 and write v4 in the next snapshot; delete old versions when unused.

Combined snapshot picture (per cluster snapshot = several Archive Recordings, one for CM + one per service id; RecordingLog/RecoveryPlan `List<Snapshot>` carries `serviceId`):
```
CM recording:      START(1) | ConsensusModule | ClusterSession* | Timer* | PendingMessageTracker* | END(1)
service-N recording: START(2) | ClientSession* | END(2) | app state
```
(DERIVED from the two layouts and from RecoveryPlan; the "one recording per component" is stated on the page.)

---

## 15. Cluster time and timers
- The **leader CM's clock is official**: each Log message from Ingress gets `timestamp` = leader's cluster clock at append; replay uses the same timestamp, so services process each message at deterministic time [src: consensus-module/message-handling].
- Time unit: `ClusterTimeUnit` MILLIS / MICROS / NANOS (recorded in SnapshotMarker.timeUnit); session timeout default constant is in nanoseconds (`SESSION_TIMEOUT_DEFAULT_NS`).
- Timer lifecycle: service schedules a timer (method name `(NOT IN SOURCE)`) -> ScheduleTimer msg -> CM `onScheduleTimer()` adds to `TimerService` -> leader consensusWork checks expired timers each cycle and appends **TimerEvent** to the Log -> every service gets it via BoundedLogAdapter -> `onTimerEvent`. CancelTimer removes. Timers are in the CM snapshot (correlationId, deadline); timers expired during downtime fire on next start.
- Followers do not fire timers themselves; they only receive TimerEvents from the Log.

---

## 16. Startup ordering across CM and services (cross-component)
```
CM Context.conclude (mark file, node-state, recording.log, Aeron client(invoker), counters incl. commit-pos, trackers, Archive ctx, LogPublisher, EgressPublisher)
 CS Context.conclude (mark file, Aeron client (own thread), counters, trackers, Archive ctx)
CM agent ctor (role=FOLLOWER; ClusterMember[]; adapters; Consensus+CM subscriptions; service IPC pub; ServiceProxy; trackers)
CS agent ctor (BoundedLogAdapter, ConsensusModuleProxy+pub, ServiceAdapter+sub)
CM onStart: connect Archive -> (replicate standby snapshots) -> RecoveryPlan -> RecoveryState counter
            -> load own snapshot, commit-pos := snapshot pos or 0 
CS onStart: wait commit-pos -> wait RecoveryState -> load snapshot (agent state then app via onStart) -> ServiceAck(pos) -> Active
CM:         receives ServiceAck(s) -> consensus pubs per other member -> Election object -> State.ACTIVE
Election:   JoinLog to services -> service creates Log subscription (bounded by commit-pos)
```

---

## 17. Source index (GitHub)
Base `https://github.com/aeron-io/aeron/blob/<ref>/aeron-cluster/src/main/java/io/aeron/cluster/`; `master` unless stated, `1.47.0` for line-pinned.
- ConsensusModule.java (master); 1.47.0: Configuration #L337, Context #L1440, launch #L289, constructor #L235, conclude #L1574, SESSION_TIMEOUT_DEFAULT_NS #L672, max-sessions #L660, ConsensusModule state/snapshot record #L2175
- ConsensusModuleAgent.java; 1.47.0: onStart #L278, doWork #L342, slowTickWork #L2276, consensusWork #L2354, onSessionConnect #L653, onIngressMessage #L763, onCanvassPosition #L856, notifiedCommitPosition #L1063, onScheduleTimer #L1395, onReplaySessionMessage #L1441, onReplaySessionOpen #L1492, onServiceCloseSession #L1367, `sessions` #L128, processPendingSessions #L2555, closed-at-end-of-first-Election #L2236, snapshot sessions #L3407, sweepUncommittedEntriesTo #L3164
- ClusterMember.java (isUnanimousLeader #L1012, isQuorumLeader #L1043, quorumPosition #L874), ClusterSession.java (State #L39, ActionType #L44), ClusterSessionProxy.java, Election.java, RecordingLog.java (RecoveryPlan #L546), NodeStateFile.java, PendingServiceMessageTracker.java, ConsensusAdapter.java, IngressAdapter.java, LogAdapter.java, ConsensusModuleAdapter.java, ConsensusModuleSnapshotTaker.java, ConsensusModuleSnapshotAdapter.java
- `service/`: ClusterMarkFile.java, ClusteredService.java (onStart #L49, onSessionOpen #L57, onSessionMessage #L78, onTakeSnapshot #L104, doBackgroundWork #L159), ClusteredServiceAgent.java (onStart #L175, doWork #L226, ServiceAdapter poll #L237, Log poll #L242, onJoinLog #L428, onSessionMessage #L460, onSessionOpen #L483, onSessionClose #L513), ClusteredServiceContainer.java (constructor #L80, launch #L120, Configuration #L150, Context #L707, conclude #L788, set service #L1631, appVersion #L1041), BoundedLogAdapter.java, ServiceAdapter.java, ServiceSnapshotTaker.java, ServiceSnapshotLoader.java, ContainerClientSession.java, ClientSession.java (MOCKED_OFFER #L32), Cluster.java (offer #L316, tryClaim #L379)
- aeron-client `io/aeron/security/`: Authenticator.java (onConnectedSession #L55), DefaultAuthenticatorSupplier.java (#L51); samples: `io/aeron/samples/archive/SampleAuthenticator.java`
- Schema: `aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml` (1.47.0); PR https://github.com/aeron-io/aeron/pull/1519 (dynamic join)
- Wikipedia challenge-response: https://en.wikipedia.org/wiki/Challenge%E2%80%93response_authentication

---

## Expert FAQ

1. **What happens if I start a second Consensus Module (or service) on the same cluster directory?** `Context.conclude()` opens the ClusterMarkFile; if its timestamp was updated within the last 10 s, it assumes an agent is running and throws, aborting creation. Same rule for the Clustered Service.
2. **How often is the mark file updated?** Once per second by the running agent (CM slow-tick work; CSA duty cycle 1 s deadline). Staleness threshold is 10 s.
3. **What's the CM slow-tick period vs the service's?** CM `slowTickWork()` every 10 ms; ClusteredServiceAgent slow tick every 1 ms.
4. **Default client session timeout and its property?** 10 s; `aeron.cluster.session.timeout`; constant `SESSION_TIMEOUT_DEFAULT_NS` (ConsensusModule.java L672). Any Ingress SessionMessageHeader or SessionKeepAlive resets `timeOfLastActivityNs`.
5. **Which timeout triggers an Election on the leader and on a follower?** Both use `aeron.cluster.leader.heartbeat.timeout` (10 s): the leader starts an Election "inactive follower quorum" if a quorum hasn't sent AppendPosition within 10 s; follower/candidate starts one "leader heartbeat timeout" after 10 s without a leader message.
6. **How often are CommitPosition / AppendPosition messages sent?** On change, or after 200 ms without one (leader sends CommitPosition; follower sends AppendPosition).
7. **What role does a CM start in?** FOLLOWER (set in the ConsensusModuleAgent constructor).
8. **Does the Clustered Service run on the CM's thread?** No. CSA always has an AgentRunner thread. The CM may use an AgentInvoker; its Aeron client conductor is in invoker mode (no extra thread); the CS Aeron client conductor runs on its own AgentRunner by default.
9. **Why does a follower's service lag the CM?** Follower CM polls the Log up to notifiedCommitPosition, then sets the commit-pos counter; the service polls only up to commit-pos, so it runs "after the Consensus Module".
10. **How does the service avoid processing uncommitted entries?** BoundedLogAdapter is bounded by the commit-pos counter set by the CM.
11. **Can the service tell replay from live?** No - no marker; JoinLog subscription may be live or replay.
12. **Where does the cluster timestamp in onSessionMessage come from?** The leader's cluster clock at the time `onIngressMessage()` appended it to the Log; the client's Ingress timestamp is ignored.
13. **What messages does a follower process on Ingress?** Only SessionConnectRequest (creating a redirect: ClusterSession in `redirectUserSessions`, REDIRECT SessionEvent when Egress connects, then Egress closed). Everything else is ignored.
14. **Why don't followers assign clusterSessionId?** To avoid conflicting with ids assigned by the leader; they keep the session only long enough to redirect.
15. **What makes the leader reject a connect request?** Incompatible client version, or already at the maximum number of ClusterSessions -> error message, `rejectedUserSessions`, ERROR SessionEvent.
16. **What are SessionEvent codes?** OK, CLOSED, ERROR, REDIRECT.
17. **List ClusterSession states.** INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, REJECTED, OPEN, CLOSING, INVALID, CLOSED.
18. **List ClusterSession ActionTypes and which are in `sessions`?** CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT; only CLIENT sessions are in the main `sessions` list.
19. **Which Authenticator methods get a SessionProxy?** `onConnectedSession` and `onChallengedSession` only. `onConnectRequest` and `onChallengeResponse` do not, so decisions from `onChallengeResponse` must be stored and applied at the next `onChallengedSession`.
20. **How do I time out a challenge?** In `onChallengedSession()` (called every 10 ms slow tick while CHALLENGED), call `sessionProxy.reject()` when your deadline passes.
21. **What does DefaultAuthenticator do?** Nothing; marks the session AUTHENTICATED at `onConnectedSession`.
22. **Which messages does the CM send on Egress?** SessionEvent, NewLeaderEvent, Challenge, AdminResponse, BackupResponse. The service sends only SessionMessageHeader-wrapped app messages.
23. **What happens to Egress offers on followers?** `ClientSession.offer/tryClaim` return `MOCKED_OFFER`, treated as success; nothing is sent.
24. **Why do CM and service share an Egress log buffer?** Both create a ConcurrentPublication to the same channel/stream, which resolves to the same underlying publication log buffer.
25. **Do followers hold client sessions?** Yes: via `onReplaySessionOpen()` they build ClusterSessions (with Egress info but not connected) so they can take over as leader.
26. **What's in the RecoveryState counter?** Leadership Term ID, Log position for snapshot, timestamp at beginning of recovery, Cluster ID, count of services, snapshot recording id per service 0..n. Deleted after snapshots are loaded.
27. **What does the CS ServiceAck at startup contain?** The log position it reached: snapshot position or 0.
28. **What is in a CM snapshot, in order?** START marker (typeId 1), ConsensusModule (nextSessionId, nextServiceSessionId, logServiceSessionId, pendingMessageCapacity), ClusterSessions (OPEN/CLOSING), Timers (correlationId, deadline), PendingMessageTrackers (one per service: nextServiceSessionId, logServiceSessionId, pendingMessageCapacity, serviceId), END marker.
29. **What is in a service snapshot?** START marker (typeId 2), a ClientSession per session (clusterSessionId, responseStreamId, responseChannel, encodedPrincipal), END marker, then application state.
30. **What are SnapshotMarker.typeId values?** 1 = Consensus Module, 2 = Clustered Service.
31. **Does the snapshot hold `index`/SECTION?** `index` is hardcoded 0 and unused; SnapshotMark has BEGIN, SECTION (unused), END.
32. **Why are sessions in a snapshot closed after restart?** Snapshots load only at start; connections aren't re-established. The leader's timeout check sees `timeOfLastActivity = -1`, publishes SessionCloseEvent for each CLOSING session so services learn of the closure.
33. **What happens to timers during downtime?** They're persisted in the CM snapshot; expired ones fire when the cluster restarts.
34. **Why a PendingServiceMessageTracker?** A service-offered message could be appended, then a snapshot taken before it is Committed -> it would be lost; the tracker holds it until Committed and is saved in the CM snapshot.
35. **How does the CM detect a stalled duty cycle?** DutyCycleStallTracker updates "Cluster max cycle time" and "Cluster work cycle time exceeded count"; service equivalents are "Cluster container max cycle time" and "Cluster container work cycle time exceeded count". SnapshotDurationTracker flags slow snapshots.
36. **What does the leader do in consensusWork each cycle?** Expire timers into TimerEvents, poll pending service messages, poll Ingress, then AppendPosition -> quorum -> CommitPosition (if changed or 200 ms) -> sweep uncommitted entries.
37. **What can ClusterTool toggle?** The Cluster control toggle counter (leader checks in slow tick): SUSPEND, RESUME, SNAPSHOT. A separate Node control toggle (any node) is used only for standby snapshot replication (Premium).
38. **Do ConsensusAdapter messages include dynamic join?** In schema but ignored: SnapshotRecordingQuery, AddPassiveMember, ClusterMembersChange, SnapshotRecordings, JoinCluster (dynamic join removed in 1.41.0).
39. **Does the service connect to the Archive permanently?** No - only to take/load snapshots; the CM stays connected.
40. **What does JoinLog do?** Sent by the CM in an Election via the Service stream; CSA creates the Log Subscription; also tells whether it is leader.
41. **Is `ServiceTerminationPosition` visible to my app?** No; handled by the CSA, stops the ClusteredService at the specified Log position.
42. **Why is the leader's LogAdapter unused?** The leader processes before publishing; not subscribed to its own Log. CM processing is limited to connection management, so Raft isn't violated.
43. **Where is the first thing a failing client message is dropped?** If `clusterSessionId` doesn't map to an open session, or `leadershipTermId` != current term, the Ingress message is ignored.
44. **ClusterSession `closeReason` values?** CLIENT_ACTION, SERVICE_ACTION, TIMEOUT; NULL_VAL when OPEN.
45. **How big are the Configuration/Context classes?** CM: 1000+ and 3000+ lines; CS: 550+ and 1500+ lines.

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
| CS mark file | `cluster-mark-` ... `service-0.dat` |
| CM adapters | Consensus, Ingress, Log, ConsensusModule |
| CS adapters | BoundedLogAdapter (Log, <= commit-pos), ServiceAdapter |
| Service msgs (CM->CS) | JoinLog, ServiceTerminationPosition, RequestServiceAck |
| CS->CM msgs | SessionMessageHeader, ScheduleTimer, CancelTimer, ServiceAck, CloseSession |
| Log msgs seen by CS | SessionMessageHeader, TimerEvent, SessionOpenEvent, SessionCloseEvent, ClusterActionRequest, NewLeadershipTermEvent |
| Followers' offer | `ClientSession.MOCKED_OFFER` |
