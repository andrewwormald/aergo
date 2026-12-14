# Chapter 06 - Aeron Cluster: Consensus Module and Clustered Service (verified against official source @1.47.0)

Scope: the two per-member components of an Aeron Cluster node: the **Consensus Module** (`ConsensusModule` / `ConsensusModuleAgent`: Raft-style consensus, client sessions, log append, timers, authentication, snapshots, termination) and the **Clustered Service** (`ClusteredServiceContainer` / `ClusteredServiceAgent`: runs the application state machine from the Log). Elections (18 states), the wire schema of every message, and client-side `AeronCluster` are covered in chapters 07, 08 and 05; this chapter records the structure and behaviour of the CM and the service container, with all constants, codes, defaults and byte layouts needed to answer questions without other chapters.

Evidence tags: `[official: <path>:<line> @1.47.0]` = official source at tag 1.47.0 (paths relative to `aeron-cluster/src/main/java/io/aeron/cluster/` unless stated; `CM` = `ConsensusModule.java`, `CMA` = `ConsensusModuleAgent.java`, `CSA` = `service/ClusteredServiceAgent.java`, `CSC` = `service/ClusteredServiceContainer.java`, `SBE` = `aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml`); `[wiki: Page#section]` = official wiki; `[site: ...]` = facts only from the unofficial site distillation (used sparingly); `[derived]` = arithmetic/inference shown; `[master: ...]` = how master (1.55.0-SNAPSHOT) differs. Cluster facts are as of **1.47.0** (SBE schema id 111, **version 12** at 1.47.0, 18 in master).

Conventions: "CM" = Consensus Module, "CMA" = ConsensusModuleAgent, "CSA" = ClusteredServiceAgent, "CS" = Clustered Service component. `ClusteredService` (one word) = the application interface; "Clustered Service" = the whole component (application + Aeron support code).

---

## 1. Big picture

What this is: a cluster member = Media Driver + Archive + Consensus Module + one or more Clustered Services (each service its own container / agent / thread). The CM owns consensus and the Log; each CS consumes the committed Log and runs the application.

```
                          clients (Ingress -> any member; Egress <- leader)
                                      |
   +----------------------------------v------------------------------------+
   |  Consensus Module (ConsensusModuleAgent)                                |
   |   IngressAdapter  ConsensusAdapter  LogAdapter  ConsensusModuleAdapter  |
   |   LogPublisher    ConsensusPublisher  EgressPublisher  ServiceProxy     |
   |   ClusterMember[] RecordingLog  NodeStateFile  ClusterMarkFile          |
   +-----|------------------------------------------^-----------------------+
         | service stream 104 (IPC pub)             | consensus-module stream 105 (IPC)
         | JoinLog, ServiceTerminationPosition,     | ScheduleTimer, CancelTimer, CloseSession,
         | RequestServiceAck, ClusterMembers*Resp   | ServiceAck, SessionMessageHeader (service->Log),
         |                                          | ClusterMembersQuery (ClusterTool)
   +-----v------------------------------------------|-----------------------+
   |  Clustered Service (ClusteredServiceAgent)                              |
   |   ServiceAdapter  ConsensusModuleProxy  BoundedLogAdapter(Log sub, <=commit-pos)
   |   ClientSession(s) -> Egress Publication (leader only)  ClusteredService (your app)
   +-------------------------------------------------------------------------+
         ^
         | Log (leader MDC Publication, stream 100 -> followers' Log Subscriptions; recorded by Archive on every member)
```

Key design rules:
- The Clustered Service takes **all input from the Log** (not directly from clients and not from the CM->service channel), so every service sees the same ordered stream [site: clustered-service/message-handling].
- CM-to-service control messages (JoinLog, ServiceTerminationPosition, RequestServiceAck) are handled by the CSA and never reach the `ClusteredService`; they are not a second input channel that could produce inconsistent state [official: service/ServiceAdapter.java:68-96 @1.47.0 - dispatch only to CSA methods].
- The leader has the "official" clock: the timestamp it stamps on each Ingress message when appending to the Log is the cluster time every member and every replay sees [official: CMA.onIngressMessage -> `logPublisher.appendMessage(leadershipTermId, clusterSessionId, clusterClock.time(), ...)`].
- Stream ids (defaults): Log 100, Ingress 101, Egress 102, Replay 103, CM->service ("service stream") 104, service->CM ("consensus module stream") 105, snapshot 106 on the service container and 107 as the CM's constant, Consensus 108 [official: CSC Configuration:250-292, CM:506 @1.47.0]. The CM<->service channel is IPC with `term-length=128k` (`aeron.cluster.control.channel` = `aeron:ipc?term-length=128k`).
- Only the leader appends client ingress to the Log. Followers redirect session-connect requests and forward eligible authentication responses.

### 1.1 How the service reads the Log (wiki cross-check)
[wiki: Cluster-Component-Model#BoundedLogAdapter] says the service reads the same log "via a spy subscription" so data is never copied between CM and service. Verified in code with one refinement:
- **Leader**: the CM publishes the Log on an MDC UDP publication with channel `aeron:udp?tags=<tag>|session-id=<logSessionId>|alias=log` and passes the services `localLogChannel = SPY_PREFIX + channel` (an `aeron-spy:` subscription on the leader's own publication) - or the plain IPC channel if the log is IPC [official: CMA:1654-1670 @1.47.0]. The service subscribes with `aeron.addSubscription(activeLog.channel, activeLog.streamId)` in `joinActiveLog` [official: CSA:802-813].
- **Follower**: the CM passes the services the channel of its own Log Subscription (`logSubscription.channel()`), so the service's subscription resolves to the same driver Image (one copy of the term buffer per driver) [official: CMA.tryJoinLogAsFollower:1693-1721]. So "spy" is exact only on the leader; on followers it is a second subscription to the same channel/stream/session sharing the single Image. [derived from the two code paths]

---

## 2. Consensus Module: construction and startup

What this is: the `ConsensusModule` class only configures and creates a `ConsensusModuleAgent` and holds the `AgentRunner` or `AgentInvoker` so it can close it. All consensus work is in the Agrona Agent `ConsensusModuleAgent` [official: CM:235-275, CMA].

### 2.1 Configuration and Context

| Item | Detail |
|---|---|
| `ConsensusModule.Configuration` | static methods reading System properties + defaults; 1000+ lines (CM:337) |
| `ConsensusModule.Context` | programmable config object, 3000+ lines (CM:1440); defaults come from Configuration; override in code before passing to `launch` |
| Other | `launch()` (CM:278), `launch(Context)` (CM:289), constructor (CM:235), `close()` (CM:328) |

### 2.2 `ConsensusModule.launch(Context)` (static)
1. `new ConsensusModule(ctx)`: calls `ctx.conclude()`, then `new ConsensusModuleAgent(ctx)`.
2. If `ctx.useAgentInvoker()` the module creates an **AgentInvoker** (the caller drives `doWork()` from another thread); otherwise an **AgentRunner** with `ctx.idleStrategy()`.
3. `launch`: if there is a runner, `AgentRunner.startOnThread(runner, ctx.threadFactory())`; else `conductorInvoker.start()`.
4. On any exception during construction the mark file is `signalFailedStart()`ed (version field set to -1, see 2.3 #1) and the context closed.

The Clustered Service, in contrast, **always** uses an `AgentRunner` [official: CSC:80-135].

### 2.3 `Context.conclude()` (callable once, CM:1574; a second call throws `ConcurrentConcludeException`)

| # | Object | Notes |
|---|---|---|
| 1 | `ClusterMarkFile` (`cluster-mark.dat`) | created/opened in `markFileDir` (property `aeron.cluster.mark.file.dir`, default = cluster dir). Passed `LIVENESS_TIMEOUT_MS = 10 x MARK_FILE_UPDATE_INTERVAL` = 10 000 ms: if an existing file's activity timestamp is newer than that, another agent is running on this directory -> exception. The mark file major version must match; the existing component type must equal (a BACKUP mark file may be opened by a CONSENSUS_MODULE); a version of -1 means the previous start failed [official: CSC:160-165, service/ClusterMarkFile.java:150-180] |
| 2 | `NodeStateFile` (`node-state.dat`) | created/opened (min length 1 MiB, SBE-framed; holds the persisted candidate term; `candidateTermId` is migrated from the mark file if the node-state file has none) [official: NodeStateFile.java:76-113, CM conclude:~1690] |
| 3 | `RecordingLog` (`recording.log`) | created/opened, read into memory |
| 4 | Aeron Transport client | `Aeron.connect` with **`useConductorAgentInvoker(true)`**, `clientLock(NoOpLock.INSTANCE)`, `awaitingIdleStrategy(YieldingIdleStrategy)`, `subscriberErrorHandler(RethrowingErrorHandler)`, `clientName = agentRoleName`: the Client Conductor is invoked by the CMA inside its duty cycle (no extra thread) [official: CM:1715-1728] |
| 5 | Counters | module state (type 200), control toggle (202), commit position (203), snapshot counter (205), election state (207), error count (212), client timeout count (213), invalid request count (214), max cycle time (216), cycle exceeded count (217), node control toggle (233), total snapshot duration (234/235), election count (238), leadership term id (239), standby snapshot counter (232) [official: aeron-client AeronCounters.java:251-493] |
| 6 | `DutyCycleStallTracker`, `SnapshotDurationTracker`, total-snapshot tracker | update counters if the duty cycle is not invoked often enough (`aeron.cluster.cycle.threshold`, 1000 ms at 1.47.0; 100 ms master) or a snapshot takes too long |
| 7 | Archive Context | cloned and connected by the CMA in `onStart` (kept for life) |
| 8 | `LogPublisher` | created always; publication added only if the member becomes leader |
| 9 | `EgressPublisher` | stateless; encodes/sends events to a ClusterSession's Egress |
| 10 | conclude mark file | once running, the CMA updates the activity timestamp **once per second** (`MARK_FILE_UPDATE_INTERVAL_NS` = 1 s); header records `archiveStreamId`, `serviceStreamId`, `memberId`, `clusterId` |

File names: `cluster-mark.dat` (CM, plus link file `cluster-mark.lnk` via `LINK_FILE_EXTENSION` when `markFileDir` differs), `recording.log`, `node-state.dat` [official: service/ClusterMarkFile.java:88-100, RecordingLog.java:621, NodeStateFile.java:76].

### 2.4 ConsensusModuleAgent constructor
- populates itself from many Context values (including `idleStrategy = ctx.idleStrategy()` - a **separate** IdleStrategy instance used for blocking waits such as snapshot/ack waits, distinct from the runner's);
- **initialises its role to FOLLOWER**;
- builds an array of `ClusterMember` objects from the members string (including itself);
- creates Adapter objects for the **Consensus, Ingress, Log and ConsensusModule** streams;
- creates **Subscriptions only for the Consensus and ConsensusModule streams** (Ingress/Log subscriptions come later in the Election);
- creates a `ServiceProxy` and an **IPC Publication for the Service stream** (104);
- creates a `PendingServiceMessageTracker` **per Clustered Service**;
- creates a `ConsensusPublisher` (stateless).
After construction the AgentRunner/Invoker calls `onStart()` once, then `doWork()` repeatedly.

### 2.5 `ConsensusModuleAgent.onStart()` (CMA:278-337 @1.47.0), exact order
1. `archive = AeronArchive.connect(ctx.archiveContext().clone())` and create the `RecordingSignalPoller` (connecting creates the control-request log buffer; the Archive's reply creates the control-response log buffer).
2. `recordingLog.findLastTermRecordingId()`; if found, `archive.tryStopRecordingByIdentity(...)` (stop a stale last-term recording left by a previous run).
3. Without a bootstrap state, invokes replicateStandbySnapshotsForStartup when configured and recovers from the snapshot/log plan. Creates RecoveryState, loads the CM snapshot if available, then waits for every service to acknowledge the recovery position. If a bootstrap state was supplied, it calls recoverFromBootstrapState instead. [official: ConsensusModuleAgent.java:296–308 @1.47.0]
4. `ClusterMember.addConsensusPublications(...)`: a Consensus Publication for each member other than itself (channel `aeron.cluster.consensus.channel`, stream 108).
5. `logNewElection(..., "node started")`; `new Election(isNodeStartup = true, ...)` and one `election.doWork(...)` call.
6. `state(ConsensusModule.State.ACTIVE)` - **after** the Election object exists and has run once; it has not yet won anything.
7. Optional: if a `ConsensusModuleExtension` is configured, connect a second Archive client (`extensionArchive`); register the unavailable-counter handler; update the stall tracker.
While an `Election` object exists, `doWork()` delegates to it; when it completes the CMA nulls `election`. By the end of the first Election: every member has an **Ingress Subscription**; followers have a **Log Subscription**; the leader has the **MDC Log Publication**. When a client connects the CM creates an **Egress Publication** for it.

### 2.6 Final structure (after Election and client connections)
- Election object gone; RecoveryPlan stays (rarely used).
- Each member has a Consensus Publication to each other member and a Consensus Subscription (one stream, many publishers).
- Every member subscribes to Ingress.
- Client connected to the leader: a ClusterSession, an Ingress image/log buffer, an Egress Publication and its log buffer.
- Leader: one Log Publication and a **single Log log buffer** (Multi-Destination Cast sends one buffer to many followers).
- Each Clustered Service holds a Publication on the ConsensusModule stream (-> a log buffer for the CM's ConsensusModule Subscription).
- Followers: a Log Subscription with a Log log buffer. The leader owns a `LogAdapter` but does **not** use it for the live log (it does not subscribe to its own Log) - it is used only when the leader replays a Log Recording in an Election.

### 2.7 Thread model and idle strategies

| Component | Thread | Idle strategy |
|---|---|---|
| CM agent | its own `AgentRunner` thread, or an `AgentInvoker` if `ctx.useAgentInvoker()` | `ctx.idleStrategy()`; if no supplier set, **`ClusteredServiceContainer.Configuration.idleStrategySupplier(null)`** i.e. system property `aeron.cluster.idle.strategy`, default `org.agrona.concurrent.BackoffIdleStrategy` [official: CM:1907-1910, CSC:521-551] |
| CM Aeron client conductor | the CMA thread (invoker mode) | n/a |
| Clustered Service agent | always an `AgentRunner` thread | `ctx.idleStrategy()`, same property `aeron.cluster.idle.strategy`, default BackoffIdleStrategy [official: CSC:805-807] |
| CS Aeron client conductor | its **own** AgentRunner thread by default (not invoker mode) | the Aeron client's default |
- The shared property `aeron.cluster.idle.strategy` therefore configures **both** CM and CS (one property, both read it through `ClusteredServiceContainer.Configuration.idleStrategySupplier`); to give them different strategies set `Context.idleStrategySupplier(...)` in code.
- The default `BackoffIdleStrategy` parameters are the driver's `IDLE_MAX_SPINS` 10, `IDLE_MAX_YIELDS` 20, `IDLE_MIN_PARK_NS` 1000 (1 us), `IDLE_MAX_PARK_NS` 1 ms: 10 spins, 20 yields, then park 1 us doubling up to 1 ms [official: aeron-driver Configuration.java:443-460, agentIdleStrategy:1877-1912 @1.47.0]. Accepted names/aliases include noop, busyspin, yield, sleep-ns, sleep-ms, backoff, controllable, or a fully-qualified class name with a no-arg constructor.
- `ClusteredService` code reaches the service's idle strategy via `Cluster.idleStrategy()`, which returns the **agent itself**: `idle()`/`idle(int)` there also runs the agent's `doIdleWork` (clock tick, Aeron invoker, background work) so busy loops inside callbacks keep the service alive [official: CSA:386-406; wiki: Cluster-Tutorial "use the Cluster's IdleStrategy::idle inside busy loops"].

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
- On commit, `sweepUncommittedEntriesTo` drops service messages, timer events and closed sessions whose append positions were committed. Losing leadership restores the uncommitted state as described below.

### 3.3 RecoveryPlan [gh: RecordingLog @1.47.0 L546]
Built by `RecordingLog`; `recording.log` records what the CM has stored in each Archive Recording (one Recording for the Log, others for Snapshots). RecordingLog finds the latest Snapshot and merges Log and Snapshot info with the Archive Catalog (`archive.catalog`). A Snapshot is **more than one Recording** (CM snapshot is separate from each service's snapshot); the plan's `List<Snapshot>` lists the per-component Recordings of the latest snapshot. As of 1.47.0:

```
RecoveryPlan
    long lastLeadershipTermId       most recent leadership term in the Log
    long lastTermBaseLogPosition    the position at the start of that leadership term
    long appendedLogPosition        Archive stop position when a log exists (−1 while live); otherwise snapshot position or zero
    long committedLogPosition       persisted term logPosition when set; otherwise snapshot position or zero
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
        long logPosition            persisted position from the recording.log TERM entry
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
3. Snapshot timestamp, or zero without a snapshot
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
| | Legacy membership templates | Dynamic join was deprecated in 1.41.0. The remaining Java APIs were removed in 1.47.0. See chapter 08 for the legacy templates. |
| **IngressAdapter** (Ingress Subscription; ALL members poll it) [gh: IngressAdapter] | SessionMessageHeader | `onIngressMessage()`: **ignored by follower**. Leader: look up ClusterSession by `clusterSessionId`, check it is OPEN (not closing), read cluster clock, publish **same type SessionMessageHeader to the Log** via LogPublisher copying all values but **`timestamp` = current cluster time (Ingress `timestamp` ignored)** |
| | SessionConnectRequest | `onSessionConnect()` (see section 6). A follower redirects the client. |
| | SessionCloseRequest | closes session |
| | SessionKeepAlive | updates lastActivityTimestamp |
| | ChallengeResponse | `Authenticator.onChallengeResponse()` |
| | AdminRequest | response returned on session Egress (e.g. snapshot request; AdminResponse) |
| **LogAdapter** (follower live Log Subscription, or a Log Recording replay / replication buffer; **not used on leader for live log**) [gh: LogAdapter] | SessionMessageHeader | `onReplaySessionMessage()` (all handlers prefixed `onReplay`) |
| | TimerEvent | `onReplayTimerEvent` updates the timer state on log replay. |
| | SessionOpenEvent | `onReplaySessionOpen()` (L1492): creates a ClusterSession in `sessions` (no Egress connect) |
| | SessionCloseEvent | removes ClusterSession |
| | ClusterActionRequest | replay action |
| | NewLeadershipTermEvent | replay |
| **ConsensusModuleAdapter** (ConsensusModule Subscription; from Clustered Services; polled in regular duty cycle and several times in an Election to wait for ServiceAck) [gh: ConsensusModuleAdapter] | SessionMessageHeader (from ClusteredService) | app wants a message appended to Log -> added to that service's PendingServiceMessageTracker |
| | ScheduleTimer (from ClusteredService) | `onScheduleTimer()` (L1395): consumes an outstanding expiry for that correlation ID, or schedules the timer |
| | CancelTimer (from ClusteredService) | removes timer |
| | ServiceAck (from ClusteredService) | service reached a log position (startup, snapshot, etc.) |
| | CloseSession (from ClusteredService) | `onServiceCloseSession()` (L1367); ignored on followers |
| | ClusterMembersQuery (from ClusterTool) | the one message here not from a service |

ConsensusModuleAdapter vs Consensus: "These are not to be confused with Consensus messages that are sent between Consensus Modules" [src: aeron-cluster/consensus-module/message-handling].

### 4.2 Why the leader does not use LogAdapter for its own live log
The leader handles live ingress directly through LogPublisher. When a session message is appended successfully, the leader refreshes the session’s activity timestamp. Client application logic runs in Clustered Services as their bounded adapters consume committed log entries.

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

[official: ConsensusModuleAgent.java:342–377,2276–2403,3066–3081 @1.47.0] Priority work alternates between election and steady-state consensus. The 10 ms slow tick is the interval when no slow-tick work was done; productive work sets the next deadline to `nowNs + 1`. Heartbeat and resource timers have their own limits.

What this is: `ConsensusModuleAgent.doWork()` (1.47.0 L342). Called repeatedly by the AgentRunner after `onStart()` [src: aeron-cluster/consensus-module/duty-cycle].

### 5.1 doWork() steps in order
1. Update the CM `DutyCycleStallTracker` (counters: **Cluster max cycle time**, **Cluster work cycle time exceeded count**).
2. If the slow-tick deadline has arrived, do `slowTickWork()` (L2276).
3. Poll the **ConsensusAdapter** (Consensus messages from other members).
4. Then **either**:
   - if an `election` object exists: call `election.doWork()` (one cycle of Election work);
   - else: `consensusWork()` (L2354).

### 5.2 slowTickWork()
Common to all roles:
1. Invoke the Aeron Transport Client Conductor (invoker mode): checks timeouts, processes Media Driver responses (e.g. Publication created / failed, new Image for a Subscription).
2. Update the cluster mark-file timestamp - **once per second**.
3. Poll for **Recording Signal** events from the Archive (error event, Recording stopped, ...).
4. Send redirects to ClusterSessions in `redirectUserSessions`.
5. Send rejections to clients in `rejectedUserSessions`.
6. Send rejections to backup clients in `rejectedBackupSessions`.

The work below runs outside elections. The leader checks the cluster toggle. In ACTIVE it processes pending sessions, checks open sessions, and checks its active quorum. In TERMINATING it checks whether it can finish shutdown. An ACTIVE follower processes pending backup sessions. Follower heartbeat checks run in ACTIVE or SUSPENDED when no termination position is pending. The node control toggle is checked in ACTIVE. [official: ConsensusModuleAgent.java:2300–2348 @1.47.0]

**Leader only:**
7. Check the **Cluster control toggle Counter** (set by ClusterTool).
8. In ACTIVE, process `pendingUserSessions` (CLIENT sessions).
9. In ACTIVE, process `pendingBackupSessions` (non-CLIENT sessions).
10. In ACTIVE, check all current CLIENT ClusterSessions: close if timed out (last activity > **10 s**, property `aeron.cluster.session.timeout`); retry SessionEvent if a new session hasn't yet successfully sent one on Egress; retry a pending NewLeaderEvent on Egress.
11. In ACTIVE, check for an active quorum, counting the leader and each follower with a recent AppendPosition. If fewer than a strict majority remain active within the leader heartbeat timeout (10 s default), enter a new election.

**Follower only:**
7'. In ACTIVE, process pending ClusterSessions with ActionType BACKUP, HEARTBEAT, STANDBY_SNAPSHOT.

**Follower or candidate:**
8'. In ACTIVE or SUSPENDED, if no termination position is pending, enter an election after the leader heartbeat deadline passes (10 s by default).

**All roles, last:**
9'. In ACTIVE, check the **Node control toggle Counter** (like the Cluster control toggle but runnable on any node; currently used for the local standby snapshot replication action).

### 5.3 consensusWork()
**Leader:**
1. Check **TimerService** for expired timers; for each, append a **TimerEvent** to the Log (so it goes through consensus and is processed at the same position relative to other messages on every member).
2. Poll **PendingServiceMessageTracker** (service-originated Log messages).
3. Poll **IngressAdapter** (polls each Ingress log buffer; client app messages wrapped in SessionMessageHeader -> `onIngressMessage()` which appends to the Log via LogPublisher with the current cluster time; other messages e.g. SessionConnectRequest -> `onSessionConnect()`).
4. Read the Archive recording position and update the local member’s position. Limit the quorum position to the local position, publish CommitPosition on progress or at the heartbeat interval, then sweep committed entries from pending state.

**Follower:**
1. The follower polls LogAdapter up to the minimum of the leader-notified commit position and the local Archive append/recording-stop position. It applies entries such as SessionOpenEvent to the CM state.
2. It advances its commit counter to the position reached by LogAdapter. The service reads no further than this locally applied position.
3. Poll IngressAdapter to redirect client connection requests. The follower can also forward ChallengeResponse on consensus, where the handler looks up pending backup sessions.
4. Read its **AppendPosition Counter**; if changed, **or if no AppendPosition message sent to the leader for 200 ms**, send the value to the leader in an AppendPosition message.

**All roles, finally:** poll the **ConsensusModuleAdapter** (messages from Clustered Service(s); service-originated Log messages go into the service's PendingServiceMessageTracker).

### 5.4 Timers/timeouts in the CM (summary)

| Timer | Value | Property / constant | Role |
|---|---|---|---|
| CM slow tick | 10 ms idle cadence; eligible again on the next cycle after productive work | ConsensusModuleAgent | all |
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
  [10 ms when idle] slowTickWork: conductor.invoke; markfile@1s; archive signals; redirect/reject sessions;
                 LEADER: control toggle; pending client sessions; pending backup sessions;
                         session timeouts/retries; quorum-active check -> Election("inactive follower quorum")
                 FOLLOWER: pending BACKUP/HEARTBEAT/STANDBY_SNAPSHOT
                 FOLLOWER|CANDIDATE: leader silent 10s -> Election("leader heartbeat timeout")
                 ALL: node control toggle
  consensusAdapter.poll
  election != null ? election.doWork() : consensusWork():
     LEADER:   timers->TimerEvent on Log; pendingServiceMessages; ingress.poll; AppendPosition->quorum->CommitPosition (chg or 200ms); sweep
     FOLLOWER: log.poll(<=min(notifiedCommitPosition, appendPosition)); commit-pos=adapter position; ingress.poll(redirect); AppendPosition msg (chg or 200ms)
     ALL:      consensusModuleAdapter.poll
```

---

## 6. Client sessions in the Consensus Module

What this is: a client sends SessionConnectRequest on Ingress to any member; the CM connects back on Egress. Only the leader creates real sessions; followers redirect. The CM represents a session as a `ClusterSession`; the Clustered Services as a `ClientSession`; followers' CMs also hold ClusterSessions (built from SessionOpenEvent) so they can take over [src: aeron-cluster/consensus-module/clients] [gh: ClusterSession].

### 6.1 Who sends what on Egress

| Component | Messages |
|---|---|
| Consensus Module | SessionEvent codes OK, ERROR, REDIRECT, AUTHENTICATION_REJECTED and CLOSED. NewLeaderEvent, Challenge and AdminResponse also use egress. An admin response uses the existing OPEN session. |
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
- the leader refreshes activity for an open session on a current-term keepalive or after it successfully appends a current-term session message (10 s inactivity timeout by default);
- closed if the Clustered Service sends CloseSession;
- new leader sends NewLeaderEvent after Election;
- slow tick work checks timeouts and progresses closing sessions.

### 6.4 Connection establishment step by step

[official: ConsensusModuleAgent.java:653–706,803–841 @1.47.0] Client compatibility compares the semantic **major** version. Admission counts both pending and active client sessions against the limit. Invalid version and capacity failures return ERROR. An authenticator rejection sends AUTHENTICATION_REJECTED. A follower can forward ChallengeResponse on consensus, whose receiving handler looks up pending backup sessions. Ordinary client authentication uses the leader’s ingress and pending-user lookup.
**Step A - IngressAdapter poll -> `ConsensusModuleAgent.onSessionConnect()` (L653):**
1. Create a ClusterSession; assign a `clusterSessionId` **only if leader** (followers keep it only long enough to REDIRECT and must not assign ids that might conflict with the leader's).
2. ClusterSession holds the Egress channel and streamId from the SessionConnectRequest; the CMA asks it to **start async creation of the Egress Publication**.
3. Follower: add to `redirectUserSessions`.
4. The leader rejects an incompatible client major version or a connection beyond the session limit, which counts pending and open sessions. Otherwise it invokes the authenticator.

**Step B — pending sessions on the slow tick:**
1. Invoke the Transport Client (progresses async Egress Publication creation).
2. Once egress connects, redirect or reject with a SessionEvent. Rejection uses the stored event code, including AUTHENTICATION_REJECTED for authentication failure and ERROR for unsupported version or a full session limit.
3. `pendingUserSessions` in `processPendingSessions()` (L2555): when Egress has connected, move session to **CONNECTED** and call `Authenticator.onConnectedSession()` (L55 in Authenticator). The DefaultAuthenticator moves it to **AUTHENTICATED** at once.
4. The same pending-session invocation checks for AUTHENTICATED after invoking the authenticator. A CLIENT session immediately attempts to append a SessionOpenEvent. It retries if back pressure prevents the append.
5. On a successful append, the session becomes OPEN and moves to the active session collection. The CM attempts to send SessionEvent OK. An unsuccessful offer is retried later. [official: ConsensusModuleAgent.java:2581–2608,2834–2836; ClusterSession.java:283–317 @1.47.0]
6. `ConsensusModuleAgent.onIngressMessage()` checks that the node is leader, the term is current, and the session is open before appending a session message.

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
INIT, CONNECTING and CONNECTED check for the response publication. Once connected, they call the authenticator’s `onConnectedSession` repeatedly until it moves to another state. CHALLENGED calls `onChallengedSession`. A failed publication can put the session into INVALID, which is removed and closed. REJECTED moves to the rejection queue. Pending timeout checking applies after INIT. [official: ConsensusModuleAgent.java:2562–2600 @1.47.0]

### 6.7 Close flows
- **Service-initiated close:** ClusteredService asks to close a ClientSession via `Cluster.closeClientSession(long clusterSessionId)` or `ClientSession.close()` -> CSA sends **CloseSession** to CM -> `onServiceCloseSession()` (L1367) ignored by followers; leader marks session **closing**, publishes **SessionCloseEvent** on the Log, publishes **SessionEvent (EventCode CLOSED)** on Egress -> every CSA gets SessionCloseEvent -> CSA `onSessionClose()` (L513) removes ClientSession from `sessions`, closes its Egress Publication, calls `ClusteredService.onSessionClose(session, timestamp, closeReason)` [src: aeron-cluster/clustered-service/clients].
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

    // called repeatedly from slowTickWork on eligible ticks after SessionConnectRequest
    // and Egress connected, but Challenge has not been sent
    void onConnectedSession(SessionProxy sessionProxy, long nowMs);

    // called repeatedly from slowTickWork on eligible ticks after SessionConnectRequest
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
2. **Slow tick (10 ms when idle):** CMA checks whether the session's Egress is connected. Once so, depending on the session state it calls `onConnectedSession()` (first; with SessionProxy) or `onChallengedSession()`.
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
6. The leader commits the minimum of its own recorded append position and the quorum position. It publishes CommitPosition on progress or at the heartbeat interval (200 ms default). Followers set the local counter to the position their log adapter reaches under the commit and append bounds. The leader sweeps committed entries from the pending collections.
7. Each Clustered Service BoundedLogAdapter polls its Log subscription **only up to commit-pos** and calls `onSessionMessage()`.
So the service only ever sees messages that are Raft-committed [src: consensus-module/duty-cycle, message-handling; clustered-service/message-handling].

Other Log entries published by the CM: SessionOpenEvent, SessionCloseEvent, TimerEvent, ClusterActionRequest (e.g. snapshot), NewLeadershipTermEvent, and service-originated SessionMessageHeader entries (via PendingServiceMessageTracker).

---

## 9. Consensus Module state and snapshots

[official: ConsensusModuleAgent.java:2226–2262,3118–3175,3272–3426; ConsensusModuleSnapshotTaker.java @1.47.0] On replay, an open session loaded from a snapshot has its activity time unset. At startup the CM puts open sessions into CLOSING with reason TIMEOUT and writes the close to the log when it can. In a running election it reconnects open sessions after leadership is established and sends NewLeaderEvent. Taking a snapshot in a running cluster refreshes session activity. After all services acknowledge the snapshot recording, the CM completes its own recording and stores service entries in descending service-id order, then the CM entry (−1).

A committed internal service message advances the last logged service session id and releases queue space. The leader drops committed uncommitted-timer and closed-session entries. On rollback it reschedules the uncommitted timers (deadline zero), resets pending-message appender state and restores uncommitted closed sessions as CLOSING. Followers sweep the pending queue for the service identified by the synthetic (negative) session id as they replay committed messages.

What this is: besides the application state, the CM keeps a small state set that is written to its own snapshot (a separate Archive Recording) whenever the Clustered Service is snapshotted. `ConsensusModuleSnapshotTaker` writes; `ConsensusModuleSnapshotAdapter` loads [src: aeron-cluster/consensus-module/state-and-snapshots] [gh: ConsensusModuleSnapshotTaker] [gh: ConsensusModuleSnapshotAdapter].

### 9.1 Snapshot outline (order)
```
ConsensusModuleSnapshot {
    SnapshotMarker (BEGIN)
    ConsensusModule          // some of its state
    ClusterSession           // one for each cluster session
    Timer                    // one for each timer in the TimerService
    PendingMessageTracker    // one per service, followed by that tracker’s pending messages
    SnapshotMarker (END)     // ends the component’s own state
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
| nextServiceSessionId | long | Next id from the service’s negative synthetic session-id range; legacy CM record copies tracker 0. |
| logServiceSessionId | long | Last committed synthetic message id from tracker 0. |
| pendingMessageCapacity | int | The tracker 0 pending messages size stored in this legacy field. |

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
The tracker records queued service messages and the ids needed to reconstruct deduplication. A PendingMessageTracker record is followed immediately by its pending SessionMessageHeader records and payloads.

### 9.3 Why sessions are snapshotted, and what happens on load
- During a *running* cluster, an Election makes the new leader re-establish client connections (Elections are fast; clients wait; default session timeout 10 s).
- But snapshots are loaded **only at cluster start**, and client connections are **not re-established at startup**; they are **actively closed at the end of the first Election** (L2236). Reason: the Clustered Services must be told the sessions closed, and they only read the Log, so a Log message is needed.
- Mechanism: after snapshot load + Election, the leader CMA's normal timeout check finds the CLOSING sessions inactive (`timeOfLastActivity` = -1 in snapshot), publishes a **SessionCloseEvent** to the Log for each, then discards the session.

### 9.4 Not covered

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
ClusteredServiceAgent owns: ServiceAdapter + Service Subscription (from CM); ConsensusModuleProxy + Consensus Module Publication (to CM); BoundedLogAdapter + Log Subscription; `sessions` list of ClientSessions with Egress Publications (leader only); Transport Client; Archive.Context; ClusterMarkFile (`cluster-mark-service-0.dat` for service 0); your ClusteredService.

---

## 11. Clustered Service: sessions, Egress, Cluster interface

### 11.1 Session open
CM publishes SessionOpenEvent on the Log. CSA `onSessionOpen()` (L483):
1. create `ContainerClientSession` (implements `ClientSession`) [gh: ContainerClientSession] [gh: ClientSession];
2. The leader’s service connects the ClientSession to egress if the service is configured to respond. This uses a concurrent publication and can share the underlying publication buffer with the CM. [official: ClusteredServiceAgent.java:501–508,847–858 @1.47.0]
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
| `void onTimerEvent(long correlationId, long timestamp)` | A TimerEvent is read from the committed log. |
| `void onTakeSnapshot(ExclusivePublication snapshotPublication)` (L104) | CSA writes its own state first, then calls this for app state; triggered by ClusterActionRequest (snapshot) from the Log, followed by CSA sending a ServiceAck |
| `int doBackgroundWork(long nowNs)` | End of the service duty cycle. Return the number of work items. |
| `void onRoleChange(Cluster.Role newRole)` | Agent switches role, for example on joining or closing the live log. |
| `void onTerminate(Cluster cluster)` | Agent reaches its termination point or closes an active service. |
| `void onNewLeadershipTermEvent(...)` | Default callback for a committed term entry (leadershipTermId, logPosition, timestamp, termBaseLogPosition, leaderMemberId, logSessionId, timeUnit, appVersion). |

### 12.1 BoundedLogAdapter [gh: BoundedLogAdapter]
Polls the Log Subscription (live Log Publication on leader or replay from a Log Recording during an Election - the service neither knows nor cares; the CM sets it up via JoinLog). The poll is bounded by the commit-pos counter value so uncommitted entries are never processed. Only unpacks fields and calls the matching CSA method; the CSA calls the matching ClusteredService method and may do more (e.g. ClusterActionRequest -> snapshot, then ServiceAck).
Handled: SessionMessageHeader (-> `onSessionMessage()` L460), TimerEvent, SessionOpenEvent, SessionCloseEvent, ClusterActionRequest, NewLeadershipTermEvent.

### 12.2 ServiceAdapter [gh: ServiceAdapter]
Polls the Service Subscription (CM -> CS). Handled: **JoinLog** (-> `onJoinLog()` L428; create Log subscription in an Election), **ServiceTerminationPosition** (stops the ClusteredService at a given Log position), **RequestServiceAck** (CSA replies with ServiceAck). All handled by the CSA; none reach the ClusteredService.

### 12.3 ServiceAck
- Sent CS -> CM on the ConsensusModule stream; handled by CMA via ConsensusModuleAdapter (also polled several times during an Election to wait for it).
- Used at startup: CS acks the logPosition from RecoveryState (snapshot position or 0) after loading; CMA waits for it after loading its own snapshot.
- Sent after a ClusterActionRequest (snapshot) is processed.
- Sent in reply to RequestServiceAck.
- Wire template 33 packs logPosition at 0, timestamp at 8, ackId at 16, relevantId at 24 (all i64) and serviceId at 32 (i32). Block length 36. The CM queues acknowledgments per service and waits for all services to reach the expected position and acknowledgment id.

---

## 13. Clustered Service duty cycle

[official: ClusteredServiceAgent.java:226–260 and checkForClockTick @1.47.0]

1. Update the duty-cycle stall tracker.
2. On a 1 ms clock tick, invoke the Aeron client conductor when configured in invoker mode, check for a closed commit counter and update the mark file when its 1 s deadline elapses.
3. Also on the tick, poll ServiceAdapter, attempt to join any pending active log, check termination position and respond to a pending request for ServiceAck when its position is reached.
4. Each duty cycle with an active log, poll BoundedLogAdapter through the commit-position counter. A poll with no work closes the image if the adapter is done.
5. Call `service.doBackgroundWork(nowNs)` and include its result in the work count.

## 14. Clustered Service state and snapshots

What this is: the CSA writes via `ServiceSnapshotTaker` and reads via `ServiceSnapshotLoader`; snapshot = agent state followed by app state [src: aeron-cluster/clustered-service/state-and-snapshots] [gh: ServiceSnapshotTaker] [gh: ServiceSnapshotLoader].

```
ClusteredServiceSnapshot {
    SnapshotMarker (BEGIN)
    ClientSession            // one for each client session
    SnapshotMarker (END)     // same content as the start marker
    ClusteredService         // application state
}
```
Both END markers close the component-owned state. A service can then write application state, and a Consensus Module extension can then write extension data.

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
CM recording: BEGIN(1) | ConsensusModule | ClusterSession* | Timer* | (PendingMessageTracker, raw pending messages*)* | END(1) | optional extension data
service-N recording: BEGIN(2) | ClientSession* | END(2) | application state
```
(DERIVED from the two layouts and from RecoveryPlan; the "one recording per component" is stated on the page.)

---

### 14.1 Snapshot record layouts

[official: aeron-cluster-codecs.xml @1.47.0] Offsets are relative to the body following the 8-byte SBE header. Variable fields follow the acting fixed block.

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 100 | `SnapshotMarker` | 40 | `0:typeId` int64, `8:logPosition` int64, `16:leadershipTermId` int64, `24:index` int32, `28:mark` SnapshotMark, `32:timeUnit` ClusterTimeUnit (v4+) optional, `36:appVersion` version_t (v4+) optional | — |
| 102 | `ClientSession` | 12 | `0:clusterSessionId` int64, `8:responseStreamId` int32 | `responseChannel` ASCII; `encodedPrincipal` bytes |
| 103 | `ClusterSession` | 40 | `0:clusterSessionId` int64, `8:correlationId` int64, `16:openedLogPosition` int64, `24:timeOfLastActivity` time_t, `32:closeReason` CloseReason, `36:responseStreamId` int32 | `responseChannel` ASCII |
| 104 | `Timer` | 16 | `0:correlationId` int64, `8:deadline` time_t | — |
| 105 | `ConsensusModule` | 28 | `0:nextSessionId` int64, `8:nextServiceSessionId` int64 (v3+) optional, `16:logServiceSessionId` int64 (v3+) optional, `24:pendingMessageCapacity` capacity_t (v3+) optional | — |
| 107 | `PendingMessageTracker` | 24 | `0:nextServiceSessionId` int64, `8:logServiceSessionId` int64, `16:pendingMessageCapacity` capacity_t optional, `20:serviceId` int32 | — |

## 15. Cluster time and timers
- The **leader CM's clock is official**: each Log message from Ingress gets `timestamp` = leader's cluster clock at append; replay uses the same timestamp, so services process each message at deterministic time [src: consensus-module/message-handling].
- Time unit: `ClusterTimeUnit` MILLIS / MICROS / NANOS (recorded in SnapshotMarker.timeUnit); session timeout default constant is in nanoseconds (`SESSION_TIMEOUT_DEFAULT_NS`).
- The service sends ScheduleTimer with a cluster-clock deadline. When the CM has already replayed an expiration for that correlation id, it consumes the reconciliation count instead of scheduling again. The leader polls for expirations and offers a TimerEvent to the Log using the current cluster time. [official: ConsensusModuleAgent.java:843–853,1395–1404 @1.47.0]
- Followers do not fire timers themselves; they only receive TimerEvents from the Log.

---

### 15.1 Cluster clock and timer implementation

`Cluster.scheduleTimer(correlationId, deadline)` supplies deadlines in cluster time units. The default cluster clock is MillisecondClusterClock. The built-in WheelTimerService uses an 8 ms default tick and 128 slots with this clock. PriorityHeapTimerService is an alternative. CM advances timers on the leader and writes expirations to the replicated log. [official: ConsensusModule.java Configuration, WheelTimerService.java, PriorityHeapTimerService.java and ConsensusModuleAgent.java @1.47.0]

### 15.2 Termination and acknowledgments

[official: ConsensusModuleAgent.java onServiceAck, checkClusterControlToggle and terminateOnServiceAck; ClusteredServiceAgent.java @1.47.0]

SHUTDOWN writes a SNAPSHOT action, then coordinates termination at the designated log position. ABORT initiates termination without taking a snapshot. The service receives ServiceTerminationPosition, processes through the requested position when available, invokes `onTerminate` and attempts the final acknowledgment. Service acknowledgments are correlated by service id, monotonically increasing ack id and log position. In SNAPSHOT state the relevant id carries the service’s recording id. The CM requires a valid recording id for every service before completing the snapshot.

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

1. **What happens if I start a second Consensus Module or service using the same mark-file path?** The context opens the mark file and fails if its activity timestamp falls within the 10 s liveness window.
2. **How often is the mark file updated?** Once per second by the running agent (CM slow-tick work; CSA duty cycle 1 s deadline). Staleness threshold is 10 s.
3. **What is the CM slow-tick period versus the service’s?** The CM uses a 10 ms idle interval and becomes eligible again on the next cycle after productive work. The service tick checks elapsed time on a 1 ms cadence.
4. **Default client session timeout and its property?** 10 s; `aeron.cluster.session.timeout`; constant `SESSION_TIMEOUT_DEFAULT_NS` (ConsensusModule.java L672). For an open session, the leader refreshes activity on a current-term keepalive or after a successful current-term message append.
5. **Which timeout triggers an Election on the leader and on a follower?** Both use `aeron.cluster.leader.heartbeat.timeout` (10 s): the leader starts an Election "inactive follower quorum" if there is no active quorum, counting the leader and followers with recent append progress. A steady-state follower can start a "leader heartbeat timeout" election after 10 s without a qualifying leader update.
6. **How often are CommitPosition / AppendPosition messages sent?** On change, or after 200 ms without one (leader sends CommitPosition; follower sends AppendPosition).
7. **What role does a CM start in?** FOLLOWER (set in the ConsensusModuleAgent constructor).
8. **Does the Clustered Service run on the CM's thread?** No. CSA always has an AgentRunner thread. The CM may use an AgentInvoker; its Aeron client conductor is in invoker mode (no extra thread); the CS Aeron client conductor runs on its own AgentRunner by default.
9. **Why does the service lag the follower CM?** The follower CM reads through the minimum of leader-notified commit and local Archive append positions, publishes the position reached, and the service reads only up to that counter.
10. **How does the service avoid processing uncommitted entries?** BoundedLogAdapter is bounded by the commit-pos counter set by the CM.
11. **Can the service tell replay from live?** No - no marker; JoinLog subscription may be live or replay.
12. **Where does the cluster timestamp in onSessionMessage come from?** The leader's cluster clock at the time `onIngressMessage()` appended it to the Log; the client's Ingress timestamp is ignored.
13. **What does a follower process on ingress?** It redirects a session-connect request. It can forward ChallengeResponse over consensus, where the leader searches pending backup sessions. Ordinary client challenge responses use leader ingress and the pending user session collection. [official: ConsensusModuleAgent.java:803–834 @1.47.0]
14. **Why don't followers assign clusterSessionId?** To avoid conflicting with ids assigned by the leader; they keep the session only long enough to redirect.
15. **What makes the leader reject a connect request?** A mismatched client major version or a full pending-plus-open session count yields ERROR. A failed authentication yields AUTHENTICATION_REJECTED.
16. **What are SessionEvent codes?** OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4.
17. **List ClusterSession states.** INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, REJECTED, OPEN, CLOSING, INVALID, CLOSED.
18. **List ClusterSession ActionTypes and which are in `sessions`?** CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT; only CLIENT sessions are in the main `sessions` list.
19. **Which Authenticator methods get a SessionProxy?** `onConnectedSession` and `onChallengedSession` only. `onConnectRequest` and `onChallengeResponse` do not, so decisions from `onChallengeResponse` must be stored and applied at the next `onChallengedSession`.
20. **How do I time out a challenge?** In `onChallengedSession()` (called on slow ticks while CHALLENGED), call `sessionProxy.reject()` when your deadline passes.
21. **What does DefaultAuthenticator do?** Nothing; marks the session AUTHENTICATED at `onConnectedSession`.
22. **Which messages does the CM send on Egress?** SessionEvent, NewLeaderEvent, Challenge, AdminResponse, BackupResponse. The service sends only SessionMessageHeader-wrapped app messages.
23. **What happens to Egress offers on followers?** `ClientSession.offer/tryClaim` return `MOCKED_OFFER`, treated as success; nothing is sent.
24. **When can the CM and service share an egress log buffer?** When the leader service is configured to respond and opens a concurrent publication on the same channel and stream as the CM, the publications can share an underlying log buffer.
25. **Do followers hold client sessions?** Yes: via `onReplaySessionOpen()` they build ClusterSessions (with Egress info but not connected) so they can take over as leader.
26. **What is in the RecoveryState counter?** Term id, snapshot log position and timestamp (zero without a snapshot), cluster id, service count, and each service’s snapshot recording id. The counter exists for recovery and is then reclaimed.
27. **What does the CS ServiceAck at startup contain?** The log position it reached: snapshot position or 0.
28. **What is in a CM snapshot?** BEGIN (type 1), ConsensusModule state, open or closing sessions, timers, each pending-message tracker followed by its raw pending messages, END, then optional extension data.
29. **What is in a service snapshot?** BEGIN (type 2), ClientSession records, END, then application state.
30. **What are SnapshotMarker.typeId values?** 1 = Consensus Module, 2 = Clustered Service.
31. **Does the snapshot hold `index`/SECTION?** `index` is hardcoded 0 and unused; SnapshotMark has BEGIN, SECTION (unused), END.
32. **Why are sessions in a snapshot closed after restart?** Snapshots load only at start; connections aren't re-established. The leader's timeout check sees `timeOfLastActivity = -1`, publishes SessionCloseEvent for each CLOSING session so services learn of the closure.
33. **What happens to timers during downtime?** They're persisted in the CM snapshot; expired ones fire when the cluster restarts.
34. **Why a PendingServiceMessageTracker?** A service-offered message could be appended, then a snapshot taken before it is Committed -> it would be lost; the tracker holds it until Committed and is saved in the CM snapshot.
35. **How does the CM detect a stalled duty cycle?** DutyCycleStallTracker updates "Cluster max cycle time" and "Cluster work cycle time exceeded count"; service equivalents are "Cluster container max cycle time" and "Cluster container work cycle time exceeded count". SnapshotDurationTracker flags slow snapshots.
36. **What does the leader do in consensusWork each cycle?** Expire timers into TimerEvents, poll pending service messages, poll Ingress, then AppendPosition -> quorum -> CommitPosition (if changed or 200 ms) -> sweep uncommitted entries.
37. **What can ClusterTool toggle?** It can request suspend, resume, snapshot, shutdown or abort. The cluster-wide toggle is distinct from NodeControl actions such as standby snapshot replication.
38. **Does 1.47.0 support dynamic join?** Cluster membership uses configured members. The schema retains legacy message definitions.
39. **Does the service connect to the Archive permanently?** No - only to take/load snapshots; the CM stays connected.
40. **What does JoinLog do?** Sent by the CM in an Election via the Service stream; CSA creates the Log Subscription; also tells whether it is leader.
41. **Is `ServiceTerminationPosition` visible to my app?** No; handled by the CSA, stops the ClusteredService at the specified Log position.
42. **Why does the leader use LogPublisher for live ingress?** It appends the current session message directly and refreshes session activity after a successful append. Applications consume through their service’s bounded log adapter.
43. **Where is the first thing a failing client message is dropped?** If `clusterSessionId` doesn't map to an open session, or `leadershipTermId` != current term, the Ingress message is ignored.
44. **ClusterSession `closeReason` values?** CLIENT_ACTION, SERVICE_ACTION, TIMEOUT; NULL_VAL when OPEN.
45. **How big are the Configuration/Context classes?** CM: 1000+ and 3000+ lines; CS: 550+ and 1500+ lines.

## Quick reference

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
