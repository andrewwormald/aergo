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
- Only the leader processes the Ingress it receives into the Log; followers use the Ingress subscription only to redirect clients (section 7.2).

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
3. If there is no bootstrap state (`ctx.boostrapState() == null`, the normal case): `replicateStandbySnapshotsForStartup()` (copies the latest standby snapshots into the local Archive when configured - Aeron Premium) then `recoverFromSnapshotAndLog()`, which: builds the `RecoveryPlan` from the recording log and Archive; creates the temporary **RecoveryState counter**; if the plan has snapshots, the CMA loads **its own** snapshot and sets the commit-pos counter to the snapshot logPosition (0 if no snapshot); then waits for the **ServiceAck from every service** that it reached that position. (Master adds `recoverFromBootstrapState()` using `ConsensusModuleStateExport`.)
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

### 2.7 Thread model and idle strategies (closes verifier open item)
| Component | Thread | Idle strategy |
|---|---|---|
| CM agent | its own `AgentRunner` thread, or an `AgentInvoker` if `ctx.useAgentInvoker()` | `ctx.idleStrategy()`; if no supplier set, **`ClusteredServiceContainer.Configuration.idleStrategySupplier(null)`** i.e. system property `aeron.cluster.idle.strategy`, default `org.agrona.concurrent.BackoffIdleStrategy` [official: CM:1907-1910, CSC:521-551] |
| CM Aeron client conductor | the CMA thread (invoker mode) | n/a |
| Clustered Service agent | always an `AgentRunner` thread | `ctx.idleStrategy()`, same property `aeron.cluster.idle.strategy`, default BackoffIdleStrategy [official: CSC:805-807] |
| CS Aeron client conductor | its **own** AgentRunner thread by default (not invoker mode) | the Aeron client's default |
- The shared property `aeron.cluster.idle.strategy` therefore configures **both** CM and CS (one property, both read it through `ClusteredServiceContainer.Configuration.idleStrategySupplier`); to give them different strategies set `Context.idleStrategySupplier(...)` in code.
- The default `BackoffIdleStrategy` parameters are the driver's `IDLE_MAX_SPINS` 10, `IDLE_MAX_YIELDS` 20, `IDLE_MIN_PARK_NS` 1000 (1 us), `IDLE_MAX_PARK_NS` 1 ms: 10 spins, 20 yields, then park 1 us doubling up to 1 ms [official: aeron-driver Configuration.java:443-460, agentIdleStrategy:1877-1912 @1.47.0]. Accepted names/aliases include noop, busyspin, yield, sleep-ns, sleep-ms, backoff, controllable, or a fully-qualified class name with a no-arg constructor.
- `ClusteredService` code reaches the service's idle strategy via `Cluster.idleStrategy()`, which returns the **agent itself**: `idle()`/`idle(int)` there also runs the agent's `doIdleWork` (clock tick, Aeron invoker, background work) so busy loops inside callbacks keep the service alive [official: CSA:386-406; wiki: Cluster-Tutorial "use the Cluster's IdleStrategy::idle inside busy loops"].

