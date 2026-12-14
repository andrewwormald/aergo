# 00 - Overview, Site Meta, Agrona Agents, Glossary and Change Log

Chapter scope: the "big picture" of Aeron (Transport, Archive, Cluster and how they stack), the provenance of the source site (theaeronfiles.com by Chris Smith), the Agrona Agent / duty-cycle model that every Aeron component is built on, the site change log (with the Aeron version each section corresponds to), a "which chapter to read for what" map, a merged A-Z glossary, an Expert FAQ and a Quick reference.

Source tags used: `[src: overview]`, `[src: index]`, `[src: misc/about]`, `[src: misc/aeron-premium]`, `[src: misc/agrona-agents]`, `[src: misc/change-log]`, `[src: overview/aeron-transport]`, `[src: overview/aeron-archive]`, `[src: overview/aeron-cluster]`. Glossary entries were verified against the full set of site pages (grep) where not covered by this chapter's pages; the glossary notes where an entry's source is another chapter.

---

## 1. Site provenance and Aeron versions

What this is: The Aeron Files (https://theaeronfiles.com/, tagline "the truth is out there") is an UNOFFICIAL, internals-focused description of how Aeron works, by Chris Smith. It is meant to complement, not compete with, the official docs (Aeron.io docs https://aeron.io/docs/ and the Aeron GitHub Wiki https://github.com/aeron-io/aeron/wiki). Aeron source: https://github.com/aeron-io/aeron. [src: index]

### 1.1 Philosophy and approach
- The description is "based on the state [Aeron] holds internally, a lot of which is held in shared memory files". [src: index]
- Motivating quote (Fred Brooks, The Mythical Man-Month, https://en.wikiquote.org/wiki/Fred_Brooks): "Show me your flowcharts and conceal your tables, and I shall continue to be mystified. Show me your tables, and I won't usually need your flowcharts; they'll be obvious." [src: index]
- Practical motivation: when investigating a production issue after a cluster restart "a copy of the files might be all you have". The author once had a directory full of files (investigating data corruption, "not caused by Aeron") and did not know where to start. Hence the strong emphasis on files, byte layouts and counters. [src: index]
- The site started as notes for a brown bag session. It focuses on HOW Aeron works, not how to use it. The author has worked with Aeron "for a number of years and worked with its authors". [src: index]
- Concepts are introduced incrementally; the site "should make sense when read in page order, without having to jump around". Links to later pages are informational only. [src: index]
- Diagrams on the site are animated step-through "tab" diagrams (Intro, Step 1 ... Step N). [src: overview/*]
- Colour convention in the Transport diagrams: application code is yellow; Aeron code is blue; the Aeron Archive client library is orange. [src: overview/aeron-transport, overview/aeron-archive]

### 1.2 Which Aeron version each section corresponds to  [src: misc/change-log]
| Section | Based on |
|---|---|
| Aeron Transport | Aeron "in late 2023" |
| Aeron Archive | Aeron "in late 2023" (written first, with Transport) |
| Aeron Cluster | Aeron **1.47.0** (early 2025) |

GitHub link convention in the Cluster section: when a reference is to a WHOLE FILE (to refer to a class), it links to the LATEST version (master); when it is to a SPECIFIC LINE NUMBER (to refer to a method), it links to that line in version **1.47.0**. [src: misc/change-log]

Consequence for answers: Transport and Archive details may have drifted after late 2023; Cluster details are pinned to 1.47.0. Legacy dynamic join was deprecated in 1.41.0. The implementation is present in 1.42.0 and absent in 1.43.0. Aeron 1.47.0 removed remaining deprecated API. See the glossary and chapter 04.

### 1.3 Change log (complete)  [src: misc/change-log]
| Date | Entry |
|---|---|
| **Dec 2023** | First release; only included **Aeron Transport**. |
| **Feb 2024** | Major release adding **Aeron Archive**. |
| **June 2025** | Major release adding **Aeron Cluster**, based on 1.47.0. Smaller changes in this release: (1) Added a page for **Aeron Transport Files**, so Transport, Archive and Cluster each have a "files" page. (2) Added more info to the **Aeron Archive mark file** description - the author "didn't realise it had other data and an error log until I looked at the Cluster mark file". (3) Added a section on **Disconnects** to the Network Publication **Sending** and **Receiving** pages. |

(That is every entry; the log has three dated headings: June 2025, Feb 2024, Dec 2023.)

### 1.4 About the author  [src: misc/about]
- Chris Smith, software developer in the UK. Contact: theaeronfiles@stablecode.co.uk.
- **LMAX** (https://lmax.com), nearly 10 years: learnt cluster technology there; worked with Martin Thompson (creator of Aeron), Dave Farley and others. LMAX built their own in-house cluster technology before Aeron existed; it "shared a lot of the same concepts. It required deterministic behaviour, had journals and snapshots, etc."
- **Adaptive Financial Consulting** (https://weareadaptive.com): developed a low-latency CLOB exchange using Aeron Cluster with Adaptive's Hydra platform. Worked with Olivier Deheurles (CTO and co-founder of Adaptive) and Shaun Laurens (author of Aeron Cookbook, which later became Aeron.io; one of his animated diagrams significantly influenced the author's own diagrams).
- Adaptive acquired Martin Thompson's company **Real Logic** in **2022**, gaining Martin and Todd Montgomery. "Aeron is now owned and operated by Adaptive, which is the go-to place for Aeron training and consultancy."
- **TransFICC** (https://transficc.com): current employer; a Fixed Income hub (integrate once, connect to any venue); low latency is key because they want to add as little overhead as possible.

### 1.5 Aeron Premium  [src: misc/aeron-premium]
Now that Adaptive own Aeron technologies they are "expanding the feature set with Aeron Premium features, which are paid for". The author has not used them, so the site does NOT document them beyond cursory mentions (e.g. Cluster Standby / standby snapshots, node control toggle, replacement of dynamic join - see chapters 04-08). If asked for Premium internals the honest answer is: not covered by the source.

---

## 2. The three components and how they stack

What this is: Aeron is three related components, each building on the previous. [src: overview]

```
 Aeron Cluster      (Raft consensus, replicated deterministic state machines)
 Aeron Archive      (record / replay / replicate streams to disk)
 Aeron Transport    (Media Driver, shared-memory buffers, UDP/IPC messaging)
```

| Component | One-line purpose | Built on |
|---|---|---|
| **Aeron Transport** (originally known simply as "Aeron", created first) | High-performance message transport between services | OS shared memory + UDP |
| **Aeron Archive** | Adds the ability to record and replay Aeron Transport messages (and replicate recordings between Archives) | Transport |
| **Aeron Cluster** | High-performance framework for fault-tolerant services (Raft-based replicated state machines) | Transport + Archive |

### 2.1 Aeron Transport  [src: overview, overview/aeron-transport]
- A messaging system for sending messages between services. Primary goal (quoted from the Aeron README, attributed to Martin Thompson): "A design goal for Aeron is to be the highest throughput with the lowest and most predictable latency of any messaging system."
- Design Principles (https://github.com/aeron-io/aeron/wiki/Design-Principles): garbage free in steady state (avoids GC jitter); **Smart Batching** to handle bursts; lock-free algorithms; non-blocking IO; avoiding unnecessary data copies. These give "mechanical sympathy" (https://mechanical-sympathy.blogspot.com/) with the hardware. Gives high throughput AND low latency at the same time rather than a trade-off.
- Provides a **Media Driver** application to run on each machine. Services talk to the Media Driver through shared memory, both to give it instructions and to send messages; the Media Driver deals with sending messages reliably over the network to other Media Drivers.
- Does NOT store messages on disk and requires the recipient to be present when the sender sends.

#### 10,000 ft message flow (two machines)
1. App 1 (Aeron Client 1) writes a message into a shared-memory buffer dedicated to messages to App 2, through the Aeron Client API. This is "writing to a **publication**".
2. Media Driver 1 polls the shared-memory buffer, reads the message and sends it in a UDP packet to Media Driver 2. This is **sending**.
3. Media Driver 2 polls the network for UDP packets and reads them into a shared-memory buffer dedicated to messages received from App 1. This is **receiving**.
4. App 2 polls that shared-memory buffer and reads the message: reading from a **subscription**.

Terminology: an application is an **Aeron Client** (interchangeable terms). "Media Driver" may be shortened to "Driver". [src: overview/aeron-transport]

#### Notes at the 10,000 ft level
- **IPC**: Aeron can send between applications on the same machine with no UDP. The Media Driver still has admin responsibilities (including creating the shared-memory buffer in the first place) but is not directly involved in message transfer. Sender writes, receiver polls the SAME buffer; "very similar to passing messages across threads via a ring buffer, except this also works across processes", and shared-memory access is "no differently to their local heap memory". With IPC the **publication** and **subscription** steps exist but **sending** and **receiving** do not.
- **Not a brokered architecture**: no store-and-forward; the recipient must be online for the sender to send.
- **Unidirectional**: a channel carries messages one way. For responses set up a similar channel in reverse; protocols would typically carry a **correlation id** to match responses to requests.
- **One Media Driver per machine** (per machine running Aeron applications); several applications read/write their shared-memory buffers and one Media Driver services them all. Its job is to ship messages between the shared-memory buffers and the network.
- **Media Driver execution**: can be a standalone process or embedded in the (Java) application; the logical diagram is unchanged, only how it gets processing resources changes. There are **two implementations of the Media Driver: one in C, one in Java**; when standalone either can be used.
- **Low overhead sending/receiving**: the driver usually runs in its own process/thread, so the only overhead for the application when sending is writing to a shared-memory buffer; receiving overhead is just polling a subscription buffer for new messages.

### 2.2 Aeron Archive  [src: overview, overview/aeron-archive]
- "Aeron Archive adds a durable message store to Aeron Transport." It is another application that runs alongside the Media Driver; it listens to streams passing through the Transport shared-memory buffers and records them to disk **in the original format, unchanged** ("written as is"), in a **Recording** (a file on disk; physically a series of Segment files, see chapter 03).
- Provides a control interface through which applications request it to **record**, **replay**, or **replicate** a recording from one Archive to another.
- Acts "like a network tap": recording "without any impact on Transport performance". Messages can be recorded at EITHER end of a connection (sending or receiving side).
- **Replay** puts the recorded messages back into a shared-memory buffer in the same format; they are received using the SAME mechanism (APIs) as normal Transport messages. The replayed message is indistinguishable from the original ("There is no difference between the original and replay message"). The original publisher (App 1) need not be running.
- **Location**: the Archive can run on the sending machine or the receiving machine (wherever the shared memory holding the messages is), but NOT on a third machine since it needs access to the shared memory the messages pass through.
- **Control Requests**: the Archive does not automatically record everything. Instructions (Control Requests, e.g. StartRecording) are sent to it using Aeron Transport itself, just like application messages (IPC if co-located; it also supports receiving Control Requests over the network). The app uses two client libraries: the Aeron Transport client (blue) and the Aeron Archive client library (orange), which publishes the Control Request messages.
  - Example sequence: App 1 calls the Archive client to request a Recording -> library publishes StartRecording -> Archive reads it (IPC) -> Archive prepares to record that stream only (other streams are not recorded) and returns an OK response -> App 1 receives OK and starts sending messages -> Archive records them.
- **Control Session**: the FIRST Control Request an app sends is a **Connect** message, which sets up a **Control Session**, where **Authentication** can be performed (if configured). Only after a Control Session is established can StartRecording etc. be sent.

### 2.3 Aeron Cluster  [src: overview, overview/aeron-cluster]
- "A framework for writing high performance, fault-tolerant services." Multiple instances of a service (**typically 3 or 5**) run together as a cluster. It uses an implementation of the **Raft Consensus Algorithm** (https://raft.github.io/) to keep the instances in sync so they behave as a SINGLE entity (they all process the same inputs and are **not shards**).
- They elect a leader; followers stay in sync with it. **Clients only talk to the leader.** If the leader dies a follower is elected; automatic failover "can be completed in seconds".
- **"In-memory"**: the state held in memory is the source of truth. Consensus gives enough safety that state does not need storing in a database; instead Aeron Cluster streams all input messages to disk (much more efficient) and relies on each service processing inputs deterministically to rebuild the same state.
- No database round-trip yields a massive performance gain; state can be held in efficient in-memory data structures. A good, well-written service can process "100,000's of messages per second with consistent, 99.999% latency measured in microseconds". (Quoted claim of the site; also describes Aeron Cluster as "the global technology standard for high-throughput, low-latency, fault-tolerant trading systems", citing https://aeron.io.)
- Tutorial reference: https://github.com/aeron-io/aeron/wiki/Cluster-Tutorial#1-introduction

#### Concepts built up in the overview
1. **Traditional service**: clients -> service (business logic + business state) -> state changes written to a database. The database is a contention point and bottleneck; cannot reach 100,000s msg/s with 99.999% microsecond latency "on a typical budget".
2. **Deterministic state machine**: calculator example. Inputs `8`, `x5`, `+2`, `=` produce output `42` and internal state `42`; repeatable forever.
3. **Replicated state machine** (State Machine Replication, https://en.wikipedia.org/wiki/State_machine_replication: "a general method for implementing a fault-tolerant service by replicating servers and coordinating client interactions with server replicas"): many calculators in a box, (A) give them all the same inputs, (B) merge the outputs. Some can fail without users noticing. The hard part is A and B (coordinating client interactions) - exactly what Raft provides. In the analogy the box is Aeron Cluster and the calculator is YOUR service; if the service can be written as a deterministic state machine, Aeron Cluster provides a high-performance fault-tolerant service.
4. **Replicated Log** (Raft and Aeron Cluster in a nutshell): replicated state machines are typically implemented with a Replicated Log. In Raft each state machine is combined with a **Consensus Module** and a **Log**, forming a **cluster member**.
   - The **Log** holds all inputs from different clients in a SINGLE sequence - the order every member processes them in.
   - The **Consensus Module** contains the Raft algorithm and is "in charge": it controls how the member manages its Log, when it feeds Log entries to the state machine and how it interacts with other members.
   - The **State Machine** is isolated from the outside world and takes input ONLY from the Log (needed for determinism).
5. **Cluster**: each member runs on a different machine; no separate process implements A and B. One member is elected **leader**, the rest are **followers**. The leader's Consensus Module receives client inputs and sequences them into its Log, and replicates the Log to followers via their Consensus Modules. A follower can reject a Log entry in some circumstances, e.g. if it believes it was sent from an old leader that has since been replaced.
6. **Commit rule**. The leader advances commit position to the position reached by a strict majority, including itself. Committing an entry covers the preceding prefix. A member reports Archive recording progress. Synchronous persistence depends on the Archive sync configuration. Each service consumes the committed log in order and must process it deterministically. The lead service sends egress to clients.
7. **Aeron Cluster is an implementation of that theory** built with Transport and Archive, which "provide efficient alternatives to some of Raft's mechanics that don't affect how the overall algorithm works, so all the safety guarantees still hold."

#### Step-by-step Aeron Cluster data flow (animation text)  [src: overview/aeron-cluster]
| Step | What happens |
|---|---|
| Ingress | Client messages ("**Ingress** messages") arrive on an **Ingress Channel** on the leader, into an Aeron Transport log buffer per client. (A log buffer is "just a chunk of shared memory for holding messages".) |
| Sequencing | The leader's Consensus Module copies Ingress messages into a single sequence, the **Log**, itself another Aeron Transport log buffer ("coincidence in same term 'log'" - Raft "log" vs Aeron log buffer "term"). |
| Replication | Followers have an Aeron Transport **subscription** to the leader's Log; new messages are replicated to them as the leader adds them. |
| Recording | Each member uses Aeron Archive to record the Log: each new message is appended to the end of a file on disk - the **Log Recording**. |
| AppendPosition | Followers send an **AppendPosition** message to the leader saying how much they have appended to disk. They need not be in sync; usually slightly different on a busy system. |
| Consensus | The leader computes the position the **strict majority (more than half)** of members has recorded and sends it to followers as **CommitPosition**. The recorded prefix can be used in failover, with durable-write guarantees governed by the storage configuration. (Diagram example: AppendPosition 4 / CommitPosition 4 on each member.) |
| Apply | Leader and followers process up to the CommitPosition, applying newly committed entries to their replicated state machines (your service). |
| Egress | Services respond to clients via **Egress** channels. ONLY the leader's response gets through; followers' responses are silently dropped by Aeron Cluster. Followers act in the background for failover; an election can choose a new leader with an up-to-date log. |

Per-member stack in the diagram (top to bottom): Clustered Service (your business logic and state) -> Aeron Cluster (Consensus Module) -> Aeron Archive -> Aeron Transport (Media Driver). Named artifacts in the diagram: `log`, `log recording`, `ingressA/ingressB`, `egressA/egressB`, per-member Leader / Follower 1 / Follower 2.

Why it is fast (mechanical sympathy): mostly "shovelling bytes from one place to the next, without interpreting them, and with no contention". Processors love streaming through sequences. High arrival rates are processed in BATCHES, not individually. Writing the Log Recording is streaming out to the END of a file (no seeking). **All service code runs on a single thread** so no contention or locking. With sensible, efficient processing and very little garbage, 100,000s of messages with 99.999% latency in microseconds is possible. [src: overview/aeron-cluster]

Further reading pointers on the site: "Raft" and "Raft Implementation" pages (still non-technical). [src: overview/aeron-cluster]

---

## 3. Agrona and the Agent / duty-cycle model  [src: misc/agrona-agents]

What this is: **Agrona** (https://github.com/aeron-io/agrona) is another open source project by the authors of Aeron: "High Performance data structures and utility methods for Java", widely used by Aeron. The Agent framework in Agrona is the threading backbone: every big component of Transport, Archive and Cluster is an Agent. This is the foundation for chapters 01-08 (conductor, sender, receiver, archive conductor, recorder, replayer, consensus module, clustered service are all Agents).

### 3.1 What Agrona provides
- Many allocation-free collections (maps/sets with primitive keys/values - no boxing - and allocation-free iterators).
- Clocks - clock interfaces/implementations, allowing time to be controlled in tests.
- Queues - lock-free queue implementations.
- RingBuffer - one-to-one and many-to-one ring buffers for passing messages between threads.
- Buffers - atomic buffers for on- and off-heap memory.
- Counters - off-heap counters for sharing numeric values between applications ("used throughout Aeron").
- Agents - a small framework for writing Agents.

### 3.2 Agent semantics
- An **Agent** (https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/Agent.java) "defines a unit of work that fulfills a role within a system". When invoked to "do work" via `int doWork()` it performs ONE cycle of its work, a **duty cycle**, and returns an indication of how much work it did (the **work count**; zero = no work).
- It is invoked repeatedly, **on the same thread**.
- Each duty cycle should be SHORT: big chunks of work are broken into smaller pieces; any I/O must be non-blocking; etc.
- Agents often contain a **state machine** to track where they are up to across duty cycles.
- Example: Aeron Transport's **Sender Agent** - its role is to send messages to a receiver's machine. In its duty cycle it scans log buffers for new messages and, if it finds any, sends **at most one UDP packet per log buffer**. It returns the number of bytes sent; if nothing was sent it returns **zero** (no work done).

### 3.3 Class model (from the diagram)
`Agent` (method `int doWork()`), `IdleStrategy` (method `void idle(int workCount)`), `AgentRunner`, `CompositeAgent`.

- An Agent defines the work but NOT the threading model - flexibility in how threads are allocated.
- **AgentRunner** provides a Thread. It can be dedicated to one Agent (higher performance), or, in a constrained environment, service several Agents via a **CompositeAgent**.
- The AgentRunner invokes its Agent, feeds the work amount into an **IdleStrategy**, and repeats. The IdleStrategy decides how to idle: if the Agent did work it normally returns immediately so the next duty cycle runs at once; if the Agent was idle it idles in some way.
- IdleStrategies named:
  | Strategy | Behaviour | Typical use (per source) |
  |---|---|---|
  | `NoOpIdleStrategy` (.../org/agrona/concurrent/NoOpIdleStrategy.java) | does not idle (busy spin) | low-latency production, at the cost of high CPU load |
  | `BackoffIdleStrategy` (.../BackoffIdleStrategy.java) | backs off more and more while the Agent stays idle | "often used during development" |
  | `YieldingIdleStrategy` (.../YieldingIdleStrategy.java) | calls `Thread.yield()` when idle | - |
- **AgentInvoker**: alternative to AgentRunner. Allocates NO thread; a small wrapper so you invoke the Agent on YOUR OWN thread. It has **no IdleStrategy**. For "really constrained environments" where a thread does other work and also services one or more Agents.
- "All the big components with Aeron Transport, Archive and Cluster are Agents", giving flexibility in thread usage. (Concrete threading modes: Archive INVOKER 0 threads / SHARED 1 / DEDICATED 3 default - see chapter 03; the Consensus Module may use an AgentInvoker whereas the ClusteredServiceAgent always uses an AgentRunner - see chapter 06; the Media Driver threading modes - chapter 01/02.)

### 3.4 DutyCycleStallTracker
`DutyCycleStallTracker` (https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/status/DutyCycleStallTracker.java) is provided by Aeron (NOT Agrona). Used inside an Agent to detect when the time since the last `doWork()` invocation exceeds a threshold, i.e. the Agent is being starved of cycle time. It updates TWO Counters passed into it (along with the threshold): one for the **maximum cycle time**, one for the **number of threshold breaches**. Used by ALL the Agrona Agents within Aeron:
- Aeron Transport: Driver Conductor, Sender, Receiver
- Aeron Archive: Archive Conductor, Recorder, Replayer
- Aeron Cluster: Consensus Module, Clustered Service

(Cluster additionally has a SnapshotDurationTracker that updates a counter if a snapshot takes too long - see chapters 05/06.)

---

## 4. Which chapter to read for what

| Chapter | Read it when you need... |
|---|---|
| **00-overview-and-glossary** (this) | What the components are, how they stack, Agents/duty cycles/idle strategies, site provenance and versions, change log, glossary A-Z |
| **01-transport-memory** | Media Driver shared-memory layout: cnc.dat structure, ring buffers, broadcast, counters area, log-buffer partitions, term/frame/header layout, transport files |
| **02-transport-publications** | How publications/subscriptions connect and send/receive: IPC and network (UDP) publications, channels/streams/sessions, multiple destinations, client concurrency model, terminology, cardinalities, running Aeron |
| **03-archive** | Aeron Archive: connecting, control requests, recording, replay, replay merge, catalog/segment/mark files, operations (detach/purge/truncate/extend/replicate), running modes, counters |
| **04-cluster-architecture** | Cluster big picture: Raft theory and the Aeron implementation, detailed overview, determinism, running a cluster, deep structure of components and channels/stream ids |
| **05-cluster-client-files-counters-tools** | Cluster client (AeronCluster, AsyncConnect), cluster files (cluster-mark.dat, recording.log, node-state.dat), counters, tools (ClusterTool, ClusterBackup) |
| **06-consensus-module-and-service** | Consensus Module and Clustered Service internals: duty cycles, clients/sessions, authentication, message handling, state and snapshots |
| **07-elections** | Election state machine: CANVASS, NOMINATE, CANDIDATE_BALLOT, LEADER_* and FOLLOWER_* states, catchup, replication, timeouts |
| **08-cluster-messages** | Cluster protocol (SBE) messages: Ingress, Egress, Consensus, Log, Consensus Module, Service message fields and template ids |
| **09-cluster-deep-dive-trace** | Worked end-to-end trace: follower offline across multiple leadership terms (Archive replication, catchup, replay merge) |

The mapping of site pages (page names under pages/) to chapters, for reference: `aeron-transport__*` -> 01/02; `aeron-archive__*` -> 03; `aeron-cluster__detailed-overview/raft/raft-implementation/determinism/running` -> 04; `aeron-cluster__client/cluster-files/counters/tools*` -> 05; `aeron-cluster__consensus-module*/clustered-service*/snapshots` -> 06; `aeron-cluster__elections*` -> 07; `aeron-cluster__messages*` -> 08; `aeron-cluster__deep-dives*` -> 09. (DERIVED from page names and the chapter titles supplied.)

---

## 5. Glossary (A-Z, merged and de-duplicated)

All entries were cross-checked against the site text; items that could not be verified were dropped. Where a term's detailed definition lives in another chapter that is noted as (see ch. NN). Where the page itself is vague, the glossary says so.

**A**
- **Adaptive** - company that acquired Real Logic in 2022 and now owns and operates Aeron; go-to for training/consultancy. [misc/about]
- **ActiveLogEvent** - Clustered Service object holding the JoinLog values until it can act on them (ch. 07).
- **ActionType (enum named `Action`)** - what a Consensus Module ClusterSession is for: `CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT` (ch. 06; the standby entries are Aeron Premium).
- **Agent** - Agrona unit of work with `doWork()` called per duty cycle; returns work count; invoked repeatedly on the same thread. (sec. 3)
- **AgentInvoker** - Agrona wrapper to run an Agent on the caller's thread; no IdleStrategy, no thread. The Consensus Module can use it; the Clustered Service always uses an AgentRunner for its agent; Archive INVOKER mode.
- **AgentRunner** - gives an Agent (or a CompositeAgent) its own thread, feeding work counts to an IdleStrategy.
- **Aeron Client** - an application using the Aeron API; interchangeable with "application". [overview/aeron-transport]
- **Aeron Archive (Archive)** - application that records Publications/streams to disk and replays them; built on Transport.
- **Aeron Cluster** - fault-tolerant framework using Raft, built on Transport and Archive.
- **Aeron Premium** - paid Adaptive feature set; minimally documented (standby snapshots / Cluster Standby, node control, dynamic-join replacement are named as premium in the cluster pages).
- **Aeron Transport** - the messaging layer (Media Driver + client API, shared-memory IPC and UDP); originally just "Aeron".
- **AeronArchive** - the Archive client class an application uses to send Control Requests.
- **AeronCluster** - the Cluster client API class (ch. 05).
- **AeronStat** - sample tool that prints Counters from cnc.dat.
- **appVersion** - application semantic version, encoded as an int; default `0.0.1`; stored in the SnapshotMarker; also a field in consensus messages (example value 1 in a CanvassPosition).
- **AppendPosition (message)** - follower -> leader: how far the follower's Archive has appended the Log to disk; has a `flags` field; `APPEND_POSITION_FLAG_CATCHUP` marks catchup mode.
- **AppendPosition Counter / rec-pos** - Archive recording position counter for the Log recording: how much of the Log the Archive has written to disk (labelled with logSessionId).
- **archive-mark.dat** - Archive mark file: MarkFileHeader (timestamp updated each second) + an error log; prevents a second Archive using the same directory.
- **archive.catalog** - Archive Catalog file: series of RecordingDescriptor records, one per Recording.
- **ArchiveConductor** - Agrona agent managing Archive resources; owns Recorder and Replayer as inner classes.
- **ArchiveThreadingMode** - `INVOKER` (0 threads), `SHARED` (1 thread), `DEDICATED` (3 threads; the default).
- **ArchivingMediaDriver** - composite running a MediaDriver and an Archive together.
- **archiveId** - id taken from the Archive's Aeron clientId; used in counter labels.
- **AsyncConnect** - client object connecting to a cluster asynchronously via a state machine.
- **AuthConnectRequest** - first client message when connecting to the Archive; carries the Control Response Channel URI and StreamId.
- **Authenticator** - Consensus Module hook that decides session authentication (`onConnectRequest`, `onChallengeResponse`, `onConnectedSession`, `onChallengedSession`); the default (`DefaultAuthenticator`) authenticates every session without checking credentials.

**B-C**
- **BackupQuery / BackupResponse / ClusterBackupAgent** - cluster backup protocol: the backup agent sends BackupQuery; the response (BackupResponse) goes on a short-lived connection to the channel/streamId given in the query - which happens to be the Consensus streamId **108**, not the Egress (ch. 08).
- **BoundedLogAdapter** - Clustered Service adapter that polls the Log Subscription only up to commit-pos / the max log position.
- **BufferClaim** - Aeron zero-copy claim used by `tryClaim`.
- **Brokered architecture** - store-and-forward intermediary; Aeron is explicitly NOT one.
- **candidateTermId** - candidate term proposed by a candidate (highest seen + 1); stored in each ClusterMember and in node-state.dat.
- **CanvassPosition** - member's broadcast of its log position and term (every 100 ms during CANVASS and NOMINATE); `leadershipTermId` in it is "not actually used" per the page.
- **Catchup / Catchup endpoint** - back-filling current-term Log entries from the leader's Archive into a follower's Log (replayed to the follower's separate Catchup endpoint destination on its Log Subscription) until it can switch to the live Log (replay merge).
- **CatchupPosition** - follower -> leader request for a catchup replay (leadershipTermId, logPosition, followerMemberId, catchupEndpoint).
- **Challenge / ChallengeResponse** - challenge-response authentication messages; Challenge on Egress, ChallengeResponse on Ingress (also on the backup path).
- **Checksum** - optional per-frame checksum stored in the DATA frame's sessionId field during recording; verified on replay.
- **ClientSession** - Clustered Service's view of a client session (built from SessionOpenEvent); `offer`/`tryClaim` for Egress; implemented by ContainerClientSession.
- **clusterSessionId** - id assigned to a client session by the leader; sent in all Ingress messages and stored in snapshots.
- **ClusterSession** - Consensus Module's per-client session object. States: `INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, REJECTED, OPEN, CLOSING, INVALID, CLOSED`.
- **ClusterAction** - enum `SUSPEND, RESUME, SNAPSHOT, SHUTDOWN, ABORT, STANDBY_SNAPSHOT` (SHUTDOWN = snapshot then orderly shutdown; ABORT = orderly shutdown without snapshot).
- **ClusterActionRequest** - Log message asking services to act (e.g. snapshot); the service replies with a ServiceAck.
- **Cluster Control Toggle (counter) / ToggleState** — ClusterTool sets a `ClusterControl.ToggleState` in this counter. The log records supported actions using the separate `ClusterAction` wire enum. The node control toggle handles per-node operations such as standby snapshot replication.
- **ClusterMarkFile (cluster-mark.dat)** - CM mark file: cluster info plus error log; timestamp refreshed once per second; blocks a second CM in the same dir. Per-service files: `cluster-mark-service-<id>.dat` (e.g. `cluster-mark-service-0.dat`).
- **ClusterMember** - per-member record (endpoints, state, votes, logPosition, logLeadershipTermId, last-updated timestamp, catchup session id, Consensus Publication).
- **ClusterTimeUnit** - enum `MILLIS, MICROS, NANOS` (cluster time defaults to milliseconds).
- **ClusterTool** - CLI to inspect/control a running cluster (recording-log, snapshot, suspend/resume, ...); connects via IPC; sends ClusterMembersQuery; reads the Cluster mark file for channel/streamId.
- **ClusterControlAdapter** - ClusterTool helper that receives ClusterMembers responses.
- **ClusteredMediaDriver** - composite launching Media Driver, Archive and ConsensusModule together.
- **ClusteredService / Clustered Service** - the user's deterministic state machine (interface `ClusteredService`) plus the supporting Aeron code; always runs on its own thread inside a `ClusteredServiceAgent` created by `ClusteredServiceContainer`.
- **CloseReason** - enum `CLIENT_ACTION, SERVICE_ACTION, TIMEOUT` (NULL_VAL when OPEN, per snapshot page).
- **cnc.dat** - Media Driver command-and-control file (command/response ring buffers, counters, ...). Transient: recreated on each Media Driver start (ch. 01).
- **Committed entry** — entry in the prefix covered by the leader’s quorum-derived commit position. See chapter 04 for how Archive recording and sync settings affect persistence.
- **CommitPosition (message)** - leader -> followers: the quorum (commit) position; sent on change or on the leader heartbeat interval (200 ms).
- **commit-pos Counter** - set by the Consensus Module to the commit position; the Clustered Service's read bound.
- **CompositeAgent** - several Agents serviced by one AgentRunner thread.
- **Consensus Module (CM)** - runs Raft-style consensus: elections, Log, sessions, timers, snapshots; implemented by ConsensusModuleAgent; launched by `ConsensusModule`.
- **Consensus endpoint / Consensus Publication / streamId 108** - member-to-member channel for consensus messages; the Consensus stream id is 108 (used also by backup/standby responses).
- **ConsensusAdapter / IngressAdapter / LogAdapter / ServiceAdapter** - CM-side (and service-side) adapters decoding streams and calling agent handlers.
- **ConsensusPublisher / EgressPublisher / LogPublisher / ServiceProxy / ConsensusModuleProxy** - stateless encoders/senders for the respective streams (LogPublisher only when leader).
- **Context / Configuration (inner classes)** - programmatic config object vs static methods reading system properties/defaults; `conclude()` builds objects; `launch(Context)` concludes, constructs, and starts the AgentRunner thread.
- **Control Channel (UDP) / Local Control Channel (IPC)** - Archive control channels: `aeron.archive.control.channel` (enableable via `aeron.archive.control.channel.enabled`), stream id 10 (`aeron.archive.control.stream.id=10`); local `aeron.archive.local.control.channel=aeron:ipc`, stream id 10.
- **Control Request / Control Response / Control Request Channel / Control Response Channel** - Archive protocol (ControlResponse carries a response code like OK and correlationId).
- **Control Session / ControlSessionDemuxer** - per-client Archive session created by connect(); identified by controlSessionId; the demuxer polls a Control Request Image and dispatches to ControlSessions.
- **control-mode** - UDP channel param (e.g. `control-mode=manual`) enabling manual destination control for MDS.
- **Correlation id** - id matching responses to requests in a protocol over Aeron.
- **CredentialsSupplier** - client hook supplying credentials (default empty).

**D-F**
- **Detach / Attach / Purge Segments** - move Segment files out of the active Recording (Catalog startPosition change), back in, or delete them. **Purge Recording** removes a stopped, non-replaying Recording and its segments. **Truncate Recording** moves stopPosition earlier, zeroing/deleting data past it. **Extend Recording** reopens a stopped Recording and appends from stopPosition with no gap.
- **Determinism** - same Log input must yield identical output/state in the Clustered Service.
- **Deterministic state machine** - same inputs in same order always produce the same state and outputs (calculator example: 8, x5, +2, = -> 42).
- **DirectBufferVector** - buffer vector used by `offer(DirectBufferVector[])`.
- **Dynamic join** — legacy membership mechanism deprecated in 1.41.0. It still ran in 1.42.0, was absent in 1.43.0, and additional deprecated API was removed in 1.47.0. [Aeron release notes](https://github.com/aeron-io/aeron/releases/tag/1.47.0)
- **DistinctErrorLog** - error log structure around the mark file's second section.
- **Duty cycle** - one short invocation of an Agent's work (`doWork()`).
- **DutyCycleStallTracker** - Aeron helper (not Agrona) updating two Counters: max cycle time and threshold-exceeded count.
- **Egress** - cluster -> client channel; only leader's responses delivered (`ConcurrentPublication` is used by the client Egress; MOCKED_OFFER on followers).
- **EgressListener** - client interface for Egress messages.
- **Election** - state-machine process by which a cluster picks a leader and recovers a majority before the Ingress opens; created in `onStart()`, run in the CM duty cycle until done, then discarded.
- **Election timeout** - 1 second (`aeron.cluster.election.timeout`). **Nomination deadline** - random, up to half the election timeout (up to 500 ms). **Startup canvass timeout** - 60 s (`aeron.cluster.startup.canvass.timeout`). **Leader heartbeat timeout** - 10 s (`aeron.cluster.leader.heartbeat.timeout`). **Leader heartbeat interval** - 200 ms.
- **EventCode** - SessionEvent code enum: `OK, ERROR, REDIRECT, AUTHENTICATION_REJECTED, CLOSED`.
- **Extend Recording** - see Detach.
- **Follower / Candidate / Leader** - Raft roles (cluster role FOLLOWER, CANDIDATE, LEADER in JoinLog).
- **FOLLOWER_CATCHUP** - name used on the AppendPosition page for flags (election states are FOLLOWER_CATCHUP_INIT / FOLLOWER_CATCHUP_AWAIT / FOLLOWER_CATCHUP).
- **Frame / Frame header** - unit of a Log Buffer message; 32-byte aligned; header holds streamId, sessionId, termId, termOffset, length.

**G-L**
- **Image** - receiver-side view of a stream (also a Publication's own log buffer when spied).
- **Ingress** - client -> cluster channel/messages (leader); polled by IngressAdapter; SessionMessageHeader is dropped if the term mismatches.
- **IPC** - Inter-Process Communication; same-machine shared-memory messaging, skipping UDP.
- **IdleStrategy** - decides how an AgentRunner idles (NoOp, Backoff, Yielding).
- **isQuorumLeader() / isUnanimousLeader()** - ClusterMember checks used by a candidate: majority of votes with no veto after the election timeout / all members voted for it.
- **JoinLog** - message to the Clustered Service to subscribe to the Log (or replay) from a start position; carries logPosition, maxLogPosition, memberId, logSessionId, logStreamId, isStartup, role, logChannel.
- **Leadership term / leadershipTermId** - Raft term; the term an elected leader leads. An election can retry or observe a higher candidate term before a leader takes office, so candidate attempts can leave gaps. It is distinct from Aeron "terms" of a log buffer. **logLeadershipTermId** - term id of the last entry in a member's Log Recording (-1 if empty in RequestVote). **termBaseLogPosition** - Log position where a leadership term starts.
- **Log (Raft Log)** - the single ordered sequence of messages the cluster processes; a Log Publication/Subscription plus a Log Recording; also an Aeron Transport log buffer.
- **Log Buffer** - shared-memory buffer holding a Publication's/Image's messages, divided into Terms (3 terms in the examples).
- **Log Recording** - the Archive Recording of the Log; contains all leadership terms.
- **Log endpoint** - follower channel/destination for the live Log from the leader. **Log Subscription** - follower's (and service's) subscription; MDC with manual control.
- **LogReplay** - CM object coordinating a Log replay (ReplayRequest, subscription, JoinLog, polling). **replayChannel** default `aeron:ipc`; **replayStreamId** default `103`. **logStreamId** 100 in the examples.
- **LMAX / Real Logic** - author's former employer / Martin Thompson's company.

**M-R**
- **Majority / minority** - a strict majority is more than half of the configured members. In a cluster of three members the quorum is two, and in a cluster of four it is three..
- **MDC (Multi-Destination Cast)** - Publication sending to multiple destinations from one log buffer (leader's Log Publication when no `endpoint` parameter); **MDS** - Multi-Destination Subscription: no endpoint; destinations added; needs `control-mode=manual`.
- **Media Driver** - per-machine process (C or Java impl) that moves messages between shared memory and the network; can be embedded.
- **Mark file** - file with header and error log that prevents a second instance on the same directory (archive-mark.dat, cluster-mark.dat, cluster-mark-service-<id>.dat).
- **MOCKED_OFFER** - return value of ClientSession sends on followers, treated as success.
- **NewLeadershipTerm (consensus message)** - leader announces term and leaderId, its position and next-term info (nextLeadershipTermId, nextTermBaseLogPosition, nextLogPosition, leaderRecordingId, logSessionId ...). **NewLeadershipTermEvent** - Log message at the end of an Election (LEADER_READY). **NewLeaderEvent** - Egress message telling clients to switch their Ingress to the new leader.
- **node-state.dat** - persistent per-node state (candidateTermId, logPosition, timestamp); not in snapshots. **NodeStateFile** - its handling class.
- **NodeControl** - utility setting a per-member flag in cnc.dat to trigger standby snapshot replication (Premium).
- **PAD frame** - padding frame at the end of a Term; copied into Segment files.
- **PendingServiceMessageTracker** - per-service holder of messages a service asked to append until committed (so snapshots do not lose them).
- **Position** - 64-bit byte index into the Log; never resets. **quorumPosition** - position reached by a majority. **appendPosition / commitPosition / logPosition** - see messages.
- **Publication** - writing side of a stream; **Replay Publication** is the ExclusivePublication the Archive creates on the replayChannel.
- **Raft** - consensus algorithm (https://raft.github.io/) Aeron Cluster implements.
- **rec-pos (RecordingPos counter)** - recording position counter in cnc.dat, updated after each write block; the active Recording's end position.
- **Recording / recordingId** - stored copy of one Publication; id starts at 0; made of Segment files and a Catalog entry. **RecordingDescriptor** - SBE record of metadata. **RecordingSummary** - part loaded during startReplay.
- **Recording Events Channel** - optional (disabled by default) channel broadcasting RecordingStarted/RecordingProgress/RecordingStopped. **RecordingSignalEvent** - message on the Control Response Channel (e.g. RecordingSignal.START).
- **RecordingSession / Recorder / RecordingWriter** - per-Image session copying into a Recording; the agent looping over sessions; writes segment blocks.
- **recording.log (RecordingLog)** - CM index of Archive recordings (Log and snapshots) and leadership terms; merged with archive.catalog to build the RecoveryPlan.
- **RecoveryPlan** — local recovery metadata assembled from RecordingLog and the Archive recording descriptor. It holds the last term and base, persisted commit marker, Archive append bound, selected snapshots and log coordinates. See chapter 06 for field sources.
- **RecoveryState counter** - temporary counter passing recovery info (term, snapshot position, timestamp, cluster id, service count, snapshot recording ids) from CM to services at startup; deleted after snapshots load.
- **Replay / Replay Merge** - Archive replay of a Recording; client-side technique switching from replay to live using an MDS (ch. 03).
- **Replication (Archive Replication)** - copying a Recording (or part of an older leadership term) between Archives (ReplicateRequest2, ReplicationSession, RecordingReplication); FOLLOWER_LOG_REPLICATION election state; `replicationChannel` e.g. `aeron:udp?endpoint=localhost:0`.
- **replaySessionId** - upper 32 bits a replayId (starts at 1), lower 32 bits the Replay Publication's sessionId (`((long)(replayId++) << 32) | (replayPublication.sessionId() & 0xFFFF_FFFFL)`).
- **ReplayBuffer** - per-Archive.Context buffer of `aeron.archive.file.io.max.length` (default 1 MB) for replay reads. **ReplaySession** - per-replay object; states INIT, REPLAY, terminal INACTIVE. **replayPosition / replayLimit / limitPosition / stopPosition** - replay bounds.
- **RequestVote / Vote / Veto** - candidate request (logLeadershipTermId, logPosition, candidateTermId); a member's vote; a negative vote blocks a quorum win.

**S-Z**
- **Segment file** - fixed-length file of raw Term data of a Recording named `<recordingId>-<segmentFileBasePosition>.rec`; length is a power-of-2 multiple of Term Length.
- **ServiceAck** - service -> CM acknowledgement that it reached a log position (e.g. loaded snapshot, subscribed). **RequestServiceAck**, **ServiceTerminationPosition** - related Service messages.
- **SessionConnectRequest / SessionEvent / SessionOpenEvent / SessionCloseEvent / SessionCloseRequest / SessionKeepAlive / SessionMessageHeader** - cluster session protocol (see ch. 08). SessionConnectRequest is the first Ingress message and carries the Egress channel and streamId.
- **Shared memory buffer** - the memory-mapped area between apps and the Media Driver.
- **Smart Batching** - Aeron design principle for handling bursts.
- **Snapshot** - saved state at a Log position made of several Recordings (CM plus each service). **SnapshotMarker** fields: typeId (1 = CM, 2 = Clustered Service), logPosition, leadershipTermId, index, mark, timeUnit, appVersion. **SnapshotMark** enum `BEGIN, SECTION (unused), END`. **SnapshotDurationTracker** - counter update if a snapshot takes too long.
- **SourceLocation** - Start Recording parameter: `LOCAL` (sending end, uses `aeron-spy:`), `REMOTE` (receiving end), `NULL_VAL` (IPC).
- **Spy Subscription** - subscription reading a Publication's own log buffer (prefix `aeron-spy:`).
- **Standby snapshot / Cluster Standby / StandbySnapshot / HeartbeatRequest / HeartbeatResponse** - Aeron Premium; little detail on the site.
- **StopCatchup** - leader -> follower: caught up; remove the Catchup endpoint.
- **Subscription** - reading side of a stream.
- **TimerEvent / ScheduleTimer / CancelTimer / TimerService / Cluster.scheduleTimer** - timers are Log-based so they fire at the same position on every member; only leader fires; correlationId identifies the timer; timers are in snapshots (correlationId + deadline).
- **Unidirectional** - a channel carries messages one way.
- **Term / Term Length** - fixed-size section of a log buffer (64 KB, 2 MB in examples).

---

## 6. Expert FAQ

1. **What are the three Aeron components and how do they relate?** Transport (Media Driver + shared memory messaging), Archive (records/replays Transport streams, built on Transport), Cluster (Raft replicated state machines, built on Transport and Archive). [overview]
2. **Which came first and what was it called?** Aeron Transport, originally just "Aeron". [overview]
3. **Does Aeron store messages if the receiver is offline?** No. Transport is not brokered; the recipient must be online. Use Archive to persist and replay. [overview/aeron-transport]
4. **Is communication bidirectional?** No, unidirectional. Reverse direction needs its own channel; use a correlation id. [overview/aeron-transport]
5. **How many Media Drivers per machine?** One per machine running Aeron apps; it serves all applications. [overview/aeron-transport]
6. **What implementations of the Media Driver exist and can it be embedded?** Two: C and Java. Standalone or embedded (Java apps). [overview/aeron-transport]
7. **What does the application pay when sending?** Only the cost of writing into a shared-memory buffer; the driver does network work. [overview/aeron-transport]
8. **Does the Media Driver participate in IPC messaging?** Only for admin (e.g. creating the shared buffer); not message transfer. Sending/receiving steps do not exist for IPC. [overview/aeron-transport]
9. **Where can Archive run?** Sending or receiving machine; not a third machine, because it needs the shared memory. [overview/aeron-archive]
10. **Does the Archive record everything automatically?** No; it must be told via Control Requests (e.g. StartRecording). [overview/aeron-archive]
11. **How are Control Requests sent?** Over Aeron Transport itself (IPC if local; network also supported). [overview/aeron-archive]
12. **What must the first Control Request be?** Connect, which establishes a Control Session (authentication can occur). [overview/aeron-archive]
13. **Does a replayed message differ from the original?** No; recorded unchanged and replayed identically. Original publisher need not be running. [overview/aeron-archive]
14. **Does Archive recording hurt Transport performance?** The site states "without any impact on Transport performance". [overview]
15. **How many members does a cluster typically have?** 3 or 5. [overview]
16. **Is Aeron Cluster sharding?** No: all members process the same inputs; they behave as one entity. [overview]
17. **Do clients talk to followers?** No, only the leader; followers' Egress responses are silently dropped. [overview, overview/aeron-cluster]
18. **When is an entry committed?** The leader’s commit position covers the entry when a strict majority has reached it. Committing a position also commits the earlier prefix.
19. **What do followers send the leader?** AppendPosition reports local recording progress. The leader shares the quorum-derived bound in CommitPosition.
20. **How does the cluster preserve committed data in a leader failover?** Intersecting majorities and vote checks for log freshness protect the committed prefix. Storage durability depends on the deployment’s sync settings and failure model.
21. **Why must service code be deterministic?** The state machine only takes input from the Log; every member must reach the same state. [overview/aeron-cluster]
22. **Why is Cluster fast?** Streaming byte copies without interpretation, batching, append-only disk writes, single-threaded service with no locks, no database. [overview/aeron-cluster]
23. **What is "In-memory" in Aeron Cluster?** In-memory state is the source of truth; durability is via the input Log on disk, replayed deterministically (plus snapshots). [overview]
24. **What is the claimed performance?** 100,000s of messages/s with 99.999% latency in microseconds (for a good well-written service). [overview]
25. **What is an Agent?** An Agrona unit of work with `doWork()` doing one short duty cycle and returning a work count. [misc/agrona-agents]
26. **What does the Sender Agent do per duty cycle?** Scans log buffers; sends at most one UDP packet per log buffer; returns bytes sent (0 if none). [misc/agrona-agents]
27. **AgentRunner vs AgentInvoker?** Runner owns a thread and uses an IdleStrategy; Invoker allocates no thread, no IdleStrategy, you call it on your own thread. [misc/agrona-agents]
28. **Which IdleStrategy for production latency?** NoOpIdleStrategy (no idling, high CPU) per the page; Backoff is often used in development; Yielding calls Thread.yield(). [misc/agrona-agents]
29. **What does DutyCycleStallTracker do and which agents use it?** Tracks gap since last doWork vs a threshold, updating a max-cycle-time Counter and a breaches Counter. Used by Driver Conductor/Sender/Receiver, Archive Conductor/Recorder/Replayer, Consensus Module and Clustered Service. It comes from Aeron not Agrona. [misc/agrona-agents]
30. **Which Aeron version does the Cluster material describe?** 1.47.0 (early 2025); Transport/Archive late 2023. [misc/change-log]
31. **How do GitHub links in the Cluster section behave?** Whole-file links point to the latest version; line-number links point to 1.47.0. [misc/change-log]
32. **When was each part published?** Transport Dec 2023; Archive Feb 2024; Cluster June 2025. [misc/change-log]
33. **What else changed in June 2025?** Aeron Transport Files page added; Archive mark file description extended (other data + error log); Disconnects sections added to Network Publication Sending/Receiving. [misc/change-log]
34. **Does the site document Aeron Premium?** No; only cursory mentions. [misc/aeron-premium]
35. **Who owns Aeron now?** Adaptive (acquired Real Logic in 2022). [misc/about]
36. **What are the Cluster election timing defaults?** Election timeout 1 s; startup canvass timeout 60 s; leader heartbeat timeout 10 s; leader heartbeat interval 200 ms; nomination deadline up to 500 ms. (Verified on cluster pages.)
37. **When did legacy dynamic join go away?** It was deprecated in 1.41.0, absent from the implementation in 1.43.0, and further deprecated API was removed in 1.47.0.
38. **Which stream ids do the Archive control channels use?** Both the remote and local control channel default to stream id 10; local channel is `aeron:ipc`. (archive pages)
39. **What is the Archive default threading mode?** DEDICATED (3 threads). INVOKER = 0, SHARED = 1. (archive pages)
40. **What is the upper half of a replaySessionId?** A replayId counter (starting at 1); the lower 32 bits are the Replay Publication's sessionId. (archive pages)

---

## 7. Quick reference

| Item | Value | Source |
|---|---|---|
| Site | https://theaeronfiles.com (unofficial, by Chris Smith) | index, about |
| Contact | theaeronfiles@stablecode.co.uk | about |
| Transport / Archive version basis | Aeron late 2023 | change-log |
| Cluster version basis | Aeron 1.47.0 (early 2025) | change-log |
| Releases | Dec 2023 Transport; Feb 2024 Archive; June 2025 Cluster | change-log |
| Typical cluster size | 3 or 5 | overview |
| Media Drivers per machine | 1 (C or Java impl; may be embedded) | overview/aeron-transport |
| Sender agent packets | max 1 UDP packet per log buffer per duty cycle | agrona-agents |
| Stall tracker counters | 2 (max cycle time; threshold breaches) | agrona-agents |
| Archive threading | INVOKER 0 / SHARED 1 / DEDICATED 3 (default) | archive running |
| Archive control channel | stream id 10 (UDP optional; local aeron:ipc stream 10) | archive running |
| Replay stream id (CM log replay) | 103, channel aeron:ipc | cluster elections |
| Consensus stream id | 108 | cluster messages |
| Election timeout / heartbeat timeout / interval | 1 s / 10 s / 200 ms | cluster elections |
| Startup canvass timeout | 60 s | cluster elections |
| Legacy dynamic join | Deprecated 1.41.0, implementation absent in 1.43.0, deprecated API cleanup in 1.47.0 | tagged Cluster code and release notes |
| ReplayBuffer default | 1 MB (`aeron.archive.file.io.max.length`) | archive replaying |
| Idle strategies | NoOp, Backoff, Yielding | agrona-agents |
| Stack | Cluster > Archive > Transport | overview |
| Component diagrams: colours | app yellow, Aeron blue, Archive client orange | overview pages |
| Premium | paid Adaptive features, not documented | aeron-premium |

Unresolved / caveats: (a) The glossary's stream-id statements other than 10, 100, 103 and 108 are not given here because the diagram labels (102, 104, 105, 101) are not mapped on this chapter's pages (see chapter 04). (b) Items such as the exact full listing of Aeron Premium features are not in the source.
