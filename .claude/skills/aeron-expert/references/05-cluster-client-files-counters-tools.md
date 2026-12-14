# Chapter 5 - Aeron Cluster: Client, Files on Disk, Counters, Tools

This chapter uses the Java Cluster client and tools in Aeron **1.47.0** as its baseline. Tagged source references identify implementation or schema evidence. Later behavior and worked examples carry their own labels.

Sources: theaeronfiles.com pages `aeron-cluster/client`, `cluster-files`, `counters`, `tools`, `tools/cluster-backup`, `tools/cluster-tool`. Cluster content is based on **Aeron 1.47.0**. Convention: `[src: page]` traces to the page; `(DERIVED)` = computed by me from the source; `(UNVERIFIED)` = inference; `(OUTSIDE-SOURCE: ...)` = general knowledge not on the page. The source pages are thin on byte layouts for the cluster files (mark file, node-state file) and on counter type ids; those gaps are stated explicitly rather than filled in.

GitHub link base for 1.47.0: `https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/...`

---

## 1. Cluster Client (AeronCluster)

**What this is.** The client side of a cluster connection. A client application talks to the cluster through the `AeronCluster` client API class [src: aeron-cluster/client; https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java]. It is used to connect/disconnect, send Ingress messages, poll Egress messages, and request a snapshot (a snapshot can also be requested independently with `ClusterTool`). Later source pages (not in this chapter) discuss how sessions are handled in the Consensus Module and Clustered Service.

### 1.1 Behavioural summary (leader discovery, redirect, reconnection)

- The client is aware of **all cluster members** and can connect to **any** of them.
- If it connects to a **follower**, it is **redirected to the leader**. Once it finds the leader, it **stays connected** to it.
- If there is an **Election**, the **new leader notifies the client** and the client **automatically switches its connection** to the new leader.
- If the client **loses the connection for whatever reason, it does NOT reconnect** - reconnection **must be done in application code**.
- The client must **poll Egress regularly**, both to receive Egress messages and to **detect leadership changes**.
- If the client is not sending Ingress messages regularly it must **send keepalive messages**, otherwise the cluster **times out the session/connection**. (The timeout value itself is not given on these pages; see Consensus Module pages / counter "Cluster timed out client count".)

### 1.2 AeronCluster API (what a connected client can do)

| Capability | Notes |
|---|---|
| Send messages to the cluster | Use `AeronCluster.tryClaim()` or `AeronCluster.offer()` to add the session prefix. A raw publication call requires the caller to encode that header. [official: AeronCluster.java:387–410 @1.47.0] |
| Poll the Egress | needed regularly: picks up Egress messages and detects leadership changes |
| Send keepalive | when not sending Ingress regularly; prevents the cluster timing out the connection |
| Request a snapshot | (`sendAdminRequestToTakeASnapshot()` per snapshots page) - same effect as ClusterTool snapshot |
| Close the connection | |

AeronCluster includes the assigned `clusterSessionId` on subsequent session messages. The initial SessionConnectRequest carries a correlation id and response details before any session id is assigned. See the schema in chapter 08.

### 1.3 Configuration vs Context

`AeronCluster` has two inner classes [src: aeron-cluster/client]:

- **`Configuration`** (https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L1041): static methods that read **System properties** to configure the client, together with default values.
- **`Context`** (https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/client/AeronCluster.java#L1225): a programmable configuration object passed into `AeronCluster`. You create an instance; many of its values default from `Configuration`; you can override programmatically before passing it to `AeronCluster.connect(Context)`.

The same Configuration/Context pattern is used in the **Consensus Module** and **Clustered Service** (`ConsensusModule.Context`, `ClusteredServiceContainer.Context`).

Settings a client application must (normally) set on the Context (see the code snippet in the Cluster Tutorial example https://github.com/aeron-io/aeron/wiki/Cluster-Tutorial#51-connecting-to-a-cluster):

| Setting | Meaning / format |
|---|---|
| **EgressListener** reference (Context code at `AeronCluster.java#L1712`) | object implementing the `EgressListener` interface (https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/client/EgressListener.java) that handles Egress messages from the cluster |
| **Egress channel** (`#L1474`) | the client's own channel, e.g. `aeron:udp?endpoint=<client host>:0`. Sent to the cluster so the cluster can connect **back** to the client. **If the port is 0 the client uses an ephemeral port and sends the resolved port to the cluster** |
| **Ingress channel** | could just be `aeron:udp`, or a **multicast address** that reaches the cluster members |
| **Ingress endpoints** (`#L1390`) | derived from the cluster member endpoints, so the client can connect to each member (not needed when using multicast). Format: `0=<host>:<port>,1=<host>:<port>,2=<host>:<port>` - hosts are the cluster members, ports are the members' **Ingress** ports |
| **CredentialsSupplier** (`#L1642`) | optional; default supplier returns **empty credentials** (see 1.6) |
| Ingress publication type (`#L1631`) | by default Ingress Publications are **ExclusivePublications**; can be configured to be **ConcurrentPublications** so multiple threads can use them |

### 1.4 `AeronCluster.connect(Context)` - the connect sequence

`AeronCluster.connect(Context)` (`#L107`) connects to the cluster and returns an `AeronCluster` client object. The page has a 5-step animation; participants in the diagram: Client Application (Client Code, EgressListener), Context (concluded), AsyncConnect, Transport Client (Client Conductor, Egress Subscription, Ingress Publication), AeronCluster (Client), and Media Driver (Sender, Receiver, Driver Conductor). [src: aeron-cluster/client]

1. The Client Application calls `AeronCluster.connect(Context)`, which first **'concludes'** the `AeronCluster.Context` (`#L1279`). The main job of conclude is to **create the Aeron Transport client, which connects to the Media Driver**.
2. `connect()` uses AsyncConnect internally and synchronously polls it until completion or error. Use `asyncConnect()` to get a pollable object and interleave other work. The synchronous wrapper invokes the Aeron client conductor if it uses an AgentInvoker. [official: AeronCluster.java:107–146,183–190 @1.47.0]
3. AsyncConnect **creates the Egress Subscription**, then **creates Ingress Publications** to the cluster members and **sends a `SessionConnectRequest` to the first one that connects**. If it connected to a follower, it is **redirected to the leader**. On success the **leader returns a `SessionEvent` with `EventCode` = `OK`**.
4. When finished there is an **Ingress connection to the leader**, and the leader has an **Egress connection back to the client**.
5. AsyncConnect finishes by creating the `AeronCluster` object, passing it the Context, Ingress Publication and Egress Subscription, plus values returned by the leader: **`clusterSessionId`** (identifies the connected session), current **`leadershipTermId`**, and **`leaderMemberId`**. **Any Ingress Publications to followers are closed at this point.**
6. `connect()` returns the `AeronCluster` to the application, which uses it to publish on Ingress and poll Egress (messages delivered to the EgressListener).

Connection flow, as ASCII:

```
Client App --connect(Context)--> conclude Context --> create Aeron client --> Media Driver
                |
                +--> AsyncConnect (polled by connect())
                       CREATE_EGRESS_SUBSCRIPTION
                       CREATE_INGRESS_PUBLICATIONS  (one per configured endpoint, or one on ingressChannel)
                       AWAIT_PUBLICATION_CONNECTED
                       SEND_MESSAGE  (SessionConnectRequest | ChallengeResponse)
                       POLL_RESPONSE --Challenge--> SEND_MESSAGE
                                     --SessionEvent OK--> CONCLUDE_CONNECT --> AeronCluster
                                     --SessionEvent REDIRECT--> (reuse/create leader pub) AWAIT_PUBLICATION_CONNECTED
                                     --AUTHENTICATION_REJECTED / ERROR--> throw exception
```

### 1.5 AsyncConnect state machine

`AsyncConnect` (`#L1829`) has a small state machine. It uses an **`EgressPoller`** (https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/client/EgressPoller.java) - a helper object for parsing and capturing the contents of Egress messages; **it isn't used anywhere else**. The state machine progresses in sequence from top to bottom **unless** authentication challenges or it is redirected from a follower to the leader. [src: aeron-cluster/client]

| # | State | What happens |
|---|---|---|
| −1 | `CREATE_EGRESS_SUBSCRIPTION` | Creates the egress subscription and wraps it with an EgressPoller. |
| 0 | `CREATE_INGRESS_PUBLICATIONS` | With an endpoint map, makes one publication per endpoint by substituting the UDP endpoint. Failed members can be skipped if at least one publication succeeds. Without a map, creates one on ingressChannel. Exclusive is the default. |
| 1 | `AWAIT_PUBLICATION_CONNECTED` | Selects the first connected publication, resolves the egress port if ephemeral, and prepares SessionConnectRequest with the supplied credentials. |
| 2 | `SEND_MESSAGE` | Offers the prepared SessionConnectRequest or ChallengeResponse. |
| 3 | `POLL_RESPONSE` | Polls egress for the response that matches the current correlation id. |
| 4 | `CONCLUDE_CONNECT` | Builds the client around the chosen leader publication, egress subscription and session ids. Closes remaining follower publications. |
| 5 | `DONE` | Terminal. The client has been returned. |

`POLL_RESPONSE` rules:

| Message received | Action |
|---|---|
| `Challenge` | For the matching correlation id, copies the cluster session id, calls CredentialsSupplier.onChallenge, assigns a fresh correlation id, and returns to SEND_MESSAGE with template 8 (ChallengeResponse). |
| `SessionEvent` with EventCode `OK` | move to `CONCLUDE_CONNECT` |
| `SessionEvent` with EventCode `AUTHENTICATION_REJECTED` or `ERROR` | **throws an exception** |
| SessionEvent REDIRECT | Parses the updated endpoint map, keeps any publication already registered for the announced leader and closes the others. Creates a leader publication if required, then resumes AWAIT_PUBLICATION_CONNECTED. |

Wire EventCodes are OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3 and CLOSED 4. The connect loop does not act on CLOSED. ERROR throws ClusterException; AUTHENTICATION_REJECTED throws AuthenticationException. The overall connect deadline defaults to 5 s (`aeron.cluster.message.timeout`), while the server session inactivity timeout defaults to 10 s (`aeron.cluster.session.timeout`). [official: AeronCluster.java:1834–1863,2075–2147,2204–2309; ConsensusModule.java:666–672; cluster codecs XML @1.47.0]

### 1.6 Authentication (client side)

Authentication of client connections is supported but **disabled by default**. Configuring it requires a **`CredentialsSupplier`** in the client (`AeronCluster.java#L1642`) and an **`Authenticator`** in the Consensus Module (https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/security/Authenticator.java; the CM side is covered in the later Authentication page). [src: aeron-cluster/client]

Two levels:

1. **Credential check**: the encoded credentials in the `SessionConnectRequest`. AsyncConnect **automatically sets** them from the `CredentialsSupplier` (a Context setting). **Default supplier returns empty credentials.** The CM authenticates and accepts/rejects. **The default no-op Authenticator just marks the connection as authenticated without checking the credentials.**
2. **Challenge-response** exchange (https://en.wikipedia.org/wiki/Challenge%E2%80%93response_authentication): the CM's Authenticator can reply to the `SessionConnectRequest` with a **`Challenge`** message on the **Egress**. The client's AsyncConnect **automatically replies with a `ChallengeResponse`** containing an encoded response, also supplied by the `CredentialsSupplier`.

### 1.7 Client Ingress/Egress channel wiring (summary)

| Item | Detail |
|---|---|
| Egress Subscription | created **first**, by the client (CREATE_EGRESS_SUBSCRIPTION), on the client's egress channel (`aeron:udp?endpoint=<client host>:<port or 0>`) |
| Ingress publication(s) | One publication per configured UDP endpoint, or one on ingressChannel when no endpoint map is set. Exclusive by default. |
| Connect message | `SessionConnectRequest` (includes the client's egress channel + credentials) |
| Result of connect | `clusterSessionId`, `leadershipTermId`, `leaderMemberId` |
| Steady state | exactly one Ingress Publication (to the leader) + the Egress Subscription |
| Leadership change | new leader notifies client via Egress; client switches automatically (needs Egress polling) |
| Lost connection | client does **not** reconnect itself |

---

### 1.8 Client defaults

[official: AeronCluster.Configuration @1.47.0]

| prop | default |
|---|---|
| aeron.cluster.message.timeout | 5 s (connect deadline and message timeout) |
| aeron.cluster.ingress.endpoints | null |
| aeron.cluster.ingress.channel | null |
| aeron.cluster.ingress.stream.id | 101 |
| aeron.cluster.egress.channel | null |
| aeron.cluster.egress.stream.id | 102 |

The client header protocol version is 0.3.0. `sendKeepAlive()` offers the leadership term and cluster session ids. Poll egress for `NewLeaderEvent` to refresh the leader publication and term.

## 2. Files on Disk (Cluster Files)

**What this is.** Aeron Cluster uses Aeron Transport and Aeron Archive, which each create files, and Cluster adds a few of its own. The page diagram shows a typical Cluster Member. [src: aeron-cluster/cluster-files]

Diagram elements (from the figure): Clustered Service; Consensus Module; IPC streams `consensus-module` and `service` between them; Archive control streams `control-request` / `control-response`; Aeron Transport shared-memory files `cnc.dat`, `loss-report.dat`, and log buffers `consensus0-1`, `consensus0-2`, `consensus1-0`, `consensus2-0` (consensus streams to/from other members), `log`, `ingressA`, `ingressB`, `egressA`, `egressB` (client streams); Archive files: `log recording`, `snapshot1`, `snapshot2`, `archive.catalog`, `archive-mark.dat`; Consensus Module files `cluster-mark.dat`, `node-state.dat`, `recording.log`; Clustered Service file `cluster-mark-service-0.dat`.

### 2.1 Master file table

| File | Created by | Persistent? | Purpose |
|---|---|---|---|
| `cnc.dat` | Aeron Transport (Media Driver) | **transient** (deleted each Media Driver start) | command-and-control; also holds **all Counters** created by Transport, Archive and Cluster |
| `loss-report.dat` | Aeron Transport | transient | records any message loss |
| Publication and Image log buffers | Media Driver | transient | One log buffer per underlying publication or Image, allocated by registration or correlation id. Multiple buffers can share a stream id. |
| Log Recording (Segment files) | Archive | **persists across restarts** | the Raft Log: the single sequence of messages the cluster processes. Large recordings split into multiple **Segment files** so oldest parts can be archived/removed |
| Snapshot Recordings (e.g. `snapshot1`, `snapshot2`) | Archive | persists | one Recording per Consensus Module snapshot and **one per Clustered Service** per snapshot; a snapshot = set of Recordings at the same Log position |
| `archive.catalog` | Archive | persists | Archive catalog of Recordings (described in the Archive Files page, outside this chapter) |
| `archive-mark.dat` | Archive | persists | Archive mark file (see Archive Files page) |
| `cluster-mark.dat` | Consensus Module | mark file | blocks a second CM from opening the live mark-file path and holds cluster metadata and the distinct error log |
| `recording.log` | Consensus Module | persists | cluster's index into the Recordings it created in the Archive |
| `node-state.dat` | Consensus Module | persists | Node-local election state, including the persisted candidate term. |
| `cluster-mark-service-<serviceId>.dat` | Clustered Service | mark file | e.g. `cluster-mark-service-0.dat`; one per service (ids 0,1,2,...); same structure as `cluster-mark.dat` |

### 2.2 Aeron Transport files (grey boxes in the diagram)

- All the **grey boxes** in the diagram are files created by Aeron Transport. They are **shared memory files** that are **transient: deleted each time the Media Driver starts**.
- `cnc.dat` contains **all the Counters created by Aeron Transport, Archive and Cluster**.
- `loss-report.dat` records any message loss.
- The remaining files are **log buffers**, used for different streams of messages. [src: aeron-cluster/cluster-files]

### 2.3 Aeron Archive files

- Archive files are **regular files on disk that persist across cluster restarts**.
- Most important: the **Log Recording** = the Raft Log. Large Recordings end up split across multiple **Segment files** so a Recording may appear as multiple files on disk. The Log grows forever; splitting into Segment files provides a way of archiving and removing the oldest parts.
- If the user snapshots the cluster, snapshots are also stored in Recordings. With more than one Clustered Service, the Consensus Module and each Clustered Service write their snapshot to **their own Recording**, so each snapshot is a **set of Recordings at the same Log position**.
- Also: `archive.catalog` and `archive-mark.dat` (details in the Archive Files page).

### 2.4 Consensus Module directory (`clusterDir`)

The ConsensusModule Context sets `clusterDir` for `recording.log` and `node-state.dat`. The mark file uses the configured mark directory, which defaults to `clusterDir`. A separate directory leaves a `cluster-mark.lnk` in `clusterDir`. [official: ConsensusModule.java:1588–1591,1664–1675 @1.47.0]

1. `cluster-mark.dat` in the mark directory, linked from `clusterDir` when the two directories differ. The mark file records liveness, metadata and errors.
2. `recording.log` - the cluster's index into the Recordings it created in the Archive.
3. `node-state.dat` - node-specific election state kept independently of the shared snapshot contents.

#### 2.4.1 `cluster-mark.dat`

**Mark file bytes** [official: ClusterMarkFile.java, RecordingLog.java, NodeStateFile.java and their schemas @1.47.0].

- Constants: HEADER_LENGTH = 8*1024 (8192); ERROR_BUFFER_MIN_LENGTH = 1 MiB; file length = 8192 + errorBufferLength; FILENAME `cluster-mark.dat`; service files `cluster-mark-service-<serviceId>.dat`; link files `.lnk` (`cluster-mark.lnk`, `cluster-mark-service-<id>.lnk`) used with `aeron.cluster.mark.file.dir`; MAJOR.MINOR.PATCH = 0.3.0 (SEMANTIC_VERSION, written as ready signal; -1 = failed start). CM error buffer prop `aeron.cluster.error.buffer.length` default 1 MiB; service `aeron.cluster.service.error.buffer.length` default 1 MiB. Dir default `aeron.cluster.dir` = "aeron-cluster".
- Layout: bytes 0..7 SBE message header (blockLength u16, templateId u16=200, schemaId u16=110, version u16), little endian. Body (blockLength 128; offsets absolute = 8 + field offset, DERIVED from consecutive SBE packing):

| abs off | field | type |
|---|---|---|
| 8 | version (ready signal, semantic version int; written last by signalReady) | int32 |
| 12 | componentType: UNKNOWN 0, CONSENSUS_MODULE 1, CONTAINER 2, BACKUP 3, STANDBY 4 (since v1) | int32 |
| 16 | activityTimestamp (ms epoch, ordered-updated heartbeat) | int64 |
| 24 | startTimestamp | int64 |
| 32 | pid | int64 |
| 40 | candidateTermId (volatile) | int64 |
| 48 | archiveStreamId | int32 |
| 52 | serviceStreamId | int32 |
| 56 | consensusModuleStreamId | int32 |
| 60 | ingressStreamId | int32 |
| 64 | memberId | int32 |
| 68 | serviceId | int32 |
| 72 | headerLength | int32 (=8192) |
| 76 | errorBufferLength | int32 |
| 80 | clusterId | int32 |
| 136 | var data (each = uint32 length + ASCII): aeronDirectory, controlChannel, ingressChannel, serviceName, authenticator, servicesClusterDir (since v1) | |
  Error log (DistinctErrorLog) starts at offset headerLength (8192), length errorBufferLength. Schema id 110, version 2, semanticVersion 5.4. Files written by older code (no SBE header) detected by checking both template id 200 and schema id 110 -> headerOffset 0.
- ClusterTool reads memberId, serviceStreamId, consensusModuleStreamId, aeronDirectory, controlChannel (ClusterMarkFile.loadControlProperties).

A mark file for the Consensus Module with **two sections**:

| Section | Content |
|---|---|
| **Section 1 - header / cluster info** | includes the **'mark' activity timestamp**; the **control channel**, the **Consensus Module stream id** and the **Service stream id** - these identify the **IPC channels between the Consensus Module and Clustered Service** and are **read by ClusterTool** so it can also connect to the Consensus Module. Full contents are defined by **`MarkFileHeader`** in `aeron-cluster-mark-codecs.xml` (https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/resources/cluster/aeron-cluster-mark-codecs.xml#L34) |
| **Section 2 - error log** | a buffer wrapped with a **`DistinctErrorLog`** (https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/errors/DistinctErrorLog.java) - the same type used in Aeron Transport's `cnc.dat`. Any errors that occur within Aeron Cluster are recorded there |

A live mark file blocks a second CM from opening the same file. Configure distinct cluster directories and mark paths for independent instances.

#### 2.4.2 `recording.log`

**RecordingLog bytes** [official: ClusterMarkFile.java, RecordingLog.java, NodeStateFile.java and their schemas @1.47.0].

Little-endian, entries appended, each 64-byte aligned (RECORD_ALIGNMENT=64), MAX_ENTRY_LENGTH 4096:

| off | size | field |
|---|---|---|
| 0 | 8 | recordingId |
| 8 | 8 | leadershipTermId |
| 16 | 8 | termBaseLogPosition |
| 24 | 8 | logPosition (NULL_POSITION -1 until committed) |
| 32 | 8 | timestamp (cluster clock time unit, not necessarily ms) |
| 40 | 4 | serviceId (-1 = CM / term; ConsensusModule.Configuration.SERVICE_ID) |
| 44 | 4 | entryType; bit 31 (ENTRY_TYPE_INVALID_FLAG = 1<<31) = invalid; whole value -1 = removed entry |
| 48 | 4+n | archiveEndpoint (int length + ASCII), ONLY for STANDBY_SNAPSHOT |
Types: TERM 0, SNAPSHOT 1, STANDBY_SNAPSHOT 2. Entry length = 64 for TERM/SNAPSHOT; align(48+4+len, 64) for standby. Max endpoint len = 4096-48-4.

The Consensus Module stores the Log and any snapshots as Recordings in the Archive. The Archive has a catalog of Recordings but **doesn't know what's in each of them** - that is what `recording.log` is for. The CM uses it to:

- track which Recording is the **Log Recording** and **where each leadership term starts and ends** within it;
- keep a list of **all snapshot Recordings**, used to **find the latest snapshot**.

For each leadership term and snapshot the CM adds an **Entry** with fields such as recordingId, leadershipTermId, termBaseLogPosition (start position) and current logPosition. The file format is described by the **`RecordingLog`** class (https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/RecordingLog.java), which is used to read/update the file. [src: aeron-cluster/cluster-files]

Entry fields (as printed by `ClusterTool recording-log`):

| Field | Meaning (from the page's worked example) |
|---|---|
| `recordingId` | Archive recordingId. **All leadership terms of the Log share the same recordingId** (row 4 reuses id 0). Snapshots have their own recordings |
| `leadershipTermId` | the leadership term; for a SNAPSHOT row it is the term in which the snapshot was taken |
| `termBaseLogPosition` | start position of the leadership term in the Log |
| `logPosition` | end position of the term (or the position the snapshot was taken at). **Left unset (-1 in the example) while the leadership term is active.** When the next term starts, the previous term's logPosition is filled in |
| `timestamp` | Cluster-clock time (milliseconds with the default clock). |
| `serviceId` | **`-1` = null value** (Consensus Module snapshot, or a TERM entry that is not service-specific); `0`, `1`, ... = Clustered Service id |
| `type` | TERM 0, SNAPSHOT 1, STANDBY_SNAPSHOT 2. |
| `isValid` | boolean |
| `entryIndex` | index of the entry in the file |

**Worked example** - scenario: start a 3-node cluster with 2 clients, take a snapshot, kill the leader, wait for a new leader, restart the old leader, take another snapshot. Output of `ClusterTool recording-log` on one member (each member should have the same Recordings), reformatted:

```
Entry{recordingId=0, leadershipTermId=0, termBaseLogPosition=0, logPosition=1504, timestamp=1745823206184, serviceId=-1, type=TERM, isValid=true, entryIndex=0}
Entry{recordingId=1, leadershipTermId=0, termBaseLogPosition=0, logPosition=1408, timestamp=1745823209763, serviceId=0, type=SNAPSHOT, isValid=true, entryIndex=1}
Entry{recordingId=2, leadershipTermId=0, termBaseLogPosition=0, logPosition=1408, timestamp=1745823209763, serviceId=-1, type=SNAPSHOT, isValid=true, entryIndex=2}
Entry{recordingId=0, leadershipTermId=1, termBaseLogPosition=1504, logPosition=-1, timestamp=1745823221315, serviceId=-1, type=TERM, isValid=true, entryIndex=3}
Entry{recordingId=3, leadershipTermId=1, termBaseLogPosition=1504, logPosition=4960, timestamp=1745823230353, serviceId=0, type=SNAPSHOT, isValid=true, entryIndex=4}
Entry{recordingId=4, leadershipTermId=1, termBaseLogPosition=1504, logPosition=4960, timestamp=1745823230353, serviceId=-1, type=SNAPSHOT, isValid=true, entryIndex=5}
```

| recordingId | leadershipTermId | termBaseLogPosition | logPosition | timestamp | serviceId | type | isValid | entryIndex |
|---|---|---|---|---|---|---|---|---|
| 0 | 0 | 0 | 1504 | 1745823206184 | -1 | TERM | true | 0 |
| 1 | 0 | 0 | 1408 | 1745823209763 | 0 | SNAPSHOT | true | 1 |
| 2 | 0 | 0 | 1408 | 1745823209763 | -1 | SNAPSHOT | true | 2 |
| 0 | 1 | 1504 | -1 | 1745823221315 | -1 | TERM | true | 3 |
| 3 | 1 | 1504 | 4960 | 1745823230353 | 0 | SNAPSHOT | true | 4 |
| 4 | 1 | 1504 | 4960 | 1745823230353 | -1 | SNAPSHOT | true | 5 |

Row-by-row [src: aeron-cluster/cluster-files]:

1. Row 0: leadership term 0 in the Log Recording (recordingId 0). Starts at log position 0, ends at 1504. Not for a specific service so serviceId is the null value -1.
2. Row 1: added when the first snapshot was taken - the **Clustered Service** snapshot, taken at log position **1408**, within leadership term 0; service id 0. With more than one Clustered Service there would be a separate Recording and a row for each.
3. Row 2: the **Consensus Module** snapshot, taken at the same time (serviceId null = -1), in its own Recording (recordingId 2).
4. Row 3: added when the leader was killed and the remaining followers elected a new leader in **leadership term 1**. **Same recordingId (0) as row 0** - all leadership terms of the Log are in the same Recording. termBaseLogPosition = 1504. logPosition **unset** while term active. When the next term starts the previous term's logPosition is filled in - **so logPosition in the first row was set to 1504 when row 4 (entryIndex 3) was added**.
5. Rows 4 and 5: the second snapshot, taken at log position **4960** (service 0 -> recordingId 3; CM -> recordingId 4).

Note (DERIVED): the first TERM entry ends at 1504 whereas the snapshot was at 1408 - a snapshot position can be before the end of the term in which it was taken; the snapshot's `termBaseLogPosition` is the term's base (0), not its own position.

In the normal snapshot write path, the agent appends service entries in descending service-id order and appends the CM entry (service id −1) last. [official: ConsensusModuleAgent.java:3342–3355 @1.47.0]

#### 2.4.3 `node-state.dat`

**Node state bytes** [official: ClusterMarkFile.java, RecordingLog.java, NodeStateFile.java and their schemas @1.47.0].

- File name `node-state.dat`, created 1 MiB (1<<20) mapped. Everything 8-byte aligned.
- Offset 0: NodeStateHeader (block 8): version int32 (= ClusterMarkFile.SEMANTIC_VERSION), padding int32. NO leading SBE message header for the file header.
- Then entries each with a 16-byte message header (blockLength u16, templateId u16, schemaId u16, version u16, frameLength int32, padding int32) then body; next entry at align(frameLength, 8).
- Entry 1 @8: CandidateTerm template 301: candidateTermId int64 @24 (volatile, 8-aligned), timestamp int64 @32, logPosition int64 @40; frameLength=16+24=40. Initial values all -1 (NULL_VALUE).
- Footer @48: nodeStateFooter template 304 (header only, frameLength 16).
- Schema also defines ClusterMembers template 303 (leadershipTermId int64, memberId int32, highMemberId int32, var ASCII clusterMembers) but NodeStateFile at 1.47.0 and master does not write it.
- Update: updateCandidateTermId writes logPosition, timestamp, then candidateTermId volatile; proposeMaxCandidateTermId only raises. Sync (`force()`) when fileSyncLevel > 0.

NodeStateFile holds local persistent election state. Its candidateTermId is the maximum candidate term the member has recorded, used to reject stale ballots. [official: NodeStateFile.java; Election.java:332–365 @1.47.0]

### 2.5 Clustered Service directory

The service Context’s `markFileDir` defaults to its `clusterDir`. When they differ, the service creates a mark-file link in `clusterDir`. The tutorial gives the CM and service the same cluster directory, and their contexts can use separate directories.

`cluster-mark-service-0.dat`: mark file for the first Clustered Service, where `0` is the **service id**. With more than one service there is a mark file each (**service ids 0, 1, 2, etc.**). **Same structure as `cluster-mark.dat`** (header incl. channel/stream ids, then DistinctErrorLog). [src: aeron-cluster/cluster-files]

---

## 3. Counters

### Stable type ids and enum values

[official: AeronCounters.java; ClusterCounters.java; ClusterControl.java; ConsensusModule.java; Cluster.java; ElectionState.java @1.47.0]

Many cluster counters start their key with i32 clusterId, followed by i32 serviceId for service-specific counters. RecoveryState (type 204) has three i64 fields for term, log position, and timestamp, then clusterId at byte 24, service count, and snapshot ids. Read each counter by its type-specific key layout. [official: ClusterCounters.java; RecoveryState.java:74–94,111–149 @1.47.0]

| type id | constant | label (base name) |
|---|---|---|
| 200 | CLUSTER_CONSENSUS_MODULE_STATE | Consensus Module state |
| 201 | CLUSTER_NODE_ROLE | Cluster node role |
| 202 | CLUSTER_CONTROL_TOGGLE | Cluster control toggle |
| 203 | CLUSTER_COMMIT_POSITION | Cluster commit-pos: (colon is real, in source) |
| 204 | CLUSTER_RECOVERY_STATE | Cluster recovery: leadershipTermId=... (RecoveryState.NAME) |
| 205 | CLUSTER_SNAPSHOT_COUNTER | Cluster snapshot count |
| 207 | CLUSTER_ELECTION_STATE | Cluster election state |
| 208 | CLUSTER_BACKUP_STATE | ClusterBackup State |
| 209 | CLUSTER_BACKUP_LIVE_LOG_POSITION | ClusterBackup live log position |
| 210 | CLUSTER_BACKUP_QUERY_DEADLINE | ClusterBackup next query deadline in ms |
| 211 | CLUSTER_BACKUP_ERROR_COUNT | ClusterBackup errors |
| 212 | CLUSTER_CONSENSUS_MODULE_ERROR_COUNT | Cluster Errors |
| 213 | CLUSTER_CLIENT_TIMEOUT_COUNT | Cluster timed out client count |
| 214 | CLUSTER_INVALID_REQUEST_COUNT | Cluster invalid request count |
| 215 | CLUSTER_CLUSTERED_SERVICE_ERROR_COUNT | Cluster Container Errors (key clusterId+serviceId) |
| 216 | CLUSTER_MAX_CYCLE_TIME | Cluster max cycle time in ns |
| 217 | CLUSTER_CYCLE_TIME_THRESHOLD_EXCEEDED | Cluster work cycle time exceeded count: threshold=...ns |
| 218 | CLUSTER_CLUSTERED_SERVICE_MAX_CYCLE_TIME | Cluster container max cycle time in ns |
| 219 | CLUSTER_CLUSTERED_SERVICE_CYCLE_TIME_THRESHOLD_EXCEEDED | Cluster container work cycle time exceeded count |
| 220-223, 227, 228, 231 | CLUSTER_STANDBY_{STATE, ERROR_COUNT, HEARTBEAT_RESPONSE_COUNT, CONTROL_TOGGLE, MAX_CYCLE_TIME, CYCLE_TIME_THRESHOLD_EXCEEDED, SOURCE_MEMBER_ID} | standby (Cluster Standby) counters |
| 224-226, 229, 230 | TRANSITION_MODULE_{STATE, CONTROL_TOGGLE, ERROR_COUNT, MAX_CYCLE_TIME, CYCLE_TIME_THRESHOLD_EXCEEDED} | transition module |
| 232 | CLUSTER_STANDBY_SNAPSHOT_COUNTER | Cluster standby snapshots received |
| 233 | NODE_CONTROL_TOGGLE | Node control toggle |
| 234 | CLUSTER_TOTAL_MAX_SNAPSHOT_DURATION | Total max snapshot duration in ns |
| 235 | CLUSTER_TOTAL_SNAPSHOT_DURATION_THRESHOLD_EXCEEDED | Total max snapshot duration exceeded count: threshold=...ns |
| 236 | CLUSTERED_SERVICE_MAX_SNAPSHOT_DURATION | Clustered service max snapshot duration in ns |
| 237 | CLUSTERED_SERVICE_SNAPSHOT_DURATION_THRESHOLD_EXCEEDED | Clustered service max snapshot duration exceeded count |
| 238 | CLUSTER_ELECTION_COUNT | Cluster election count |
| 239 | CLUSTER_LEADERSHIP_TERM_ID | Cluster leadership term id |
| 240 | CLUSTER_BACKUP_SNAPSHOT_RETRIEVE_COUNT | (backup) |

The cluster toggle moves from NEUTRAL into an action; SUSPEND can also transition directly to RESUME. Codes are INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7. The SBE ClusterAction is SUSPEND 0, RESUME 1, SNAPSHOT 2. The CM state codes are INIT 0, ACTIVE 1, SUSPENDED 2, SNAPSHOT 3, QUITTING 4, TERMINATING 5 and CLOSED 6. Cluster roles are FOLLOWER 0, CANDIDATE 1 and LEADER 2. See chapter 07 for the full election-state table.

**What this is.** Cluster-related Counters live in the Media Driver's `cnc.dat` (together with Transport and Archive counters) and are read by tools such as `AeronStat` and `ClusterTool`. Creation is split between the Consensus Module and the Clustered Service. [src: aeron-cluster/counters]

Counter-name suffix pattern (from the sample): names carry `clusterId=<n>` (and `serviceId=<n>` for container counters); first counter in each group also carries `version=1.47.0 commit=4374d82ead+guilty` (the sample build). The page's tables show only the base names. Archive counters carry `archiveId=<n>`.

The sample below shows allocation ids from one driver process. A stable lookup uses the counter type id and the metadata key, including cluster id and, where relevant, service id. Sample values are a single observation.

### 3.1 Consensus Module counters

Unless stated otherwise, created in **`ConsensusModule.Context.conclude()`**. [src: aeron-cluster/counters]

| Counter name (base) | Sample id (leader, 1.47.0) | Sample value | Description |
|---|---|---|---|
| Cluster Errors | 55 | 0 | (no description on page). Sample label: `Cluster Errors - clusterId=0 version=1.47.0 commit=4374d82ead+guilty`. Count of errors recorded in the error log (DERIVED from name) |
| Consensus Module state | 56 | 1 | ACTIVE (ConsensusModule.State). |
| Cluster election state | 57 | 17 | CLOSED, a completed election. |
| Cluster election count | 58 | 1 | (no description) |
| Cluster leadership term id | 59 | 0 | **The current leadership term that the member is in.** Updated: in `LEADER_INIT`; when replaying a `NewLeadershipTermEvent`; on Election complete (for followers); and after loading a snapshot |
| Cluster node role | 60 | 2 | LEADER (Cluster.Role). |
| Cluster commit-pos | 61 | 1,408 | **The Raft Commit position, pointing to the end of the last committed message.** Sample label `Cluster commit-pos: - clusterId=0` (note the stray colon in the sample name). 1,408 equals the position of the snapshot in the example log (DERIVED coincidence) |
| Cluster control toggle | 62 | 1 | **Set by `ClusterTool` to toggle the cluster into a different state, such as SUSPEND, RESUME or SNAPSHOT (this is how snapshots are triggered).** States defined in `ToggleState` (https://github.com/aeron-io/aeron/blob/1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/ClusterControl.java#L43) |
| Node control toggle | 63 | 1 | Open-source NodeControl type id 233. Its standby-snapshot replication action is local to the node. |
| Cluster snapshot count | 64 | 0 | (no description) |
| Cluster timed out client count | 65 | 0 | (no description). Count of client sessions timed out by the CM (DERIVED from name; relates to keepalive in section 1) |
| Cluster standby snapshots received (if enabled) | - (absent in sample) | - | (no description). Only created if standby snapshots are enabled; not present in the AeronStat sample |
| Cluster max cycle time in ns | 66 | 31,000,000 | Updated by the **DutyCycleStallTracker** |
| Cluster work cycle time exceeded count: threshold=...ns | 67 | 0 | Updated by the DutyCycleStallTracker. Sample label: `threshold=1000000000ns` (1 s) |
| Total max snapshot duration in ns | 68 | 0 | (no description) |
| Total max snapshot duration exceeded count: threshold=...ns | 69 | 0 | (no description). Sample threshold 1000000000ns (1 s) |
| Cluster recovery: leadershipTermId=... | (temporary; not in sample) | - | **Temporary `RecoveryState` Counter created in `ConsensusModuleAgent.onStart()` to pass recovery data to the Clustered Service(s).** Class: https://github.com/aeron-io/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/service/RecoveryState.java |

Notes:
- The sample was taken on a node already past start-up, hence no `Cluster recovery` counter.
- Counter ids 55-69 in the sample are **creation-order allocations in this particular run** and are not fixed constants; use the **name** to look up a counter. (DERIVED)
- The `Cluster election state` counter sample value 17 and the `Consensus Module state` value 1 are given as numbers only; the page does not tabulate their enums.

### 3.2 Clustered Service counters

Created in **`ClusteredServiceContainer.Context.conclude()`**. [src: aeron-cluster/counters]

| Counter name (base) | Sample id | Sample value | Description |
|---|---|---|---|
| Cluster Container Errors - clusterId=... serviceId=... | 75 | 0 | (no description). Sample: `Cluster Container Errors - clusterId=0 serviceId=0 version=1.47.0 commit=4374d82ead+guilty` |
| Cluster container max cycle time in ns | 76 | 25,232,833 | Updated by the DutyCycleStallTracker |
| Cluster container work cycle time exceeded count: threshold=...ns | 77 | 0 | Updated by the DutyCycleStallTracker; sample threshold=1000000000ns |
| Clustered service max snapshot duration in ns | 78 | 0 | (no description) |
| Clustered service max snapshot duration exceeded count: threshold=...ns | 79 | 0 | (no description). Sample label `threshold=1000000000 - clusterId=0 serviceId=0` (**no "ns" suffix** in the sample for this one) |

### 3.3 Archive Append Position counter

An important counter for Cluster is the **AppendPosition** counter. It is **created by the Archive** and is the **RecordingPosition `rec-pos`** counter. In the sample: `127: 1,408 - rec-pos: 0 -1167600070 100 aeron:udp?tags=67|session-id=-1167600070|alias=log - archiveId=1` (fields after `rec-pos:` = recordingId 0, sessionId -1167600070, streamId 100, channel). The Cluster follower sends its AppendPosition (this counter's value) to the leader. [src: aeron-cluster/counters]

### 3.4 Tool: AeronStat

`AeronStat` prints allocated Transport, Archive and Cluster counters in counter slot order. Freed slots can be reused, so slot order does not preserve allocation chronology. [official: AeronStat.java:210; Agrona CountersReader and CountersManager]

```
ADD_OPENS="--add-opens java.base/jdk.internal.misc=ALL-UNNAMED --add-opens java.base/java.util.zip=ALL-UNNAMED"
java -cp aeron-all/build/libs/aeron-all-*.jar -Daeron.dir=/Volumes/DevShm/node-0-driver ${ADD_OPENS} io.aeron.samples.AeronStat watch=false
```

Header of the sample: `08:47:38 - Aeron Stat (CnC v0.2.0), pid 89674, heartbeat age 801ms`.

The sample is for a **leader**. You can tell because counters **120 to 126** are Publication and Sender counters for the **Log streamId 100**, and **counters 126 and 127 are for the Archive receiving the Log** (the page's wording; note the actual list shows 120 = fc-receivers, 121-125 = pub-pos/pub-lmt/snd-pos/snd-lmt/snd-bpe, 126 = spy sub-pos, 127 = rec-pos; the page's ranges are approximate). A todo on the page says the sample still needs annotating and checking that the tables above are complete.

### 3.5 Full AeronStat sample (leader, Aeron 1.47.0, commit 4374d82ead+guilty)

Counters 90-94 are **absent from the page's sample** (it jumps from 89 to 95). Long channel URIs are abbreviated with `...`.

**Transport counters (ids 0-39)** (names exactly as printed; values from the sample):

| id | value | name |
|---|---|---|
| 0 | 11,008 | Bytes sent |
| 1 | 8,064 | Bytes received |
| 2 | 0 | Failed offers to ReceiverProxy |
| 3 | 0 | Failed offers to SenderProxy |
| 4 | 0 | Failed offers to DriverConductorProxy |
| 5 | 0 | NAKs sent |
| 6 | 0 | NAKs received |
| 7 | 60 | Status Messages sent |
| 8 | 92 | Status Messages received |
| 9 | 99 | Heartbeats sent |
| 10 | 72 | Heartbeats received |
| 11 | 0 | Retransmits sent |
| 12 | 0 | Flow control under runs |
| 13 | 0 | Flow control over runs |
| 14 | 0 | Invalid packets |
| 15 | 0 | Errors: version=1.47.0 commit=4374d82ead+guilty |
| 16 | 0 | Short sends |
| 17 | 0 | Failed attempts to free log buffers |
| 18 | 0 | Sender flow control limits, i.e. back-pressure events |
| 19 | 0 | Unblocked Publications |
| 20 | 0 | Unblocked Control Commands |
| 21 | 0 | Possible TTL Asymmetry |
| 22 | 0 | ControllableIdleStrategy status |
| 23 | 0 | Loss gap fills |
| 24 | 0 | Client liveness timeouts |
| 25 | 0 | Resolution changes: driverName=null |
| 26 | 7,938,583 | Conductor max cycle time doing its work in ns: SHARED |
| 27 | 0 | Conductor work cycle exceeded threshold count: threshold=1000000000ns SHARED |
| 28 | 7,834,250 | Sender max cycle time doing its work in ns: SHARED |
| 29 | 0 | Sender work cycle exceeded threshold count: threshold=1000000000ns SHARED |
| 30 | 7,835,000 | Receiver max cycle time doing its work in ns: SHARED |
| 31 | 0 | Receiver work cycle exceeded threshold count: threshold=1000000000ns SHARED |
| 32 | 2,310,416 | NameResolver max time in ns |
| 33 | 0 | NameResolver exceeded threshold count |
| 34 | 77,568 | Aeron software: version=1.47.0 commit=4374d82ead+guilty |
| 35 | 30,334,976 | Bytes currently mapped |
| 36 | 0 | Retransmitted bytes |
| 37 | 0 | Retransmit Pool Overflow count |
| 38 | 0 | Error Frames received |
| 39 | 0 | Error Frames sent |

(`SHARED` in names = the driver ran in SHARED threading mode, DERIVED.)

**Archive counters (ids 40-53)**:

| id | value | name |
|---|---|---|
| 40 | 1,750,492,058,149 | client-heartbeat: id=1 name=archive version=1.47.0 commit=4374d82ead+guilty (value = epoch-ms heartbeat timestamp, DERIVED) |
| 41 | 6,532,875 | archive-conductor max cycle time in ns: SHARED - archiveId=1 |
| 42 | 0 | archive-conductor work cycle time exceeded count: threshold=1000000000ns SHARED - archiveId=1 |
| 43 | 1 | Archive Control Sessions - archiveId=1 |
| 44 | 1 | Archive Recording Sessions - archiveId=1 |
| 45 | 0 | Archive Replay Sessions - archiveId=1 |
| 46 | 39,584 | archive-recorder max write time in ns - archiveId=1 |
| 47 | 1,408 | archive-recorder total write bytes - archiveId=1 |
| 48 | 280,500 | archive-recorder total write time in ns - archiveId=1 |
| 49 | 0 | archive-replayer max read time in ns - archiveId=1 |
| 50 | 0 | archive-replayer total read bytes - archiveId=1 |
| 51 | 0 | archive-replayer total read time in ns - archiveId=1 |
| 52 | 1 | rcv-channel: aeron:udp?term-length=65536\|sparse=true\|endpoint=localhost:9001 127.0.0.1:9001 (Archive control UDP channel, port 9001) |
| 53 | 1 | rcv-local-sockaddr: 52 127.0.0.1:9001 |

**Consensus Module (ids 54-74)**:

| id | value | name |
|---|---|---|
| 54 | 1,750,492,058,193 | client-heartbeat: id=17 name=consensus-module-0-0 version=1.47.0 commit=4374d82ead+guilty |
| 55 | 0 | Cluster Errors - clusterId=0 version=1.47.0 commit=4374d82ead+guilty |
| 56 | 1 | Consensus Module state - clusterId=0 |
| 57 | 17 | Cluster election state - clusterId=0 |
| 58 | 1 | Cluster election count - clusterId=0 |
| 59 | 0 | Cluster leadership term id - clusterId=0 |
| 60 | 2 | Cluster node role - clusterId=0 |
| 61 | 1,408 | Cluster commit-pos: - clusterId=0 |
| 62 | 1 | Cluster control toggle - clusterId=0 |
| 63 | 1 | Node control toggle - clusterId=0 |
| 64 | 0 | Cluster snapshot count - clusterId=0 |
| 65 | 0 | Cluster timed out client count - clusterId=0 |
| 66 | 31,000,000 | Cluster max cycle time in ns - clusterId=0 |
| 67 | 0 | Cluster work cycle time exceeded count: threshold=1000000000ns - clusterId=0 |
| 68 | 0 | Total max snapshot duration in ns - clusterId=0 |
| 69 | 0 | Total max snapshot duration exceeded count: threshold=1000000000ns - clusterId=0 |
| 70 | 1 | rcv-channel: aeron:udp?endpoint=localhost:9003\|term-length=64k 127.0.0.1:9003 (Consensus endpoint of member 0) |
| 71 | 1 | rcv-local-sockaddr: 70 127.0.0.1:9003 |
| 72 | 160 | pub-pos (sampled): 35 -1167600074 104 aeron:ipc?term-length=128k |
| 73 | 65,536 | pub-lmt: 35 -1167600074 104 aeron:ipc?term-length=128k |
| 74 | 1,750,492,058,301 | client-heartbeat: id=37 name=clustered-service-0-0 version=1.47.0 commit=4374d82ead+guilty |

**Clustered Service (ids 75-79)**: see 3.2 table (75 errors 0; 76 max cycle 25,232,833; 77 exceeded 0; 78 max snapshot duration 0; 79 exceeded 0).

**IPC (ids 80-89), then 95+**:

| id | value | name |
|---|---|---|
| 80 | 512 | pub-pos (sampled): 43 1581412165 10 aeron:ipc?session-id=1581412165\|term-length=64k\|sparse=true\|mtu=1408\|alias=cm-archive-ctrl-req-cluster-0 |
| 81 | 32,768 | pub-lmt: 43 1581412165 10 (same channel, alias=cm-archive-ctrl-req-cluster-0) |
| 82 | 512 | sub-pos: 16 1581412165 10 aeron:ipc?term-length=64k @0 |
| 83 | 192 | pub-pos (sampled): 44 -1167600073 105 aeron:ipc?term-length=128k |
| 84 | 65,536 | pub-lmt: 44 -1167600073 105 aeron:ipc?term-length=128k |
| 85 | 192 | sub-pos: 34 -1167600073 105 aeron:ipc?term-length=128k @0 |
| 86 | 160 | sub-pos: 46 -1167600074 104 aeron:ipc?term-length=128k @0 |
| 87 | 960 | pub-pos (sampled): 49 1581412165 20 aeron:ipc?mtu=1408\|term-length=65536\|session-id=1581412165\|alias=cm-archive-ctrl-resp-cluster-0\|sparse=true |
| 88 | 32,768 | pub-lmt: 49 1581412165 20 (same, alias=cm-archive-ctrl-resp-cluster-0) |
| 89 | 960 | sub-pos: 36 1581412165 20 aeron:ipc?session-id=1581412165\|term-length=64k\|sparse=true\|mtu=1408\|alias=cm-archive-ctrl-resp-cluster-0 @0 |
| 90-94 | - | **not shown in the source sample** |
| 95 | 672 | sub-pos: 76 -2066571664 101 aeron:udp?endpoint=localhost:9002\|term-length=64k @0 |
| 96 | 672 | rcv-hwm: 77 -2066571664 101 aeron:udp?endpoint=localhost:9002\|term-length=64k |
| 97 | 1 | snd-channel: aeron:udp?endpoint=localhost:9103\|term-length=64k 127.0.0.1:59392 (consensus to member 1) |
| 98 | 1 | snd-local-sockaddr: 97 127.0.0.1:59392 |
| 99 | 2,592 | pub-pos (sampled): 61 -1167600072 108 aeron:udp?endpoint=localhost:9103\|term-length=64k |
| 100 | 35,360 | pub-lmt: 61 -1167600072 108 (same) |
| 101 | 2,592 | snd-pos: 61 -1167600072 108 (same) |
| 102 | 32,768 | snd-lmt: 61 -1167600072 108 (same) |
| 103 | 0 | snd-bpe: 61 -1167600072 108 (same) |
| 104 | 2,080 | sub-pos: 33 659118749 108 aeron:udp?endpoint=localhost:9003\|term-length=64k @0 |
| 105 | 2,080 | rcv-hwm: 63 659118749 108 (same) |
| 106 | 2,080 | rcv-pos: 63 659118749 108 (same) |
| 107 | 2,080 | sub-pos: 33 -1307509005 108 aeron:udp?endpoint=localhost:9003\|term-length=64k @0 |
| 108 | 2,080 | rcv-hwm: 64 -1307509005 108 (same) |
| 109 | 2,080 | rcv-pos: 64 -1307509005 108 (same) |
| 110 | 1 | snd-channel: aeron:udp?endpoint=localhost:9203\|term-length=64k 127.0.0.1:60072 (consensus to member 2) |
| 111 | 1 | snd-local-sockaddr: 110 127.0.0.1:60072 |
| 112 | 2,592 | pub-pos (sampled): 62 -1167600071 108 aeron:udp?endpoint=localhost:9203\|term-length=64k |
| 113 | 35,360 | pub-lmt: 62 -1167600071 108 (same) |
| 114 | 2,592 | snd-pos: 62 -1167600071 108 (same) |
| 115 | 32,768 | snd-lmt: 62 -1167600071 108 (same) |
| 116 | 0 | snd-bpe: 62 -1167600071 108 (same) |
| 117 | 1 | snd-channel: aeron:udp?term-id=0\|term-length=2m\|tags=67,66\|term-offset=0\|control-mode=manual\|ssc=false\|init-term-id=0\|alias=log 0.0.0.0:58020 (the Log publication, MDC manual control mode) |
| 118 | 1 | snd-local-sockaddr: 117 0.0.0.0:58020 |
| 119 | 2 | mdc-num-dest: (Log channel as above) - 2 destinations (the two followers) |
| 120 | 2 | fc-receivers: 68 -1167600070 100 (Log channel) - 2 flow-control receivers |
| 121 | 1,408 | pub-pos (sampled): 68 -1167600070 100 (Log channel) |
| 122 | 1,049,984 | pub-lmt: 68 -1167600070 100 (Log channel) |
| 123 | 1,408 | snd-pos: 68 -1167600070 100 (Log channel) |
| 124 | 131,072 | snd-lmt: 68 -1167600070 100 (Log channel) |
| 125 | 0 | snd-bpe: 68 -1167600070 100 (Log channel) |
| 126 | 1,408 | sub-pos: 72 -1167600070 100 aeron-spy:aeron:udp?tags=67\|session-id=-1167600070\|alias=log @0 (spy subscription by the Archive) |
| 127 | 1,408 | rec-pos: 0 -1167600070 100 aeron:udp?tags=67\|session-id=-1167600070\|alias=log - archiveId=1 (the AppendPosition counter) |
| 128 | 1,408 | sub-pos: 74 -1167600070 100 aeron-spy:aeron:udp?tags=67\|session-id=-1167600070\|alias=log-sc-0 @0 (spy by Clustered Service 0) |
| 129 | 1 | rcv-channel: aeron:udp?endpoint=localhost:9002\|term-length=64k 127.0.0.1:9002 (Ingress, member 0) |
| 130 | 1 | rcv-local-sockaddr: 129 127.0.0.1:9002 |
| 131 | 672 | rcv-pos: 77 -2066571664 101 aeron:udp?endpoint=localhost:9002\|term-length=64k |
| 132 | 1 | snd-channel: aeron:udp?endpoint=localhost:50779 127.0.0.1:65441 (Egress to client 1) |
| 133 | 1 | snd-local-sockaddr: 132 127.0.0.1:65441 |
| 134 | 576 | pub-pos (sampled): 78 -1167600069 102 aeron:udp?endpoint=localhost:50779 |
| 135 | 524,864 | pub-lmt: 78 -1167600069 102 (same) |
| 136 | 576 | snd-pos: 78 -1167600069 102 (same) |
| 137 | 131,072 | snd-lmt: 78 -1167600069 102 (same) |
| 138 | 0 | snd-bpe: 78 -1167600069 102 (same) |
| 139 | 768 | sub-pos: 76 1927135809 101 aeron:udp?endpoint=localhost:9002\|term-length=64k @0 |
| 140 | 768 | rcv-hwm: 79 1927135809 101 (same) |
| 141 | 768 | rcv-pos: 79 1927135809 101 (same) |
| 142 | 1 | snd-channel: aeron:udp?endpoint=localhost:55122 127.0.0.1:63602 (Egress to client 2) |
| 143 | 1 | snd-local-sockaddr: 142 127.0.0.1:63602 |
| 144 | 672 | pub-pos (sampled): 81 -1167600067 102 aeron:udp?endpoint=localhost:55122 |
| 145 | 524,960 | pub-lmt: 81 -1167600067 102 (same) |
| 146 | 672 | snd-pos: 81 -1167600067 102 (same) |
| 147 | 131,072 | snd-lmt: 81 -1167600067 102 (same) |
| 148 | 0 | snd-bpe: 81 -1167600067 102 (same) |

Annotation of the stream ids seen in the sample (DERIVED from the channel/streamId columns, the page does not name them): stream 100 = Log; 101 = Ingress (to the CM, `localhost:9002`); 102 = Egress (to clients, ephemeral endpoints); 104/105 = IPC streams between CM and service (`aeron:ipc?term-length=128k`); 108 = consensus streams between members (`localhost:9003` / `9103` / `9203`); 10 / 20 = Archive control request / response (IPC, aliases `cm-archive-ctrl-req-cluster-0` / `cm-archive-ctrl-resp-cluster-0`). Position values are in bytes.

Observations (DERIVED):
- Log channel features: `term-length=2m`, `control-mode=manual` (multi-destination-cast with destinations added per follower; `mdc-num-dest=2`, `fc-receivers=2`), `tags=67,66` (tag 67 is reused by the spy channels `aeron-spy:aeron:udp?tags=67|...`), `alias=log`.
- Consensus/Ingress channels use `term-length=64k`; Archive control UDP uses `term-length=65536|sparse=true`; Archive IPC control channels use `mtu=1408`.
- Each connected client shows an Egress `snd-channel` (here endpoints localhost:50779 and localhost:55122: the ephemeral ports resolved from `aeron:udp?endpoint=<host>:0`) - consistent with the client page.
- The Log `rec-pos` (1,408) equals `Cluster commit-pos` (1,408) and `pub-pos` (1,408) on this leader.
- Client heartbeat counters (ids 40, 54, 74) are named `client-heartbeat: id=<clientId> name=archive | consensus-module-0-0 | clustered-service-0-0`; value is a heartbeat timestamp (DERIVED).

---

## 4. Tools

**What this is.** `ClusterTool` is the command line tool operating on a running or stopped member; the source tools pages are work-in-progress stubs. [src: aeron-cluster/tools, tools/cluster-tool, tools/cluster-backup]

### 4.1 Tools overview page

- **ClusterTool is the only thing that uses `ClusterControlAdapter`.**
- `ClusterControlAdapter` is given:
  - a **Subscription** to `controlChannel` and `serviceStreamId`;
  - a **Listener** it calls when receiving messages from the Subscription: **`ClusterMembersResponse`** and **`ClusterMembersExtendedResponse`**.
- The Subscription took `controlChannel` and `serviceStreamId` from the **`MarkFileHeader` within `ClusterMarkFile`** (i.e. `cluster-mark.dat`, section 2.4.1).

### 4.2 ClusterTool connection

- ClusterTool connects to the Consensus Module **using the same IPC streams as the Clustered Service**. It looks up the **Channel, Consensus Module streamId and Service streamId in the Cluster Mark File** (`cluster-mark.dat`).
- It creates a **(Concurrent) Publication** to the Consensus Module and a **Subscription to the Service stream**, as though it were the Clustered Service. It **shares the same IPC log buffers** as the Clustered Service.
- Diagram: `Cluster Tool` <-> `Consensus Module` with two stream labels `cons-module` and `service`.
- ClusterTool **sends requests** to the CM via its CM Publication and **receives responses on the Service Subscription**.
- While ClusterTool is running, **both ClusterTool and the Clustered Service receive the same Service-stream messages** from the CM, but each cares about a **different, mutually exclusive set** of messages.
- Because ClusterTool only needs the IPC channel and stream ids from `cluster-mark.dat`, it must run on the **same machine** with access to the cluster dir and Media Driver (DERIVED; consistent with the shared-memory requirement).

Commands/output named in the cluster pages:

| Command | Source | Output |
|---|---|---|
| `ClusterTool recording-log` | cluster-files | prints `recording.log` entries as `Entry{recordingId=..., leadershipTermId=..., termBaseLogPosition=..., logPosition=..., timestamp=..., serviceId=..., type=TERM\|SNAPSHOT, isValid=..., entryIndex=...}` (see 2.4.2) |
| (ClusterTool request: toggle control) | counters | sets `Cluster control toggle` to SUSPEND / RESUME / SNAPSHOT (`ToggleState`, `ClusterControl.java#L43`). This is how a snapshot is triggered |
| (ClusterTool member queries) | tools | answered via `ClusterMembersResponse` / `ClusterMembersExtendedResponse` on the Service stream |

#### Registered ClusterTool commands

[official: ClusterTool.java:130–218 @1.47.0]

| command | description |
|---|---|
| describe | prints all descriptors in the mark file(s) |
| pid | prints PID of cluster component |
| recovery-plan `<service count>` | prints recovery plan |
| recording-log | prints recording log |
| sort-recording-log | reorder entries to match in-memory order |
| seed-recording-log-from-snapshot | new recording log from latest valid snapshot (term base/log positions zero; old saved as recording.log.bak) |
| errors | prints Aeron and cluster component error logs |
| list-members | Shows responding member, leader and active member data. The 1.47.0 OSS sender supplies an empty passive-member group. |
| backup-query `[delay]` | get or set time of next backup query |
| invalidate-latest-snapshot | mark latest snapshot invalid so previous loads |
| snapshot | triggers snapshot on leader |
| suspend / resume | suspend / resume appending to log |
| shutdown | orderly stop with snapshot |
| abort | stop without snapshot |
| describe-latest-cm-snapshot | contents of latest valid CM snapshot |
| is-leader | Checks LEADER role and CLOSED election counters by type. Exit status is 0 for a match, 1 when the test fails, or −1 for a missing mark file. [official: ClusterToolOperator.java:444–467 @1.47.0] |
System props: `aeron.cluster.tool.timeout` (default 0), `aeron.cluster.tool.delay`, `aeron.cluster.tool.replay.channel` (default aeron:ipc), `aeron.cluster.tool.replay.stream.id` (default 103).

The `standby-snapshot` name appears in the 1.47.0 usage comment. It is absent from the registered ClusterTool command map.

### 4.3 Cluster Backup

ClusterBackup queries a live cluster and replicates the latest snapshots and log into its own Archive. It updates its local RecordingLog so the backup can be used for recovery. The agent retries from RESET_BACKUP if progress stalls or an error occurs. [official: ClusterBackup.java and ClusterBackupAgent.java @1.47.0]

---

#### Backup states and configuration

[official: ClusterBackup.java:89–139,192–207 and Configuration @1.47.0]

BACKUP_QUERY 0 → SNAPSHOT_RETRIEVE 1 → LIVE_LOG_RECORD 2 → LIVE_LOG_REPLAY 3 → UPDATE_RECORDING_LOG 4 → BACKING_UP 5. RESET_BACKUP 6 retries after failure. CLOSED 7 is terminal.

| property | default |
|---|---|
| aeron.cluster.backup.catchup.endpoint | Explicit value, otherwise derived from the configured members, local member id and member endpoints when available; otherwise null |
| aeron.cluster.backup.catchup.channel | `aeron:udp?alias=backup\|cc=cubic\|so-sndbuf=512k\|so-rcvbuf=512k\|rcv-wnd=512k` |
| aeron.cluster.backup.interval | 1 hour |
| aeron.cluster.backup.response.timeout | 5 s |
| aeron.cluster.backup.progress.timeout | 10 s |
| aeron.cluster.backup.cool.down.interval | 30 s |
| aeron.cluster.backup.source.type | ANY (choices: ANY, LEADER, FOLLOWER) |
| cluster.backup.initial.replay.start | BEGINNING (ReplayStart) |
Backup mark file uses componentType BACKUP(3); a CM can start on a BACKUP mark file (ClusterMarkFile type check). ClusterTool `backup-query [delay]` reads/sets next query deadline stored in the backup query deadline counter.

## 5. Standby snapshots (touchpoints with this chapter)

StandbySnapshotReplicator and NodeControl are present on the open-source member. A receiving member can enable `aeron.cluster.accept.standby.snapshots`; the feature is off by default. STANDBY_SNAPSHOT entries include the remote Archive endpoint. The standby member itself is supplied by Aeron Premium. [official: ConsensusModule.java; NodeControl.java; StandbySnapshotReplicator.java; RecordingLog.java @1.47.0]

## 6. Troubleshooting map (DERIVED from the above)

| Symptom | Where to look |
|---|---|
| Second CM refuses to start | Check the activity timestamp at the configured mark-file path. Give independent instances distinct cluster directories and mark paths. |
| Which recording is the Log / latest snapshot | `ClusterTool recording-log` / `recording.log` |
| Cluster errors | `Cluster Errors` counter (id 55 in the sample) and the DistinctErrorLog in `cluster-mark.dat`; service errors in `cluster-mark-service-<id>.dat` and `Cluster Container Errors` |
| Client session timeouts | `Cluster timed out client count`; make sure clients poll Egress and keepalive |
| CM duty-cycle stalls | `Cluster max cycle time in ns` / `... exceeded count: threshold=...ns` (threshold 1,000,000,000 ns = 1 s in the sample) |
| Is this node the leader? | `Cluster node role` counter (2 on the sample leader); Log pub/snd counters (`alias=log`) exist only on the leader |
| How far is this node's disk | `rec-pos` (AppendPosition) vs `Cluster commit-pos` |
| Snapshot duration | `Total max snapshot duration in ns` (CM) and `Clustered service max snapshot duration in ns` (service) |

---

## Expert FAQ

1. **Does the cluster client reconnect automatically if its connection is lost?** No. It follows leader changes caused by an Election automatically (as long as it keeps polling Egress), but if the connection is lost it does not reconnect; application code must create a new `AeronCluster` via `connect()`.
2. **What happens if a client connects to a follower?** REDIRECT gives the leader member id and endpoint map. The client keeps a publication already created for that leader or creates one, closes other publications, and returns to AWAIT_PUBLICATION_CONNECTED.
3. **What are the AsyncConnect states in order?** CREATE_EGRESS_SUBSCRIPTION, CREATE_INGRESS_PUBLICATIONS, AWAIT_PUBLICATION_CONNECTED, SEND_MESSAGE, POLL_RESPONSE, CONCLUDE_CONNECT, DONE. A challenge returns to SEND_MESSAGE; a redirect returns to AWAIT_PUBLICATION_CONNECTED.
4. **Which SessionEvent EventCodes does the client handle?** `OK` (-> CONCLUDE_CONNECT), `AUTHENTICATION_REJECTED` and `ERROR` (throw an exception), `REDIRECT` (reconnect to the leader).
5. **What values does a successful connect return?** The AeronCluster instance holds clusterSessionId, leadershipTermId, leaderMemberId, the ingress publication, and the egress subscription.
6. **What happens to the Ingress publications to followers?** Redirect retains or creates the leader publication and closes the others. A successful CONCLUDE_CONNECT also closes any remaining unused publications.
7. **How many ingress publications does a client create?** With a UDP endpoint map it tries one per listed member. Without a map it creates one on the configured channel, including fixed-address UDP or IPC.
8. **Exclusive or concurrent Ingress publications?** Default `ExclusivePublication`; can be configured to `ConcurrentPublication` so several threads can publish.
9. **What is the format of the ingress endpoints string?** `0=<host>:<port>,1=<host>:<port>,2=<host>:<port>` where the ports are the members' **Ingress** ports.
10. **What does egress channel port 0 mean?** `aeron:udp?endpoint=<client host>:0` makes the client use an ephemeral port; AWAIT_PUBLICATION_CONNECTED resolves the actual port and it is sent to the cluster in the `SessionConnectRequest`. In the AeronStat sample the leader's egress `snd-channel`s target such resolved ports (localhost:50779, localhost:55122).
11. **Which connect API can I poll?** `asyncConnect()` returns AsyncConnect for the caller to poll. `connect()` performs that polling synchronously and services the conductor invoker when configured.
12. **Is authentication on by default?** No. The default CredentialsSupplier gives empty credentials and the default CM Authenticator is a no-op that marks every connection authenticated.
13. **How does challenge-response work?** The CM Authenticator replies to the `SessionConnectRequest` with a `Challenge` on Egress; AsyncConnect in POLL_RESPONSE builds a `ChallengeResponse` from the `CredentialsSupplier`, moves to SEND_MESSAGE, and sends it.
14. **What is EgressPoller?** A helper that parses and captures Egress message contents for AsyncConnect; it is used nowhere else.
15. **How does a client avoid being timed out when idle?** Send keepalive messages via the AeronCluster API and poll Egress regularly. Timed-out sessions are counted by `Cluster timed out client count`.
16. **Which files in a member persist across restarts?** Archive files (Log Recording segments, snapshot Recordings, `archive.catalog`, `archive-mark.dat`) and the CM files `recording.log`, `node-state.dat`, plus mark files. Transport files (`cnc.dat`, `loss-report.dat`, log buffers) are transient and deleted at Media Driver start.
17. **What does `cnc.dat` contain for a cluster?** All Counters of Transport, Archive and Cluster.
18. **Where are the CM files?** `clusterDir` holds recording.log and node-state.dat. The mark file is in `markFileDir` (defaulting to `clusterDir`), with a link when configured separately.
19. **What prevents a second CM from opening a live mark file?** The activity timestamp at the mark-file path. Independent instances use distinct cluster directories and mark paths.
20. **What are the two sections of `cluster-mark.dat`?** (1) header (MarkFileHeader: activity timestamp, control channel, CM stream id, service stream id, ...) defined in `aeron-cluster-mark-codecs.xml`; (2) DistinctErrorLog error buffer.
21. **Who reads `cluster-mark.dat` besides the CM?** ClusterTool, to learn the IPC control channel and the CM/service stream ids.
22. **What is the service mark file called?** `cluster-mark-service-<serviceId>.dat`, e.g. `cluster-mark-service-0.dat`; same structure as `cluster-mark.dat`; one per service id (0,1,2...).
23. **Can the CM and service `clusterDir` differ?** Yes; the tutorial uses the same `cluster` dir but they can be different.
24. **Why does `recording.log` exist if the Archive has a catalog?** The Archive catalog doesn't know what is in each Recording. `recording.log` tells the CM which Recording is the Log, where each leadership term starts/ends, and which Recordings are snapshots (to find the latest one).
25. **What fields does a recording.log entry have?** Recording id, term id, term base, log position, timestamp, service id and entry type with an invalid bit. Only standby snapshots store an Archive endpoint. Entry index is assigned while reading the file.
26. **What does serviceId -1 mean?** The null value: the entry is for the Consensus Module (snapshot) or a term, not a specific Clustered Service. Service 0 = `serviceId=0`.
27. **Why is logPosition -1 on the last TERM entry?** The term is still active; it is filled in when the next leadership term entry is added. In the example, entry 0's logPosition became 1504 when entry 3 (term 1, termBaseLogPosition 1504) was added.
28. **Do different leadership terms use different recordings?** No - all terms share the Log Recording (recordingId 0 in the example, reused in rows 0 and 3). Each snapshot component gets its own Recording (ids 1,2 then 3,4).
29. **How many rows does a snapshot add?** One per participant: one for each Clustered Service (serviceId = its id) and one for the CM (serviceId -1). Example: 2 rows per snapshot with 1 service.
30. **What is in `node-state.dat`?** Per-node persistent state that must not be in a snapshot (e.g. `candidateTermId`), defined in `aeron-cluster-node-state-codecs.xml`; described as an extensible list.
31. **Which counter is the Raft commit position?** `Cluster commit-pos` (sample id 61, value 1,408): end of the last committed message.
32. **Which counter is the AppendPosition?** The Archive's `rec-pos` RecordingPosition counter for the Log recording (sample id 127: `rec-pos: 0 -1167600070 100 ... alias=log - archiveId=1`).
33. **How is a snapshot triggered at counter level?** ClusterTool sets `Cluster control toggle` to SNAPSHOT (other states SUSPEND, RESUME; enum `ToggleState`). `Cluster snapshot count` tracks how many were taken.
34. **When is `Cluster leadership term id` updated?** In `LEADER_INIT`, when replaying a `NewLeadershipTermEvent`, on Election complete (for followers), and after loading a snapshot.
35. **What is the `Cluster recovery: leadershipTermId=...` counter?** A temporary `RecoveryState` counter created in `ConsensusModuleAgent.onStart()` to pass recovery data to the Clustered Service(s).
36. **What is the node control toggle counter?** Counter type 233 controls node-local actions including standby snapshot replication. The cluster-wide action counter has type 202.
37. **What are the DutyCycleStallTracker counters?** For the CM: `Cluster max cycle time in ns` and `Cluster work cycle time exceeded count: threshold=...ns`; for the service: `Cluster container max cycle time in ns` and `Cluster container work cycle time exceeded count: threshold=...ns`. Sample threshold 1,000,000,000 ns.
38. **Which counters does a Clustered Service create?** `Cluster Container Errors - clusterId=... serviceId=...`, `Cluster container max cycle time in ns`, `Cluster container work cycle time exceeded count: threshold=...ns`, `Clustered service max snapshot duration in ns`, `Clustered service max snapshot duration exceeded count: threshold=...ns`.
39. **How can you tell from AeronStat that a node is the leader?** Page: counters 120-126 are Publication/Sender counters for the Log (stream 100) and 126/127 are the Archive receiving it. Also node role = 2 in the sample.
40. **Can a missing sample allocation id identify a missing counter type?** The allocation id only indexes that driver’s counter buffer. Use the type id and key of allocated records.
41. **How does ClusterTool talk to the CM?** Via IPC: it finds channel, CM streamId and service streamId in `cluster-mark.dat`, creates a ConcurrentPublication to the CM and a Subscription on the Service stream sharing the Clustered Service's IPC log buffers; requests go to the CM, responses come back on the service stream. Both ClusterTool and the Clustered Service see the same service messages but act on mutually exclusive subsets.
42. **What is ClusterControlAdapter?** The adapter ClusterTool uses (and only ClusterTool): a Subscription on `controlChannel`/`serviceStreamId` (from the MarkFileHeader) plus a listener for `ClusterMembersResponse` and `ClusterMembersExtendedResponse`.
43. **What does ClusterBackup do?** It copies snapshots and log data to a local Archive and maintains a local recording log for recovery.
44. **Which AeronStat command prints counters once?** `java -cp aeron-all/build/libs/aeron-all-*.jar -Daeron.dir=<driver dir> ${ADD_OPENS} io.aeron.samples.AeronStat watch=false` with ADD_OPENS=`--add-opens java.base/jdk.internal.misc=ALL-UNNAMED --add-opens java.base/java.util.zip=ALL-UNNAMED`.
45. **What are the Log channel parameters in the sample?** `aeron:udp?term-id=0|term-length=2m|tags=67,66|term-offset=0|control-mode=manual|ssc=false|init-term-id=0|alias=log` with 2 destinations (`mdc-num-dest: 2`), 2 flow-control receivers.
46. **Where is a service mark file located?** It defaults to the service’s cluster directory. Set markFileDir to move the mark file and leave a link in clusterDir. [official: ClusteredServiceContainer.java:830–860 @1.47.0]

## Quick reference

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
