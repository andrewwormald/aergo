# Chapter 01 - Aeron Transport: memory-mapped files, log buffers, cnc.dat (verified against official source @1.44.0)

**Scope and provenance.** This chapter describes Aeron Transport's shared-memory layer: the Aeron directory and its files, `cnc.dat`, the ring/broadcast buffers inside it, counters, error log, loss report, log buffers and every frame header. Layouts and defaults are verified against the official source at tag **1.44.0** (`/home/user/aeron-io/aeron-1.44.0`); where tag 1.47.0 or master (1.55.0-SNAPSHOT) differs, the difference is flagged `[master: ...]` or `[1.47: ...]`. Concepts (terminology, channels/streams/sessions, concurrency model) come from the theaeronfiles.com distillation `[site: ...]` and are cross-checked with code where checkable.

Tag legend: `[official: path:line @tag]` code evidence (paths relative to the repo root, `aeron-client/src/main/java/io/aeron/...` abbreviated `client/`); `[wiki: Page#section]`; `[site: page]` only on the unofficial site; `[derived]` arithmetic from official facts (shown); `[master: ...]` how master differs. C/C++ client ports (`aeron-client/src/main/c`, `.../cpp`) are used as byte-identical references where the Java `Agrona` library (ring buffer, broadcast, counters, distinct error log) is not in the local tree; those are marked `[official: C port]`.

Notation: "Pub" = Publication log buffer, "Img" = Image log buffer. All multi-byte fields in shared memory and on the wire are **little-endian** (x86/ARM64); hexdumps below are `hd` output so multi-byte values read right-to-left within a field. Cache line length used for all padding in Aeron/Agrona is **64 bytes**; "padding blocks" are 2 cache lines = **128 bytes** `[official: Agrona BitUtil.CACHE_LINE_LENGTH=64; client/logbuffer/LogBufferDescriptor.java:196-225 @1.44.0]`.

---

## 1. Big picture and vocabulary

**What this is:** Aeron Transport is a low-level, unidirectional, non-brokered message transport. Applications ("Aeron Clients") never touch the network: they write into (publication) and read from (subscription) memory-mapped shared memory files; a per-machine **Media Driver** moves bytes between those files and UDP. `[site: overview/aeron-transport]`

### 1.1 The 10,000 ft flow (network, two machines)
1. App 1 (Aeron Client 1) calls the Client API and writes a message into a shared memory buffer dedicated to sending to App 2 = **writing to a publication**.
2. Media Driver 1 polls that buffer, reads the message and sends it in a UDP packet to Media Driver 2 = **sending**.
3. Media Driver 2 polls the network, reads the UDP packet into a shared memory buffer dedicated to messages from App 1 = **receiving**.
4. App 2 polls that shared memory buffer and reads the message = **reading from a subscription**.
`[site: overview/aeron-transport]`

### 1.2 IPC (same machine)
- Messages between applications on one machine skip UDP. The Media Driver still has admin duties (including creating the shared memory buffer) but is not involved in message transfer.
- Very like passing messages across threads via a ring buffer, except it works across processes; both sides access the same buffer "no differently to their local heap memory".
- With IPC the **publication** and **subscription** steps exist; **sending** and **receiving** do not.
`[site: overview/aeron-transport]`

### 1.3 Properties worth remembering
| Property | Fact |
|---|---|
| Brokered? | No. No store-and-forward; recipient must be online for sender to send. (Persistence is Aeron Archive's job.) |
| Direction | Unidirectional. A reply needs a second channel in reverse; messages usually carry a correlation id to match responses. |
| Media Driver count | One Media Driver per machine running Aeron apps; many apps share it. |
| Media Driver execution | Standalone process, or embedded in a (Java) app. Two implementations: C and Java (either may run standalone). |
| App overhead | Sending = just writing to shared memory; receiving = just polling a subscription buffer; network shipping done by the driver in the background. |
`[site: overview/aeron-transport]`

### 1.4 Messaging terminology (message -> fragment -> frame -> packet)
`[site: aeron-transport/messaging-terminology]`
- Application passes **messages** to a Publication.
- The Publication breaks large messages into **fragments** based on the MTU. A message that fits in an MTU is not fragmented (can be called a message or a fragment).
- The Publication writes fragments into the log buffer in **DATA frames**. The log buffer may also contain **PAD frames**, especially at the end of a Term. Every frame starts with a frame header.
- The Sender sends as many **contiguous frames** as fit in the MTU per UDP packet. It does not care about message boundaries nor whether frames are DATA or PAD. Example: Packet 2 contained Data Frame 2, Data Frame 3 and the PAD frame. When a PAD frame is sent, **only its header** is sent.
- The Receiver reads TermId and TermOffset from the **first frame header** in the packet, then copies the **whole packet** to that position in the Image log buffer, never looking at anything after the first frame. This recreates DF2, DF3 and the PAD.
- A Subscription poll returns **fragments** to the app; it does **not** wait for all fragments of a message before returning them.
- To reconstruct whole messages use a `FragmentAssembler` (copies each fragment into a reassembly buffer). [FragmentAssembler](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/FragmentAssembler.java), [FragmentHandler](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/logbuffer/FragmentHandler.java)

---

## 2. Components and how they map to files

**What this is:** the detailed picture of which process/thread owns which shared-memory file. Shared memory files: `cnc.dat`, `loss-report.dat`, publication log buffers, image log buffers. `[site: aeron-transport/detailed-overview]`

### 2.1 Two kinds of Publication (driver side) x two kinds of API object (client side)
- **Driver-side** (what happens after a message is in the log buffer): `NetworkPublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/NetworkPublication.java)) -> Sender sends it over UDP; `IpcPublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/IpcPublication.java)) -> Subscriptions read the same log buffer directly.
- **Client-side API objects** (only to let the app write into the Publication log buffer): `ConcurrentPublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ConcurrentPublication.java)) and `ExclusivePublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ExclusivePublication.java)).
- The two client-side and two driver-side types are **orthogonal; all four combinations are allowed**. `[site: aeron-transport/client-concurrency-model]`

### 2.2 Network publication path (steps)
`[site: aeron-transport/detailed-overview]`
1. **Sending machine, app thread**: app writes to the Publication log buffer, created earlier when the app asked Aeron (the Client Conductor) to create the Publication.
2. **Sending machine, Sender thread**: when a Network Publication is created the Sender is notified; it monitors the Publication log buffer and sends new messages over the network.
3. **Receiving machine, Receiver thread**: when the Subscription was created the Receiver was notified. It polls the network for UDP packets and reads them into an **Image log buffer**, a replica of the Publication log buffer.
4. **Receiving machine, app thread**: app polls the Image log buffer and reads the message.

### 2.3 IPC publication path
1. Same first step (write to Publication log buffer, created by Client Conductor request).
2. Sender and Receiver not required. The receiving app (same machine) polls the **Publication log buffer directly**.

### 2.4 Component roster
| Component | Facts |
|---|---|
| Client API | Java code the app uses. Contains the **Client Conductor**. At start there are no Publication/Subscription objects; app calls the API, the Client Conductor sends a message to the Media Driver. App may create many Publications and Subscriptions. |
| Client Conductor | Manages client resources; talks to the Media Driver for the app. Checks it is still connected to the Driver Conductor and processes driver messages (new Image available, Publication created confirmation). Runs its duty cycle in its own thread by default (can be INVOKER mode). Keepalive to the driver every 500 ms (constant, no property); must be < client liveness timeout from CnC `[official: Aeron.java:689,865,935-938 @1.44.0 via v10 s2]`. |
| `cnc.dat` | Command And Control file for the Media Driver; central to Aeron. Commands in, responses out, counters, error log (see section 7). |
| Publication log buffer files | Where the app writes. One file per Publication (many allowed, each a different stream of messages). |
| Sender | Exactly **one** Sender, created when the Media Driver is created. Polls each Network Publication log buffer and sends new messages by UDP to the Receiver on the receiving machine. Not used for IPC. |
| Receiver | Exactly **one** Receiver, created with the Media Driver. Only used for Network Publications. Receives UDP packets, finds the right Image log buffer, inserts at the right place. Handles out-of-order messages, sends NAKs for missed messages, etc. |
| Image log buffer files | Only for Network Publications. When up to date, identical to the Publication log buffer on the sending machine (data part identical, a few differences in metadata: EOS position, is-connected, active transport count are written by `PublicationImage`). |
| Driver Conductor | Manages Media Driver resources; loops over a list of jobs (duty cycle): processes new commands from the Client Conductor in `cnc.dat`; detects message loss in Image log buffers being assembled. If loss is unresolved within a certain period it tells the Receiver to send a **NAK** to the Sender, then records the loss in `loss-report.dat`. Also writes the to-driver consumer heartbeat (section 7.5). |
| `loss-report.dat` | Written by the Driver Conductor; records message loss for Network Publications. Output-only for operational monitoring; **not read by Aeron**. Layout in section 12. |

### 2.5 Why counters in shared memory are free
Updating a counter is a plain memory write by the driver. Because the file is accessible via `/dev/shm`, monitoring tools can open the same file and read live counters with no performance impact on the Media Driver; no separate publishing mechanism is needed. Each counter is a **64-bit number** in its own 128-byte value record (section 10). Archive and Cluster add their own counters. `[site: aeron-transport/detailed-overview]`

Counter examples: per Publication, a position counter for how far the app has written (`pub-pos`); per Subscription, a position the messages can be read up to (`sub-pos`); counters for the progress of the Sender (`snd-pos`) and Receiver (`rcv-pos`, `rcv-hwm`). `[site]`; counter type ids and labels are in section 10.4.

---

## 3. Channels, Streams, Sessions

**What this is:** the addressing tuple that identifies a log buffer: (Channel, StreamId, SessionId). `[site: aeron-transport/channels-streams-sessions]`

### 3.1 Channel
- A **Channel** is a URI telling Aeron how to find the receiving side of a Publication; it specifies IPC vs UDP, and for UDP the host and port. Required when creating a Publication or Subscription. For a Publication it decides whether a Network or IPC Publication is created. There is only **one kind of Subscription**.
- **IPC**: URI must start `aeron:ipc`; may have params, e.g. `aeron:ipc?term-length=64k`. Written to a local Publication log buffer; Sender/Receiver not involved. An IPC Subscription reads directly from the **Publication** log buffer, not an Image log buffer.
- **Network**: URI must start `aeron:udp`; requires an `endpoint` param on the Receiver, e.g. `aeron:udp?endpoint=192.168.0.1:40456`; more params joined with `|`, e.g. `aeron:udp?endpoint=192.168.0.1:40456|interface=192.168.0.3`.
- Detailed channel config: [Channel Configuration wiki](https://github.com/aeron-io/aeron/wiki/Channel-Configuration). Channel params that matter to this chapter: `term-length`, `mtu`, `sparse` (overrides `aeron.term.buffer.sparse.file`), `reliable`, `tether`, `rejoin` `[wiki: Channel-Configuration]`.
- Diagram facts: on the sender the Publication API object and its log buffer are specific to the channel; the Sender sends over a UDP channel to the endpoint; the Receiver puts messages into an Image log buffer (a replica, so also channel-specific); the Subscription is also channel-specific.

### 3.2 Stream (StreamId)
- An integer that distinguishes streams ("conversations") over a Channel; the app allocates StreamIds however it likes. Creating a Publication/Subscription takes a (Channel, StreamId).
- Multiple streams over a channel share the same underlying UDP channel (good for performance) but this is an internal detail; no public app-level feature uses the sharing.
- The StreamId is written in each frame header at publish time. On receipt the Receiver knows the Channel because **each underlying UDP channel maps to one Aeron Channel**, and uses the StreamId in the header to pick the Image log buffer.

### 3.3 Session (SessionId)
- Distinguishes different Publications (multiple publishers) for a Subscription. The app supplies Channel + StreamId only; **Aeron generates a randomized SessionId (integer)** and the Publication is specific to the (Channel, StreamId, SessionId) tuple. The SessionId is written in each frame header next to the StreamId; the Receiver uses it to choose the Image log buffer when several Publications share Channel+StreamId. (Session ids are not auto-assigned inside the reserved range `aeron.publication.reserved.session.id.low/high` = -1 .. 1000 `[official: Configuration.java:530-547 @1.44.0]`.)
- A **Subscription is specific to Channel + StreamId, not SessionId**. It reads from **all** Image log buffers for its Channel+StreamId in **round-robin** order. Ordering **within** a session (one Image log buffer) is guaranteed; ordering **across** sessions is **not**.
- The SessionId is available to the app when reading from a Subscription.
- Worked scenario (diagram): Publications 1 (Ch2, Stream4, Session56), 2 (Ch2, Stream5, Session34), 3 (Ch2, Stream5, Session71); Subscription 1 (Ch2, S4), Subscription 2 (Ch2, S5); Subscription 2 reads from both Stream-5 Images (a process on Machine 2 contributes the second publisher).

### 3.4 Slow consumers
A slow reader of Stream 4 (Subscription 1) does not affect another thread reading Stream 5 (Subscription 2) even though both share a Channel.

### 3.5 IPC specifics
No underlying UDP channel; nothing is sent anywhere. Channel `aeron:ipc` minimum: for a Publication it means "don't send via UDP"; for a Subscription it means "read straight from the Publication log buffer, not an Image log buffer". Streams still apply (different Streams = different Publication log buffers). Sessions apply too: multiple Publications for the same Subscription even on one machine, using **Exclusive Publications**.

### 3.6 Late joiners and the join position (network)
A new network Image **joins at the position carried in the SETUP frame** (initial/active term id + term offset), not at position 0: a late-joining subscriber gets no history of the stream (history is the Archive's job). A new subscription on an already existing image joins at min(rcv-pos, sub-pos) `[canonical; see chapter 02 for the full join algorithm]`. The SETUP frame layout is in section 8.4.

---

## 4. Client concurrency model, cardinalities

**What this is:** Concurrent vs Exclusive Publications, and how many writers/readers/log buffers can exist per (Channel, StreamId). `[site: aeron-transport/client-concurrency-model, aeron-transport/cardinalities]` (Complements the [Client Concurrency Model wiki](https://github.com/aeron-io/aeron/wiki/Client-Concurrency-Model).)

### 4.1 API methods
```
Aeron.addPublication(channel, streamId)            // creates a ConcurrentPublication
Aeron.addExclusivePublication(channel, streamId)
```
### 4.2 Concurrent vs Exclusive
| | ConcurrentPublication | ExclusivePublication |
|---|---|---|
| Thread safety | Safe for multiple threads **and multiple processes on the machine** | None; **one thread only** (no thread-safety code; faster) |
| Reserving space | Atomic **getAndAdd** (fetch-and-add, `LOCK XADD` on x86) of the aligned frame length on the active term's raw tail `[official: ConcurrentPublication.java:359,397,466,509,597,640,723 @1.44.0]`. **NOT a CAS loop**: CAS is used only for term rotation (`casRawTail`, `casActiveTermCount`) `[official: LogBufferDescriptor.rotateLog:665-687 @1.44.0]` | Non-atomic plain/ordered writes to the tail (single writer), [Single Writer Principle](https://mechanical-sympathy.blogspot.com/2011/09/single-writer-principle.html) |
| Log buffer | **Shared**: first Concurrent Publication for (Channel, StreamId) makes the driver create the log buffer; later ones (even from other processes on the same driver) get a new API object writing to the **same** log buffer | **Own** log buffer, never shared. A second Exclusive (or even a Concurrent) Publication for the same Channel+StreamId gets its own log buffer; the Subscription iterates over both |
| SessionId | All Concurrent API objects on the machine for that Channel+StreamId share one log buffer and thus **one SessionId** (subscriber cannot tell which API object wrote a message) | Each has its own log buffer thus its own SessionId |
- **Correction:** the site (and many blog posts) say a Concurrent Publication reserves space "using a CAS". It uses an atomic getAndAdd; the wiki agrees ("atomic increment ... LOCK XADD on x86 to avoid spinning CAS loops") `[wiki: Data-Structures#Publication Log Buffer]`.
- Data format in the log buffer is **identical** for both; only write thread-safety differs.
- Concurrent publications on a *different machine* have a different log buffer (different driver) and a different SessionId. SessionIds "belong to the log buffer files".
- Fragments of a message written by a Concurrent Publication are never interleaved with another thread's message (the full aligned length of all fragments is reserved by one getAndAdd before any fragment is written; see 9.6).
- Offer results: `NOT_CONNECTED -1`, `BACK_PRESSURED -2`, `ADMIN_ACTION -3`, `CLOSED -4`, `MAX_POSITION_EXCEEDED -5` `[official: client/Publication.java:57-82 @1.44.0]`. `maxPossiblePosition = termBufferLength * 2^31` `[official: Publication.java:122]`.

### 4.3 Subscriptions
One kind only (not varying by Concurrent/Exclusive or Network/IPC). **Not thread-safe**; one thread each; but multiple Subscriptions per (Channel, StreamId) are allowed. Each Subscription tracks its **own position in each log buffer** it reads. With >1 log buffer and >1 Subscription, Subscriptions may iterate the log buffers in different orders and see different cross-session interleavings. Subscriptions are **reliable** by default (`aeron.reliable.stream` = true), **tethered** by default (`aeron.tether.subscriptions` = true) and rejoin by default (`aeron.rejoin.stream` = true) `[official: Configuration.java:86,91,671 @1.44.0 via v10 s1.3]`.

### 4.4 Cardinality worked example (Channel/StreamId fixed; log buffer names are registration ids)
Machine 1: Aeron Client 1 has Publication 23 (Concurrent) and Exclusive Publication 7; Aeron Client 2 has Publication 23 (the same Concurrent log buffer, same session). Files: `publications/23.logbuffer`, `publications/7.logbuffer`. Machine 2: `images/47.logbuffer` (replica of 23), `images/15.logbuffer` (replica of 7). Aeron Client 3 (Subscriptions 5 and 6) and Aeron Client 4 (Subscription 8) read. The numbers are **registration ids** (ids generated inside the Media Driver) and are unlikely to match across machines. Steps:
1. App thread publishes the red message on Exclusive Publication 7 (the only writer of that log buffer).
2. Another thread publishes green on Publication 23 (Concurrent).
3. The Sender iterates its list of Network Publication log buffers, starting from a **different starting point each time** (unpredictable); sends green first, Machine 2 uses it to rebuild a copy of Publication 23 in Image 47.
4. Before the Sender reaches red, Aeron Client 2 publishes purple via a Concurrent Publication sharing the **same** log buffer as Client 1's; the receiver cannot tell if it came from Client 1 or 2 (same SessionId).
5. Sender sends red. Green arrived first though red was published first: order within a log buffer (same SessionId) guaranteed, across log buffers (different SessionIds) not.
6. Blue is published from a different thread than green (OK, Concurrent). When the Sender checks a log buffer it sends as many messages as fit in **one UDP datagram**, so may send more than one at once.
7. Red and green are both on Machine 2. Client 3 polls Subscription 5, connected to both Images (same Channel+StreamId), reading them **round robin**; green wins (could be red). Another place cross-session order changes.
8. A poll passes a `FragmentHandler` and a **limit**; the Subscription polls all its Images and passes all unread messages (up to the limit) to the handler, returning when all fragments are read or the limit is reached. Red (waiting in Image 15) is passed in the same poll.
9. Sender sends purple and blue in one packet; Image 47 is now a copy of Publication 23.
10. Same thread polls again and gets the rest: order of Publication 23 preserved (green, purple, blue); red interleaved.
11. A second thread in Client 3 needs a different Subscription (Subscription 6, since Subscriptions are not thread-safe); it iterates Images in a different order: red first, then Publication 23's messages (order within 23 preserved).
12. Another app on the same machine (same driver, same log buffer files) could also subscribe, maybe polling in yet another order.
- A second sending machine would just add another Publication log buffer + Image log buffer; Subscriptions would iterate three Image log buffers.
- For IPC: no Sender/Receiver/Image log buffers; Subscriptions read directly from Publication log buffers; Concurrent and Exclusive still allowed.

---

## 5. Running Aeron (threads, modes)

`[site: aeron-transport/running-aeron]` Four major components are **Agrona Agents** (duty-cycle objects; thread control separate): Client Conductor, Driver Conductor, Sender, Receiver. See [threading mode wiki](https://github.com/aeron-io/aeron/wiki/Thread-Utilisation), [C Media Driver wiki](https://github.com/aeron-io/aeron/wiki/C-Media-Driver-Operation).

- Media Driver can run in its own JVM (usual), embedded in an app, or be the C Media Driver (standalone, best performance). It contains **three** Agents: Driver Conductor, Sender, Receiver.

| Threading mode (`aeron.threading.mode`) | Threads | Behaviour |
|---|---|---|
| INVOKER | 0 | No threads created; driver must be embedded; app invokes agents' duty cycles. Useful for low-CPU systems. |
| SHARED | 1 | One thread, a CompositeAgent drives all 3 agents. |
| SHARED_NETWORK | 2 | One thread for Driver Conductor; one thread for CompositeAgent(Sender + Receiver). |
| DEDICATED | 3 | **Default** (Java and C): one thread per agent; lowest latency when enough cores. `[official: Configuration.java:481,1491-1499 @1.44.0; C aeron_driver_context.c:171-190]` |

- Client: created by instantiating [`Aeron`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Aeron.java) (a facade). By default creating it starts a thread running the Client Conductor duty cycle; INVOKER mode available (app invokes the duty cycle; no extra thread). Default client idle sleep 16 ms (`aeron.client.idle.sleep.duration`), awaiting-driver idle 1 ms, resource linger 3 s (`aeron.client.resource.linger.duration`) `[official: Aeron.java:669-700 @1.44.0 via v10 s2]`.
- **Configuration channel (important):** the Java driver, client, Archive and Cluster read **Java system properties only** (`-Daeron.dir=...`; a properties file/URL passed to `MediaDriver.main` is loaded into system properties). There are **no per-property environment variables in Java**. Only the **C driver** (`aeronmd`) reads environment variables, derived mechanically by upper-casing the property name and replacing `.` with `_` (e.g. `AERON_DIR`, `AERON_TERM_BUFFER_LENGTH`); `aeronmd -Dname=value` and properties-file args are converted to env vars the same way `[official: v10 s0 conventions; aeronmd.c:58,74-76,105; aeron_properties_util.c:151-170 @1.44.0]`.

---

## 6. The Aeron directory and its files

**What this is:** the Media Driver creates its files in the Aeron directory, normally on a memory-backed filesystem; on Linux that is `/dev/shm/aeron-<user>`. `[site: aeron-transport/transport-files]`

### 6.1 Location and layout
- Default directory (`aeron.dir`): on Linux when `/dev/shm` exists `/dev/shm/aeron-<user.name>`, otherwise `<java.io.tmpdir>/aeron-<user.name>` (macOS and Windows: tmpdir). The C driver always uses `/dev/shm/aeron-<user>` on Linux `[official: CommonContext.java:446-462 @1.44.0; C aeron_fileutil.c:813-816]`.
- Example listing:
```
cnc.dat

publications/18.logbuffer
publications/20.logbuffer
...
images/61.logbuffer
images/55.logbuffer
images/56.logbuffer

loss-report.dat
```
- Some `publications/` entries may be IPC, some Network. `images/` holds only Network Image log buffers.
- File name = `<registrationId>.logbuffer`. The example shows `2.logbuffer`, whose metadata Registration/Correlation ID is 2 (matches the filename) `[site: aeron-transport/log-buffer-example]`. Registration id = correlation id of the command that created the log buffer. The extension `.logbuffer` is fixed.
- LogInspector example path on the page: `/tmp/aeron-logbuffers/2.logbuffer` (a copied file).

### 6.2 Detecting a running driver (multiple instances)
At start, if the directory exists the driver maps the existing `cnc.dat` and examines the **consumer heartbeat** in the to-driver ring buffer trailer (section 7.5, epoch ms). If `now - heartbeat` is **within `aeron.driver.timeout` (default 10 000 ms)** the new driver throws `ActiveDriverException("active driver detected")` and exits `[official: MediaDriver.java:353-385; CommonContext.java:101-117 @1.44.0]`. The heartbeat is written by the Driver Conductor in `heartbeatAndCheckTimers` each **timer interval (`aeron.timer.interval`, default 1 s)** - not on a separate 1 s timer `[official: DriverConductor.java:1404-1407; Configuration.java:491]`.

### 6.3 Clean start
After the liveness check passes, any errors saved in the previous run's error log are reported (written to a file named after the old directory with a timestamp), then the **entire directory is deleted and recreated** (`ctx.deleteDirectory()` then `ensureDirectoryExists`), so every start has a new directory and no state (e.g. counters) is carried over. With `aeron.dir.delete.on.start=true` (default false) the liveness check and error reporting are skipped and the directory is deleted immediately `[official: MediaDriver.java:353-385; Configuration.java:71-76 @1.44.0]`. Related properties: `aeron.dir.warn.if.exists` (false), `aeron.dir.delete.on.shutdown` (false).

### 6.4 File sizing defaults at a glance (1.44.0 / 1.47.0)
| Item | Property | Default |
|---|---|---|
| UDP term length | `aeron.term.buffer.length` | **16 MiB** (16,777,216) |
| IPC term length | `aeron.ipc.term.buffer.length` | **64 MiB** (67,108,864) |
| MTU (UDP) | `aeron.mtu.length` | **1408** (>32, <=65504, multiple of 32) |
| MTU (IPC) | `aeron.ipc.mtu.length` | **1408** (same constant; NOT 64 KiB) |
| File page size | `aeron.file.page.size` | 4096 (power of 2, 4 KiB .. 1 GiB) |
| Sparse log files | `aeron.term.buffer.sparse.file` | **false** at 1.44/1.47 (Java and C); **true in master** |
| Publication term window | `aeron.publication.term.window.length` | 0 => term/2 (else min(value, term/2)) |
| Initial receiver window | `aeron.rcv.initial.window.length` | **128 KiB** (effective min(value, term/2); must be >= MTU and <= SO_RCVBUF) |
| to-driver ring buffer | `aeron.conductor.buffer.length` | 1 MiB + 768 |
| to-clients broadcast | `aeron.clients.buffer.length` | 1 MiB + 128 |
| Counters values buffer | `aeron.counters.buffer.length` | **1 MiB** (max 500 MiB); `[master: 8 MiB]` |
| Counters metadata buffer | (derived) | values x 4 = 4 MiB `[master: 32 MiB derived]` |
| Error log | `aeron.error.buffer.length` | **1 MiB**; `[master: 4 MiB]` |
| Loss report | `aeron.loss.report.buffer.length` | 1 MiB |
| Low-storage warning | `aeron.low.file.store.warning.threshold` | 10 x default term = 160 MiB |
`[official: Configuration.java:106-203, 318-323, 456-476, 1296-1299 @1.44.0; master Configuration.java:224,246,1522; v10 s1.2, s1.3]`. The wiki's Configuration-Options page lists the **master** values (sparse true, counters 8 MiB, error 4 MiB) - those are not the 1.44/1.47 defaults `[wiki: Configuration-Options vs code, v10 s6 items 1-3]`.

When files are created: non-sparse (default at 1.44/1.47) the driver touches one byte in every page of a new log buffer file to force allocation; sparse mode skips that and pages materialise lazily. The channel param `sparse=true|false` overrides the property per publication.

---

## 7. `cnc.dat` (Command and Control file)

**What this is:** one memory-mapped file shared by the Media Driver and all Clients (even in different processes), holding a metadata header plus five sections: two communication buffers, two counters buffers and an error log. Class overlay: [CncFileDescriptor](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/CncFileDescriptor.java) (`CNC_FILE = "cnc.dat"`). Section lengths are computed **once at driver start** and written into the header; each section has a fixed file position so classes like `ManyToOneRingBuffer` can be overlaid on it. `[official: client/CncFileDescriptor.java:20-165 @1.44.0]`

### 7.1 Section order and start offsets
Sections are **contiguous, in this order, with NO per-section alignment padding**; the only alignment is the header (to 128 bytes) and the whole-file length (to the file page size). Each section's start = `END_OF_METADATA_OFFSET + sum of the preceding section lengths` as read from the header `[official: CncFileDescriptor.java:332-397 (createToDriverBuffer/createToClientsBuffer/createCountersMetaDataBuffer/createCountersValuesBuffer/createErrorLogBuffer) @1.44.0]`.

| # | Section | Class overlay | Start offset |
|---|---|---|---|
| 1 | Meta data (header) | CncFileDescriptor | 0 (48 bytes used, reserved up to 128) |
| 2 | to-driver buffer | `ManyToOneRingBuffer` | `END_OF_METADATA_OFFSET` = **128** |
| 3 | to-clients buffer | `BroadcastTransmitter` (driver) / `BroadcastReceiver` (clients) | 128 + toDriverLength |
| 4 | Counters metadata buffer | `CountersReader` (metadata) | 128 + toDriverLength + toClientsLength |
| 5 | Counters values buffer | `CountersReader` (values) | ... + countersMetadataLength |
| 6 | Error log | `DistinctErrorLog` | ... + countersValuesLength |

File length = `align(END_OF_METADATA_OFFSET + sum(section lengths), filePageSize)` `[official: CncFileDescriptor.computeCncFileLength:143-165 @1.44.0]`.

### 7.2 Metadata (header) layout at 1.44.0 / 1.47.0 (48 bytes used)
`META_DATA_LENGTH = 48`; `END_OF_METADATA_OFFSET = align(48, CACHE_LINE_LENGTH*2) = 128` `[official: CncFileDescriptor.java:143-165 @1.44.0; unchanged @1.47.0]`.

| Offset | Size | Field | Default (1.44.0) / notes |
|---|---|---|---|
| 0 | 4 | Aeron CnC version | `SemanticVersion.compose(0,2,0)` = 0x00000200 (major 0, minor 2, patch 0). Written LAST with an ordered/volatile put (`signalCncReady`) so clients wait on it being non-zero. |
| 4 | 4 | to-driver buffer length | 1 MiB + 768 = **1,049,344** (0x00100300) |
| 8 | 4 | to-clients buffer length | 1 MiB + 128 = **1,048,704** (0x00100080) |
| 12 | 4 | Counters metadata buffer length | **4,194,304** (4 MiB = 4 x values length) |
| 16 | 4 | Counters values buffer length | **1,048,576** (1 MiB; `aeron.counters.buffer.length`) |
| 20 | 4 | Error log buffer length | **1,048,576** (1 MiB; `aeron.error.buffer.length`) |
| 24 | 8 | Client liveness timeout | ns; default 10 s = 10,000,000,000 (0x2540BE400) (`aeron.client.liveness.timeout`) |
| 32 | 8 | Driver start timestamp | epoch ms |
| 40 | 8 | Driver PID | |
| 48..127 | | reserved/zero | |

`[master: header is 128 bytes (META_DATA_LENGTH = CACHE_LINE_LENGTH*2) with a new int32 **file page size** field at offset 48 (FILE_PAGE_SIZE_FIELD_OFFSET = PID_FIELD_OFFSET + 8); END_OF_METADATA_OFFSET = META_DATA_LENGTH = 128; CNC_VERSION is still 0.2.0 (compose(0,2,0)). So section offsets are identical (128) at 1.44.0, 1.47.0 and master; only the header gains a field. master CncFileDescriptor.java:75-76,136-178]`

Raw first 48 bytes with default settings (example from the site, a pre-1.47 driver):
```
00000000  00 02 00 00 00 03 10 00  80 00 10 00 00 00 40 00  |..............@.|
00000010  00 00 10 00 00 00 10 00  00 e4 0b 54 02 00 00 00  |...........T....|
00000020  c1 46 51 d4 8b 01 00 00  99 ec 04 00 00 00 00 00  |.FQ.............|
```
Decode: `00 02 00 00` = 0x200 (cnc version 0.2.0); `00 03 10 00` = 0x00100300 to-driver; `80 00 10 00` = 0x00100080 to-clients; `00 00 40 00` = 0x400000 counters metadata; `00 00 10 00` = 0x100000 counters values; `00 00 10 00` = 0x100000 error log; `00 e4 0b 54 02 00 00 00` = 0x2540BE400 = 10 s in ns; `c1 46 51 d4 8b 01 00 00` = 0x18BD45146C1 = 1700074178241 ms (15 Nov 2023 18:49:38.241 UTC); PID 0x4EC99 = 322713 `[site: aeron-transport/cnc-dat; decode is derived and matches CncFileDescriptor offsets]`.

### 7.3 Default total size and absolute section offsets (1.44.0 / 1.47.0)
| Section | Length (bytes) | Start offset | End offset (exclusive) |
|---|---|---|---|
| Metadata header | 128 (48 used) | 0 | 128 |
| to-driver ring buffer | 1,049,344 (data 1,048,576 + trailer 768) | 128 | 1,049,472 |
| to-clients broadcast | 1,048,704 (data 1,048,576 + trailer 128) | 1,049,472 | 2,098,176 |
| Counters metadata | 4,194,304 | 2,098,176 | 6,292,480 |
| Counters values | 1,048,576 | 6,292,480 | 7,341,056 |
| Error log | 1,048,576 | 7,341,056 | 8,389,632 |
| (page rounding) | 3,072 | 8,389,632 | **8,392,704** |
`[derived]` sum = 128 + 1,049,344 + 1,048,704 + 4,194,304 + 1,048,576 + 1,048,576 = 8,389,632, rounded up to the 4 KiB file page size = 2049 x 4096 = **8,392,704** bytes (the site's total agrees). `[master: with counters 8 MiB (metadata 32 MiB derived), error 4 MiB the default file would be 128+1,049,344+1,048,704+33,554,432+8,388,608+4,194,304 = 48,235,520 -> 48,238,592 bytes [derived]; not verified on a running master driver.]`

### 7.4 to-driver and to-clients buffers: purpose
- Client -> driver commands (e.g. create a Publication) go to **to-driver**; driver -> client responses go to **to-clients**. Many Clients may use one driver, so many writers to to-driver and each Client must pick out its own responses.
- **to-driver = [ManyToOneRingBuffer](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/ringbuffer/ManyToOneRingBuffer.java)** (Agrona): many Clients (different processes) write without overwriting each other. Instances are **flyweights**: each process has its own instance; state (head and tail positions, correlation counter, consumer heartbeat) lives in the shared buffer's trailer (section 7.5).
- `nextCorrelationId()` on the ring buffer: an atomically incremented number kept in the trailer; Clients add a correlationId to each command; the driver echoes it in the response in to-clients. Also used wherever an id unique within the driver is needed, e.g. a connecting client calls it to generate its **clientId**, which is added to every message the client sends. Registration ids (log buffer file names) are the correlation ids of the creating commands.
- **to-clients = broadcast**: single producer (driver), many consumers (Clients); no RingBuffer implements one-to-many so a broadcast abstraction is mapped over the buffer. The driver uses [BroadcastTransmitter](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/broadcast/BroadcastTransmitter.java); each Client uses a [BroadcastReceiver](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/broadcast/BroadcastReceiver.java) (via `CopyBroadcastReceiver`) to poll. A client that is too slow is lapped and loses events (it must detect `lapped count`); clients therefore drain it from their conductor duty cycle.

### 7.5 Many-to-one ring buffer layout (to-driver)
Data region first, **trailer after the data**: total length = capacity + 768, capacity must be a power of two (>= a minimum) so `capacity = length - 768` `[official: C port aeron_rb.h:25-50, aeron_mpsc_rb.c:22-31 @1.44.0; cpp RingBufferDescriptor.h:40-60; Java Agrona identical by design]`.

Trailer (`TRAILER_LENGTH = 64 x 12 = 768`), offsets relative to the **end of the data region** (i.e. to `capacity`):

| Trailer offset | Absolute in default cnc.dat | Size | Field | Notes |
|---|---|---|---|---|
| +0 | 1,048,704 | 128 | begin pad | |
| +128 | 1,048,832 | 8 | tail position | monotonic 64-bit write position; producers claim space with a CAS on it; index = tail & (capacity-1) |
| +256 | 1,048,960 | 8 | head cache position | producer-side cached copy of head |
| +384 | 1,049,088 | 8 | head position | consumer position (single consumer = driver conductor) |
| +512 | 1,049,216 | 8 | correlation id counter | `nextCorrelationId()` |
| +640 | 1,049,344 | 8 | **consumer heartbeat** | epoch ms; written (ordered) by the Driver Conductor each timer interval; read by clients (driver-alive check, `aeron.driver.timeout` 10 s) and by a starting driver (multi-driver check, 6.2) |
| +768 | 1,049,472 | | end | |
(Each field is followed by padding to the next 128-byte slot.) `[derived: absolute = 128 + 1,048,576 + trailer offset]`.

**Record format** (in the data region; records are 8-byte aligned):

| Offset | Size | Field | Notes |
|---|---|---|---|
| 0 | 4 | record length (int32) | = 8 + payload length (unaligned, header included). Written **negative** (-length) when the space is claimed and flipped to **positive** with an ordered store when the record is complete; consumers stop at length <= 0. A padding record carries its padding length (also written -n then +n). |
| 4 | 4 | msgTypeId (int32) | must be >= 1 for real messages; **-1 = padding** record (fills the tail end of the buffer so a record never wraps) |
| 8 | n | payload | |
Record alignment = 8 (`2 x sizeof(int32)`). Max message length = **capacity / 8** (default 1 MiB / 8 = 131,072 bytes) `[official: aeron_rb.h:52-59; aeron_mpsc_rb.c:119-137 @1.44.0]`. Producers write the message body then `msgTypeId`, then publish the length; this is exactly the same negative-length-then-ordered-positive protocol as the log buffer frames (8.12).

### 7.6 Broadcast buffer layout (to-clients)
Data region first (capacity power of two), then a **128-byte trailer** (`TRAILER_LENGTH = CACHE_LINE_LENGTH*2`) `[official: C port aeron_broadcast_descriptor.h:25-45 @1.44.0; aeron_broadcast_transmitter.c:20-90]`:

| Trailer offset (from end of data) | Absolute in default cnc.dat | Size | Field |
|---|---|---|---|
| +0 | 2,098,048 | 8 | tail intent counter (set BEFORE writing a record = where the tail will be after it) |
| +8 | 2,098,056 | 8 | tail counter (set AFTER the record is written) |
| +16 | 2,098,064 | 8 | latest counter (start position of the most recent record) |
| +24..127 | | 104 | padding |
| +128 | 2,098,176 | | end (= start of counters metadata) |
Positions are monotonic 64-bit values; the buffer index is `position & (capacity-1)`. Record header is 8 bytes: **length int32 (= 8 + payload, header included)**, **msgTypeId int32 (>=1; -1 = padding)**; record alignment = 8 (= header length); max message = capacity/8; if a record would not fit before the end of the buffer a padding record is written to the end and the record is placed at index 0. (Agrona semantics, sources not local:) a receiver validates a record by re-reading the tail intent counter after copying: if `tailIntent - recordStart > capacity` it was lapped and must discard (`BroadcastReceiver.lappedCount`). The driver is the only writer; all clients are readers and each keeps its own cursor in process memory (nothing per-client is stored in the file).

### 7.7 Client <-> driver command and event type ids (msgTypeId in the records above)
`[official: client/command/ControlProtocolEvents.java:28-145 @1.44.0]`

| to-driver (client commands) | id | to-clients (driver events) | id |
|---|---|---|---|
| ADD_PUBLICATION | 0x01 | ON_ERROR | 0x0F01 |
| REMOVE_PUBLICATION | 0x02 | ON_AVAILABLE_IMAGE | 0x0F02 |
| ADD_EXCLUSIVE_PUBLICATION | 0x03 | ON_PUBLICATION_READY | 0x0F03 |
| ADD_SUBSCRIPTION | 0x04 | ON_OPERATION_SUCCESS | 0x0F04 |
| REMOVE_SUBSCRIPTION | 0x05 | ON_UNAVAILABLE_IMAGE | 0x0F05 |
| CLIENT_KEEPALIVE | 0x06 | ON_EXCLUSIVE_PUBLICATION_READY | 0x0F06 |
| ADD_DESTINATION | 0x07 | ON_SUBSCRIPTION_READY | 0x0F07 |
| REMOVE_DESTINATION | 0x08 | ON_COUNTER_READY | 0x0F08 |
| ADD_COUNTER | 0x09 | ON_UNAVAILABLE_COUNTER | 0x0F09 |
| REMOVE_COUNTER | 0x0A | ON_CLIENT_TIMEOUT | 0x0F0A |
| CLIENT_CLOSE | 0x0B | | |
| ADD_RCV_DESTINATION | 0x0C | | |
| REMOVE_RCV_DESTINATION | 0x0D | | |
| TERMINATE_DRIVER | 0x0E | | |
The `PublicationBuffersReady` message of the original site corresponds to `ON_PUBLICATION_READY` / `ON_EXCLUSIVE_PUBLICATION_READY`; clients send `CLIENT_KEEPALIVE` every 500 ms and are timed out by the driver after `aeron.client.liveness.timeout` (10 s) (`ON_CLIENT_TIMEOUT`, counter `CLIENT_TIMEOUTS`). `[1.47: adds commands ADD_STATIC_COUNTER 0x0F, REJECT_IMAGE 0x10, REMOVE_DESTINATION_BY_ID 0x11 and events ON_STATIC_COUNTER 0x0F0B, ON_PUBLICATION_ERROR 0x0F0C (ControlProtocolEvents.java:101-176 @1.47.0); master further adds GET_NEXT_AVAILABLE_SESSION_ID 0x12 and ON_NEXT_AVAILABLE_SESSION_ID 0x0F0D]`
