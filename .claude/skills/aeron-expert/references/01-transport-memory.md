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
| Client Conductor | Manages client resources; talks to the Media Driver for the app. Checks it is still connected to the Driver Conductor and processes driver messages (new Image available, Publication created confirmation). Runs its duty cycle in its own thread by default (can be INVOKER mode). Keepalive to the driver every 500 ms by default (configurable on the Java Context); must be < client liveness timeout from CnC `[official: Aeron.java:689,865,935-938 @1.44.0 via v10 s2]`. |
| `cnc.dat` | Command And Control file for the Media Driver; central to Aeron. Commands in, responses out, counters, error log (see section 7). |
| Publication log buffer files | Where the app writes. One file per Publication (many allowed, each a different stream of messages). |
| Sender | Exactly **one** Sender, created when the Media Driver is created. Polls each Network Publication log buffer and sends new messages by UDP to the Receiver on the receiving machine. Not used for IPC. |
| Receiver | Exactly **one** Receiver, created with the Media Driver. Only used for Network Publications. Receives UDP packets, finds the right Image log buffer, inserts at the right place. Handles out-of-order messages, sends NAKs for missed messages, etc. |
| Image log buffer files | Only for Network Publications. When up to date, identical to the Publication log buffer on the sending machine (data part identical, a few differences in metadata: EOS position, is-connected, active transport count are written by `PublicationImage`). |
| Driver Conductor | Manages Media Driver resources; loops over a list of jobs (duty cycle): processes new commands from the Client Conductor in `cnc.dat`; detects message loss in Image log buffers being assembled. If loss is unresolved within a certain period it tells the Receiver to send a **NAK** to the Sender, then records the loss in `loss-report.dat`. Also writes the to-driver consumer heartbeat (section 7.5). |
| `loss-report.dat` | Written by the Driver Conductor; records message loss for Network Publications. Output-only for operational monitoring; **not read by Aeron**. Layout in §7.10. |

### 2.5 Why counters in shared memory are free
Updating a counter is a plain memory write by the driver. Because the file is accessible via `/dev/shm`, monitoring tools can open the same file and read live counters with no performance impact on the Media Driver; no separate publishing mechanism is needed. Each counter is a **64-bit number** in its own 128-byte value record (§7.8). Archive and Cluster add their own counters. `[site: aeron-transport/detailed-overview]`

Counter examples: per Publication, a position counter for how far the app has written (`pub-pos`); per Subscription, a position the messages can be read up to (`sub-pos`); counters for the progress of the Sender (`snd-pos`) and Receiver (`rcv-pos`, `rcv-hwm`). `[site]`; counter type ids and labels are in chapter 12.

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
- Session id distinguishes publications sharing a channel and stream. If the application omits `session-id`, DriverConductor allocates ids from a randomly seeded sequence, avoiding configured reserved ids and active collisions. An application can explicitly choose the id on its publication URI. [official: DriverConductor.java:94,2246–2266; PublicationParams.java @1.44.0]
- A subscription selects images by channel and stream. An optional `session-id` parameter filters it to one session; otherwise it polls all matching images. Message order is per session. [official: SubscriptionParams.java @1.44.0]
- The SessionId is available to the app when reading from a Subscription.
- Worked scenario (diagram): Publications 1 (Ch2, Stream4, Session56), 2 (Ch2, Stream5, Session34), 3 (Ch2, Stream5, Session71); Subscription 1 (Ch2, S4), Subscription 2 (Ch2, S5); Subscription 2 reads from both Stream-5 Images (a process on Machine 2 contributes the second publisher).

### 3.4 Slow consumers
A slow reader of Stream 4 (Subscription 1) does not affect another thread reading Stream 5 (Subscription 2) even though both share a Channel.

### 3.5 IPC specifics
No underlying UDP channel; nothing is sent anywhere. Channel `aeron:ipc` minimum: for a Publication it means "don't send via UDP"; for a Subscription it means "read straight from the Publication log buffer, not an Image log buffer". Streams still apply (different Streams = different Publication log buffers). Sessions apply too: multiple Publications for the same Subscription even on one machine, using **Exclusive Publications**.

### 3.6 Late joiners and the join position (network)
A new network image starts at the position in the SETUP frame. An additional subscription on an existing image joins at the minimum of the rebuild position and the existing subscriber positions. See chapter 02 for the full join algorithm and SETUP layout.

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
- Fragments of a message written by a Concurrent Publication are never interleaved with another thread's message (the full aligned length of all fragments is reserved by one getAndAdd before any fragment is written; see §8.7).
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
- File name: `<registrationId>.logbuffer`. A publication’s original registration id comes from the creation command. An incoming network Image gets a fresh driver correlation id on SETUP rather than the subscriber’s add command id. The example publication `2.logbuffer` stores 2 in its metadata. [official: DriverConductor.java:274–308 @1.44.0]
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
`[derived]` sum = 128 + 1,049,344 + 1,048,704 + 4,194,304 + 1,048,576 + 1,048,576 = 8,389,632, rounded up to the 4 KiB file page size = 2049 x 4096 = **8,392,704** bytes. `[master: with counters 8 MiB (metadata 32 MiB derived), error 4 MiB the default file would be 128+1,049,344+1,048,704+33,554,432+8,388,608+4,194,304 = 48,235,520 -> 48,238,592 bytes [derived]; not verified on a running master driver.]`

### 7.4 to-driver and to-clients buffers: purpose
- Client -> driver commands (e.g. create a Publication) go to **to-driver**; driver -> client responses go to **to-clients**. Many Clients may use one driver, so many writers to to-driver and each Client must pick out its own responses.
- **to-driver = [ManyToOneRingBuffer](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/ringbuffer/ManyToOneRingBuffer.java)** (Agrona): many Clients (different processes) write without overwriting each other. Instances are **flyweights**: each process has its own instance; state (head and tail positions, correlation counter, consumer heartbeat) lives in the shared buffer's trailer (section 7.5).
- `nextCorrelationId()` on the ring buffer: an atomically incremented number kept in the trailer; Clients add a correlationId to each command; the driver echoes it in the response in to-clients. Also used wherever an id unique within the driver is needed, e.g. a connecting client calls it to generate its **clientId**, which is added to every message the client sends. A publication log uses the original registration id. A network Image log uses a new driver correlation id.
- **to-clients = broadcast**: single producer (driver), many consumers (Clients); no RingBuffer implements one-to-many so a broadcast abstraction is mapped over the buffer. The driver uses [BroadcastTransmitter](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/broadcast/BroadcastTransmitter.java); each Client uses a [BroadcastReceiver](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/broadcast/BroadcastReceiver.java) (via `CopyBroadcastReceiver`) to poll. A client that is too slow is lapped and loses events (it must detect `lapped count`); clients therefore drain it from their conductor duty cycle.

### 7.5 Many-to-one ring buffer layout (to-driver)
Data region first, **trailer after the data**: total length = capacity + 768, capacity must be a power of two (>= a minimum) so `capacity = length - 768` `[official: C port aeron_rb.h:25-50, aeron_mpsc_rb.c:22-31 @1.44.0; cpp RingBufferDescriptor.h:40-60; Agrona RingBufferDescriptor.java @1.21.1]`.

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
Record alignment = 8 (`2 x sizeof(int32)`). Max message length = **capacity / 8** (default 1 MiB / 8 = 131,072 bytes) `[official: aeron_rb.h:52-59; aeron_mpsc_rb.c:119-137 @1.44.0]`. Producers write the message body then `msgTypeId`, then publish the length; the log-buffer writers use the same publication pattern.

### 7.6 Broadcast buffer layout (to-clients)
Data region first (capacity power of two), then a **128-byte trailer** (`TRAILER_LENGTH = CACHE_LINE_LENGTH*2`) `[official: C port aeron_broadcast_descriptor.h:25-45 @1.44.0; aeron_broadcast_transmitter.c:20-90]`:

| Trailer offset (from end of data) | Absolute in default cnc.dat | Size | Field |
|---|---|---|---|
| +0 | 2,098,048 | 8 | tail intent counter (set BEFORE writing a record = where the tail will be after it) |
| +8 | 2,098,056 | 8 | tail counter (set AFTER the record is written) |
| +16 | 2,098,064 | 8 | latest counter (start position of the most recent record) |
| +24..127 | | 104 | padding |
| +128 | 2,098,176 | | end (= start of counters metadata) |
Positions are monotonic 64-bit values; the buffer index is `position & (capacity-1)`. Record header is 8 bytes: **length int32 (= 8 + payload, header included)**, **msgTypeId int32 (>=1; -1 = padding)**; record alignment = 8 (= header length); max message = capacity/8; if a record would not fit before the end of the buffer a padding record is written to the end and the record is placed at index 0. [official: Agrona BroadcastReceiver.java:184–202 @1.21.1] a receiver validates a record by re-reading the tail intent counter after copying: if `tailIntent - recordStart >= capacity` it was lapped and must discard (`BroadcastReceiver.lappedCount`). The driver is the only writer; all clients are readers and each keeps its own cursor in process memory (nothing per-client is stored in the file).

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
Publication readiness is reported by `ON_PUBLICATION_READY` / `ON_EXCLUSIVE_PUBLICATION_READY`; clients send `CLIENT_KEEPALIVE` every 500 ms by default and are timed out by the driver after `aeron.client.liveness.timeout` (10 s) (`ON_CLIENT_TIMEOUT`, counter `CLIENT_TIMEOUTS`). `[1.47: adds commands ADD_STATIC_COUNTER 0x0F, REJECT_IMAGE 0x10, REMOVE_DESTINATION_BY_ID 0x11 and events ON_STATIC_COUNTER 0x0F0B, ON_PUBLICATION_ERROR 0x0F0C (ControlProtocolEvents.java:101-176 @1.47.0); master further adds GET_NEXT_AVAILABLE_SESSION_ID 0x12 and ON_NEXT_AVAILABLE_SESSION_ID 0x0F0D]`

### 7.8 Counter records and reuse

[official: Agrona CountersReader.java:51–211 @1.21.1; Aeron Configuration.java:178,2018–2020 @1.44.0]

Counter id `i` addresses values at `i × 128` and metadata at `i × 512`, relative to the corresponding buffers. Both records start on cache-line boundaries.

| Values offset | Size | Field |
|---|---|---|
| 0 | 8 | Counter value |
| 8 | 8 | Registration id |
| 16 | 8 | Owner id |
| 24 | 8 | Reference id |
| 32 | 96 | Padding |

| Metadata offset | Size | Field |
|---|---|---|
| 0 | 4 | State: UNUSED 0, ALLOCATED 1, RECLAIMED −1 |
| 4 | 4 | Type id |
| 8 | 8 | Deadline for reuse, encoded as epoch milliseconds; Long.MAX_VALUE for allocated records |
| 16 | 112 | Type-specific key |
| 128 | 4 | Label byte length |
| 132 | 380 | Label bytes |

The default values buffer holds **8,192 counters** (1,048,576 / 128). The metadata buffer is four times the values-buffer size. Interpret the key by counter type and use the counter id as an index only within the current driver mapping. Records can be reclaimed and later reused. The delay is configurable via `aeron.counters.free.to.reuse.timeout`.

### 7.9 Distinct error log

[official: Agrona DistinctErrorLog.java:44–113,252–290 @1.21.1]

Each eight-byte-aligned entry has a 24-byte header. Offsets are 0 record length (i32, including header), 4 observation count (i32), 8 last observation epoch ms (i64), and 16 first observation epoch ms (i64). The exception text starts at 24 and is UTF-8 by default in Java. Publish the nonzero length after initializing the record. Repeated observations update the count and last timestamp.

### 7.10 Loss report

[official: LossReport.java:32–165 and LossReportReader.java @1.44.0]

`loss-report.dat` tracks repeated observations by stream and channel. Each entry begins on a 64-byte boundary. The fixed offsets are 0 observation count (i64), 8 total bytes lost (i64), 16 first epoch ms (i64), 24 last epoch ms (i64), 32 session id (i32), 36 stream id (i32). Offset 40 begins a length-prefixed ASCII channel, aligned to four bytes before the length-prefixed ASCII source. The writer publishes the positive observation count after initializing the entry. Default capacity is 1 MiB.

## 8. Log buffers

[official: LogBufferDescriptor.java:40–60,602–610; MappedRawLog.java:85–116; LogBuffers.java:76–117 @1.44.0] The three equal-sized terms start at offsets `0`, `termLength` and `2 × termLength`. The 4 KiB metadata region starts at `fileLength − 4096`. File length is `align(3 × termLength + 4096, filePageSize)`. Alignment can place padding between the third term and the metadata. Both sizes must be powers of two. Term range is 64 KiB–1 GiB and page range is 4 KiB–1 GiB.

`indexByTermCount = termCount % 3`, `indexByTerm = (termId - initialTermId) % 3`, and `indexByPosition = (position >>> log2(termLength)) % 3`. In Java the term-id subtraction is a signed 32-bit operation before widening, so it follows the term-id wrap from `Integer.MAX_VALUE` to `Integer.MIN_VALUE`. The raw tail packs the term id in the upper 32 bits and the term offset in the lower 32. Readers clamp that offset to the term length. [official: LogBufferDescriptor.java:518–544,633–687 @1.44.0]

**What this is:** the file where a Publication's messages live before being sent (Network) or read directly (IPC). Each log buffer file = **3 equal-length Terms followed by a Metadata section**. Not a persistent store (that is Aeron Archive: recording files on disk). Defined by [LogBufferDescriptor](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/logbuffer/LogBufferDescriptor.java). `[src: aeron-transport/log-buffers]`

```
file offset 0                  : Term 0   (termLength)
file offset termLength         : Term 1   (termLength)
file offset 2*termLength       : Term 2   (termLength)
file offset fileLength − 4096 : Metadata (4 KiB)
```
Example with 64 KiB terms and 4 KiB pages: the file ends at 0x31000 and metadata begins at 0x30000. With 64 KiB pages it ends at 0x40000 and metadata begins at 0x3F000.

### 8.1 How the Terms are used
- Messages go to Term 0 until full, then Term 1, ..., after Term 2 wraps to Term 0 "rather like writing to a ring buffer". Older read messages are overwritten with **zeros** so Term 0 is clean when reused. Looking at a log buffer file usually shows few messages and zeros elsewhere.
- Writers: Concurrent/Exclusive Publication (client). Readers: Subscription (IPC) or the Sender (Network). The consumer regularly feeds back a **receive window**; if it falls behind the window shrinks and ultimately the Publication stops accepting messages (back-pressure upstream). So the log buffer can never overflow.
- Image log buffer: replica on the receiving machine; identical when up to date apart from "one or two small differences in the metadata section". They are likely **cleaned at different rates**, so oldest messages may be zero in one but not the other when comparing.

### 8.2 How terms are created (what the sources say)
- A log buffer file is created when a Publication is created (the driver creates it in response to the client's command; it is the `PublicationBuffersReady` response in to-clients that tells the app the buffers are ready `[src: aeron-transport/source-navigation]`).
- Freshly created with a 64KB term length (before any message): all three Terms are **all zeros** and only the metadata contains values (see section 9 hexdump). The metadata is initialised with: Initial Term Id random; tail counters preset (Term 0 tail carries InitialTermId in its top 32 bits; Terms 1 and 2 preset with InitialTermId-2 and InitialTermId-1, i.e. TermIds that precede it, DERIVED from the example); Active Term Count 0; End of Stream position Long.MAX_VALUE; MTU, term length, page size, default frame header all written.
- Page Size metadata field: "page size in bytes to align all files created by the Media Driver to (set their length to a multiple of). Must be between 4KB (default) and 1GB inclusive. The file system must support the requested size. **Also used to touch a byte in each page of a log buffer file on creation if not using sparse files**." So there are two modes: sparse files (no pre-touching; pages materialise lazily) vs non-sparse (driver touches one byte in each page on creation to force allocation). (Sparse-file property name is not given on these pages.)
- IPC term length can be set via channel URI: `aeron:ipc?term-length=64k`.

### 8.3 Term length, max message length
- Term length: power of 2 between **64 KB and 1 GB inclusive** = **15 valid values** (2^16 .. 2^30).
- **Max message length = termLength / 8, capped at 16 MB.** (DERIVED: for 64KB term -> 8 KB; 128 MB would be the uncapped value for 1 GB, hence the 16 MB cap.)

### 8.4 TermId, ActiveTermCount, rotation (math)

Channel parameters `init-term-id`, `term-id` and `term-offset` can select a nonzero starting position. The driver derives the initial active term count and initializes the corresponding raw tail for this position. [official: DriverConductor.java:1695–1725 @1.44.0]
- 32-bit **TermId**; each Term's TermId = previous TermId + 1. **InitialTermId is randomly generated** on Publication creation (can be **negative**; then numbers move toward zero and "appear to decrease", e.g. -2999, -2998, -2997) and stored in metadata.
- **ActiveTermCount**: starts at 0, increments each time Terms rotate.
- **Active term buffer index = ActiveTermCount % 3**.
- **Active TermId = InitialTermId + ActiveTermCount**.
- At creation Term 0 is active and Terms 1, 2 act as previous terms with TermIds InitialTermId-2 (Term 1) and InitialTermId-1 (Term 2): with InitialTermId 1005 -> Term 1 = 1003, Term 2 = 1004.
- Continues until ActiveTermCount maxes a 32-bit integer ("not in our lifetimes").

Worked example (InitialTermId = 1005):

| ActiveTermCount | Active Term buffer | TermId | Notes |
|---|---|---|---|
| (before) | Term 1 | 1003 | previous term at creation |
| (before) | Term 2 | 1004 | previous term at creation |
| 0 | Term 0 | 1005 | `0 % 3 = 0`; `1005 + 0` |
| 1 | Term 1 | 1006 | Term 0's earlier messages cleaned |
| 2 | Term 2 | 1007 | |
| 3 | Term 0 | 1008 | `3 % 3 = 0`; Term 0 reused for 1008 not 1005; 1005's messages already read and cleaned |

Step narrative: at end of Term 0 rotate -> ActiveTermCount 1, Term 1 active, TermId 1006; end of Term 1 -> 2, Term 2, 1007; end of Term 2 -> 3, Term 0, 1008.

### 8.5 DATA frames and alignment
- A message is written as a **DATA frame**: DATA frame header (**32 bytes**), then payload, then optional unused bytes padding the frame to a **multiple of 32 bytes**. Every frame starts on a 32-byte boundary "for efficiency of operation and reduced latency".
- Worked example: 100-byte message: frame length = 32 + 100 = **132** (this is written into the Frame Length field); aligned frame length = 132 rounded up to a multiple of 32 = **160**; **28** unused bytes; next header at byte 160. (Diagram ticks at 0, 32, 64, 96, 128, 160.)

### 8.6 PAD frames
- If a message will not fit in the remaining space of the Term, the Publication writes a **PAD frame** as the last frame of the Term consuming the remaining space (distinct from per-frame alignment padding), then returns **ADMIN_ACTION** to the app to indicate the Term rotated. A retry writes to the start of the next Term.
- Over the network only the PAD **header** is sent. PAD frames are ignored by Subscriptions (never returned to the app).
- PAD frames in the **middle** of a Term occur when:
  1. An app fails mid-publish -> **blocked message**; the Publication tries to unblock it by replacing it with a PAD frame to skip it (increments the `UNBLOCKED_PUBLICATIONS` system counter).
  2. Rebuilding an Image: a lost DATA frame leaves a gap; if the Subscription is configured **unreliable** (default is **reliable**), Aeron fills the gap with a PAD frame instead of sending a NAK.
- See [DATA frame](https://github.com/aeron-io/aeron/wiki/Transport-Protocol-Specification#data-frame), [PAD frame](https://github.com/aeron-io/aeron/wiki/Transport-Protocol-Specification#padding-frames).

### 8.7 MTU and fragmentation
- Network Publication default **MTU = 1408** (a multiple of 32). IPC Publications default to the same, overridable separately. IPC MTU can be larger, but if you will record the IPC publication with Archive and replay it over the network, the network MTU must be considered.
- When a Publication is created its **mtuLength** is written into the metadata. The client Concurrent/Exclusive Publication reads it, subtracts the DATA header length (32), and keeps it as **maxPayloadLength** (default 1408 - 32 = 1376, DERIVED). A message longer than maxPayloadLength is fragmented.
- Fragmentation: chunks of maxPayloadLength (except the last) in **contiguous** DATA frames that **do not span a Term boundary**; if they do not fit, a PAD frame is written and all fragments go at the start of the next Term. The **total aligned length of all fragments is reserved before any fragment is written**, so for a Concurrent Publication fragments never interleave with another message from another thread. Pre-fragmenting means the Sender has no extra work.
- **B and E flags**: first fragment has B, last has E, middle ones neither; an unfragmented message has **both** B and E.
- Subscription poll calls a `FragmentHandler` per fragment; no reassembly in the Subscription. Use `FragmentAssembler` to get whole messages (it delegates to your handler).

### 8.8 Frame (message) header

[official: HeaderFlyweight.java:43–105 and DataHeaderFlyweight.java:43–63 @1.44.0] The common header covers bytes 0–7. Java type values include PAD 0, DATA 1, NAK 2, SM 3, ERR 4, SETUP 5, RTTM 6, RES 7 and RSP_SETUP 11. ERR already has a type assignment at 1.44.0, and Java's `ErrorFlyweight` appears by 1.47.0. [master: DataHeaderFlyweight additionally defines REVOKED 0x10.] See chapter 02 for the network-control headers.
DATA and PAD frames share the same header ([spec](https://github.com/aeron-io/aeron/wiki/Transport-Protocol-Specification#data-frame)). Fields named on the page: **Frame Length** (header length + data length); **BES flags** (Begin, End, S = end of Stream); **Type** = `HDR_TYPE_DATA` / `HDR_TYPE_PAD`; **Term Offset**; **Session ID**; **Stream ID**; **Term ID**. Header size **32 bytes**.

[official: HeaderFlyweight.java:43–135 and DataHeaderFlyweight.java:43–103 @1.44.0] Offsets below are relative to the start of a DATA header.

| Offset | Size | Field | Evidence in example |
|---|---|---|---|
| 0 | 4 | Frame Length (int32) | `00 04 00 00` = 0x400 = 1024 in first message; 0 in the default header |
| 4 | 1 | Version | `00` (LogInspector: version=0) |
| 5 | 1 | Flags (B/E/S) | `c0` = 0b11000000 (LogInspector `flags=11000000`): B and E set; B = top bit (0x80), E = 0x40, EOS = 0x20 |
| 6 | 2 | Type (uint16) | `01 00` = 1 = DATA (LogInspector `type=1`); PAD = 0 |
| 8 | 4 | Term Offset | `00 00 00 00` for the first frame; 160 in the page's text example |
| 12 | 4 | Session ID | `d9 21 1c 18` = 0x181C21D9 = 404496857 |
| 16 | 4 | Stream ID | `7b 00 00 00` = 123 |
| 20 | 4 | Term ID | `e3 50 43 5f` = 0x5F4350E3 = 1598247139 |
| 24 | 8 | Reserved Value | 0 (LogInspector `reserved-value=0`) |
Each frame header holds its own TermId (all messages in term 1005 have `TermId=1005`) and its own TermOffset (a message at term offset 160 has `TermOffset=160`). Receiver: uses StreamId + SessionId to find the Image log buffer, then TermId + TermOffset to place the packet; "no need for temporary buffers, other data structures or any other overhead". Aligned frame start offsets are multiples of 32.

### 8.9 Log buffer metadata section
Described in LogBufferDescriptor. Field table as given on the page:

| Field | Used in | Description |
|---|---|---|
| Tail Counter 0 | Pub | Tail position for Term 0 (64 bits; top 32 bits contain the TermId) |
| Tail Counter 1 | Pub | Tail position for Term 1 (64 bits; top 32 bits contain the TermId) |
| Tail Counter 2 | Pub | Tail position for Term 2 (64 bits; top 32 bits contain the TermId) |
| Active Term Count | Pub | The active Term count used by the producer of this log. Starts at 0 and increments each time a Term rotates |
| End of Stream Position | Pub/Img | If the stream has ended, this is the end position |
| Is Connected | Pub | Network publications apply the required-receiver check and can simulate connection for spies when configured. IPC publications use their subscriber links. [official: NetworkPublication.java:363–378,912–926; IpcPublication.java @1.44.0] |
| Active Transport Count | Img | Number of active transports for the Image. Written by PublicationImage |
| Registration / Correlation ID | Pub/Img | Original publication registration id or a fresh correlation id allocated to a network Image on SETUP. |
| Initial Term Id | Pub/Img | A random 32-bit number (can be negative) |
| Default Frame Header Length | Pub/Img | Length of the Default Frame Header |
| MTU Length | Pub/Img | When message length + HEADER_LENGTH > MTU Length, the message is fragmented. Should not exceed the network MTU |
| Term Length | Pub/Img | Length of each Term buffer. Power of 2 between 64 KB and 1 GB inclusive |
| Page Size | Pub/Img | Page size in bytes to align all Media Driver-created files to (set length to a multiple of). 4KB (default) .. 1GB inclusive; file system must support it; also used to touch a byte in each page of a log buffer file on creation if not using sparse files |
| Default Frame Header | Pub/Img | Default values written to each 32-byte message header; contains StreamId, SessionId, TermId and other values |

**Offsets within the metadata section** [official: LogBufferDescriptor.java:196–225 @1.44.0]. Its base is `fileLength − 4096`. Padding isolates frequently updated fields on cache lines.

| Part | Offset in metadata | Size | Field | Example value |
|---|---|---|---|---|
| 1 | 0x00 | 8 | Tail Counter 0 | 0x5F4350E300000000 |
| 1 | 0x08 | 8 | Tail Counter 1 | 0x5F4350E100000000 |
| 1 | 0x10 | 8 | Tail Counter 2 | 0x5F4350E200000000 |
| 1 | 0x18 | 4 | Active Term Count | 0 |
| (pad) | 0x1C..0x7F | | padding to next 128-byte boundary | zeros |
| 2 | 0x80 | 8 | End of Stream Position | 0x7FFFFFFFFFFFFFFF (Long.MAX_VALUE) |
| 2 | 0x88 | 4 | Is Connected | 1 (1 = true, 0 = false) |
| 2 | 0x8C | 4 | Active Transport Count | 0 |
| (pad) | 0x90..0xFF | | padding | zeros |
| 3 | 0x100 | 8 | Registration / Correlation ID | 2 (matches `2.logbuffer`) |
| 3 | 0x108 | 4 | Initial Term Id | 0x5F4350E3 |
| 3 | 0x10C | 4 | Default Frame Header Length | 0x20 (32) |
| 3 | 0x110 | 4 | MTU Length | 0x580 (1408) |
| 3 | 0x114 | 4 | Term Length | 0x10000 (64 KB) |
| 3 | 0x118 | 4 | Page Size | 0x1000 (4 KB) |
| (pad) | 0x11C..0x13F | | padding | zeros |
| 4 | 0x140 | 32 | Default Frame Header | see 9 |
| (pad) | 0x160.. to end of page | | zeros; file rounded up to page boundary | |
In the 64 KiB example, the corresponding group bases are 0x30000, 0x30080, 0x30100 and 0x30140. The metadata region is 4,096 bytes and the file ends at 0x31000. [official: LogBufferDescriptor.java:196–225,602–610 @1.44.0]

### 8.10 Tail counters and how a publisher claims space

The raw tail reserves bytes before a frame is committed. Readers load the frame length with acquire/volatile semantics and stop at a nonpositive length. A positive DATA length lets the reader deliver the fragment and advance to the next 32-byte boundary. A positive PAD length advances the position without delivery. [official: HeaderWriter.java:82–91; TermReader.java:63–76 @1.44.0]
- Each Term has a **64-bit tail counter** (rawTail) in metadata: **top 32 bits = TermId, low 32 bits = term offset (tail)** (DERIVED from the example: 0x5F4350E3 00000400 after one 1024-byte message).
- A concurrent publication reserves aligned bytes with atomic fetch-and-add (`getAndAddLong`) on the active raw tail. An exclusive publication uses its local position and ordered tail updates. Rotation uses CAS on the next partition tail and active term count. [official: ConcurrentPublication.java:359–509; ExclusivePublication.java; LogBufferDescriptor.java:665–687 @1.44.0]
- Position (DERIVED from LogInspector output): position = (termId - initialTermId) x termLength + termOffset. E.g. Index 1: termId = initial-2 -> position -131072 = -2 x 65536; Index 2: initial-1 -> -65536; Index 0 -> 0.
- If a message does not fit in the remaining space, a PAD frame fills the rest and ADMIN_ACTION is returned (see 8.6).

---

## 9. Worked hexdump example (64 KB term, full)

`[src: aeron-transport/log-buffer-example]` Created a Publication with term length 64KB; before any message the log buffer is (`hd`; `*` means previous line repeated):
```
00000000  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|      // term 0
*
00010000  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|      // term 1
*
00020000  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|      // term 2
*
00030000  00 00 00 00 e3 50 43 5f  00 00 00 00 e1 50 43 5f  |.....PC_.....PC_|      // metadata part 1
00030010  00 00 00 00 e2 50 43 5f  00 00 00 00 00 00 00 00  |.....PC_........|
00030020  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
*
00030080  ff ff ff ff ff ff ff 7f  01 00 00 00 00 00 00 00  |................|      // metadata part 2
00030090  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
*
00030100  02 00 00 00 00 00 00 00  e3 50 43 5f 20 00 00 00  |.........PC_ ...|      // metadata part 3
00030110  80 05 00 00 00 00 01 00  00 10 00 00 00 00 00 00  |................|
00030120  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
*
00030140  00 00 00 00 00 c0 01 00  00 00 00 00 d9 21 1c 18  |.............!..|      // metadata part 4
00030150  7b 00 00 00 e3 50 43 5f  00 00 00 00 00 00 00 00  |{....PC_........|
00030160  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
*
00031000
```
Term length 0x010000 = 64KB: three zero terms end at 0x030000 where metadata starts. Metadata is 4 parts, each data followed by padding to a multiple of cache-line size; unrelated parts on different cache lines (false sharing).

Part 1 at 0x00030000:
```
0x5F4350E300000000: Tail Counter 0 (note the term id in the top 32 bits)
0x5F4350E100000000: Tail Counter 1
0x5F4350E200000000: Tail Counter 2
0x00000000: Active Term Count
```
Part 2 at 0x00030080:
```
0x7FFFFFFFFFFFFFFF: End of Stream Position (Long.MAX_VALUE)
0x00000001: Is Connected (1 == true; 0 == false)
0x00000000: Active Transport Count
```
Part 3 at 0x00030100:
```
0x0000000000000002: Registration / Correlation ID (this matches the number in the log buffer filename)
0x5F4350E3: Initial Term Id (randomly generated)
0x00000020: Default Frame Header Length (32 bytes)
0x00000580: MTU Length (1408 in decimal)
0x00010000: Term Length (64KB)
0x00001000: Page Size (4KB)
```
Part 4 at 0x00030140: the **Default Frame Header** (defaults for the [Data Frame Header](https://github.com/aeron-io/aeron/wiki/Transport-Protocol-Specification#data-frame) written before every data frame). File ends with zeros, rounding up to the 4KB page boundary: length **0x00031000**.
```
0x181C21D9: Session Id (404496857)
0x0000007B: Stream Id (123)
0x5F4350E3: Term Id (1598247139)
```
Decoded by me (DERIVED): bytes 0-3 frame length 0; byte 4 version 0; byte 5 flags 0xC0; bytes 6-7 type 1; bytes 8-11 term offset 0; 12-15 session; 16-19 stream; 20-23 term id; 24-31 reserved 0. Tail Counter TermIds: 0x5F4350E3 = initial; ...E1 = initial-2; ...E2 = initial-1.

### 9.1 LogInspector output
[LogInspector](https://github.com/aeron-io/aeron/blob/master/aeron-samples/src/main/java/io/aeron/samples/LogInspector.java) decodes log buffer files, printing metadata first:
```
======================================================================
Sun Nov 19 12:29:09 GMT 2023 Inspection dump for /tmp/aeron-logbuffers/2.logbuffer
======================================================================
   Is connected: true
Initial term id: 1598247139
     Term count: 0
   Active index: 0
    Term length: 65536
     MTU length: 1408
      Page size: 4096
   EOS position: 9223372036854775807

default DATA Header{frame-length=0 version=0 flags=11000000 type=1 term-offset=0 session-id=404496857 stream-id=123 term-id=1598247139 reserved-value=0}

Index 0 Term Meta Data termOffset=0 termId=1598247139 rawTail=6864419192930566144 position=0
Index 1 Term Meta Data termOffset=0 termId=1598247137 rawTail=6864419184340631552 position=-131072
Index 2 Term Meta Data termOffset=0 termId=1598247138 rawTail=6864419188635598848 position=-65536
... (term buffer contents follows) ...
```

### 9.2 After writing the first message
Message total (header + payload) = **1024 bytes** (the page says "1024 bytes in length minus the length of the header (32 bytes), so the overall length including the header was 1024"; i.e. payload = 992 bytes (DERIVED: 62 x 16)). Payload is the 16-byte pattern `<msgXXX-partYYY>` repeated.
```
00000000  00 04 00 00 00 c0 01 00  00 00 00 00 d9 21 1c 18  |.............!..|
00000010  7b 00 00 00 e3 50 43 5f  00 00 00 00 00 00 00 00  |{....PC_........|
00000020  3c 6d 73 67 30 30 31 2d  70 61 72 74 30 30 30 3e  |<msg001-part000>|
00000030  3c 6d 73 67 30 30 31 2d  70 61 72 74 30 30 31 3e  |<msg001-part001>|
-- other parts omitted for clarity --
000003e0  3c 6d 73 67 30 30 31 2d  70 61 72 74 30 36 30 3e  |<msg001-part060>|
000003f0  3c 6d 73 67 30 30 31 2d  70 61 72 74 30 36 31 3e  |<msg001-part061>|

-- then in the metadata section --
00030000  00 04 00 00 e3 50 43 5f  00 00 00 00 e1 50 43 5f  |.....PC_.....PC_|
```
- 32-byte header at byte 0, message at 0x20; last byte at 0x03FF. Header's SessionId, StreamId, TermId copied from the Default Frame Header. Header frame length 0x00000400 (= 1024, header + message). 1024 is a multiple of 32 so no alignment padding.
- Metadata: Tail Counter 0 increased by 1024 to **0x5F4350E300000400**.

---

## 10. Navigating the source (Transport)

`[src: aeron-transport/source-navigation]` Domain model maps directly onto classes. Entry points:

**Client side**
- [`Aeron`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Aeron.java): `addPublication()`, `addExclusivePublication()`, `addSubscription()` (app thread).
- [`ClientConductor`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ClientConductor.java): `doWork()` duty cycle, own thread by default.
- [`ConcurrentPublication`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ConcurrentPublication.java): `offer()/tryClaim()` multi-thread write.
- [`ExclusivePublication`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ExclusivePublication.java): `offer()/tryClaim()` single thread.
- [`Subscription`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Subscription.java): `poll()`.
- [`Image`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Image.java): `poll()` reads from a Term; used by `Subscription.poll()`.

**Media Driver**
- [`DriverConductor`](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/DriverConductor.java), [`Sender`](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/Sender.java), [`Receiver`](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/Receiver.java): each `doWork()` duty cycle, own thread by default.
- `NetworkPublication`: `send()` (called by Sender thread); `updatePublisherPositionAndLimit()` updates `pub-pos` and `pub-lmt` (called by Driver Conductor thread).
- `IpcPublication`: `updatePublisherPositionAndLimit()` (Driver Conductor thread).
- [`PublicationImage`](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/PublicationImage.java): `trackRebuild()` detects loss, updates `rcv-pos` and `rcv-hwm`, schedules a Status Message.

**Navigation example: `Aeron.addPublication(channel, streamId)`**
Application thread:
1. `Aeron.addPublication` -> `ClientConductor.addPublication` -> `DriverProxy.addPublication` ([DriverProxy](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/DriverProxy.java)).
2. Uses a [`PublicationMessageFlyweight`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/command/PublicationMessageFlyweight.java) to write a `PublicationMessage` into `toDriverCommandBuffer` = the **to-driver ring buffer in cnc.dat**; then waits for a response.
(Proxy pattern: client cannot call the DriverConductor directly - different process.)

Finding the reader: look at usages of a getter such as `channel()` on the flyweight -> only called from `ClientCommandAdapter.addPublication()` <- `ClientCommandAdapter.onMessage()` (callback of [ControlledMessageHandler](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/ControlledMessageHandler.java) called from a [RingBuffer](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/ringbuffer/RingBuffer.java)). `ClientCommandAdapter` is created in DriverConductor, which calls `receive()` in `doWork()`, which calls `toDriverCommands.controlledRead()`.

DriverConductor thread:
`DriverConductor.doWork()` -> `ClientCommandAdapter.receive()` -> `RingBuffer.controlledRead()` -> `ClientCommandAdapter.onMessage()` -> `ClientCommandAdapter.addPublication()` (branches IPC vs Network) -> for Network: `DriverConductor.onAddNetworkPublication()` -> `DriverConductor.getOrCreateSendChannelEndpoint()` -> `SenderProxy.registerSendChannelEndpoint()`.
(Adapter pattern: reading a typed message from a buffer and dispatching on type.) SenderProxy: if the Sender runs on the same thread as the DriverConductor (threading model), it invokes `Sender.onRegisterSendChannelEndpoint()` directly; otherwise it adds a Runnable to a command queue (injected into SenderProxy and Sender) that the Sender drains in `doWork()`. Finally `ClientProxy.onPublicationReady()` writes a **PublicationBuffersReady** message into the cnc.dat **to-clients** buffer; the app thread polling in a loop sees it.
Beware: classes like NetworkPublication are shared by the Driver Conductor and Sender threads; all calls originate from one of their `doWork()`s.

---

## Expert FAQ

1. **What files does the Media Driver create and where?** `cnc.dat`, `loss-report.dat`, `publications/<regId>.logbuffer`, `images/<regId>.logbuffer`, as memory-mapped files in the configured Aeron directory. The Java default uses `/dev/shm/aeron-<user>` on Linux when available, and the temporary directory otherwise.
2. **What does the number in `N.logbuffer` mean?** It is the publication’s original registration id or the driver-assigned network Image correlation id. The metadata at 0x100 stores the same ID used in the filename. [official: DriverConductor.java:1678–1695,1726–1736 @1.44.0]
3. **How is a log buffer file laid out?** Three equal terms, optional page-alignment padding, then 4 KiB of metadata. Compute the metadata start as file length minus 4,096.
4. **What are valid term lengths?** Powers of 2 from 64 KB to 1 GB inclusive: 15 values.
5. **Max message length?** termLength / 8, capped at 16 MB. 64 KB term -> 8 KB.
6. **How do I find the current term buffer and TermId?** index = ActiveTermCount % 3; TermId = InitialTermId + ActiveTermCount.
7. **InitialTermId=1005: ActiveTermCount 3 means?** Term 0, TermId 1008. (Term 0 was 1005 earlier; Term 1 and 2 at creation = 1003, 1004.)
8. **Can InitialTermId be negative?** Yes (random 32-bit). Same logic; TermIds count up toward zero and look like they decrease in magnitude (-2999, -2998, -2997).
9. **When does ActiveTermCount overflow?** When it maxes a 32-bit integer ("not in our lifetimes").
10. **What is in a tail counter?** 64 bits: top 32 = TermId, low 32 = offset within the Term (example 0x5F4350E300000400 = termId 0x5F4350E3 at offset 1024).
11. **How are tail counters initialised?** Term 0's tail has InitialTermId in the top half; Term 1 has InitialTermId-2, Term 2 has InitialTermId-1 (example: E3, E1, E2). Hence LogInspector position for index 1 = -131072, index 2 = -65536.
12. **How does a publisher claim space in the log?** A concurrent publication uses an atomic fetch-and-add on the raw tail. An exclusive publication advances its local position and publishes the tail. Frame length becomes positive after the frame has been written.
13. **Why do fragments of one message never interleave with another message's fragments?** The full aligned length of all fragments is reserved in one step before writing.
14. **What happens if a message doesn't fit in the rest of the Term?** A PAD frame fills the remainder; the offer returns ADMIN_ACTION (Term rotated); a retry lands at the start of the next Term.
15. **Do Subscriptions see PAD frames?** No, they are skipped. Over the network only the PAD header is sent.
16. **When can PAD frames appear mid-Term?** (a) Unblocking a message whose publisher died mid-write (counter `UNBLOCKED_PUBLICATIONS`), (b) unreliable subscription gap fill instead of NAK on a lost frame.
17. **What is the data frame header size and alignment?** 32 bytes; frames start on 32-byte boundaries; frame length excludes alignment padding (100-byte msg: length 132, aligned 160, 28 unused).
18. **What header fields are present?** Length at 0, version at 4, flags at 5, type at 6, term offset at 8, session id at 12, stream id at 16, term id at 20 and reserved value at 24. See §8.8.
19. **What do flags 0xC0 mean?** B and E both set: an unfragmented message (LogInspector shows flags=11000000).
20. **Default MTU?** 1408 for Network; IPC defaults the same but separately overridable. maxPayloadLength = MTU - 32 = 1376.
21. **Why is the default MTU 1408?** Page only notes it is a multiple of 32; metadata MTU should not exceed the network MTU.
22. **Is a log buffer persistent?** No; Archive records to disk.
23. **How does Aeron prevent log buffer overflow?** The consumer's receive window feeds back; the Publication stops accepting messages (back-pressure) when the consumer lags.
24. **Why are old messages zero in the file?** Consumed data is cleaned (zeroed) so a Term is clean when reused; Pub and Image are cleaned at different rates.
25. **How big is default `cnc.dat`?** 8,392,704 bytes: 128 + 1,049,344 + 1,048,704 + 4,194,304 + 1,048,576 + 1,048,576 = 8,389,632, rounded up to 4 KB.
26. **What's in the 48-byte cnc header?** Version(4), to-driver len(4), to-clients len(4), counters metadata len(4), counters values len(4), error log len(4), client liveness timeout(8; 10 s = 10,000,000,000 ns), driver start timestamp(8; epoch ms), driver PID(8). Aligned to 128.
27. **Why is the to-driver length 0x00100300?** 1 MB ring buffer data + 0x300 (768) bytes of ring buffer metadata. To-clients 0x00100080 = 1 MB + 0x80 (128) broadcast metadata.
28. **Why does to-clients use broadcast, not a ring buffer?** One producer (driver), many consumers (clients); no RingBuffer supports one-to-many.
29. **How do clients match responses to commands?** The correlationId from `nextCorrelationId()` is added to the command and echoed by the driver; clientId is also drawn from it.
30. **How many counters fit by default?** 8,192. Each uses a 128-byte value record and a 512-byte metadata record. See §7.8.
31. **Why are counter values 128 bytes apart?** Padding to avoid false sharing between counters written by different threads.
32. **How do I locate counter N?** metadataOffset = N x metadata record length (in the Counters Metadata buffer); value offset = N x value record length (in the Counters Values buffer).
33. **How does the driver detect another running driver?** Reads the consumer heartbeat in the to-driver buffer (updated every 1 s); if the last heartbeat is within 10 s the new driver exits with an error.
34. **What happens to the directory on driver start?** If no live driver, the entire shared memory directory is deleted; no state (like counters) survives.
35. **Concurrent vs Exclusive and SessionIds?** Concurrent API objects on one machine for the same Channel+StreamId share one log buffer and SessionId; each Exclusive has its own log buffer and SessionId.
36. **Does message order hold across sessions?** No. Guaranteed within one log buffer/session only; Subscriptions read Images round-robin, and different Subscriptions may interleave differently.
37. **Is a Subscription thread-safe?** No; create one per thread.
38. **Which threading mode is default?** DEDICATED (3 threads); INVOKER 0, SHARED 1, SHARED_NETWORK 2.
39. **What is the Page Size field for?** All driver-created files have lengths that are multiples of it (4 KB..1 GB); also used to touch a byte in each page at creation when not using sparse files.
40. **What does the Receiver do with a UDP packet?** Reads TermId/TermOffset from the first frame header and copies the whole packet to that location in the Image log buffer (after finding the Image by StreamId and SessionId).
41. **What does loss-report.dat contain?** Loss recorded by the Driver Conductor when loss in an Image persists; output only, not read by Aeron.
42. **How do I inspect a log buffer?** `LogInspector` (aeron-samples) prints metadata (is connected, initial term id, term count, active index, term length, MTU, page size, EOS position, default DATA header, per-index rawTail/position) then term contents; or `hd`.
43. **What is the first message example's tail after writing 1024 bytes?** Tail Counter 0 = 0x5F4350E300000400.
44. **Which source class reads commands in the driver?** `ClientCommandAdapter` via `RingBuffer.controlledRead()` from `DriverConductor.doWork()`.
45. **Which thread calls what?** `NetworkPublication.send()` from Sender; `updatePublisherPositionAndLimit()` from Driver Conductor; `PublicationImage.trackRebuild()` updates `rcv-pos`, `rcv-hwm`.

---

## Quick reference

| Item | Value |
|---|---|
| Files | `cnc.dat`, `loss-report.dat`, `publications/<regId>.logbuffer`, `images/<regId>.logbuffer` (memory-mapped files in the configured Aeron directory) |
| Log buffer layout | Three equal terms, optional alignment padding, then 4 KiB metadata starting at file length − 4,096 |
| Term length | 2^16 .. 2^30 (64 KB - 1 GB); max msg = termLength/8, <= 16 MB |
| Active term / id | `count % 3`; `InitialTermId + count` |
| Tail counter | 64-bit: TermId (hi 32) / term offset (lo 32) |
| Frame header | 32 bytes: 0 len(4), 4 ver(1), 5 flags(1), 6 type(2), 8 termOffset(4), 12 session(4), 16 stream(4), 20 termId(4), 24 reservedValue(8) |
| Frame alignment | 32 bytes |
| DATA flags | BEGIN 0x80, END 0x40, EOS 0x20. Unfragmented DATA uses BEGIN + END (0xC0). |
| UDP and IPC defaults | MTU 1,408 B (payload max 1,376 B); default term length 16 MiB UDP, 64 MiB IPC |
| Page size | default 4 KB, up to 1 GB |
| Metadata offsets (from section start) | 0x00 tail0, 0x08 tail1, 0x10 tail2, 0x18 activeTermCount, 0x80 EOS pos, 0x88 isConnected, 0x8C activeTransportCount, 0x100 regId(8), 0x108 initialTermId, 0x10C hdrLen, 0x110 MTU, 0x114 termLen, 0x118 pageSize, 0x140 default frame header (32B) |
| Network Image metadata | The receiver-side Image correlation ID identifies the Image, names the log file, and is stored at metadata offset 0x100. |
| Connected flag | Set according to driver connection state. For a network publication, configured simulated connection can count a local spy. |
| Example 64KB log file | metadata at 0x30000, file end 0x31000 |
| cnc.dat header | 48 B (aligned 128): ver, 5 lengths, liveness timeout 10 s, start ts, PID |
| Default cnc sections | to-driver 1 MB + 0x300; to-clients 1 MB + 0x80; counters meta 4 MB; counter values 1 MB; error log 1 MB; total 8,389,632 -> 8,392,704 file |
| Multi-driver check | Heartbeat at the configured driver timer interval (1 s default). `aeron.driver.timeout` defaults to 10 s. `aeron.dir.delete.on.start=true` skips the liveness check. |
| Threading modes | INVOKER (caller), SHARED (1 thread), SHARED_NETWORK (2), DEDICATED (3, default) |
| Subscriptions | reliable by default; not thread-safe; round-robin over Images |
| Counter capacity | 8,192 by default, 128 B per value record and 512 B per metadata record |
| Default CnC section starts | 128, 1,049,472, 2,098,176, 6,292,480, 7,341,056 |
| Frame commit | Read length with acquire semantics; positive is ready, PAD advances without delivery |

## Open / unverified

The Java layouts use the Agrona 1.21.1 dependency preferred by Aeron 1.44.0. C/C++ consumers should check their matching language and release implementation when interpreting newer fields.
