# Chapter 01 - Aeron Transport: architecture, shared memory, log buffers, cnc.dat

Sources: theaeronfiles.com pages `overview/aeron-transport`, `aeron-transport/{detailed-overview, messaging-terminology, channels-streams-sessions, cardinalities, client-concurrency-model, running-aeron, transport-files, cnc-dat, log-buffers, log-buffer-example, source-navigation}` (Transport is described as of Aeron late-2023). Tags like `[src: aeron-transport/log-buffers]` trace each fact. Labels: `(DERIVED)` = computed by me from source numbers/hexdumps; `(OUTSIDE-SOURCE: ...)` = background knowledge not on the pages; `(UNVERIFIED)` = unsure.

Notation: "Pub" = Publication log buffer, "Img" = Image log buffer. Byte order in all hexdumps is little-endian (x86 `hd` output); multi-byte values read right-to-left within a field.

---

## 1. Big picture and vocabulary

**What this is:** Aeron Transport is a low-level, unidirectional, non-brokered message transport. Applications ("Aeron Clients") never touch the network: they write into (publication) and read from (subscription) memory-mapped shared memory files; a per-machine **Media Driver** moves bytes between those files and UDP. `[src: overview/aeron-transport]`

### 1.1 The 10,000 ft flow (network, two machines)
1. App 1 (Aeron Client 1) calls the Client API and writes a message into a shared memory buffer dedicated to sending to App 2 = **writing to a publication**.
2. Media Driver 1 polls that buffer, reads the message and sends it in a UDP packet to Media Driver 2 = **sending**.
3. Media Driver 2 polls the network, reads the UDP packet into a shared memory buffer dedicated to messages from App 1 = **receiving**.
4. App 2 polls that shared memory buffer and reads the message = **reading from a subscription**.
`[src: overview/aeron-transport]`

### 1.2 IPC (same machine)
- Messages between applications on one machine skip UDP. The Media Driver still has admin duties (including creating the shared memory buffer) but is not involved in message transfer.
- Very like passing messages across threads via a ring buffer, except it works across processes; both sides access the same buffer "no differently to their local heap memory".
- With IPC the **publication** and **subscription** steps exist; **sending** and **receiving** do not.
`[src: overview/aeron-transport]`

### 1.3 Properties worth remembering
| Property | Fact |
|---|---|
| Brokered? | No. No store-and-forward; recipient must be online for sender to send. (Persistence is Aeron Archive's job.) |
| Direction | Unidirectional. A reply needs a second channel in reverse; messages usually carry a correlation id to match responses. |
| Media Driver count | One Media Driver per machine running Aeron apps; many apps share it. |
| Media Driver execution | Standalone process, or embedded in a (Java) app. Two implementations: C and Java (either may run standalone). |
| App overhead | Sending = just writing to shared memory; receiving = just polling a subscription buffer; network shipping done by the driver in the background. |
`[src: overview/aeron-transport]`

### 1.4 Messaging terminology (message -> fragment -> frame -> packet)
`[src: aeron-transport/messaging-terminology]`
- Application passes **messages** to a Publication.
- The Publication breaks large messages into **fragments** based on the MTU. A message that fits in an MTU is not fragmented (can be called a message or a fragment).
- The Publication writes fragments into the log buffer in **DATA frames**. The log buffer may also contain **PAD frames**, especially at the end of a Term. Every frame starts with a frame header.
- The Sender sends as many **contiguous frames** as fit in the MTU per UDP packet. It does not care about message boundaries nor whether frames are DATA or PAD. Example: Packet 2 contained Data Frame 2, Data Frame 3 and the PAD frame. When a PAD frame is sent, **only its header** is sent.
- The Receiver reads TermId and TermOffset from the **first frame header** in the packet, then copies the **whole packet** to that position in the Image log buffer, never looking at anything after the first frame. This recreates DF2, DF3 and the PAD.
- A Subscription poll returns **fragments** to the app; it does **not** wait for all fragments of a message before returning them.
- To reconstruct whole messages use a `FragmentAssembler` (copies each fragment into a reassembly buffer). [FragmentAssembler](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/FragmentAssembler.java), [FragmentHandler](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/logbuffer/FragmentHandler.java)

---

## 2. Components and how they map to files

**What this is:** the detailed picture of which process/thread owns which shared-memory file. Shared memory files: `cnc.dat`, `loss-report.dat`, publication log buffers, image log buffers. `[src: aeron-transport/detailed-overview]`

### 2.1 Two kinds of Publication (driver side) x two kinds of API object (client side)
- **Driver-side** (what happens after a message is in the log buffer): `NetworkPublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/NetworkPublication.java)) -> Sender sends it over UDP; `IpcPublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/IpcPublication.java)) -> Subscriptions read the same log buffer directly.
- **Client-side API objects** (only to let the app write into the Publication log buffer): `ConcurrentPublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ConcurrentPublication.java)) and `ExclusivePublication` ([source](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ExclusivePublication.java)).
- The two client-side and two driver-side types are **orthogonal; all four combinations are allowed**. `[src: aeron-transport/client-concurrency-model]`

### 2.2 Network publication path (steps)
`[src: aeron-transport/detailed-overview]`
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
| Client Conductor | Manages client resources; talks to the Media Driver for the app. Checks it is still connected to the Driver Conductor and processes driver messages (new Image available, Publication created confirmation). Runs its duty cycle in its own thread by default (can be INVOKER mode). |
| `cnc.dat` | Command And Control file for the Media Driver; central to Aeron. Commands in, responses out, counters (see section 5). |
| Publication log buffer files | Where the app writes. One file per Publication (many allowed, each a different stream of messages). |
| Sender | Exactly **one** Sender, created when the Media Driver is created. Polls each Network Publication log buffer and sends new messages by UDP to the Receiver on the receiving machine. Not used for IPC. |
| Receiver | Exactly **one** Receiver, created with the Media Driver. Only used for Network Publications. Receives UDP packets, finds the right Image log buffer, inserts at the right place. Handles out-of-order messages, sends NAKs for missed messages, etc. |
| Image log buffer files | Only for Network Publications. When up to date, identical to the Publication log buffer on the sending machine (data part identical, a few differences in metadata). |
| Driver Conductor | Manages Media Driver resources; loops over a list of jobs (duty cycle): processes new commands from the Client Conductor in `cnc.dat`; detects message loss in Image log buffers being assembled. If loss is unresolved within a certain period it tells the Receiver to send a **NAK** to the Sender, then records the loss in `loss-report.dat`. |
| `loss-report.dat` | Written by the Driver Conductor; records message loss for Network Publications. Output-only for operational monitoring; **not read by Aeron**. |

### 2.5 Why counters in shared memory are free
Updating a counter is a plain memory write by the driver. Because the file is accessible via `/dev/shm`, monitoring tools can open the same file and read live counters with no performance impact on the Media Driver; no separate publishing mechanism is needed. Each counter is a **64-bit number**. Archive and Cluster add their own counters. `[src: aeron-transport/detailed-overview]`

Counter examples: per Publication, a position counter for how far the app has written (`pub-pos`); per Subscription, a position the messages can be read up to; counters for the progress of the Sender and Receiver. `[src: aeron-transport/detailed-overview]`

---

## 3. Channels, Streams, Sessions

**What this is:** the addressing tuple that identifies a log buffer: (Channel, StreamId, SessionId). `[src: aeron-transport/channels-streams-sessions]`

### 3.1 Channel
- A **Channel** is a URI telling Aeron how to find the receiving side of a Publication; it specifies IPC vs UDP, and for UDP the host and port. Required when creating a Publication or Subscription. For a Publication it decides whether a Network or IPC Publication is created. There is only **one kind of Subscription**.
- **IPC**: URI must start `aeron:ipc`; may have params, e.g. `aeron:ipc?term-length=64k`. Written to a local Publication log buffer; Sender/Receiver not involved. An IPC Subscription reads directly from the **Publication** log buffer, not an Image log buffer.
- **Network**: URI must start `aeron:udp`; requires an `endpoint` param on the Receiver, e.g. `aeron:udp?endpoint=192.168.0.1:40456`; more params joined with `|`, e.g. `aeron:udp?endpoint=192.168.0.1:40456|interface=192.168.0.3`.
- Detailed channel config: [Channel Configuration wiki](https://github.com/aeron-io/aeron/wiki/Channel-Configuration).
- Diagram facts: on the sender the Publication API object and its log buffer are specific to the channel; the Sender sends over a UDP channel to the endpoint; the Receiver puts messages into an Image log buffer (a replica, so also channel-specific); the Subscription is also channel-specific.

### 3.2 Stream (StreamId)
- An integer that distinguishes streams ("conversations") over a Channel; the app allocates StreamIds however it likes. Creating a Publication/Subscription takes a (Channel, StreamId).
- Multiple streams over a channel share the same underlying UDP channel (good for performance) but this is an internal detail; no public app-level feature uses the sharing.
- The StreamId is written in each frame header at publish time. On receipt the Receiver knows the Channel because **each underlying UDP channel maps to one Aeron Channel**, and uses the StreamId in the header to pick the Image log buffer.

### 3.3 Session (SessionId)
- Distinguishes different Publications (multiple publishers) for a Subscription. The app supplies Channel + StreamId only; **Aeron generates a randomized SessionId (integer)** and the Publication is specific to the (Channel, StreamId, SessionId) tuple. The SessionId is written in each frame header next to the StreamId; the Receiver uses it to choose the Image log buffer when several Publications share Channel+StreamId.
- A **Subscription is specific to Channel + StreamId, not SessionId**. It reads from **all** Image log buffers for its Channel+StreamId in **round-robin** order. Ordering **within** a session (one Image log buffer) is guaranteed; ordering **across** sessions is **not**.
- The SessionId is available to the app when reading from a Subscription.
- Worked scenario (diagram): Publications 1 (Ch2, Stream4, Session56), 2 (Ch2, Stream5, Session34), 3 (Ch2, Stream5, Session71); Subscription 1 (Ch2, S4), Subscription 2 (Ch2, S5); Subscription 2 reads from both Stream-5 Images (a process on Machine 2 contributes the second publisher).

### 3.4 Slow consumers
A slow reader of Stream 4 (Subscription 1) does not affect another thread reading Stream 5 (Subscription 2) even though both share a Channel.

### 3.5 IPC specifics
No underlying UDP channel; nothing is sent anywhere. Channel `aeron:ipc` minimum: for a Publication it means "don't send via UDP"; for a Subscription it means "read straight from the Publication log buffer, not an Image log buffer". Streams still apply (different Streams = different Publication log buffers). Sessions apply too: multiple Publications for the same Subscription even on one machine, using **Exclusive Publications**.

---

## 4. Client concurrency model, cardinalities

**What this is:** Concurrent vs Exclusive Publications, and how many writers/readers/log buffers can exist per (Channel, StreamId). `[src: aeron-transport/client-concurrency-model, aeron-transport/cardinalities]` (Complements the [Client Concurrency Model wiki](https://github.com/aeron-io/aeron/wiki/Client-Concurrency-Model).)

### 4.1 API methods
```
Aeron.addPublication(channel, streamId)            // creates a ConcurrentPublication
Aeron.addExclusivePublication(channel, streamId)
```
### 4.2 Concurrent vs Exclusive
| | ConcurrentPublication | ExclusivePublication |
|---|---|---|
| Thread safety | Safe for multiple threads **and multiple processes on the machine** | None; **one thread only** (no thread-safety code; faster) |
| Reserving space | Uses a **CAS** ([compare-and-swap](https://en.wikipedia.org/wiki/Compare-and-swap)) to bump the tail position in the log buffer to reserve space; safe across threads/processes; any API object may write | Faster non-thread-safe ops, [Single Writer Principle](https://mechanical-sympathy.blogspot.com/2011/09/single-writer-principle.html) |
| Log buffer | **Shared**: first Concurrent Publication for (Channel, StreamId) makes the driver create the log buffer; later ones (even from other processes on the same driver) get a new API object writing to the **same** log buffer | **Own** log buffer, never shared. A second Exclusive (or even a Concurrent) Publication for the same Channel+StreamId gets its own log buffer; the Subscription iterates over both |
| SessionId | All Concurrent API objects on the machine for that Channel+StreamId share one log buffer and thus **one SessionId** (subscriber cannot tell which API object wrote a message) | Each has its own log buffer thus its own SessionId |
- Data format in the log buffer is **identical** for both; only write thread-safety differs.
- Concurrent publications on a *different machine* have a different log buffer (different driver) and a different SessionId. SessionIds "belong to the log buffer files".
- Fragments of a message written by a Concurrent Publication are never interleaved with another thread's message (full aligned length reserved up front; see 7.6).

### 4.3 Subscriptions
One kind only (not varying by Concurrent/Exclusive or Network/IPC). **Not thread-safe**; one thread each; but multiple Subscriptions per (Channel, StreamId) are allowed. Each Subscription tracks its **own position in each log buffer** it reads. With >1 log buffer and >1 Subscription, Subscriptions may iterate the log buffers in different orders and see different cross-session interleavings.

### 4.4 Cardinality worked example (Channel/StreamId fixed; log buffer names are registration ids)
Machine 1: Aeron Client 1 has Publication 23 (Concurrent) and Exclusive Publication 7; Aeron Client 2 has Publication 23 (the same Concurrent log buffer, same session = Session 2... diagram labels Session 2 / Session 4). Files: `publications/23.logbuffer`, `publications/7.logbuffer`. Machine 2: `images/47.logbuffer` (replica of 23), `images/15.logbuffer` (replica of 7). Aeron Client 3 (Subscriptions 5 and 6) and Aeron Client 4 (Subscription 8) read. The numbers are **registration ids** (ids generated inside the Media Driver) and are unlikely to match across machines. Steps:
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

`[src: aeron-transport/running-aeron]` Four major components are **Agrona Agents** (duty-cycle objects; thread control separate): Client Conductor, Driver Conductor, Sender, Receiver. See [threading mode wiki](https://github.com/aeron-io/aeron/wiki/Thread-Utilisation), [C Media Driver wiki](https://github.com/aeron-io/aeron/wiki/C-Media-Driver-Operation).

- Media Driver can run in its own JVM (usual), embedded in an app, or be the C Media Driver (standalone, best performance). It contains **three** Agents: Driver Conductor, Sender, Receiver.

| Threading mode | Threads | Behaviour |
|---|---|---|
| INVOKER | 0 | No threads created; driver must be embedded; app invokes agents' duty cycles. Useful for low-CPU systems. |
| SHARED | 1 | One thread, a CompositeAgent drives all 3 agents. |
| SHARED_NETWORK | 2 | One thread for Driver Conductor; one thread for CompositeAgent(Sender + Receiver). |
| DEDICATED | 3 | **Default**: one thread per agent; lowest latency when enough cores. |

- Client: created by instantiating [`Aeron`](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Aeron.java) (a facade). By default creating it starts a thread running the Client Conductor duty cycle; INVOKER mode available (app invokes the duty cycle; no extra thread).

---

## 6. Files in the Aeron directory

**What this is:** the Media Driver creates its files in shared memory only; "it doesn't create any regular files in the filesystem". On Linux they are mounted in the filesystem so can be listed under a subdirectory of `/dev/shm`. `[src: aeron-transport/transport-files]`

### 6.1 Layout (example listing)
```
cnc.dat

publications/18.logbuffer
publications/20.logbuffer
publications/22.logbuffer
publications/26.logbuffer
publications/33.logbuffer
publications/36.logbuffer
publications/38.logbuffer
publications/44.logbuffer
publications/52.logbuffer
publications/53.logbuffer
publications/73.logbuffer
publications/75.logbuffer

images/61.logbuffer
images/55.logbuffer
images/56.logbuffer

loss-report.dat
```
- Some `publications/` entries may be IPC, some Network. `images/` holds only Network Image log buffers.
- File name = `<registrationId>.logbuffer`. The example shows `2.logbuffer`, whose metadata Registration/Correlation ID is 2: "matches the number in the log buffer filename" `[src: aeron-transport/log-buffer-example]`. Registration id = correlation id of the command that created the log buffer.
- LogInspector example path used on the page: `/tmp/aeron-logbuffers/2.logbuffer` (a copied file).
- (OUTSIDE-SOURCE: the Aeron directory is typically `/dev/shm/aeron-<user>`; the page says only "a subdirectory of /dev/shm".)

### 6.2 Detect multiple instances
On start, the driver checks for a running Media Driver using the same shared-memory directory by examining the **consumer heartbeat in the to-driver buffer** of `cnc.dat`, which the driver updates **once per second**. If the last heartbeat is **within 10 seconds**, the new instance exits with an error (prevents accidental second driver).

### 6.3 Clean start
After that check passes, the **entire shared memory directory is deleted**, so every start has a new directory and no state (e.g. counters) is carried over.

---

## 7. `cnc.dat` (Command and Control file)

**What this is:** one memory-mapped file shared by the Media Driver and all Clients (even in different processes), holding three unrelated kinds of data: communication buffers, counters, and an error log; plus a metadata header. Class overlay: [CncFileDescriptor](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/CncFileDescriptor.java). `[src: aeron-transport/cnc-dat]`

Sections have configurable lengths computed **once at driver start** and fixed afterwards, so each has a fixed file position and classes like `ManyToOneRingBuffer` can be overlaid on a section.

### 7.1 Section order
1. Meta Data (header)
2. to-driver Buffer
3. to-clients Buffer
4. Counters Metadata Buffer
5. Counters Values Buffer
6. Error Log

### 7.2 Metadata (header) layout - 48 bytes used
The page shows a 32-bit word diagram. Offsets are (DERIVED) from word positions and cross-checked with the hexdump below.

| Offset | Size | Field | Default / decoded |
|---|---|---|---|
| 0 | 4 | Aeron CnC Version | 0x00000200 = major 0, minor 2, patch 0 (most-significant byte unused) |
| 4 | 4 | to-driver buffer length | 0x00100300 = 1,049,344 |
| 8 | 4 | to-clients buffer length | 0x00100080 = 1,048,704 |
| 12 | 4 | Counters Metadata buffer length | 0x00400000 = 4 MB (4,194,304) |
| 16 | 4 | Counters Values buffer length | 0x00100000 = 1 MB (1,048,576) |
| 20 | 4 | Error Log buffer length | 0x00100000 = 1 MB |
| 24 | 8 | Client Liveness Timeout | 0x00000002540be400 = 10,000,000,000 ns = **10 s** |
| 32 | 8 | Driver Start Timestamp | 0x0000018bd45146c1 = 1700074178241 epoch ms (15 Nov 2023 18:49:38.241) |
| 40 | 8 | Driver PID | 0x4ec99 = 322713 |

Raw first 48 bytes with default settings (from the page):
```
00000000  00 02 00 00 00 03 10 00  80 00 10 00 00 00 40 00  |..............@.|
00000010  00 00 10 00 00 00 10 00  00 e4 0b 54 02 00 00 00  |...........T....|
00000020  c1 46 51 d4 8b 01 00 00  99 ec 04 00 00 00 00 00  |.FQ.............|
```
Decoding note (DERIVED): little-endian, so `00 02 00 00` = 0x200 (byte at offset 1 = minor 2); `00 03 10 00` = 0x00100300, etc.

Explanations from the page:
- to-driver length 0x00100300: used as a **ManyToOneRingBuffer** with **1 MB data + 0x300 (768) bytes metadata (trailer)**.
- to-clients length 0x00100080: **Broadcast** transmitter/receiver with **1 MB data + 0x80 (128) bytes metadata**.
- Counters Metadata 4 MB = **4 x Counters Values length**.
- Counters Values 1 MB.

### 7.3 Total file size and section offsets
Default `cnc.dat` = **8,392,704 bytes**:
| Piece | Bytes | Start offset (DERIVED, cumulative) |
|---|---|---|
| metadata: 48 aligned (rounded up) to 128 | 128 | 0 |
| to-driver buffer | 1,049,344 (0x00100300) | 128 |
| to-clients buffer | 1,048,704 (0x00100080) | 1,049,472 |
| Counters Metadata buffer | 4,194,304 | 2,098,176 |
| Counters Values buffer | 1,048,576 | 6,292,480 |
| Error Log | 1,048,576 | 7,341,056 |
| Sum | **8,389,632** | ends at 8,389,632 |
Rounded up to the next file **page size (4 KB)**: **8,392,704** (= 2049 x 4096; padding 3,072). (Offsets are derived from the section order + lengths; the page itself only gives the sizes and total. Whether the Java CnC descriptor aligns each section start further is (UNVERIFIED) beyond the 128 byte header alignment stated.)

### 7.4 to-driver and to-clients buffers
- Client -> driver commands (e.g. create a Publication) go to **to-driver**; driver -> client responses go to **to-clients**. Many Clients may use one driver, so many writers to to-driver and each Client must pick out its own responses.
- **to-driver = [ManyToOneRingBuffer](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/ringbuffer/ManyToOneRingBuffer.java)**: lets many Clients (different processes) write without overwriting each other. The class instances are **flyweights**: each process has its own instance, and state (head and tail positions, next correlationId, etc.) lives in the shared buffer (a message area plus a ring-buffer metadata area). Metadata is updated with atomic compare-and-set.
- `nextCorrelationId()` on the ring buffer: an incrementing number; Clients add a correlationId to each command; the driver echoes it in the response in to-clients. Also used whenever an id unique within a given driver is required, e.g. on connect a client calls it to generate its **clientId**; the clientId is added to every message the client sends to identify itself.
- **to-clients = broadcast**: single producer (driver), many consumers (Clients); no RingBuffer implements one-to-many so a broadcast abstraction is mapped over the buffer. Driver uses [BroadcastTransmitter](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/broadcast/BroadcastTransmitter.java); each Client API uses a [BroadcastReceiver](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/broadcast/BroadcastReceiver.java) to poll.
- The consumer heartbeat used for multiple-driver detection lives in the to-driver buffer metadata (see 6.2).

### 7.5 Counters buffers
- The driver writes many 64-bit counters. E.g. each Publication has `pub-pos` (how far the Aeron Client has written into the log buffer); a Network Publication also has `snd-pos` (Sender's position). Receiver and Subscriptions add more; Cluster adds more. IPC Publications have no Sender/Receiver counters. See [Understanding Position](https://aeron.io/docs/aeron/aeron-understanding-position/) (the docs describe Network Publications).
- Layout described by [CountersReader](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/status/CountersReader.java).
- **Two parallel sections**: each counter has a **fixed-length record in the Counters Metadata Buffer** (name, id, other metadata) and a **fixed-length area in the Counters Values Buffer** (its 64-bit value). **counterId x metadata record length = offset in the Metadata buffer**; similarly for values.
- Page says: each value area is "actually 128 bits long, with 64 bits of unused padding" to spread values out and avoid **false sharing** ([article](https://mechanical-sympathy.blogspot.com/2011/07/false-sharing.html)): independent variables in different locations on the same cache line cause contention when different threads write them.
- **Inconsistency in the source page (flag):** the decoded-metadata bullet says the 1 MB values buffer "is enough for 32768 counters, each consuming 128 bytes" - but 1,048,576 / 128 = 8,192, not 32,768 (32,768 would imply 32-byte values). Also "128 bits" (16 bytes) in the prose conflicts with "128 bytes". Consistent reading (DERIVED): value record = 128 bytes, metadata record = 512 bytes (since Metadata buffer = 4 x Values buffer), 8,192 counters. (OUTSIDE-SOURCE: Agrona's `CountersReader` uses VALUE_LENGTH 128 / METADATA_LENGTH 512; supports 8,192 here.)

### 7.6 Error Log
Last section of `cnc.dat`: a record of errors in the Media Driver, wrapped by [DistinctErrorLog](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/errors/DistinctErrorLog.java). A repeated exception is stored **once**, with the time of first and last occurrence and the occurrence count.

---

## 8. Log buffers

**What this is:** the file where a Publication's messages live before being sent (Network) or read directly (IPC). Each log buffer file = **3 equal-length Terms followed by a Metadata section**. Not a persistent store (that is Aeron Archive: recording files on disk). Defined by [LogBufferDescriptor](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/logbuffer/LogBufferDescriptor.java). `[src: aeron-transport/log-buffers]`

```
file offset 0                  : Term 0   (termLength)
file offset termLength         : Term 1   (termLength)
file offset 2*termLength       : Term 2   (termLength)
file offset 3*termLength       : Metadata (then padded to page size)
```
(DERIVED offsets; confirmed by example: 64KB terms -> metadata at 0x30000.) File length in the example: 0x31000 = 3 x 64KB + 4096 (one page) (DERIVED: metadata region = 0x1000 including page rounding).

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
DATA and PAD frames share the same header ([spec](https://github.com/aeron-io/aeron/wiki/Transport-Protocol-Specification#data-frame)). Fields named on the page: **Frame Length** (header length + data length); **BES flags** (Begin, End, S = end of Stream); **Type** = `HDR_TYPE_DATA` / `HDR_TYPE_PAD`; **Term Offset**; **Session ID**; **Stream ID**; **Term ID**. Header size **32 bytes**.

Offsets are (DERIVED) from the default frame header bytes in the example (section 9):
| Offset | Size | Field | Evidence in example |
|---|---|---|---|
| 0 | 4 | Frame Length (int32) | `00 04 00 00` = 0x400 = 1024 in first message; 0 in the default header |
| 4 | 1 | Version | `00` (LogInspector: version=0) |
| 5 | 1 | Flags (B/E/S) | `c0` = 0b11000000 (LogInspector `flags=11000000`): B and E set; B = top bit (0x80), E = 0x40 (S would be 0x20, OUTSIDE-SOURCE) |
| 6 | 2 | Type (uint16) | `01 00` = 1 = DATA (LogInspector `type=1`); (OUTSIDE-SOURCE: PAD = 0) |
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
| Is Connected | Pub | True if there is at least one subscriber connected |
| Active Transport Count | Img | Number of active transports for the Image. Written by PublicationImage |
| Registration / Correlation ID | Pub/Img | The correlation id of the command that created this log buffer |
| Initial Term Id | Pub/Img | A random 32-bit number (can be negative) |
| Default Frame Header Length | Pub/Img | Length of the Default Frame Header |
| MTU Length | Pub/Img | When message length + HEADER_LENGTH > MTU Length, the message is fragmented. Should not exceed the network MTU |
| Term Length | Pub/Img | Length of each Term buffer. Power of 2 between 64 KB and 1 GB inclusive |
| Page Size | Pub/Img | Page size in bytes to align all Media Driver-created files to (set length to a multiple of). 4KB (default) .. 1GB inclusive; file system must support it; also used to touch a byte in each page of a log buffer file on creation if not using sparse files |
| Default Frame Header | Pub/Img | Default values written to each 32-byte message header; contains StreamId, SessionId, TermId and other values |

**Offsets within the metadata section (DERIVED from the example hexdump; metadata section starts at 3 x termLength).** The metadata is split into **4 parts**, each followed by padding to a multiple of the cache-line size; unrelated parts sit on different cache lines to reduce false sharing.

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
(Absolute addresses in the 64KB example: part1 0x30000, part2 0x30080, part3 0x30100, part4 0x30140, file end 0x31000.) Field widths for Active Term Count, Is Connected, Active Transport Count, MTU, Term Length etc. are 4 bytes in the layout above (DERIVED from the hexdump; the page prints them as 8-hex-digit values). Part-1 to part-2 gap = 128 bytes (two cache lines), part 2->3 = 128, part3->4 = 64 (DERIVED).

### 8.10 Tail counters and how a publisher claims space
- Each Term has a **64-bit tail counter** (rawTail) in metadata: **top 32 bits = TermId, low 32 bits = term offset (tail)** (DERIVED from the example: 0x5F4350E3 00000400 after one 1024-byte message).
- A Concurrent Publication reserves space by a **CAS (atomic) bump of the tail** by the aligned frame length (for fragmented messages the total aligned length of all fragments), safe across threads and processes; an Exclusive Publication does the same with non-thread-safe ops. The driver/client reads `ActiveTermCount % 3` to pick which tail counter to bump. (The exact use of the tail counter's atomic add vs CAS in the Java code is (OUTSIDE-SOURCE: Java uses getAndAdd on the raw tail); the page says "CAS".)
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

1. **What files does the Media Driver create and where?** `cnc.dat`, `loss-report.dat`, `publications/<regId>.logbuffer`, `images/<regId>.logbuffer`, all in shared memory (on Linux a subdirectory of `/dev/shm`); no regular files on the filesystem.
2. **What does the number in `N.logbuffer` mean?** The registration (correlation) id of the command that created the log buffer; it equals the Registration/Correlation ID in the metadata (example `2.logbuffer` has 0x2 at metadata offset 0x100).
3. **How is a log buffer file laid out?** Three equal Terms (Term 0, 1, 2) then the metadata section; metadata offset = 3 x termLength; file length rounded up to page size (64KB terms -> 0x31000 total).
4. **What are valid term lengths?** Powers of 2 from 64 KB to 1 GB inclusive: 15 values.
5. **Max message length?** termLength / 8, capped at 16 MB. 64 KB term -> 8 KB.
6. **How do I find the current term buffer and TermId?** index = ActiveTermCount % 3; TermId = InitialTermId + ActiveTermCount.
7. **InitialTermId=1005: ActiveTermCount 3 means?** Term 0, TermId 1008. (Term 0 was 1005 earlier; Term 1 and 2 at creation = 1003, 1004.)
8. **Can InitialTermId be negative?** Yes (random 32-bit). Same logic; TermIds count up toward zero and look like they decrease in magnitude (-2999, -2998, -2997).
9. **When does ActiveTermCount overflow?** When it maxes a 32-bit integer ("not in our lifetimes").
10. **What is in a tail counter?** 64 bits: top 32 = TermId, low 32 = offset within the Term (example 0x5F4350E300000400 = termId 0x5F4350E3 at offset 1024).
11. **How are tail counters initialised?** Term 0's tail has InitialTermId in the top half; Term 1 has InitialTermId-2, Term 2 has InitialTermId-1 (example: E3, E1, E2). Hence LogInspector position for index 1 = -131072, index 2 = -65536.
12. **How does a publisher claim space in the log?** It atomically (CAS for ConcurrentPublication; plain ops for Exclusive) bumps the active term's tail by the aligned frame length (total aligned length of all fragments for a fragmented message), then writes the frame in the claimed region.
13. **Why do fragments of one message never interleave with another message's fragments?** The full aligned length of all fragments is reserved in one step before writing.
14. **What happens if a message doesn't fit in the rest of the Term?** A PAD frame fills the remainder; the offer returns ADMIN_ACTION (Term rotated); a retry lands at the start of the next Term.
15. **Do Subscriptions see PAD frames?** No, they are skipped. Over the network only the PAD header is sent.
16. **When can PAD frames appear mid-Term?** (a) Unblocking a message whose publisher died mid-write (counter `UNBLOCKED_PUBLICATIONS`), (b) unreliable subscription gap fill instead of NAK on a lost frame.
17. **What is the data frame header size and alignment?** 32 bytes; frames start on 32-byte boundaries; frame length excludes alignment padding (100-byte msg: length 132, aligned 160, 28 unused).
18. **What header fields are present?** Frame length, version, flags (BES), type (DATA/PAD), term offset, session id, stream id, term id, reserved value. (Offsets 0,4,5,6,8,12,16,20,24 - DERIVED.)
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
30. **How many counters fit by default?** The page says 32768, but 1 MiB / 128 B = 8192 (and 4 MB / 8192 = 512 B metadata records) - source inconsistency; trust the arithmetic (DERIVED).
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
| Files | `cnc.dat`, `loss-report.dat`, `publications/<regId>.logbuffer`, `images/<regId>.logbuffer` (shared memory, `/dev/shm`) |
| Log buffer layout | 3 Terms + metadata (starting at 3 x termLength); file length multiple of page size |
| Term length | 2^16 .. 2^30 (64 KB - 1 GB); max msg = termLength/8, <= 16 MB |
| Active term / id | `count % 3`; `InitialTermId + count` |
| Tail counter | 64-bit: TermId (hi 32) / term offset (lo 32) |
| Frame header | 32 bytes: 0 len(4), 4 ver(1), 5 flags(1), 6 type(2), 8 termOffset(4), 12 session(4), 16 stream(4), 20 termId(4), 24 reservedValue(8) |
| Frame alignment | 32 bytes |
| Flags | B, E, S(tream end); unfragmented = B+E (0xC0) |
| Default MTU | 1408 (payload max 1376) |
| Page size | default 4 KB, up to 1 GB |
| Metadata offsets (from section start) | 0x00 tail0, 0x08 tail1, 0x10 tail2, 0x18 activeTermCount, 0x80 EOS pos, 0x88 isConnected, 0x8C activeTransportCount, 0x100 regId(8), 0x108 initialTermId, 0x10C hdrLen, 0x110 MTU, 0x114 termLen, 0x118 pageSize, 0x140 default frame header (32B) |
| Example 64KB log file | metadata at 0x30000, file end 0x31000 |
| cnc.dat header | 48 B (aligned 128): ver, 5 lengths, liveness timeout 10 s, start ts, PID |
| Default cnc sections | to-driver 1 MB + 0x300; to-clients 1 MB + 0x80; counters meta 4 MB; counter values 1 MB; error log 1 MB; total 8,389,632 -> 8,392,704 file |
| Multi-driver check | heartbeat every 1 s, active if within 10 s; directory deleted on clean start |
| Threading modes | INVOKER 0, SHARED 1, SHARED_NETWORK 2, DEDICATED 3 (default) |
| Subscriptions | reliable by default; not thread-safe; round-robin over Images |
