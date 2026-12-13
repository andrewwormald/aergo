# Chapter 03 - Aeron Archive

Source: theaeronfiles.com (Archive pages based on Aeron late-2023). Tags like `[src: aeron-archive/archive-files]` trace each fact to the page. Items tagged `(OUTSIDE-SOURCE: ...)` come from general Aeron knowledge, NOT from the source pages, and should be verified against the Aeron repo. The source states explicitly that the source pages never give byte offsets for the Catalog or mark file; those are defined in the SBE schemas linked below, so no offsets are quoted from the source (see "What the source does NOT specify").

GitHub references used by the source (all `github.com/aeron-io/aeron/blob/master/...` unless noted):
- AeronArchive client: `aeron-archive/src/main/java/io/aeron/archive/client/AeronArchive.java`
- SBE schema (control protocol + RecordingDescriptor): `aeron-archive/src/main/resources/archive/aeron-archive-codecs.xml`
- SBE schema (mark file header): `aeron-archive/src/main/resources/archive/aeron-archive-mark-codecs.xml`
- DistinctErrorLog: `github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/errors/DistinctErrorLog.java`
- ReplayMerge: `aeron-archive/.../archive/client/ReplayMerge.java`
- ArchiveConductor: `aeron-archive/.../archive/ArchiveConductor.java`
- AvailableImageHandler: `aeron-client/src/main/java/io/aeron/AvailableImageHandler.java`
- ControlSessionDemuxer: `aeron-archive/.../archive/ControlSessionDemuxer.java`
- ControlSession: `aeron-archive/.../archive/ControlSession.java`
- RecordingWriter: `aeron-archive/.../archive/RecordingWriter.java`
- Image: `aeron-client/src/main/java/io/aeron/Image.java`
- Archive: `aeron-archive/.../archive/Archive.java`
- ArchivingMediaDriver: `aeron-archive/.../archive/ArchivingMediaDriver.java`
- MediaDriver: `aeron-driver/src/main/java/io/aeron/driver/MediaDriver.java`
- ArchiveThreadingMode: `aeron-archive/.../archive/ArchiveThreadingMode.java`
- ThreadingMode: `aeron-driver/src/main/java/io/aeron/driver/ThreadingMode.java`
- Aeron: `aeron-client/src/main/java/io/aeron/Aeron.java`
- Catalog: `aeron-archive/.../archive/Catalog.java`
- RecordingSummary: `aeron-archive/.../archive/RecordingSummary.java`
- Issue about disabling the UDP control channel: `https://github.com/aeron-io/aeron/issues/1416`

---

## 1. What Aeron Archive is (10,000 ft)

Aeron Archive adds a durable message store to Aeron Transport. It is an ordinary *application* (not privileged; it uses the Aeron Transport client API like any other app) that listens to the streams passing through the Aeron Transport shared-memory buffers and records them to disk (a **Recording**), and can later replay them back into a shared-memory buffer so a subscriber receives them exactly as the originals. [src: overview/aeron-archive, aeron-archive/detailed-overview]

Key points:
- Recorded data is written **unchanged** ("the format is not changed - it is written as is"). A replayed message is indistinguishable from the original to the Media Driver and receiver. The original publisher need not be running during replay. [src: overview/aeron-archive]
- Archive is **not automatic**: it does not record everything passing through shared memory. It must be instructed with **Control Requests**, sent over Aeron Transport (same as application messages). Only streams explicitly requested are recorded. [src: overview/aeron-archive]
- **Location**: Archive must run on the machine with access to the shared memory the messages pass through: the sending machine (sending-end recording) or the receiving machine (receiving-end recording). It cannot run on a third machine. [src: overview/aeron-archive, detailed-overview]
- Control Requests between a co-located app and Archive travel over IPC (no network); Archive also accepts Control Requests over the network (UDP). [src: overview/aeron-archive]
- **Control Session**: the first Control Request an app must send is a Connect message, which sets up a Control Session where Authentication can be performed (if configured). Only after that can e.g. StartRecording be sent. [src: overview/aeron-archive]
- Use cases named: **catch-up** (restart/deploy a consumer, replay what it missed, then rejoin live = *replay merge*); **issue investigation** (replay live data in dev to reproduce a scenario); **A/B testing** (run a new version against the same recorded data). [src: aeron-archive/detailed-overview]

### 1.1 Overview walk-through (8-step animation, normalised)
1. App 1 writes a message to a Publication in shared memory; Archive is another app using the Transport Client API.
2. Media Driver reads the message and sends it over the network as before; additionally Archive reads it and writes it into a Recording (a file on disk), as is.
3. Receiving machine reads the message into shared memory (as before).
4. Receiving app receives it via a Subscription (as before).
5. Later, Archive can be asked to Replay; messages are read from the Recording and written into shared memory in their original format.
6. Media Driver sends the replayed message over the network as for the original.
7. Receiving machine reads it into shared memory.
8. Receiving app receives it via a Subscription. [src: overview/aeron-archive]

6-step Control Request animation: App 1 uses two client libraries (Transport = blue, Archive client = orange); the Archive client library publishes a **StartRecording** Control Request; Archive reads it over IPC; Archive prepares to record only that stream and returns an **OK** response; App 1 receives OK then may start sending; App 1 publishes a message; Archive records it. [src: overview/aeron-archive]

---

## 2. Deployment topologies (Detailed Overview)

Running example: **Market Data Collector** (Machine 1) normalises market data and publishes via Aeron Transport; **Trading Strategy** (Machine 2) subscribes. Machine 1 Publication log buffer -> Sender -> network -> Machine 2 Receiver writes an **Image** log buffer (a copy of the Publication log buffer); Trading Strategy reads via Subscription. [src: aeron-archive/detailed-overview]

Replay publishes the recording over a **new Publication, the Replay Publication**. The receiver subscribes to a *different Channel and StreamId* from the live one (the "Replay Market Data Channel"). [src: aeron-archive/detailed-overview]

Archive "listens on a Control Request Channel (a normal Subscription)". To record, it creates a Subscription "in the same way your application might". [src: aeron-archive/detailed-overview]

| Topology | Where Archive runs | How it reads | Replay channel |
|---|---|---|---|
| IPC Publication, or **receiving end** of a Network Publication (SourceLocation REMOTE) | same machine as IPC Pub, or Machine 2 (receiver) | Normal Subscription; reads the **same Image log buffer** the Trading Strategy's Subscription reads | Replay channel would "likely be an IPC Channel"; Trading Strategy has two Subscriptions (live + replay) |
| **Sending end** of a Network Publication (SourceLocation LOCAL) | Machine 1 | **Spy Subscription** (`aeron-spy:` prefix): behaves like an IPC subscription on the **Publication log buffer**. Sender and Spy run independently with their own position counters | Replay channel "would have to be a UDP Channel" (source gives no reason) so Machine 2 can receive it |

[src: aeron-archive/detailed-overview]

Normally the only consumer of a Network Publication's log buffer is the Sender; the Spy "spies" on messages passing through it. [src: aeron-archive/detailed-overview]

---

## 3. Running Archive: agents and threading

Archive is written as **Agrona Agents** (like the Media Driver). Run it: [src: aeron-archive/running]
1. **Standalone process** via the `Archive` class `main()` ([Archive.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/Archive.java)); configure via **system properties only** (not programmatically).
2. **Co-located with Media Driver** via composite `ArchivingMediaDriver` ([ArchivingMediaDriver.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/ArchivingMediaDriver.java)) containing a `MediaDriver` and an `Archive`.
3. **Embedded** in your own app, on its own thread(s) or invoked by the app.

### 3.1 Three agents
| Agent | Role |
|---|---|
| `ArchiveConductor` ([src](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/ArchiveConductor.java)) | manages resources in Archive (sessions, catalog admin, control) |
| `Recorder` (inner class of ArchiveConductor) | handles recording of Publications (loops over RecordingSessions) |
| `Replayer` (inner class of ArchiveConductor) | handles replaying of Publications (loops over ReplaySessions) |

### 3.2 ArchiveThreadingMode ([ArchiveThreadingMode.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/ArchiveThreadingMode.java); analogous to the driver's [ThreadingMode](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/ThreadingMode.java))
| Mode | Threads | Behaviour |
|---|---|---|
| `INVOKER` | 0 | No threads created; embedded; the application must invoke it |
| `SHARED` | 1 | One thread invokes duty cycle of ArchiveConductor, Recorder and Replayer |
| `DEDICATED` | 3 | **Default.** One thread each for ArchiveConductor, Recorder, Replayer |

[src: aeron-archive/running]

With `ArchivingMediaDriver`, Archive and Media Driver threading modes are **independent**. Example: Archive DEDICATED (3 threads) + Media Driver INVOKER (0 threads): the **ArchiveConductor is responsible for invoking the Media Driver** to give it CPU. [src: aeron-archive/running]

### 3.3 Agents example (Archive + Driver + User App)
- Aeron Archive: 3 agents (Archive Conductor, Recorder, Replayer) and it has an **Aeron Transport Client** (the `Aeron` class, [Aeron.java](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Aeron.java)) containing a **Client Conductor**.
- Media Driver: 3 agents (Conductor, Sender, Receiver), as in Transport.
- User Application: an Aeron Transport Client (with Client Conductor) plus an **Aeron Archive Client** = the `AeronArchive` class ([AeronArchive.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/client/AeronArchive.java)). **Unlike the Transport Client, AeronArchive has no Conductor and needs no extra thread.**
- By default every agent has its own dedicated thread. [src: aeron-archive/running]

---

## 4. Archive directory and file layout

Default location: an **`aeron-archive` directory below the working directory** at Archive start; location configurable. [src: aeron-archive/archive-files]

Example directory (two Recordings, recordingId 0 and 1):
```
0-0.rec
0-131072.rec
0-262144.rec
0-393216.rec
0-524288.rec
0-655360.rec

1-65536.rec
1-196608.rec
1-327680.rec

archive.catalog

archive-mark.dat
```
Two Publications were recorded; `0-*.rec` is Recording 0, `1-*.rec` is Recording 1. (Here Recording 0 has 128 KiB = 131072-byte segments; Recording 1 starts at position 65536 and is also 131072-byte segments - DERIVED from filename deltas.) [src: aeron-archive/archive-files]

Analogy from source: Recording = DVD box set; Segment files = individual DVDs; Catalog = contents page. [src: aeron-archive/archive-files]

### 4.1 Recording and recordingId
Each recorded Publication gets its own Recording with a `recordingId` ("just a number starting at 0", incrementing). A Recording is **not one large file**; it is split into fixed-length Segment files so old ones can be deleted/managed while the newest is still written. [src: aeron-archive/archive-files, archive-operations]

### 4.2 Segment files
- Contain **raw data copied straight from the Terms** in the Log Buffer. Unchanged (caveat: checksums). The first and last bytes of a Segment file are the first and last bytes of a Term buffer. **No Segment file header, no Segment metadata, no layering** - all additional data lives in the Catalog. [src: aeron-archive/archive-files]
- **Same fixed length for all Segment files of one Recording** (other Recordings may differ; it is `segmentFileLength` in the descriptor).
- Length **must be a power of 2, between 64 KB and 1 GB inclusive** (same criteria as Term Length), and **must hold at least one Term** of the recorded Publication. **Default 128 MB.** Hence each file holds exactly 1, 2, 4, 8, 16... Terms. [src: aeron-archive/archive-files]
- Segment files have no internal Term boundaries, but because length is dictated by Term Length it is useful to draw them on diagrams. [src: aeron-archive/archive-files]
- Data is copied piecemeal, as and when messages are written to the Log Buffer, not in large batches. [src: aeron-archive/archive-files]
- A Segment file always starts at the start of a **Term** boundary relative to the Publication: if recording begins mid-Term, the file still starts at the beginning of that Term; the bytes before the start position are zeros.

### 4.3 Segment filename format
`<recordingId>-<segmentFileBasePosition>.rec`

`segmentFileBasePosition` = the Publication position that the **first byte of the file** represents (the name used in AeronArchive). [src: aeron-archive/archive-files]

Worked examples:
| Case | Term length | Segment length | Filenames |
|---|---|---|---|
| Archive-files diagram | 64 KB (65,536) | 4 Terms = 262,144 B (256 KB) | `0-0.rec`, `0-262144.rec` (second starts 262,144 bytes = 256 KB into Publication) |
| Recording starts halfway into Term 1 at startPosition 98,304 | 64 KB | 262,144 | `0-65536.rec` (position 64 KB = start of Term 1; first half of file is zeros); startPosition 98,304 is stored in the Catalog |
| Recording detail diagram | 2 MB (initialTermId 1005) | 2 Terms = 4 MB | `0-0.rec`, then `0-4194304.rec` (4 MB = start of Term 2) |
| Directory example above | n/a | 131072 (DERIVED) | `0-0`, `0-131072`, ... `0-655360`; `1-65536`, `1-196608`, `1-327680` |

[src: aeron-archive/archive-files, recording]

### 4.4 Segment-file diagram walk-through (7 steps; Term=64 KB, segment=4 Terms)
1. Intro: Log Buffer (shared memory, Terms 0/1/2) above; Segment file `0-0.rec` on disk below with Term lengths marked.
2. Messages written to the first Term are copied into the start of the segment.
3. Messages written to the second Term continue to be copied; the segment holds exactly 4 Terms.
4. Copying continues (not big batches).
5. Publication wraps and uses Term 0 again; this is copied to the **end** of the segment, leaving it full.
6. As more messages arrive, Archive creates a new segment (`0-262144.rec`) and copies new messages to its start.
7. Archive keeps creating segments as needed. Alternate case: recording starts halfway through Term 1 -> file is named `0-65536.rec`, first Term in file is Term 1, messages begin at the offset in the file matching the start position's offset in Term 1; startPosition 98,304 recorded in the Catalog.
[src: aeron-archive/archive-files]

### 4.5 Checksums
Archive can be configured to add a **checksum to each DATA frame** as it records into the Segment file; verified on replay. The checksum is written **in the DATA frame header, overwriting the sessionId field**. On replay sessionId and streamId are overwritten anyway with the Replay Publication's values, so losing the original sessionId does not matter. Reuse means **Segment files are not larger** with checksums enabled. Other than this, Segment contents are identical to what went through the Log Buffer. (Log Buffer frame formats: see the "Message Formats" page of the Transport chapter.) [src: aeron-archive/archive-files, replaying]

---

## 5. The Catalog (`archive.catalog`)

The Catalog `archive.catalog` "essentially contains a series of RecordingDescriptor records" - a contents page listing all Recordings and their Segment files, with metadata (start/stop position, start/stop timestamp, Term Length, streamId, sessionId, ...). Archive supports querying it. [src: aeron-archive/archive-files]

`RecordingDescriptor` is defined in SBE schema [aeron-archive-codecs.xml](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/resources/archive/aeron-archive-codecs.xml). It is **also used on the wire** to return Recording info on the Control Response Channel in response to list-recordings requests. The first two fields (`controlSessionId`, `correlationId`) are wire-only; in the Catalog they are **left unset (zero)**. Catalog implementation: [Catalog.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/Catalog.java). `RecordingSummary` ([RecordingSummary.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/RecordingSummary.java)) is the subset loaded by startReplay (startPosition, stopPosition if inactive, etc.). [src: aeron-archive/archive-files, start-replay]

### 5.1 RecordingDescriptor fields (in schema order as presented)
| # | Field | Meaning / sentinel |
|---|---|---|
| 1 | `controlSessionId` | Not used in Catalog (zero); wire only |
| 2 | `correlationId` | Not used in Catalog (zero); wire only |
| 3 | `recordingId` | Integer id of this Recording (0, 1, 2...) |
| 4 | `startTimestamp` | Epoch time millis |
| 5 | `stopTimestamp` | Epoch millis; **-1 if not set** |
| 6 | `startPosition` | Position in the Publication that Recording started at |
| 7 | `stopPosition` | Position Recording stopped at; **-1 if still active** |
| 8 | `initialTermId` | Copied from the Publication |
| 9 | `segmentFileLength` | Fixed length of each Segment file in this Recording (other Recordings may differ) |
| 10 | `termBufferLength` | Copied from the Publication |
| 11 | `mtuLength` | Copied from the Publication |
| 12 | `sessionId` | Copied from the Publication |
| 13 | `streamId` | Copied from the Publication |
| 14 | `strippedChannel` | Same as originalChannel but with unnecessary fields stripped; **used by Archive when it creates the Subscription to record** |
| 15 | `originalChannel` | The channel parameter from the StartRecording request (**not updated if the Recording is Extended**) |
| 16 | `sourceIdentity` | `aeron:ipc` or host:port |

(The gist/source calls this "14 fields" of Catalog meaning, i.e. 16 minus the 2 wire-only ones.) Byte offsets/field types are NOT given in the source; see the schema. [src: aeron-archive/archive-files]

Variable-length strings (channels, sourceIdentity) imply the descriptor is variable length (DERIVED from the SBE schema use of strings; not stated in source).

### 5.2 Operations that mutate Catalog fields
| Operation | Catalog effect |
|---|---|
| Start Recording | new RecordingDescriptor added (recordingId = next integer from 0, startTimestamp, startPosition, Publication params) |
| Stop Recording | stopPosition and stopTimestamp recorded |
| Extend Recording | stopPosition and stopTimestamp cleared (-1) - Recording active again; originalChannel not updated |
| Detach / Purge Segments | `startPosition` increased; nothing else changes |
| Attach Segments | `startPosition` decreased to earlier segment start (or first-fragment position) |
| Truncate Recording | stopPosition set to newStopPosition |
| Purge Recording | descriptor removed from the Catalog |
[src: aeron-archive/archive-operations]

### 5.3 Catalog refresh on startup (unclean shutdown repair)
At start there should be no active Recordings, so every descriptor should have a stopPosition. After an unclean shutdown that may not hold, so Archive scans the Catalog for missing stop positions. For each, it **opens the last Segment file, walks the fragments until it finds the last one (the next Frame header's length field is zero)**, sets `stopPosition` to the end of that fragment and `stopTimestamp` to the **current time**. [src: aeron-archive/archive-files]

---

## 6. The mark file (`archive-mark.dat`)

Two sections:
1. **MarkFileHeader**: information about the archive, defined by SBE `aeron-archive-mark-codecs.xml` ([link](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/resources/archive/aeron-archive-mark-codecs.xml)). Contains a **timestamp field updated once per second** by Archive to indicate an Archive is running using this directory.
2. An **error-log buffer** wrapped with a **DistinctErrorLog** ([DistinctErrorLog.java](https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/errors/DistinctErrorLog.java)), like the one in Aeron Transport's cnc.dat. Errors occurring in Archive are recorded there.

On startup Archive checks for an existing mark file; **if its timestamp is within the last 10 seconds, Archive exits with an error** - this stops accidental start of a second Archive instance on the same archive directory. [src: aeron-archive/archive-files]

---

## 7. Connecting and Control Sessions

Before sending any Control Request, a User Application must connect, creating a **Control Session**. Connect supports **authentication**; a **no-op authentication provider is used by default**. Diagram simplifies: "Channels" really means Channel + StreamId. [src: aeron-archive/connecting]

### 7.1 Channels
- Archive's **ArchiveConductor subscribes to two Control Channels**, identical except for media:
  - **Control Channel** = UDP (for remote clients); **can be disabled** (issue [#1416](https://github.com/aeron-io/aeron/issues/1416)).
  - **Local Control Channel** = IPC.
- Client side: **Control Request Channel** (configured in the Archive Client via system properties or `AeronArchive.Context`) must be set to one of Archive's Control Channels. **Control Response Channel**: a channel+streamId the client Subscribes to and tells Archive to use for responses; must be UDP if client is on a different machine. [src: aeron-archive/connecting]

### 7.2 Archive-side configuration properties and defaults
```
# Control Channel (UDP)
aeron.archive.control.channel.enabled=true
aeron.archive.control.channel=
aeron.archive.control.stream.id=10

# Local Control Channel (IPC)
aeron.archive.local.control.channel=aeron:ipc
aeron.archive.local.control.stream.id=10
```
| Property | Default (as shown) |
|---|---|
| `aeron.archive.control.channel.enabled` | `true` |
| `aeron.archive.control.channel` | empty (page shows no value; must be configured if the UDP channel is enabled - "needs configuring if enabled") |
| `aeron.archive.control.stream.id` | `10` |
| `aeron.archive.local.control.channel` | `aeron:ipc` |
| `aeron.archive.local.control.stream.id` | `10` |
| `aeron.archive.file.io.max.length` | `1MB` (ReplayBuffer size; see 11.3) |
[src: aeron-archive/connecting, replaying]

Properties named elsewhere in the source: the Recording Events Channel is "disabled by default" but no property name is given; checksum enabling and the archive-directory property names are not given either. (OUTSIDE-SOURCE, verify: `aeron.archive.dir`, `aeron.archive.segment.file.length`, `aeron.archive.threading.mode`, `aeron.archive.recording.events.channel`, `aeron.archive.recording.events.stream.id`, `aeron.archive.control.response.channel`, `aeron.archive.control.response.stream.id`, `aeron.archive.control.term.buffer.length` are the properties in Aeron's Archive.Configuration/AeronArchive.Configuration as I recall; none confirmed by source.)

### 7.3 Connect sequence (8-step animation, normalised)
1. **Startup**: ArchiveConductor subscribes to the Control Channel (UDP, if enabled) and Local Control Channel (IPC).
2. **Client creates a Subscription** to its chosen Control Response Channel (channel+streamId).
3. **Client configures Control Request Channel** to one of Archive's channels (here the Local/IPC channel since same machine).
4. **`AeronArchive.connect()`** creates a **Publication to the Control Request Channel**. For IPC it connects immediately to Archive's Subscription; the Media Driver sends an **ImageReady** message to the ArchiveConductor causing it to call an **`AvailableImageHandler`** ([AvailableImageHandler.java](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/AvailableImageHandler.java)).
5. In the handler the ArchiveConductor creates a **`ControlSessionDemuxer`** ([ControlSessionDemuxer.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/ControlSessionDemuxer.java)) for the Image and adds it to a list of Sessions. The ArchiveConductor duty cycle calls `doWork()` on each Session; the demuxer's `doWork()` **polls the Image** for Control Request messages.
6. The client (after creating the Publication) sends an **`AuthConnectRequest`** containing the **Control Response Channel URI and StreamId**.
7. The demuxer polls the Image, finds the AuthConnectRequest, **kicks off async creation of an `ExclusivePublication`** back to the Control Response Channel, creates a **`ControlSession`** ([ControlSession.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/ControlSession.java)), assigns it a **`controlSessionId`**, gives it the id of the ExclusivePublication, and adds it to the ArchiveConductor's list of Sessions.
8. The ControlSession's **state machine**: waiting for ExclusivePublication to be created -> waiting for it to be connected -> sends a **`ControlResponse`** (OK) containing the `controlSessionId`. (If authentication were configured it could send a **challenge** back to the client at this point.) Client is now "connected".
[src: aeron-archive/connecting]

### 7.4 Control messages
Every request carries the **`controlSessionId`** (stored in the Archive Client) identifying the ControlSession; the ControlSession holds the Publication for responses to the application's Control Response Channel. The full request/response list is in `aeron-archive-codecs.xml`. [src: aeron-archive/connecting]

Messages named in the source pages: `AuthConnectRequest`, `ControlResponse` (with response code, e.g. OK, plus `correlationId`, `controlSessionId` / `replaySessionId`), `StartRecordingRequest`, `ReplayRequest`, `RecordingSignalEvent` (with `RecordingSignal.START`), `RecordingStarted`, `RecordingProgress`, `RecordingStopped` (events), `RecordingDescriptor` (wire response to list). Operation names: Start Recording, Stop Recording, Extend Recording, List Recordings, Replay Recording, Stop Replay, Detach/Attach/Purge Segments, Purge Recording, Truncate Recording, Replication.

(OUTSIDE-SOURCE, verify in aeron-archive-codecs.xml: ControlResponseCode values OK=0, ERROR=1, RECORDING_UNKNOWN=2, SUBSCRIPTION_UNKNOWN=3 (+ later additions); RecordingSignal values START, STOP, EXTEND, REPLICATE, MERGE, SYNC, DELETE, REPLICATE_END; challenge/ChallengeResponse messages for auth. The source pages do not enumerate these. Do not rely on them without checking the schema.)

---

## 8. Archive operations (Control Requests)

The `AeronArchive` client sends Control Request messages over the Control Session and receives replies on the Control Response channel. [src: aeron-archive/archive-operations]

**Workflow**: run Archive; `AeronArchive.connect()` -> Control Session; call client methods.

| Operation | Summary |
|---|---|
| Start Recording | start a new Recording of a Publication, independent of earlier Recordings; adds a RecordingDescriptor |
| Stop Recording | stops it and records stopPosition in Catalog |
| Extend Recording | reopen a stopped Recording to append (no gaps); clears stopPosition and stopTimestamp |
| List Recordings | query Catalog; useful at application startup to find an existing Recording |
| Replay Recording | replay messages from Segment files via a Publication received through a Subscription |
| Stop Replay | stops a Replay session; takes `replaySessionId` returned by startReplay() |
| Detach Segments | update startPosition so oldest Segment files are no longer referenced; user free to move/compress |
| Attach Segments | opposite of Detach; add previously detached files back to the start (no gaps) |
| Purge Segments | Detach + delete the files |
| Purge Recording | delete whole Recording: descriptor + all Segment files |
| Truncate Recording | set new stopPosition and delete/zero everything after it |
| Replication | replicate a Recording from one Archive to another |

**Replay Merge is NOT an Archive operation**: it is an application-level technique provided in the Archive Client ([ReplayMerge.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/client/ReplayMerge.java)). [src: aeron-archive/archive-operations]

### 8.1 Start Recording
Parameters: **Channel, StreamId, SourceLocation**. Creates a Subscription to the Channel+StreamId and records all messages to a new set of Segment files. Allocated a recordingId ("number that increments from zero") and a RecordingDescriptor is created. [src: aeron-archive/archive-operations]

`SourceLocation` (needed for Network Publications to say which end Archive is on):
| Value | Use when | Effect |
|---|---|---|
| `SourceLocation.LOCAL` | recording on the **sending end** | Archive prepends `aeron-spy:` to the channel -> **Spy Subscription** on the Publication Log Buffer |
| `SourceLocation.REMOTE` | recording on the **receiving end** | Archive creates a **normal Subscription** reading the Image Log Buffer |
| `SourceLocation.NULL_VAL` | **IPC** Publications (parameter unused) | leave as NULL_VAL |

### 8.2 Stop Recording
Closes the Subscription to the Publication, closes the active Segment file, records `stopPosition` and `stopTimestamp` in the Catalog.

### 8.3 Extend Recording
Reopen and append to the end (e.g. app restarts and resumes the same Recording). Conditions:
1. Recording must **not be active** (stopped, has a stopPosition).
2. Request must use the **same streamId**.
3. **Start position of the extension == Recording's stopPosition** (no gaps).
4. **initialTermId, termLength and mtuLength** of the new Publication must equal the original's (stored in the Catalog).

To avoid gaps the recording Subscription's **join position** must equal the Recording stopPosition. Achieve this by setting the **initial position on the Publication** and **starting the Recording before publishing any message** on it: the Recording subscribes before any messages are published so the join position is the initial position. Set the channel parameters from the recording:
```
final String publicationExtendChannel = new ChannelUriStringBuilder()
    .initialPosition(recording.stopPosition(), recording.initialTermId(), recording.termBufferLength())
    .mtu(recording.mtuLength())
    // other channel params...
    .build();
```
On extend, stopPosition and stopTimestamp are cleared in the Catalog; originalChannel is not updated.

### 8.4 List Recordings
Several `AeronArchive` list methods query the Catalog; they return results via a **callback receiving all RecordingDescriptor parameters**. Tip: set an **`alias`** parameter on the Publication's Channel (a string not used by Aeron), then filter on `originalChannel` or `strippedChannel` of the descriptor.

### 8.5 Replay Recording (parameters)
Methods: `AeronArchive.replay()` (also **creates a Subscription** and returns it) and `startReplay()` (app must create the Subscription itself). Parameters:
- `recordingId` (look up in Catalog)
- `replayPosition` - position to replay from, or `NULL_POSITION` for the start
- `length` - how much to replay, or `Long.MAX_VALUE` "to tail the recording once at the end"
- `replayChannel` and `replayStreamId` - where Archive publishes; the app must subscribe

`startBoundedReplay()`: like startReplay but also takes `limitCounterId` = id of a **Counter in cnc.dat** queried by the replay to determine how far it may read; the counter may advance during the replay.
(Note the apparent tension: `length=Long.MAX_VALUE` is described here as "tail once at the end", while the replaying page says `replayLimit=Long.MAX_VALUE` when a Counter controls the limit. The source does not reconcile them.)

### 8.6 Stop Replay
Takes `replaySessionId` (returned by `startReplay()`).

### 8.7 Detach Segments
Params: `recordingId`, `startPosition` (the new start). New startPosition must be:
- the **start of a Segment file**
- **higher than the current startPosition** (detaches at least one file)
- **not higher than** the stopPosition of a stopped Recording, or `rec-pos` of an active one
- **not higher than any Replay positions**

If valid, only the Catalog `startPosition` is updated; nothing else. Detached files are no longer accessed by Archive; user may move/compress them.

### 8.8 Attach Segments
Adds Segment files to the **start** of a Recording (normally previously detached ones). Requirements: current Catalog startPosition **must be at the start of the first Segment file**; new files must **immediately precede** startPosition (no gaps). Files must be placed **manually** in the archive directory first. Call with only `recordingId`; Archive **searches backwards** from the current first Segment file.

Algorithm per candidate file:
1. Check the file's length equals the Segment file length.
2. Look for the first fragment in the first Term's worth of data in the file.
3. If the first fragment is at the **start of the file**: basic checks (**termId and streamId correct**), update Catalog startPosition, then look for the next earlier file (current base position minus segment length).
4. If the Frame length at the start of the file is **zero** (first fragment not at start): walk **forwards checking each alignment boundary (every 32 bytes)** for a non-zero Frame length. If found: same basic checks, set startPosition to that position, and **stop** searching. (Handles re-attaching the first file of a Recording that did not start at the file start.)
5. If the expected earlier file is absent, stop.

Worked example (segment length 128 KB): files `0-393216.rec` (startPosition=393216) and `0-524288.rec` exist; add `0-131072.rec` and `0-262144.rec`; call `attachSegments()` with recordingId 0. Archive subtracts 128 KB from 393216 -> `0-262144.rec`, finds a fragment at start, sets startPosition=262144; subtracts 128 KB -> `0-131072.rec`, sets startPosition=131072; subtracts again -> looks for `0-0.rec`, not found, stops.

### 8.9 Purge Segments
Same as Detach Segments (same preconditions) but also **deletes** the detached files.

### 8.10 Purge Recording
Param `recordingId`. Recording must be **stopped** and **not being replayed**. Then the descriptor is removed from the Catalog and all its Segment files deleted.

### 8.11 Truncate Recording
Params `recordingId`, `newStopPosition`. Validation:
- **no active replays**
- Recording **has a stopPosition** (not active)
- newStopPosition between startPosition and stopPosition **inclusive** and **on a Frame boundary**

If valid: Catalog stopPosition = newStopPosition. If it is not at a Segment-file start, everything after it in that file is **zeroed**; any **whole Segment files after it are deleted**. If `newStopPosition == startPosition`, all Segment files are deleted but **the Recording remains in the Catalog**.

### 8.12 Replication
Replicate a Recording from one Archive to another. Primary = **source** (source of data); backup = **destination**. The replication request is sent to the **destination**, naming the source. The destination creates a **`ReplicationSession`**; it **starts a RecordingSession on itself** to record the missing data, then uses an **Archive Client** to connect to the source Archive and send it a **replay request** targeting the Subscription created by the RecordingSession. The source's **ReplaySession** replays; the destination's **RecordingSession** records. (Source has "todo: add diagram".) [src: aeron-archive/archive-operations]

---

## 9. Starting a recording (sequence)

Example: Market Data Collector (UDP Market Data Channel) records at the **publishing end** via a Spy Subscription. High-level workflow: (1) create Market Data Publication; (2) connect to Archive (new); (3) instruct Archive to start recording (new); (4) continue publishing. [src: aeron-archive/start-recording]

Five-step animation (normalised):
1. Collector calls `AeronArchive.startRecording()` with channel URI and StreamId. A **`StartRecordingRequest`** (with `controlSessionId` stored in the Archive Client) is published on the Control Request Channel.
2. `ControlSessionDemuxer` reads it, looks up the ControlSession by controlSessionId, calls `ControlSession.onStartRecording()` -> `ArchiveConductor.startRecording()`. The ArchiveConductor **creates a Spy Subscription** to the Market Data Channel, **registering an AvailableImageHandler**, then returns a **ControlResponse(OK)** on the Control Response Channel.
3. The Spy connects immediately (same Media Driver) so the handler fires; the Image is the **Publication Log Buffer** to be recorded. Handler calls `ArchiveConductor.startRecordingSession()` which first **adds a new RecordingDescriptor to the Catalog**.
4. `startRecordingSession()` creates a **RecordingPosition (`rec-pos`) counter** set to the Image's **join position** = consumer (Sender) position in the Publication's Log Buffer at the time the Spy Subscription was created (**zero in the example**, nothing published yet).
5. It creates a **RecordingSession** with the rec-pos counter, **gives it to the Recorder**, and sends a **`RecordingSignalEvent`** with **`RecordingSignal.START`** on the Control Response Channel.
[src: aeron-archive/start-recording]

### 9.1 RecordingSession and Recorder
- A RecordingSession is created **for a specific Image** (a Java object in the Aeron client referring to a Log Buffer). It polls **directly from the Image, not the Subscription**.
- Other Publications on the same Channel+StreamId may have their own Log Buffers, so a Subscription can have many Images. **One RecordingSession per Image (per Log Buffer)** - a second Image gets a second RecordingSession, each recorded independently.
- The **Recorder** loops calling `doWork()` on each RecordingSession; `doWork()` polls its Image for new messages. By default the Recorder has its own thread ("shuffling bytes from Images to Recording files"), while the ArchiveConductor does admin work. [src: aeron-archive/start-recording]

---

## 10. Recording in detail

`RecordingSession` reads from a Log Buffer through its **`Image`** ([Image.java](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Image.java)) and writes via a **`RecordingWriter`** ([RecordingWriter.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/RecordingWriter.java)) to Segment files. [src: aeron-archive/recording]

- Polling uses **`blockPoll()` with a `BlockHandler`** (blocks of fragments), not the regular one-fragment-at-a-time `poll()`. The BlockHandler is the RecordingWriter, which writes each block to disk. It knows the Segment length and creates a new file each time the current one is full.
- **BlockHandlers are never called with a block spanning a Term boundary**. Segment length is a multiple of Term length so a block never needs a mid-block file switch.
- After each block is written, the **`rec-pos`** counter is updated with the new position.
- Messages are copied **verbatim** (unless Checksums are enabled); a diff of a Log Buffer Term and Segment Term would be identical. The **PAD frame at the end of a Term is copied too**.

### 10.1 Worked example (5-step animation)
TermLength 2 MB; Log Buffer has three Terms; metadata InitialTermId 1005; Segment length = 2 x Term = 4 MB. Diagram shows ActiveTermCount 0..3 and TermIds 1003..1008 (partition Term 0/1/2 reuse as the Publication wraps: TermId 1005,1006,1007,1008 in successive terms; 1003/1004 are the earlier ids shown for the log partitions).
1. Empty log buffer with 3 Terms of 2 MB; first segment will record from Publication start: `rec-pos` = 0; filename `0-0.rec`.
2. Publication writes to Term 0; RecordingSession receives messages from its Image and writes them to the segment; `rec-pos` advanced after each write (snapshot, not one batch).
3. More messages copied verbatim (even the PAD frame at end of Term 1).
4. At the end of Term 1 the segment is full -> new segment starting at **4 MB (4194304)** into the Recording, which is the start of Term 2: `0-4194304.rec`.
5. Publication wraps to Term 0 again; RecordingSession continues copying into the second segment; new segments are created as needed.
[src: aeron-archive/recording]

### 10.2 Recording signals and events
- When a User Application starts or stops a Recording, a **`RecordingSignalEvent`** is sent to **it** on its Control Response Channel.
- **Recording Events Channel**: broadcasts recording events to multiple clients (multiple hosts). **Disabled by default.** If enabled it may be **multicast** (if the network supports it) or **MDC (Multi-Destination Cast)**. Events (sent by the **RecordingSession**):

| Event | Fields | Notes |
|---|---|---|
| `RecordingStarted` | recordingId, channel, streamId, sessionId, startPosition, sourceIdentity (e.g. `aeron:ipc` or host:port) | |
| `RecordingProgress` | recordingId, startPosition, position | sent on **every write, after `rec-pos` is updated** |
| `RecordingStopped` | recordingId, startPosition, stopPosition | |
[src: aeron-archive/recording]

### 10.3 Recorder counters (cnc.dat, from AeronStat)
The Recorder can contain many RecordingSessions each with a RecordingWriter. After each write a RecordingWriter reports bytes written and time taken (nanos) to the Recorder, which maintains three counters:
```
  44:              120,048 - archive-recorder max write time in ns - archiveId=1
  45:               31,744 - archive-recorder total write bytes - archiveId=1
  46:            1,353,831 - archive-recorder total write time in ns - archiveId=1
```
`archiveId` = the `clientId` of the Aeron Client that Archive uses to talk to the Media Driver (as described in cnc.dat). Two Archives on one Media Driver have different archiveIds. (Counter type ids are not given in the source; 44-46 are just AeronStat counter ids in the example.) [src: aeron-archive/recording]

The `rec-pos` counter is also a cnc.dat counter (one per active Recording; type "RecordingPosition"). [src: start-recording, recording]

---

## 11. Replaying

### 11.1 Start-replay sequence (5-step animation)
Starting replay is like starting recording. Requesting app = Trading Strategy.
1. Client calls `replay()`/`startReplay()` with `recordingId`, `replayPosition`, `replayChannel`, `replayStreamId` (+ length, etc.); a **`ReplayRequest`** with `controlSessionId` is published on the Control Request Channel.
2. `ControlSessionDemuxer` reads it, looks up ControlSession, calls `ControlSession.onStartReplay()` -> `ArchiveConductor.startReplay()`: validates against the RecordingDescriptor, starts **async creation of an ExclusivePublication** to `replayChannel`/`replayStreamId`, adds a **`CreateReplayPublicationSession`** to its Sessions list (checks each service whether the publication exists).
3. Once created, CreateReplayPublicationSession asks ArchiveConductor to create a **`ReplaySession`** (`ArchiveConductor.newReplaySession()`), added to the **Replayer**; the CreateReplayPublicationSession marks itself 'done' and is removed/discarded.
4. ReplaySession starts in **INIT**: opens the Segment file containing replayPosition; asks the ArchiveConductor to send **ControlResponse(OK)** with the request `correlationId` and **`replaySessionId`**.
5. Client receives the response and creates a Subscription to replayChannel/replayStreamId; when it connects, ReplaySession goes to **REPLAY**; data flows starting from replayPosition.
[src: aeron-archive/start-replay]

### 11.2 Detail steps
**Step 1 (client request)**: `replay()` methods also create the Subscription; `startReplay()` methods do not. Params as in 8.5; `startBoundedReplay()` adds `limitCounterId` (Counter in cnc.dat) and `length`.

**Step 2 (Archive creates Replay Publication)**: `ArchiveConductor.startReplay()` checks the Catalog contains the recordingId, loads a **RecordingSummary** (startPosition and, if no longer active, stopPosition). `replayPosition` checked to be **aligned on a frame boundary: a multiple of 32**, and **between the Recording startPosition and stopPosition (if set)**. ExclusivePublication created asynchronously; its current **`termId` and `termOffset`** are set from the replayPosition (or RecordingSummary startPosition if not set); **`initialTermId` and `termLength`** from the RecordingSummary. CreateReplayPublicationSession added.

**Step 3**: on creation `newReplaySession()` adds a ReplaySession to the Replayer; CreateReplayPublicationSession marks itself done.

**Step 4 (ReplaySession INIT)**: Replayer runs on its own thread by default, calling `doWork()` on each ReplaySession. INIT: computes which Segment file contains replayPosition and opens it. If replayPosition is not the recording start position it is validated to be at the start of a Fragment: instead of walking from the start of a Term, it checks that a frame header at that position has the correct **streamId, termId and termOffset**:
- `termOffset` = replayPosition **mod** termLength (from RecordingSummary)
- `termId` = calculated from replayPosition using initialTermId and termLength (no formula given in source; (OUTSIDE-SOURCE/DERIVED: initialTermId + (replayPosition / termLength), in int arithmetic)
- `streamId` = straight from the RecordingSummary

After validating, ReplaySession asks the ControlSession (on the ArchiveConductor thread) to send ControlResponse OK containing the request's `correlationId` and `replaySessionId`:
```
final long replaySessionId = ((long)(replayId++) << 32) | (replayPublication.sessionId() & 0xFFFF_FFFFL);
```
- **Lower 32 bits** = sessionId of the Replay Publication (client uses it to subscribe so it only receives messages from that sessionId).
- **Upper 32 bits** = `replayId`, unique within the ArchiveConductor, **starts at 1**, incremented per replay.
- The **whole** `replaySessionId` is needed for other operations such as stop replay.

ReplaySession stays **INIT** until the Replay Publication exists AND the client has connected (created a Subscription). Then -> **REPLAY**. **If it does not connect within 5 seconds it times out, errors and moves to terminal INACTIVE.** (Unclear if the 5 s covers publication creation, subscription connect, or both.)

**Step 5**: `replay()` -> client creates a Subscription on replayChannel/replayStreamId including the sessionId from the lower 32 bits of replaySessionId (so it connects, putting the session in REPLAY) and returns it. `startReplay()` -> client returns the whole `replaySessionId` to the app.
[src: aeron-archive/start-replay]

### 11.3 ReplaySession states and fields
States named: **INIT**, **REPLAY**, terminal **INACTIVE**, plus a 'done' outcome when a stopped Recording's replay reaches its stop position (the session then "stops and is removed from the Replayer"). [src: start-replay, replaying]

REPLAY state: each Replayer `doWork()` publishes more Fragments to the Replay Publication from the Segment file if it can accept them.

Fields and initialisation (replay of an active Recording behaves like a bounded replay whose bounding Counter is the recording's `rec-pos`):
| Field | Meaning | Initialisation |
|---|---|---|
| `replayPosition` | where the replay reads from next | `RecordingDescriptor.startPosition`, or the request `position` if set |
| `limitPosition` | a **Counter** whose value bounds how far to replay | **bounded replay**: counter from the request; else **active Recording**: its `rec-pos` counter; else (stopped): null |
| `stopPosition` | current position replay will stop at (NOT the descriptor's stopPosition); re-evaluated when reached if there is a limit Counter | `limitPosition` counter value if there is one, else the Recording stopPosition |
| `replayLimit` | position to replay to | `Long.MAX_VALUE` if there is a limitPosition Counter (the Counter controls the limit); else (only when stopped) the Recording stopPosition. Either way can be **reduced (not increased)** by the request `length` if set |
[src: aeron-archive/replaying]

### 11.4 The replay cycle (7-step animation, normalised)
Setup: Log Buffer at top is the **Replay ExclusivePublication** (metadata set at creation: InitialTermId 1005, ActiveTermCount 0, TermLength 2 MB, tail counter of the Term where the next message goes from RecordingDescriptor and request). Below: two segments `0-0.rec` and `0-4194304.rec` from the recording example. Replaying from the start; limitPosition = rec-pos (so the Recording is still active); stopPosition = current position to stop at.
1. Read from the Segment into the **ReplayBuffer** (**1 MB by default**), up to the **end of the current Term**, no more than the ReplayBuffer length, and no further than stopPosition. Here: first 1 MB of `0-0.rec`, filling the buffer.
2. Walk all messages in the ReplayBuffer, **rewriting streamId and sessionId** in every frame header to the Replay Publication's (checksums, if enabled, are verified first because they live in sessionId). Track where the **last whole message ends** (the buffer may end with a partially read message).
3. **Offer** all messages up to the end of the last whole message to the ExclusivePublication **as a block**; never spans a Term boundary. Flow control applies: returns **BACK_PRESSURED** if the client cannot keep up. On success messages are copied into the Log Buffer and `replayPosition` updated. On failure the **whole process restarts on the next duty cycle**; the partial message at the end of the ReplayBuffer is **discarded**.
4. Next duty cycle reads from `replayPosition`, i.e. from the start of the message that was partially read last time - so the ReplayBuffer always starts at a whole message and **only whole messages are offered**.
5. Repeat: rewrite IDs, offer. Next read gets the final message fragments and padding at the end of the first Term.
6. Then the next Term in the same way; at the end of a Segment file, the next Segment file is opened, etc.
7. At `stopPosition`: **if there is a limit Counter, read it and update stopPosition**. For an active Recording `rec-pos` keeps advancing so stopPosition keeps advancing = **tailing the end of an active Recording**. **If no limit Counter** (Recording stopped), at stopPosition the session goes to 'done', stops, is removed from the Replayer.
[src: aeron-archive/replaying]

### 11.5 ReplayBuffer
A **single buffer in `Archive.Context` shared by all ReplaySessions** (each reads a Segment file into it before publishing). All ReplaySessions are invoked one after another by the Replayer on the same thread, so sharing is safe. Length = **`aeron.archive.file.io.max.length=1MB`**; it is wrapped in a smaller `UnsafeBuffer` for a specific ReplaySession if the session was configured with a smaller **`fileIoMaxLength`**; a larger `fileIoMaxLength` is **ignored**. [src: aeron-archive/replaying]

### 11.6 StreamIds, SessionIds, Checksums on replay
Every frame read has the original Publication's StreamId and SessionId. With checksums enabled the SessionId field holds the recording-time checksum, which is checked first. **Regardless of checksums, all StreamIds and SessionIds are rewritten to those of the Replay Publication** before offering to the Log Buffer. [src: aeron-archive/replaying]

### 11.7 Replayer counters (cnc.dat)
After each Segment read, bytes read and time are reported to the Replayer **even if the offer to the Publication fails**:
```
 47:                    0 - archive-replayer max read time in ns - archiveId=1
 48:                    0 - archive-replayer total read bytes - archiveId=1
 49:                    0 - archive-replayer total read time in ns - archiveId=1
```
[src: aeron-archive/replaying]

---

## 12. Replay Merge (draft in source)

Source marks the page "todo: work in progress. I think it's accurate, but it needs diagrams and refinement" and includes author notes. It is **client-side** (`ReplayMerge` class), not an Archive operation. [src: aeron-archive/replay-merge, archive-operations]

**Goal**: a live stream is being recorded; a client wants to consume live but from an earlier position. It first listens to the **Recording** (replay). When near the **Live** position (a moving target) it listens to **both** Recording and Live streams, which are written into the **same underlying Image log buffer**. When the Recording stream catches up with Live, the Recording stream is stopped and the client continues on Live only (merged). Same technique is used in **Aeron Cluster** when a follower catches up to live Log messages from the leader but needs to start from an earlier position in the Log Recording.

**Problem**: the Frame Header at the start of each message carries **StreamId and SessionId** (selecting which Image log buffer) and the **position** to write at. Both senders (Archive replay and Live sender) must use the *same StreamId and SessionId*. But each wants its **own Publication log buffer** (the Live log buffer holds the latest messages; Archive streams from disk possibly far behind, so it can't use the Live log buffer). **Aeron Transport allows only one Publication log buffer per Channel+StreamId+SessionId combination**; once the Live Publication exists, Archive cannot create a second one for the replay to the same Channel/StreamId/SessionId. `ConcurrentPublication`s would allow it but would **interleave** messages from both senders in one log buffer - not wanted.

**Solution**: **different Channels**. The Subscription listens on **two Receive Channel endpoints (ports)** for the same StreamId and SessionId; senders use different Channels, creating a separate Publication log buffer for each. The receive endpoints are called **destinations** (from the Publication's point of view). A **Multi-Destination Subscription (MDS)** is created **without an endpoint**; destinations are added later. It needs the **`control-mode`** parameter, e.g. `aeron:udp?control-mode=manual`.

**Timing note (author's diagram note)**: the Live log buffer has some Term Length; each log buffer contains **3 Terms**. The client might start listening to the Recording **more than 3 terms behind Live**. The `ReplayMerge` class and Aeron Cluster **do not add the Live stream until the Recording is within 1/4 of a term length of it**. (Exact comparison not spelled out in source.)

The source does NOT describe the ReplayMerge state machine states (OUTSIDE-SOURCE, verify: ReplayMerge states are RESOLVE_REPLAY_PORT, GET_RECORDING_POSITION, REPLAY, CATCHUP, ATTEMPT_LIVE_JOIN, STOP_REPLAY, MERGED, FAILED, CLOSED; not in source pages).

---

## 13. Authentication
Source content only: connect "supports authentication, but a no-op authentication provider is used by default"; the first request is `AuthConnectRequest`; with authentication configured the ControlSession could send a **challenge** back to the client right after the Publication connects, instead of immediately returning OK. Overview: the Connect message sets up a Control Session "where Authentication can be performed (if configured)". No further detail (supplier property names, challenge message layout) in the source. [src: connecting, overview/aeron-archive]

---

## 14. What the source does NOT specify
- No byte offsets/sizes for Catalog entries, Catalog header, MarkFileHeader or recording-descriptor encodings (use the SBE schemas).
- No Recording state enumeration for Recording lifecycle other than "active" (stopPosition = -1) vs "stopped"; RecordingSession states are not described (the source only lists ReplaySession states INIT / REPLAY / INACTIVE and ControlSession states "waiting for publication created / connected").
- No ControlResponse code list, no template ids, no request type list beyond names above.
- Config property names beyond those in 7.2 and `aeron.archive.file.io.max.length`.
- Names of properties for segment length, checksum, archive dir, recording events channel.
- Reason that sending-end replay must be UDP; Term Length criteria definition.

---

## Expert FAQ

1. **What is the file name format of a Segment file?** `<recordingId>-<segmentFileBasePosition>.rec`, where the second number is the Publication position of the first byte in the file, e.g. `0-262144.rec`.
2. **What is the default Segment file length and valid range?** Default 128 MB; must be a power of 2 from 64 KB to 1 GB inclusive, and must hold at least one Term of the recorded Publication.
3. **How many Terms does a Segment hold?** A power-of-2 number (1, 2, 4, 8, 16...). Term 64 KB with 4 Terms -> 262,144 bytes.
4. **Is there a header in a Segment file?** No. No file header, no segment metadata. First/last byte of the file are first/last byte of a Term buffer; all metadata is in the Catalog.
5. **If recording starts at position 98,304 with 64 KB Terms and 4-Term segments, what is the file name and what is in the first half?** `0-65536.rec` (position 65,536 = start of Term 1); the first 32,768 bytes of the file are zeros; startPosition 98,304 is stored in the Catalog. (Offset in file = 98,304 - 65,536 = 32,768, DERIVED.)
6. **How are checksums stored without enlarging the file?** The checksum overwrites the DATA frame header's sessionId field; on replay sessionId/streamId are rewritten to the replay Publication's anyway.
7. **What are the sentinel values in the Catalog?** `stopPosition = -1` while the Recording is active; `stopTimestamp = -1` if not set. controlSessionId and correlationId are zero in the Catalog.
8. **What do the first two RecordingDescriptor fields do?** `controlSessionId` and `correlationId` are only used when the descriptor is sent on the wire (list recordings response); zero in the Catalog.
9. **What is the difference between strippedChannel and originalChannel?** original = the channel param from StartRecording (not updated on Extend); stripped = original with unnecessary fields removed, used by Archive to create the recording Subscription.
10. **What does sourceIdentity contain?** `aeron:ipc` or host:port of the source.
11. **How does Archive repair the Catalog after a crash?** At startup, for each descriptor with missing stopPosition, it opens the last Segment file, walks fragments until the next Frame header length is 0, sets stopPosition to the end of the last fragment and stopTimestamp to the current time.
12. **How does Archive stop two instances sharing a directory?** The mark file `archive-mark.dat` header timestamp is updated every second; at startup, if the timestamp is within the last 10 seconds, Archive exits with an error.
13. **What does `archive-mark.dat` contain?** Section 1: MarkFileHeader (schema aeron-archive-mark-codecs.xml, with the 1 Hz timestamp). Section 2: error log wrapped by a DistinctErrorLog.
14. **Where is the archive directory by default?** `aeron-archive` under the working directory when Archive starts; configurable.
15. **Default Archive threading mode and thread counts?** DEDICATED (3 threads: conductor, recorder, replayer). SHARED = 1, INVOKER = 0.
16. **Who invokes the Media Driver if the driver is in INVOKER mode inside ArchivingMediaDriver?** The ArchiveConductor.
17. **Does the AeronArchive client need a thread?** No. It has no Conductor and needs no extra thread (unlike the Aeron Transport client).
18. **What are the default control channel properties?** `aeron.archive.control.channel.enabled=true`, `aeron.archive.control.channel=` (empty), `aeron.archive.control.stream.id=10`, `aeron.archive.local.control.channel=aeron:ipc`, `aeron.archive.local.control.stream.id=10`.
19. **How can the UDP control channel be disabled?** `aeron.archive.control.channel.enabled=false` (property from the defaults listing; see issue #1416).
20. **What is the first message a client sends and what does it contain?** `AuthConnectRequest` with the Control Response Channel URI and StreamId.
21. **How is the controlSessionId delivered to the client?** In the first `ControlResponse` sent by the ControlSession once its ExclusivePublication (to the response channel) is created and connected; the client stores it and puts it in every request.
22. **What does SourceLocation do?** LOCAL (sending end) -> `aeron-spy:` prefix, Spy Subscription on the Publication log buffer; REMOTE (receiving end) -> normal Subscription on the Image log buffer; NULL_VAL for IPC.
23. **What are the preconditions to Extend a Recording?** Stopped; same streamId; extension start position == stopPosition; initialTermId, termLength and mtuLength match the original.
24. **How do I make the extended Publication start at the right position?** Use `ChannelUriStringBuilder().initialPosition(stopPosition, initialTermId, termBufferLength).mtu(mtuLength)` on the channel and start the recording before publishing.
25. **What is the rec-pos counter initialised to?** The Image's join position (the Sender position when the Spy was created; 0 in the example). It is advanced after each written block.
26. **Why does Archive use blockPoll() instead of poll()?** It writes whole blocks of fragments at once; blocks never span a Term boundary and Segment length is a multiple of Term length, so no mid-block file switch.
27. **How many RecordingSessions per Subscription?** One per Image/Log Buffer; a Subscription with several Images gets several RecordingSessions.
28. **What are the Recording Events and when are they sent?** RecordingStarted, RecordingProgress (every write after rec-pos update), RecordingStopped, sent by the RecordingSession on the Recording Events Channel (disabled by default; multicast or MDC). Separately each starting/stopping client gets a RecordingSignalEvent on its own Control Response Channel.
29. **What counters does the Recorder maintain?** archive-recorder max write time in ns (44), total write bytes (45), total write time in ns (46) in the AeronStat example; archiveId = clientId of Archive's Aeron client.
30. **And the Replayer?** archive-replayer max read time (47), total read bytes (48), total read time (49); reported after every read even if the offer fails.
31. **What alignment must replayPosition satisfy?** A multiple of 32 (frame alignment), between startPosition and stopPosition if set; additionally if not the recording start it must be at a frame header with correct streamId, termId and termOffset.
32. **How is termOffset computed for replay validation?** replayPosition mod termLength (RecordingSummary).
33. **How is the replaySessionId built?** `((long)(replayId++) << 32) | (replayPublication.sessionId() & 0xFFFF_FFFFL)`; replayId starts at 1 per ArchiveConductor; lower 32 bits = sessionId the client subscribes with.
34. **What happens if the client never subscribes to the replay?** After 5 seconds the ReplaySession times out, errors and goes to the terminal INACTIVE state.
35. **What is a bounded replay?** startBoundedReplay with a `limitCounterId`; the Counter (in cnc.dat) caps how far the replay reads and may advance during the replay; replayLimit becomes Long.MAX_VALUE and length can still reduce it.
36. **How does a replay of an active recording tail it?** limitPosition = the recording's rec-pos counter; at stopPosition it re-reads the counter and updates stopPosition, so it advances as the recording grows. A stopped recording has no counter, so the session ends at stopPosition ('done').
37. **How big is the ReplayBuffer and can a session enlarge it?** 1 MB default (`aeron.archive.file.io.max.length`); a smaller per-session fileIoMaxLength wraps a smaller UnsafeBuffer; a larger one is ignored. It is shared by all ReplaySessions (single Replayer thread).
38. **What happens on BACK_PRESSURED during replay?** The whole read/rewrite/offer process restarts on the next duty cycle; the partial trailing message was already discarded; replayPosition is only advanced on a successful offer.
39. **Why are replayed frames' sessionId/streamId rewritten?** To match the Replay Publication so the client's Subscription (filtered on that sessionId) receives them; the original values are not needed (checksums, if any, checked first).
40. **What are the Detach Segments preconditions?** New start is a segment-file start; higher than the current startPosition; not higher than stopPosition (stopped) or rec-pos (active); not higher than any replay position.
41. **What does Purge Segments do differently from Detach?** Same checks, but also deletes the files.
42. **How does Attach Segments decide where to stop?** It walks back by segment length from the current first file; stops when a file is missing, or after a first-file whose first fragment isn't at file start (found by scanning 32-byte boundaries for a non-zero frame length).
43. **Truncate to startPosition?** Deletes all Segment files but keeps the Recording in the Catalog.
44. **Truncate preconditions?** No active replays; Recording stopped; startPosition <= newStopPosition <= stopPosition and on a Frame boundary. Rest of the file is zeroed, later whole files are deleted.
45. **Purge Recording preconditions?** Stopped and not being replayed.
46. **How does replication work?** Destination Archive gets the request, creates a ReplicationSession which starts a local RecordingSession and uses an Archive client to ask the source Archive to replay into that Subscription.
47. **Why can't Replay Merge use the same channel for live and replay?** Only one Publication log buffer per Channel+StreamId+SessionId; ConcurrentPublications would interleave senders. So two destinations (different channels) on a manual-control-mode Multi-Destination Subscription with the same StreamId/SessionId.
48. **When does ReplayMerge add the live destination?** Not until the Recording is within 1/4 of a term length of live (log buffers have 3 terms, so the client may start >3 terms behind).
49. **Why must a sending-end recording's replay channel be UDP?** The source states it "would have to be a UDP Channel" but gives no reason (presumably because the receiver is on another machine - UNVERIFIED).
50. **Is Replay Merge an Archive control request?** No; it is client-side logic in the `ReplayMerge` class.
51. **How do I find an existing Recording at startup?** List Recordings (Catalog query) and filter on `originalChannel`/`strippedChannel`, ideally using an `alias=` channel parameter.
52. **What happens in Archive when startRecording is called?** Spy Subscription (LOCAL) + AvailableImageHandler, ControlResponse OK; handler adds RecordingDescriptor, creates rec-pos, RecordingSession -> Recorder, sends RecordingSignal.START.
53. **Can a Segment file contain data from before the recording started?** No data, but zeros: the file starts at the Term start, so bytes before startPosition are zero.

---

## Quick reference

| Item | Value |
|---|---|
| Segment filename | `<recordingId>-<segmentFileBasePosition>.rec` |
| Segment length | power of 2, 64 KB..1 GB inclusive, >= 1 Term, default 128 MB |
| Catalog file | `archive.catalog` (series of RecordingDescriptor, schema aeron-archive-codecs.xml) |
| Mark file | `archive-mark.dat` (MarkFileHeader + DistinctErrorLog); timestamp every 1 s; startup exits if timestamp < 10 s old |
| Default dir | `aeron-archive` under working dir |
| Sentinels | stopPosition -1 (active); stopTimestamp -1 (unset) |
| Frame alignment | 32 bytes (replayPosition multiple of 32) |
| Control defaults | UDP: enabled=true, channel empty, stream 10; IPC: `aeron:ipc`, stream 10 |
| Threading | INVOKER 0 / SHARED 1 / DEDICATED 3 (default) |
| ReplayBuffer | 1 MB (`aeron.archive.file.io.max.length`) |
| Replay connect timeout | 5 s -> INACTIVE |
| ReplaySession states | INIT -> REPLAY -> (done) ; error -> INACTIVE |
| replaySessionId | upper 32 = replayId (from 1), lower 32 = replay Publication sessionId |
| SourceLocation | LOCAL=spy (sending end), REMOTE (receiving end), NULL_VAL (IPC) |
| Recorder counters | 44 max write ns, 45 total write bytes, 46 total write ns (example ids) |
| Replayer counters | 47 max read ns, 48 total read bytes, 49 total read ns (example ids) |
| Recording events | RecordingStarted / RecordingProgress / RecordingStopped (channel disabled by default; multicast or MDC) |
| Replay Merge | MDS, `control-mode=manual`; add live when within 1/4 term length; log buffer = 3 terms |
| Session creation | AuthConnectRequest -> ControlSession(controlSessionId) -> ControlResponse(OK) |
| Recording example | TermLength 2 MB, InitialTermId 1005, segment 4 MB: `0-0.rec`, `0-4194304.rec` |
