# Chapter 03 - Aeron Archive (verified against official source @1.44.0/1.47.0)

Version labelling: Transport/Archive facts are as of tag **1.44.0**, Cluster-facing facts as of **1.47.0**; where 1.47.0 or master (`1.55.0-SNAPSHOT`) differs for Archive it is stated as `[1.47]` / `[master: ...]`. Provenance tags: `[official: path:line @tag]` = code/schema evidence (paths relative to `aeron-archive/src/main/` unless stated), `[wiki: Page#section]`, `[site: ...]` = only the unofficial site (sparingly), `[derived]` = arithmetic from official facts. The concepts and diagrams (topologies, overview, replay cycle) come from the unofficial site distillation and were checked against the code; the byte layouts, tables, enums and state machines below come from the code/schema.

Archive schema facts at a glance: SBE schema id **101**, schema version **9 @1.44.0 / 10 @1.47.0 / 14 @master**, semanticVersion `5.2` @1.47; catalog/mark-file semantic version **3.1.0**; mark-file SBE schema id 100 version 1 (master: 2). [official: resources/archive/aeron-archive-codecs.xml:2-6 @1.47.0; ArchiveMarkFile MAJOR/MINOR/PATCH = 3/1/0 @1.44.0/1.47.0/master]

GitHub classes referenced (all `aeron-io/aeron`): `aeron-archive/.../archive/Archive.java`, `ArchivingMediaDriver.java`, `ArchiveConductor.java`, `ControlSession.java`, `ControlSessionDemuxer.java` (renamed **`ControlSessionAdapter`** in 1.47.0), `RecordingSession.java`, `RecordingWriter.java`, `ReplaySession.java`, `ReplicationSession.java`, `Catalog.java`, `RecordingSummary.java`, `client/AeronArchive.java`, `client/ReplayMerge.java`; schemas `resources/archive/aeron-archive-codecs.xml` and `aeron-archive-mark-codecs.xml`; Agrona `DistinctErrorLog`; `aeron-client/.../io/aeron/security/*` (Authenticator etc.). Issue on disabling the UDP control channel: `aeron-io/aeron#1416`.

---

## 1. What Aeron Archive is (10,000 ft)

Aeron Archive adds a durable message store to Aeron Transport. It is an ordinary *application* (not privileged; it uses the Aeron Transport client API like any other app) that listens to the streams passing through the Aeron Transport shared-memory buffers and records them to disk (a **Recording**), and can later replay them back into a shared-memory buffer so a subscriber receives them exactly as the originals. [site: overview/aeron-archive, aeron-archive/detailed-overview]

Key points:
- Recorded data is written **unchanged** apart from the optional checksum (see 4.5) and the PAD-frame behaviour in 10.1. A replayed message is indistinguishable from the original to the Media Driver and receiver (the replay publication rewrites sessionId/streamId; see 11.4). The original publisher need not be running during replay.
- Archive is **not automatic**: it does not record everything passing through shared memory. It must be instructed with **Control Requests**, sent over Aeron Transport (same as application messages). Only streams explicitly requested are recorded.
- **Location**: Archive must run on the machine with access to the shared memory the messages pass through: the sending machine (sending-end recording) or the receiving machine (receiving-end recording). It cannot run on a third machine.
- Control Requests between a co-located app and Archive travel over IPC (no network); Archive also accepts Control Requests over the network (UDP), if enabled.
- **Control Session**: the first Control Request an app must send is a connect message (`AuthConnectRequest`, template 58, or the credential-less `ConnectRequest`, template 2), which sets up a Control Session where Authentication can be performed (if configured). Only after that can e.g. StartRecording be sent.
- Use cases: **catch-up** (restart/deploy a consumer, replay what it missed, then rejoin live = *replay merge*); **issue investigation** (replay live data in dev to reproduce a scenario); **A/B testing** (run a new version against the same recorded data). Cluster uses the same machinery for log recording, snapshots and follower catch-up.
- The Archive Java client (`AeronArchive`) has **no conductor/agent and needs no thread**, unlike the Transport client (`Aeron`). [official: client/AeronArchive.java @1.44.0]

### 1.1 Overview walk-through (8 steps, normalised)
1. App 1 writes a message to a Publication in shared memory; Archive is another app using the Transport Client API.
2. Media Driver reads the message and sends it over the network as before; additionally Archive reads it and writes it into a Recording (a file on disk).
3. Receiving machine reads the message into shared memory (as before).
4. Receiving app receives it via a Subscription (as before).
5. Later, Archive can be asked to Replay; messages are read from the Recording and written into shared memory in their original format.
6. Media Driver sends the replayed message over the network as for the original.
7. Receiving machine reads it into shared memory.
8. Receiving app receives it via a Subscription.

6-step control-request flow: the Archive client library publishes a **StartRecording** control request; Archive reads it over IPC; prepares to record only that stream and returns an **OK** response; App 1 receives OK then may start sending; publishes; Archive records it. [site: overview/aeron-archive]

---

## 2. Deployment topologies

Running example: **Market Data Collector** (Machine 1) publishes via Aeron Transport; **Trading Strategy** (Machine 2) subscribes. Machine 1 Publication log buffer -> Sender -> network -> Machine 2 Receiver writes an **Image** log buffer (a copy of the Publication log buffer). [site: aeron-archive/detailed-overview]

Replay publishes the recording over a **new Publication, the Replay Publication** (an `ExclusivePublication`). The receiver subscribes to a *different Channel and StreamId* from the live one. Archive "listens on a Control Request Channel (a normal Subscription)". To record, it creates a Subscription "in the same way your application might".

| Topology | Where Archive runs | How it reads | Replay channel |
|---|---|---|---|
| IPC Publication, or **receiving end** of a Network Publication (`SourceLocation.REMOTE`) | same machine as IPC Pub, or Machine 2 (receiver) | Normal Subscription; reads the **same Image log buffer** the Trading Strategy's Subscription reads | Replay channel would likely be an IPC channel; the consumer has two Subscriptions (live + replay) |
| **Sending end** of a Network Publication (`SourceLocation.LOCAL`) | Machine 1 | **Spy Subscription** (`aeron-spy:` prefix): behaves like an IPC subscription on the **Publication log buffer**. Sender and Spy run independently with their own position counters | Replay must reach Machine 2, so it is a UDP channel in practice (not a protocol rule; `ReplayMerge` itself only supports UDP streams) |

Normally the only consumer of a Network Publication's log buffer is the Sender; the Spy "spies" on messages passing through it. A spy does not connect to a UDP publication that has no subscribers/receivers unless the media driver is configured with `aeron.spies.simulate.connection=true` (IPC publications are always connected). [wiki: Aeron-Archive#spies; official: driver Configuration]

---

## 3. Running Archive: agents and threading

Archive is written as **Agrona Agents** (like the Media Driver). Run it:
1. **Standalone process** via `Archive.main()`: it loads any properties files given as arguments and then builds `new Context()`, i.e. configuration comes from **system properties** (the Java classes can alternatively be configured programmatically via `Archive.Context` when launched from code). [official: Archive.java main @1.44.0]
2. **Co-located with Media Driver** via the composite `ArchivingMediaDriver` (a `MediaDriver` and an `Archive`).
3. **Embedded** in your own app, on its own thread(s) or invoked by the app (`Archive.launch(ctx)`).

### 3.1 Three agents
| Agent | Role |
|---|---|
| `ArchiveConductor` | manages resources in Archive (sessions, catalog admin, control sessions, replication sessions) |
| `Recorder` (inner agent) | handles recording of Publications (loops over `RecordingSession`s) |
| `Replayer` (inner agent) | handles replaying of Publications (loops over `ReplaySession`s) |

### 3.2 ArchiveThreadingMode (`aeron.archive.threading.mode`, analogous to the driver's ThreadingMode)
| Mode | Threads | Behaviour |
|---|---|---|
| `INVOKER` | 0 | No threads created; embedded; the application must invoke it |
| `SHARED` | 1 | One thread invokes duty cycle of ArchiveConductor, Recorder and Replayer |
| `DEDICATED` | 3 | **Default.** One thread each for ArchiveConductor, Recorder, Replayer |

With `ArchivingMediaDriver`, Archive and Media Driver threading modes are **independent**. Example: Archive DEDICATED (3 threads) + Media Driver INVOKER (0 threads): the **ArchiveConductor is responsible for invoking the Media Driver**. Recorder and Replayer have optional own idle strategies (`aeron.archive.recorder.idle.strategy`, `aeron.archive.replayer.idle.strategy`), defaulting to the conductor's.

### 3.3 Agents example (Archive + Driver + User App)
- Aeron Archive: 3 agents and an **Aeron Transport Client** (containing a Client Conductor).
- Media Driver: 3 agents (Conductor, Sender, Receiver).
- User Application: Aeron Transport Client (with Client Conductor) plus an `AeronArchive` client, which needs no extra thread.

---

## 4. Archive directory and file layout

Default location: **`aeron-archive` directory below the working directory** (`aeron.archive.dir`). [official: Archive.java:233 @1.44.0]

Example directory (two Recordings, recordingId 0 and 1):
```
0-0.rec  0-131072.rec  0-262144.rec  0-393216.rec  0-524288.rec  0-655360.rec
1-65536.rec  1-196608.rec  1-327680.rec
archive.catalog
archive-mark.dat
```
Recording 0 uses 128 KiB (131072-byte) segments; Recording 1 starts at position 65536 and also uses 131072-byte segments [derived from filename deltas]. Also possible: `archive-mark.lnk` (when `aeron.archive.mark.file.dir` relocates the mark file) and `*.rec.del` files (segments pending deletion).

Analogy: Recording = DVD box set; Segment files = individual DVDs; Catalog = contents page.

### 4.1 Recording and recordingId
Each recorded Image gets its own Recording with a `recordingId` ("just a number starting at 0", `nextRecordingId` in the catalog header). A Recording is **not one large file**; it is split into fixed-length Segment files so old ones can be deleted/managed while the newest is still written.

### 4.2 Segment files
- Contain **raw data copied straight from the Terms** in the Log Buffer. The first and last bytes of a Segment file are the first and last bytes of a Term buffer. **No Segment file header, no metadata, no layering** - all metadata lives in the Catalog.
- **Same fixed length for all Segment files of one Recording** (`segmentFileLength` in the descriptor; other Recordings may differ).
- Configured length (`aeron.archive.segment.file.length`, **default 128 MiB = 134217728**) is validated in `Archive.Context.conclude()`: must be a **power of 2, 64 KiB (TERM_MIN_LENGTH) <= length <= 1 GiB (TERM_MAX_LENGTH)** else `ArchiveException`. Per recording the actual length is **`max(configured, image termBufferLength)`** - a segment smaller than the Term is silently raised to the Term length, not rejected. Hence each file holds exactly 1, 2, 4, 8... Terms. [official: Archive.java:1293-1299; ArchiveConductor.java:1757 @1.44.0]
- Each segment file is created with `RandomAccessFile.setLength(segmentLength)`: **pre-sized (sparse zeros)** to the full segment length when it is opened. [official: RecordingWriter.java:217]
- Data is copied piecemeal as messages are written, not in large batches.
- A Segment file's offset 0 always corresponds to a **Term boundary** of the Publication (`segmentFileBasePosition` is computed relative to the *start Term*): if recording begins mid-Term, bytes before the start position within that file are zero.
- Rollover: when `segmentOffset >= segmentLength` the writer closes the file and opens the next base position; if that file already exists it fails with `segment file already exists`. [official: RecordingWriter.java onFileRollOver]

### 4.3 Segment filename format and base position
`<recordingId>-<segmentFileBasePosition>.rec` (`Archive.segmentFileName(recordingId, position)`); files being deleted get the extra suffix `.del` (`<name>.rec.del`). [official: Archive.java; ArchiveConductor DELETE_SUFFIX]

`segmentFileBasePosition(startPosition, position, termLength, segLen) = startTermBase + floor((position - startTermBase) / segLen) * segLen`, where `startTermBase = startPosition - (startPosition & (termLength - 1))`. [official: client/AeronArchive.java:135-143 @1.44.0] Segments are therefore aligned to the *recording's start Term*, not to absolute position 0.

Worked examples:
| Case | Term length | Segment length | Filenames |
|---|---|---|---|
| Archive-files diagram | 64 KiB (65,536) | 4 Terms = 262,144 B | `0-0.rec`, `0-262144.rec` |
| Recording starts at startPosition 98,304 (halfway into Term 1) | 64 KiB | 262,144 | `0-65536.rec` (startTermBase 65,536); first 98,304-65,536 = **32,768 bytes** of the file are zeros; startPosition 98,304 is stored in the Catalog |
| Recording detail example | 2 MiB (initialTermId 1005) | 2 Terms = 4 MiB | `0-0.rec`, then `0-4194304.rec` (start of Term 2) |
| Directory example above | n/a | 131072 [derived] | `0-0` ... `0-655360`; `1-65536`, `1-196608`, `1-327680` |

### 4.4 Segment-file walk-through (Term = 64 KiB, segment = 4 Terms)
1. Messages written to the first Term are copied into the start of segment `0-0.rec`.
2. Messages written to subsequent Terms continue to be copied; the segment holds exactly 4 Terms.
3. When the Publication wraps to Term 0 of the log buffer (term id +3) the copy goes to the **end** of the segment (file position follows the Publication *position*, not the log partition).
4. When full, Archive creates the next segment (`0-262144.rec`).
5. If recording started halfway through Term 1 the file is `0-65536.rec`, first Term in file is Term 1, and messages begin at the offset in the file matching the start position's offset.

### 4.5 Checksums
Archive can add a checksum to each **DATA frame** as it records (`aeron.archive.record.checksum` = FQCN or alias of an `io.aeron.archive.checksum.Checksum`; built-ins `Crc32`, `Crc32c`), verified on replay (`aeron.archive.replay.checksum`). [official: Archive.java:507,513 @1.44.0; checksum/Checksums.java]
- The checksum is computed over the frame **excluding the 32-byte header** (`checksum.compute(addr, frameOffset + HEADER_LENGTH, alignedLength - HEADER_LENGTH)`) and **written into the frame header's sessionId field**, so segment files are not larger. [official: RecordingWriter.java computeChecksum; ReplaySession.verifyChecksum]
- **Padding frames are never checksummed on the recording side** when the block is a PAD frame (`null == checksum || isPaddingFrame`) and are **not verified on replay**. A mismatch on replay throws `ArchiveException("CRC checksum mismatch at offset=...")`.
- On replay the sessionId/streamId of every DATA frame are overwritten with the Replay Publication's values (after the checksum check), so losing the original sessionId does not matter.
- The record and replay checksum classes are independent properties; to replay a recording that has checksums, configure a replay checksum (otherwise the frames are replayed with the checksum in the sessionId field overwritten anyway, but unverified).
- Catalog descriptor checksums (RecordingDescriptorHeader.checksum) use the same record-checksum class.

---

## 5. The Catalog (`archive.catalog`)

The Catalog is a memory-mapped file of `RecordingDescriptor` entries: a contents page of all Recordings with metadata (start/stop position, start/stop timestamp, term length, streamId, sessionId...). Archive supports querying it. It is opened READ/WRITE/CREATE/**SPARSE** and mapped; there is **no on-disk index** (an in-memory index is built by scanning at start-up: `buildIndex`). The scan ends at the first entry with `length <= 0`. [official: Catalog.java @1.44.0]

### 5.1 File layout
`[CatalogHeader 32 B][entry][entry]...`

**CatalogHeader** (SBE template 20, blockLength 32), at file offset 0:
| Offset | Size | Field | Meaning |
|---|---|---|---|
| 0 | 4 | `version` int32 | semantic version `compose(3,1,0)` = **0x030100** (major must equal 3 else "incompatible catalog file version") |
| 4 | 4 | `length` int32 | = 32 (header length; offset of first entry) |
| 8 | 8 | `nextRecordingId` int64 | next id to hand out |
| 16 | 4 | `alignment` int32 | entry alignment; **64 (`CACHE_LINE_LENGTH`) for new catalogs**; if the field is 0 (legacy files) alignment = `DEFAULT_ALIGNMENT` **1024** and the first entry is at offset 1024 |
| 20-30 | 11 | reserved | |
| 31 | 1 | `reserved` int8 | |
[official: Catalog.java:113-120, 219-226, 305-316; aeron-archive-codecs.xml msg 20]

**Entry** (starts at an `alignment`-aligned offset):
| Entry offset | Size | Part | Field | Meaning |
|---|---|---|---|---|
| 0 | 4 | RecordingDescriptorHeader (template 21, blockLength 32) | `length` int32 | = entryLength - 32 (includes alignment padding); `<= 0` terminates the scan |
| 4 | 4 | | `state` int32 (`RecordingState`) | 0 INVALID, 1 VALID (`[1.47]` + 2 DELETED) |
| 8 | 4 | | `checksum` int32 | checksum of the descriptor bytes if a record checksum is configured, else 0 |
| 12-30 | | | reserved | |
| 31 | 1 | | `reserved` int8 | |
| 32 | 80 | RecordingDescriptor (template 22) fixed block | see 5.2 | |
| 112 | 4+n | var data | `strippedChannel` (uint32 length + ASCII) | |
| | 4+n | | `originalChannel` | |
| | 4+n | | `sourceIdentity` | |
| | pad | | alignment padding to `alignment` | |

**Entry size** = `align(32 + 7*8 + 6*4 + 3*4 + len(stripped) + len(original) + len(source), alignment)` = `align(124 + sum of string lengths, 64)` [official: Catalog.recordingDescriptorFrameLength :1008-1016]. Example [derived]: stripped `aeron:udp?endpoint=localhost:20121` (34) + original same (34) + sourceIdentity `127.0.0.1:50000` (15) = 83 chars -> 124+83 = 207 -> **256 bytes** with 64-byte alignment. (A bare minimum, all strings empty, is 128 bytes.)

### 5.2 RecordingDescriptor (template 22) fixed block, offsets from the descriptor start (entry offset + 32)
| Offset | Size | Field | Meaning / sentinel |
|---|---|---|---|
| 0 | 8 | `controlSessionId` | wire only; not meaningful in the catalog |
| 8 | 8 | `correlationId` | wire only; not meaningful in the catalog |
| 16 | 8 | `recordingId` | 0, 1, 2... |
| 24 | 8 | `startTimestamp` | epoch ms |
| 32 | 8 | `stopTimestamp` | epoch ms; **-1 (NULL_TIMESTAMP) if not set** |
| 40 | 8 | `startPosition` | position the Recording started at (join position) |
| 48 | 8 | `stopPosition` | **-1 (NULL_POSITION) while recording is active** |
| 56 | 4 | `initialTermId` | copied from the Publication |
| 60 | 4 | `segmentFileLength` | fixed length of each segment of this Recording |
| 64 | 4 | `termBufferLength` | copied from the Publication |
| 68 | 4 | `mtuLength` | copied from the Publication |
| 72 | 4 | `sessionId` | copied from the Publication |
| 76 | 4 | `streamId` | copied from the Publication |
| 80 | var | `strippedChannel` | channel with unnecessary params stripped; **used by Archive to create the recording Subscription** |
| | var | `originalChannel` | the channel from the StartRecording request; **not updated by Extend** |
| | var | `sourceIdentity` | `aeron:ipc` or host:port of the source |
[official: aeron-archive-codecs.xml msg 22; Catalog.java; 1.44.0 = 1.47.0]

The same `RecordingDescriptor` message is sent on the wire in list-recordings responses (there `controlSessionId` and `correlationId` carry real values). `RecordingSummary` is the in-memory subset (recordingId, start/stop position, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId, streamId) used by replay, truncate, etc. Note: `Catalog.extendRecording(recordingId, controlSessionId, correlationId, sessionId)` updates the descriptor's controlSessionId/correlationId/sessionId when a recording is extended, so these two fields are *not always zero*. [official: Catalog.java extendRecording]

### 5.3 Operations that mutate the Catalog
| Operation | Catalog effect |
|---|---|
| Start Recording | new descriptor added (recordingId = `nextRecordingId`, startTimestamp, startPosition = join position, Publication params; stopPosition -1) |
| Stop Recording | `stopPosition`, `stopTimestamp` written |
| Extend Recording | `stopPosition`, `stopTimestamp` set back to -1; sessionId updated; `originalChannel` not updated |
| Detach / Purge Segments | `startPosition` increased to a segment boundary; nothing else changes |
| Attach Segments | `startPosition` decreased (to an earlier segment start or the first fragment's position) |
| Truncate Recording | `stopPosition` = new stop position |
| Purge Recording | entry header `state` set to **INVALID** (entry stays in the file, is dropped from the in-memory index and skipped on listing; `[1.47]` RecordingState also has DELETED = 2) |
| Migrate Segments | dst `startPosition`/`stopPosition` extended; src `stopPosition` = src `startPosition` |
Position/timestamp fields are written in place with ordered puts; durability follows `aeron.archive.catalog.file.sync.level` (0 page cache, 1 force data, 2 force data+metadata). [official: Catalog.java:750-780]

### 5.4 Capacity and growth
Initial/maximum file size: `aeron.archive.catalog.capacity` default **1 MiB** (min = 32 = header length, max `Integer.MAX_VALUE`); when full the file **grows x1.5** until the new entry fits (`growCatalog`). The legacy `aeron.archive.max.catalog.entries` (default 8192) is `@Deprecated`. [official: Catalog.java:113-120, 840-885]

### 5.5 Start-up repair after unclean shutdown
Only when the Catalog is opened writable (Archive start). For every VALID entry with `stopPosition == -1`: list `"<id>-*.rec"` files and take the highest position in the name; none -> `stopPosition = startPosition`; else `computeStopPosition` scans fragments from the start of that file (from the start offset when it is the first file) until `frameLength <= 0` or `min(segmentLength, file size)`, in 1 MiB chunks. A last fragment that straddles a **4096-byte page boundary** may be truncated: it is validated with the checksum if configured, otherwise start-up fails with `Found potentially incomplete last fragment ... Run ArchiveTool verify`. `stopTimestamp = epochClock.time()` (current time). [official: Catalog.java:1056-1110, 1224-1320 @1.44.0]

Tools in the Archive jar: `ArchiveTool` and `CatalogTool` (describe, dump, verify, checksum, migrate, ...); migrations `ArchiveMigration_0_1`, `_1_2`, `_2_3` upgrade old catalog/mark-file versions.

---

## 6. The mark file (`archive-mark.dat`)

Total length = **8192 (`HEADER_LENGTH`) + errorBufferLength** (`aeron.archive.error.buffer.length`, default 1 MiB). Two sections:
1. **MarkFileHeader** (SBE `aeron-archive-mark-codecs.xml`, schema id 100 version 1, template 200, **blockLength 128**, little-endian) followed by var strings, all within the first 8192 bytes.
2. An **error log** (Agrona `DistinctErrorLog`) starting at byte **8192** (= `headerLength`), size `errorBufferLength`.

| Offset | Size | Field | Meaning |
|---|---|---|---|
| 0 | 4 | `version` int32 | **written last** by `signalReady()` = 3.1.0 (0x030100); readers wait for non-zero; major must equal 3 |
| 4 | 4 | (alignment gap) | not used |
| 8 | 8 | `activityTimestamp` | ms; ordered put every **1000 ms** (`MARK_FILE_UPDATE_INTERVAL_MS`) by ArchiveConductor |
| 16 | 8 | `startTimestamp` | ms |
| 24 | 8 | `pid` | |
| 32 | 4 | `controlStreamId` | |
| 36 | 4 | `localControlStreamId` | |
| 40 | 4 | `eventsStreamId` | |
| 44 | 4 | `headerLength` | = 8192 |
| 48 | 4 | `errorBufferLength` | |
| 52-55 | 4 | (gap) | not used |
| 56 | 8 | `archiveId` | **`[master: schema v2 only]`** optional int64, null = -1; absent (reserved) at 1.44/1.47 |
| 64-127 | | reserved | |
| 128 | var | `controlChannel`, `localControlChannel`, `eventsChannel`, `aeronDirectory` | each uint32 length + ASCII (null/empty = length 0); sum must fit in 8192 else `ArchiveException` |
[official: resources/archive/aeron-archive-mark-codecs.xml; ArchiveMarkFile.java @1.44.0/1.47.0/master]

Liveness: a new Archive on an existing mark file fails to start if `activityTimestamp` is within **`LIVENESS_TIMEOUT_MS` = 10 s** of now (Agrona MarkFile timeout) - this stops a second Archive using the same directory. On restart the old errors are saved to a text file and the buffer zeroed, pid rewritten. A capacity mismatch -> `ArchiveException`. [official: Archive.java:532-537, ArchiveMarkFile.java:102]

Link file: if `aeron.archive.mark.file.dir` is set the mark file lives there and the archive dir contains `archive-mark.lnk` pointing to it.

---

## 7. Connecting, Control Sessions and authentication

Before sending any Control Request a client must connect, creating a **Control Session**. Connect supports **authentication**; the default `Authenticator` authenticates every connect immediately (no-op) and the default `AuthorisationService` allows every action.

### 7.1 Channels
- Archive's `ArchiveConductor` subscribes to two Control Channels, identical except for media:
  - **Control Channel** = UDP (for remote clients); **can be disabled** with `aeron.archive.control.channel.enabled=false` (only the literal `true` enables it; default `true`). Issue #1416.
  - **Local Control Channel** = IPC (default `aeron:ipc` @1.44.0; **`aeron:ipc?term-length=64k` @1.47.0 and master**).
- Client side: **Control Request Channel** (`aeron.archive.control.channel`) must be set to one of Archive's Control Channels. **Control Response Channel** (`aeron.archive.control.response.channel`): a channel the client subscribes to and tells Archive to use for responses; must be UDP if the client is on a different machine.
- **`aeron.archive.control.channel` has NO default (null)**. With the UDP control channel enabled and no channel configured, `Archive.Context.conclude()` throws `ConfigurationException: Archive.Context.controlChannel must be set`. The client's response channel and request channel likewise have no default. [official: AeronArchive.java:2591-2681, Archive.java:897,1037-1065 @1.44.0/1.47.0]
- **Correction**: the site lists `aeron.archive.control.channel=` as "empty default". It is null/unset, not an empty string; it must be supplied.

Defaults: control stream id **10**, local control stream id **10**, response stream id **20**, recording events stream id **30**. Full table in section 14.

### 7.2 Connect sequence (8 steps)
1. **Startup**: ArchiveConductor subscribes to the Control Channel (UDP, if enabled) and the Local Control Channel (IPC).
2. **Client creates a Subscription** to its Control Response Channel (channel + streamId).
3. **Client configures its Control Request Channel** to one of Archive's channels (IPC when same machine).
4. **`AeronArchive.connect()`** creates a Publication to the Control Request Channel. For IPC it connects immediately; the Media Driver sends an ImageReady to the ArchiveConductor causing it to call an `AvailableImageHandler`.
5. In the handler the ArchiveConductor creates a **`ControlSessionDemuxer`** (`ControlSessionAdapter` from 1.47.0) for the Image and adds it to its list of sessions; its `doWork()` polls the Image for control requests.
6. The client sends an **`AuthConnectRequest`** (template 58: `correlationId`, `responseStreamId`, `version`, `responseChannel`, `encodedCredentials`). The older credential-less **`ConnectRequest`** (template 2: `correlationId`, `responseStreamId`, `version`[since 2], `responseChannel`) is still accepted at 1.44/1.47 and treated as AuthConnect with empty credentials; the Java client always sends AuthConnectRequest. **`[master: ConnectRequest is commented out of the schema]`**.
7. The demuxer starts async creation of an `ExclusivePublication` back to the response channel, creates a `ControlSession`, assigns `controlSessionId` (a **random int that then increments**; `ArchiveConductor` `nextSessionId`), calls `authenticator.onConnectRequest(sessionId, encodedCredentials, nowMs)` and adds the session to the conductor's list. The client's `version` major must equal `PROTOCOL_MAJOR_VERSION` otherwise the ControlSession will answer ERROR "invalid client version ...".
8. The ControlSession state machine (below) drives the response; the first `ControlResponse` (code OK, `relevantId` = `controlSessionId`) tells the client its `controlSessionId`.

Every later request carries `controlSessionId` (first field); `correlationId` (second field) pairs request and response. Client `CloseSessionRequest` ends the session. A client can also send `KeepAliveRequest`; it only triggers AUTHENTICATED -> ACTIVE (see 7.3) - it is not needed to keep the server session alive.

### 7.3 ControlSession state machine
`ControlSession.State` = `INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, ACTIVE, INACTIVE, REJECTED, DONE`. [official: ControlSession.java:46-49 @1.44.0; unchanged @1.47.0]
| State | Behaviour | Transition |
|---|---|---|
| INIT | wait for the async `ExclusivePublication` to the response channel | publication created -> CONNECTING; activity deadline = now + connect timeout |
| CONNECTING | wait until the publication is connected (client subscribed) | connected -> CONNECTED |
| CONNECTED | **every 200 ms** (`RESEND_INTERVAL_MS`): if client version invalid send ERROR; else call `authenticator.onConnectedSession(sessionProxy, nowMs)` | the authenticator calls `sessionProxy.authenticate(principal)` -> AUTHENTICATED, `challenge(bytes)` -> CHALLENGED, or `reject()` -> REJECTED |
| CHALLENGED | `authenticator.onChallengedSession(sessionProxy, nowMs)` each duty cycle; a client `ChallengeResponse` calls `authenticator.onChallengeResponse(sessionId, creds, nowMs)` | authenticate -> AUTHENTICATED; reject -> REJECTED |
| AUTHENTICATED | every 200 ms send `ControlResponse(OK, relevantId = controlSessionId)` until the client sends any request (`attemptToActivate()`) | -> ACTIVE (activity deadline cleared once the OK is sent) |
| ACTIVE | requests handled; queued responses sent via sync/async response queues; `[1.47]` liveness probe (below) | INACTIVE if the response publication is not connected ("control publication not connected") or a queued response cannot be sent for more than connect timeout ("failed to send response for more than connectTimeoutMs") |
| REJECTED | every 200 ms send `ControlResponse(ERROR, relevantId = AUTHENTICATION_REJECTED(10), "authentication rejected")` | ends by the connect-timeout deadline -> INACTIVE |
| INACTIVE | | -> DONE (session closed, control-sessions counter decremented, an `ArchiveEvent` "controlSessionId=.. terminated: reason" is logged unless closed by the client) |
| DONE | removed by the conductor | |
Connect timeout (`aeron.archive.connect.timeout`, default **5 s**) bounds INIT..CHALLENGED: no activity within it -> INACTIVE ("failed to establish initial connection: state=X"). A client request while still not ACTIVE is ignored (`attemptToActivate` only acts from AUTHENTICATED).

### 7.4 Authenticator / challenge flow (`io.aeron.security`, in aeron-client; shared with Cluster)
Interfaces [official: aeron-client/.../security @1.44.0/1.47.0]:
- `Authenticator`: `onConnectRequest(sessionId, encodedCredentials, nowMs)` (credentials never null, may be zero-length), `onChallengeResponse(sessionId, encodedCredentials, nowMs)`, `onConnectedSession(SessionProxy, nowMs)` (called repeatedly until authenticated/challenged/rejected), `onChallengedSession(SessionProxy, nowMs)` (called repeatedly; implementation owns the timeout).
- `SessionProxy`: `sessionId()`, `boolean challenge(byte[] encodedChallenge)`, `boolean authenticate(byte[] encodedPrincipal)`, `void reject()` (the booleans are false when the message could not be sent now; it will be retried).
- `AuthenticatorSupplier` via **`aeron.archive.authenticator.supplier`** (default `io.aeron.security.DefaultAuthenticatorSupplier`, whose authenticator calls `authenticate(NULL_ENCODED_PRINCIPAL)` immediately). `SimpleAuthenticator` is a reference implementation (credentials map).
- Client side `CredentialsSupplier`: `byte[] encodedCredentials()` (sent in AuthConnectRequest) and `byte[] onChallenge(byte[] encodedChallenge)` (answer to a challenge). Default `NullCredentialsSupplier` (empty credentials). Set on `AeronArchive.Context.credentialsSupplier(...)`.

Flow with a challenge: client `AuthConnectRequest(creds)` -> `onConnectRequest` -> CONNECTED -> authenticator `challenge(bytes)` -> server sends **`Challenge`** (template 59: `controlSessionId`, `correlationId`, `version`, `encodedChallenge`) -> session CHALLENGED -> client `credentialsSupplier.onChallenge(bytes)` -> **`ChallengeResponse`** (template 60: `controlSessionId`, `correlationId` (new), `encodedCredentials`) -> `onChallengeResponse` -> `onChallengedSession` -> `authenticate(principal)` or `reject()`. The client loop in `AeronArchive.AsyncConnect` repeats SEND_CHALLENGE_RESPONSE / AWAIT_CHALLENGE_RESPONSE until an OK/ERROR `ControlResponse` is received; on ERROR it sends `CloseSessionRequest` and throws `ArchiveException(message, errorCode)` (AUTHENTICATION_REJECTED = 10). [official: client/AeronArchive.java:3670-3720 @1.44.0]

Authorisation: **`aeron.archive.authorisation.service.supplier`** (default = `AuthorisationService.ALLOW_ALL`; `DENY_ALL` also exists). For every request after connect the demuxer calls `authorisationService.isAuthorised(schemaId = 101, templateId, null, encodedPrincipal)`; if false the client gets `ControlResponse ERROR` with relevantId **UNAUTHORISED_ACTION (13)** "unauthorised action". `encodedPrincipal` is whatever `authenticate(...)` was given. [official: ControlSessionDemuxer.java:1036 @1.44.0; ControlSessionAdapter.java:1108 @1.47.0]

Replication credentials: a `ReplicateRequest2` may carry `encodedCredentials` (since schema version 8); the replicating Archive wraps them in `ReplicationCredentialsSupplier` (returns them for connect; **challenge/response is not supported for replication** - see `ReplicationParams`).

### 7.5 Server-side control session idle timeout / liveness
- **1.44.0**: there is **no idle timeout** for an established (ACTIVE) control session. The session is closed only when the client sends `CloseSessionRequest`, when the response publication is no longer connected (client's response subscription gone), or when a pending response cannot be delivered within `aeron.archive.connect.timeout`. A silent but still-connected client keeps its session forever; `KeepAliveRequest` has no server-side timer to reset. [official: ControlSession.java doWork/sendResponses @1.44.0]
- **1.47.0** adds `aeron.archive.session.liveness.check.interval` (default **1 s**): while ACTIVE the session sends an **empty `ControlResponse(OK)` with `controlSessionId`/`correlationId` = NULL_VALUE every interval** so a dead client (response publication disconnected) is detected promptly; it is a probe, not a client-silence timeout. [official: ControlSession.java:213-217 @1.47.0]
- The **client-side** timeouts are `aeron.archive.message.timeout` (default **10 s**) for waiting on responses and the connect/`AsyncConnect` attempts.

---

## 8. Control protocol (SBE schema 101)

Message header: `blockLength u16, templateId u16, schemaId u16 (=101), version u16`. All requests (except connect requests, events and the catalog/descriptor messages) start with `controlSessionId int64, correlationId int64`. `varAscii` = uint32 length + ASCII bytes; `varData` = uint32 length + bytes. Wire field order equals XML order for the fixed block; var-data fields follow (XML `id` numbers of data fields may be larger/smaller than the fixed fields, e.g. `ReplayRequest.fileIoMaxLength` has id 8 and `replayChannel` id 7 but the int is still encoded before the var data). [official: aeron-archive-codecs.xml @1.47.0]

**There are 48 message templates at 1.47.0** (47 at 1.44.0, which lacks 105). The "68" often quoted is the highest id in the 50-68 range; the ids in use are 1-24, 50-68, 101-105.

### 8.1 Responses, events, catalog structures
| Id | Message | Fields |
|---|---|---|
| 1 | ControlResponse | controlSessionId i64, correlationId i64, relevantId i64, code ControlResponseCode, version version_t [since 4], errorMessage varAscii |
| 20 | CatalogHeader | version i32, length i32, nextRecordingId i64, alignment i32, reserved i8 (blockLength 32) |
| 21 | RecordingDescriptorHeader | length i32, state RecordingState, checksum i32, reserved i8 (blockLength 32) |
| 22 | RecordingDescriptor | see 5.2 (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId, streamId, strippedChannel, originalChannel, sourceIdentity) |
| 23 | RecordingSubscriptionDescriptor | controlSessionId, correlationId, subscriptionId i64, streamId i32, strippedChannel |
| 24 | RecordingSignalEvent | controlSessionId, correlationId, recordingId i64, subscriptionId i64, position i64, signal RecordingSignal |
| 59 | Challenge | controlSessionId, correlationId, version, encodedChallenge varData |
| 101 | RecordingStarted | recordingId i64, startPosition i64, sessionId i32, streamId i32, channel varAscii, sourceIdentity varAscii |
| 102 | RecordingProgress | recordingId, startPosition, position (all i64) |
| 103 | RecordingStopped | recordingId, startPosition, stopPosition (all i64) |
(101-103 go on the recording events channel and have no controlSessionId.)

`ControlResponse.relevantId` meaning: for `code=ERROR` it is the **ArchiveException error code**; for `RECORDING_UNKNOWN` the recordingId; for `SUBSCRIPTION_UNKNOWN` the subscriptionId; for **OK** it carries the result of the request: subscriptionId for StartRecording (the registration id), `replaySessionId` for replay, the position for position queries, replicationId for replicate, number of segments for attach/migrate, controlSessionId for the connect response, archiveId for ArchiveIdRequest, token for ReplayTokenRequest. [official: ArchiveConductor/ControlSession @1.44.0, @1.47.0]

### 8.2 Requests
| Id | Message | Fields after `controlSessionId, correlationId` (unless noted) |
|---|---|---|
| 2 | ConnectRequest | (no controlSessionId) correlationId i64, responseStreamId i32, version [since 2], responseChannel varAscii. Removed in master |
| 3 | CloseSessionRequest | controlSessionId only |
| 4 | StartRecordingRequest | streamId i32, sourceLocation, channel |
| 5 | StopRecordingRequest | streamId i32, channel |
| 6 | ReplayRequest | recordingId, position, length (i64), replayStreamId i32, fileIoMaxLength i32 [v7], replayToken i64 [v10], replayChannel |
| 7 | StopReplayRequest | replaySessionId i64 |
| 8 | ListRecordingsRequest | fromRecordingId i64, recordCount i32 |
| 9 | ListRecordingsForUriRequest | fromRecordingId i64, recordCount i32, streamId i32, channel |
| 10 | ListRecordingRequest | recordingId |
| 11 | ExtendRecordingRequest | recordingId, streamId i32, sourceLocation, channel |
| 12 | RecordingPositionRequest | recordingId |
| 13 | TruncateRecordingRequest | recordingId, position |
| 14 | StopRecordingSubscriptionRequest | subscriptionId |
| 15 | StopPositionRequest | recordingId |
| 16 | FindLastMatchingRecordingRequest | minRecordingId i64, sessionId i32, streamId i32, channel |
| 17 | ListRecordingSubscriptionsRequest | pseudoIndex i32, subscriptionCount i32, applyStreamId BooleanType, streamId i32, channel |
| 18 | BoundedReplayRequest | recordingId, position, length, limitCounterId i32, replayStreamId i32, fileIoMaxLength [v7], replayToken [v10], replayChannel |
| 19 | StopAllReplaysRequest | recordingId |
| 50 | ReplicateRequest | srcRecordingId, dstRecordingId, srcControlStreamId i32, srcControlChannel, liveDestination |
| 51 | StopReplicationRequest | replicationId |
| 52 | StartPositionRequest | recordingId |
| 53 | DetachSegmentsRequest | recordingId, newStartPosition |
| 54 | DeleteDetachedSegmentsRequest | recordingId |
| 55 | PurgeSegmentsRequest | recordingId, newStartPosition |
| 56 | AttachSegmentsRequest | recordingId |
| 57 | MigrateSegmentsRequest | srcRecordingId, dstRecordingId |
| 58 | AuthConnectRequest | (no controlSessionId) correlationId, responseStreamId i32, version, responseChannel, encodedCredentials varData |
| 60 | ChallengeResponse | encodedCredentials varData |
| 61 | KeepAliveRequest | (none) |
| 62 | TaggedReplicateRequest | srcRecordingId, dstRecordingId, channelTagId i64, subscriptionTagId i64, srcControlStreamId i32, srcControlChannel, liveDestination |
| 63 | StartRecordingRequest2 | streamId, sourceLocation, autoStop BooleanType, channel |
| 64 | ExtendRecordingRequest2 | recordingId, streamId, sourceLocation, autoStop, channel |
| 65 | StopRecordingByIdentityRequest | recordingId |
| 66 | ReplicateRequest2 [since 6] | srcRecordingId, dstRecordingId, stopPosition i64, channelTagId, subscriptionTagId, srcControlStreamId i32, fileIoMaxLength i32 [v7], replicationSessionId i32 [v8], srcControlChannel, liveDestination, replicationChannel, encodedCredentials varData [v8], srcResponseChannel [v10] |
| 67 | MaxRecordedPositionRequest [v9] | recordingId |
| 68 | ArchiveIdRequest [v9] | (none) |
| 104 | PurgeRecordingRequest [v5] | recordingId |
| 105 | ReplayTokenRequest [v10, **1.47.0**] | recordingId |
| 106 | Ping | **`[master only]`** controlSessionId |
| 107 | UpdateChannelRequest | **`[master only]`** recordingId, channel |
`autoStop` (63/64): when TRUE the recording stops automatically when the image ends (`isAutoStop` in `RecordingSession`). The Java client uses the newer `*2` forms, `ReplicateRequest2`, and `AuthConnectRequest`; the older forms remain for compatibility. Master also adds a `clientInfo` var-ascii on a connect request (v12) and the schema reaches v14.

**Replay token** [1.47]: `ReplayTokenRequest` returns (as `relevantId`) a random int64 token bound to the control session and `recordingId`, valid for the connect timeout (5 s). A `ReplayRequest`/`BoundedReplayRequest` carrying that `replayToken` with a `control-mode=response` replay channel is accepted from a *different* connection (a publication created with `response-correlation-id`) and the replay is sent back over that connection's response channel instead of to a separately reachable endpoint. In the Archive this is used by `ReplicationSession` when the `replicationChannel` has `control-mode=response` (see section 13). Unknown or expired token -> `ArchiveException "Unknown session or token timeout for replayToken=..."`. [official: ArchiveConductor.java:2463-2491; ControlSessionAdapter.java:1077-1098 @1.47.0]

### 8.3 Enums (all int32 on the wire)
| Enum | Values |
|---|---|
| `ControlResponseCode` | OK 0, ERROR 1, RECORDING_UNKNOWN 2, SUBSCRIPTION_UNKNOWN 3 (unchanged through master) |
| `SourceLocation` | LOCAL 0, REMOTE 1 (the Java client constant `NULL_VAL` is only an API-level "don't care", see 9.1) |
| `BooleanType` | FALSE 0, TRUE 1 |
| `RecordingSignal` | START 0, STOP 1, EXTEND 2, REPLICATE 3, MERGE 4, SYNC 5, DELETE 6, REPLICATE_END 7 |
| `RecordingState` | INVALID 0, VALID 1, `[1.47]` DELETED 2 |
| `version_t` | int32 optional, nullValue 0, min 2, max 16777215 (semantic version `major<<16 | minor<<8 | patch`) |
| NULL values | `NULL_POSITION = NULL_TIMESTAMP = NULL_LENGTH = -1` (`Aeron.NULL_VALUE`) |

`RecordingSignal` meaning: START (recording started), STOP, EXTEND (extension recording started), REPLICATE (destination descriptor created by a replication), MERGE (replication merged with live), SYNC (replication caught up with the source stop position), DELETE (segments deleted: purge/truncate/migrate), REPLICATE_END (replication session ended). `RecordingSignalEvent` goes to the control session that issued the request, carrying `recordingId`, `subscriptionId`, `position`.

### 8.4 ArchiveException error codes (carried in `ControlResponse.relevantId` when code = ERROR)
| Code | Name | Typical cause |
|---|---|---|
| 0 | GENERIC | other errors, including invalid positions |
| 1 | ACTIVE_LISTING | a listing is already in progress on that control session |
| 2 | ACTIVE_RECORDING | operation not allowed on an active recording (also: replay in progress for truncate/purge, extend of an already-active recording) |
| 3 | ACTIVE_SUBSCRIPTION | duplicate start recording for the same (streamId, channel) key |
| 4 | UNKNOWN_SUBSCRIPTION | |
| 5 | UNKNOWN_RECORDING | |
| 6 | UNKNOWN_REPLAY | |
| 7 | MAX_REPLAYS | `aeron.archive.max.concurrent.replays` (20) reached |
| 8 | MAX_RECORDINGS | `aeron.archive.max.concurrent.recordings` (20) reached |
| 9 | INVALID_EXTENSION | extend: join position/initialTermId/termLength/mtu mismatch |
| 10 | AUTHENTICATION_REJECTED | |
| 11 | STORAGE_SPACE | free space below `aeron.archive.low.storage.space.threshold` |
| 12 | UNKNOWN_REPLICATION | |
| 13 | UNAUTHORISED_ACTION | AuthorisationService refused |
| 14 | REPLICATION_CONNECTION_FAILURE | replication could not connect to the source Archive |
[official: client/ArchiveException.java:29-99 @1.44.0]

---
