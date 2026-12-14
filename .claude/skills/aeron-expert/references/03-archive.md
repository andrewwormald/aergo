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
- Each recording duty cycle can write a block of fragments from `blockPoll()`. For a padding block, Archive writes the 32-byte header and advances by the full logical padding length. [official: RecordingWriter.java:107–146 @1.44.0]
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
- Set the replay checksum to verify a checksummed recording. Replay can also proceed with verification disabled. It replaces the DATA frame’s session and stream ids in either case. [official: ReplaySession.java:366–379 @1.44.0]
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
| 4 | 4 | `length` int32 | = 32 (header length and modern first-entry offset) |
| 8 | 8 | `nextRecordingId` int64 | next id to hand out |
| 16 | 4 | `alignment` int32 | entry alignment; **64 (`CACHE_LINE_LENGTH`) for new catalogs**; if the field is 0 (legacy files) alignment = `DEFAULT_ALIGNMENT` **1024** and the first entry is at offset 1024 |
| 20-30 | 11 | reserved | |
| 31 | 1 | `reserved` int8 | |
[official: Catalog.java:113-120, 219-226, 305-316; aeron-archive-codecs.xml msg 20]

**Entry** (its length is rounded to the configured alignment; new catalogs begin the first entry at byte 32):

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
| | pad | | padding to an entry size that is a multiple of `alignment` | |

**Entry size** = `align(32 + 7*8 + 6*4 + 3*4 + len(stripped) + len(original) + len(source), alignment)` = `align(124 + sum of string lengths, alignment)` [official: Catalog.recordingDescriptorFrameLength :1008-1016]. Example [derived]: stripped `aeron:udp?endpoint=localhost:20121` (34) + original same (34) + sourceIdentity `127.0.0.1:50000` (15) = 83 chars -> 124+83 = 207 -> **256 bytes** with 64-byte alignment. (A bare minimum, all strings empty, is 128 bytes.)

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
When a writable Catalog opens, it rechecks each valid recording with an unset stop position. If no segment exists, it sets stopPosition to startPosition. Otherwise it scans the highest segment by position for complete frames and sets stopTimestamp to the current epoch time. For a final frame crossing a 4 KiB boundary it uses a matching checksum, when available, or checks for nonzero bytes on every page after the straddle. A potentially incomplete fragment causes startup to fail with an ArchiveTool verify diagnostic. [official: Catalog.java:1056–1110,1224–1381 @1.44.0]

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

Defaults: control stream id **10**, local control stream id **10**, response stream id **20**, recording events stream id **30**. Full table in §13.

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
The server starts the connect deadline once the asynchronous response publication exists. `aeron.archive.connect.timeout` defaults to 5 s and bounds the following connection and authentication stages. A normal client request can activate an AUTHENTICATED session. [official: ControlSession.java:757–844 @1.44.0]

### 7.4 Authenticator / challenge flow (`io.aeron.security`, in aeron-client; shared with Cluster)
Interfaces [official: aeron-client/.../security @1.44.0/1.47.0]:
- `Authenticator`: `onConnectRequest(sessionId, encodedCredentials, nowMs)` (credentials never null, may be zero-length), `onChallengeResponse(sessionId, encodedCredentials, nowMs)`, `onConnectedSession(SessionProxy, nowMs)` (called repeatedly until authenticated/challenged/rejected), `onChallengedSession(SessionProxy, nowMs)` (called repeatedly; implementation owns the timeout).
- `SessionProxy`: `sessionId()`, `boolean challenge(byte[] encodedChallenge)`, `boolean authenticate(byte[] encodedPrincipal)`, `void reject()` (the booleans are false when the message could not be sent now; it will be retried).
- `AuthenticatorSupplier` via **`aeron.archive.authenticator.supplier`** (default `io.aeron.security.DefaultAuthenticatorSupplier`, whose authenticator calls `authenticate(NULL_ENCODED_PRINCIPAL)` immediately). `SimpleAuthenticator` is a reference implementation (credentials map).
- Client side `CredentialsSupplier`: `byte[] encodedCredentials()` (sent in AuthConnectRequest) and `byte[] onChallenge(byte[] encodedChallenge)` (answer to a challenge). Default `NullCredentialsSupplier` (empty credentials). Set on `AeronArchive.Context.credentialsSupplier(...)`.

Flow with a challenge: client `AuthConnectRequest(creds)` -> `onConnectRequest` -> CONNECTED -> authenticator `challenge(bytes)` -> server sends **`Challenge`** (template 59: `controlSessionId`, `correlationId`, `version`, `encodedChallenge`) -> session CHALLENGED -> client `credentialsSupplier.onChallenge(bytes)` -> **`ChallengeResponse`** (template 60: `controlSessionId`, `correlationId` (new), `encodedCredentials`) -> `onChallengeResponse` -> `onChallengedSession` -> `authenticate(principal)` or `reject()`. The client loop in `AeronArchive.AsyncConnect` repeats SEND_CHALLENGE_RESPONSE / AWAIT_CHALLENGE_RESPONSE until an OK/ERROR `ControlResponse` is received; on ERROR it sends `CloseSessionRequest` and throws `ArchiveException(message, errorCode)` (AUTHENTICATION_REJECTED = 10). [official: client/AeronArchive.java:3670-3720 @1.44.0]

Configure request authorization with `aeron.archive.authorisation.service.supplier`. The default supplier allows requests. Ordinary commands call `isAuthorised(101, templateId, null, encodedPrincipal)` and return ERROR with UNAUTHORISED_ACTION (13) if denied. CloseSession and ChallengeResponse use separate session lookup paths for cancellation and authentication. [official: ControlSessionDemuxer.java:153–167,753–779,1029–1047 @1.44.0]

Replication credentials: a `ReplicateRequest2` may carry `encodedCredentials` (since schema version 8); the replicating Archive wraps them in `ReplicationCredentialsSupplier` (returns them for connect; **challenge/response is not supported for replication** - see `ReplicationParams`).

### 7.5 Server-side control session idle timeout / liveness
- **1.44.0:** An ACTIVE control session has no idle-silence timeout. A close request, loss of the response publication, or exhaustion of the response-delivery timeout can close it. If the incoming control-request Image closes, its demuxer also aborts all attached sessions. [official: ControlSession.java doWork/sendResponses; ControlSessionDemuxer.java:94–109 @1.44.0]
- **1.47.0** adds `aeron.archive.session.liveness.check.interval` (default **1 s**): while ACTIVE the session sends a **periodic `ControlResponse(OK)` with correlation id NULL_VALUE** so a dead client (response publication disconnected) is detected promptly; it is a probe, not a client-silence timeout. [official: ControlSession.java:213-217 @1.47.0]
- The **client-side** timeouts are `aeron.archive.message.timeout` (default **10 s**) for waiting on responses and the connect/`AsyncConnect` attempts.

---

## 8. Archive control messages and operations

Archive control uses SBE schema **101**, version **9** at Aeron 1.44.0. The Archive control protocol semantic version is 1.11.0 (68352) at 1.44.0. The little-endian SBE header is four u16 values: block length at 0, template id at 2, schema id at 4 and acting version at 6. The tables index fields from the start of the message body, eight bytes after the header. Read variable fields in the listed order from the end of the acting fixed block. Each starts with a four-byte unsigned length. On-disk catalog blocks use their layouts without the wire message header. [official: aeron-archive-codecs.xml @1.44.0]

### Responses, signals, recording events and catalog descriptors

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 1 | `ControlResponse` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:relevantId` int64, `24:code` ControlResponseCode, `28:version` version_t (v4+) optional | `errorMessage` ASCII |
| 20 | `CatalogHeader` | 32 | `0:version` int32, `4:length` int32, `8:nextRecordingId` int64, `16:alignment` int32, `31:reserved` int8 | — |
| 21 | `RecordingDescriptorHeader` | 32 | `0:length` int32, `4:state` RecordingState, `8:checksum` int32, `31:reserved` int8 | — |
| 22 | `RecordingDescriptor` | 80 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:startTimestamp` time_t, `32:stopTimestamp` time_t, `40:startPosition` int64, `48:stopPosition` int64, `56:initialTermId` int32, `60:segmentFileLength` int32, `64:termBufferLength` int32, `68:mtuLength` int32, `72:sessionId` int32, `76:streamId` int32 | `strippedChannel` ASCII; `originalChannel` ASCII; `sourceIdentity` ASCII |
| 23 | `RecordingSubscriptionDescriptor` | 28 | `0:controlSessionId` int64, `8:correlationId` int64, `16:subscriptionId` int64, `24:streamId` int32 | `strippedChannel` ASCII |
| 24 | `RecordingSignalEvent` | 44 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:subscriptionId` int64, `32:position` int64, `40:signal` RecordingSignal | — |
| 59 | `Challenge` | 20 | `0:controlSessionId` int64, `8:correlationId` int64, `16:version` version_t optional | `encodedChallenge` bytes |
| 101 | `RecordingStarted` | 24 | `0:recordingId` int64, `8:startPosition` int64, `16:sessionId` int32, `20:streamId` int32 | `channel` ASCII; `sourceIdentity` ASCII |
| 102 | `RecordingProgress` | 24 | `0:recordingId` int64, `8:startPosition` int64, `16:position` int64 | — |
| 103 | `RecordingStopped` | 24 | `0:recordingId` int64, `8:startPosition` int64, `16:stopPosition` int64 | — |

Recording events (101–103) travel on the recording-events stream. Control responses and recording signals (24) travel on the requesting control session's response stream. Interpret `ControlResponse.relevantId` according to the response code and request. For ERROR it contains the ArchiveException code. For OK it can carry the recording subscription id, replay session id, replication id, requested position, archive id, or number of segments, depending on the operation.

### Control request layouts

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 2 | `ConnectRequest` | 16 | `0:correlationId` int64, `8:responseStreamId` int32, `12:version` version_t (v2+) optional | `responseChannel` ASCII |
| 3 | `CloseSessionRequest` | 8 | `0:controlSessionId` int64 | — |
| 4 | `StartRecordingRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:streamId` int32, `20:sourceLocation` SourceLocation | `channel` ASCII |
| 5 | `StopRecordingRequest` | 20 | `0:controlSessionId` int64, `8:correlationId` int64, `16:streamId` int32 | `channel` ASCII |
| 6 | `ReplayRequest` | 48 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:position` int64, `32:length` int64, `40:replayStreamId` int32, `44:fileIoMaxLength` int32 (v7+) | `replayChannel` ASCII |
| 7 | `StopReplayRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:replaySessionId` int64 | — |
| 8 | `ListRecordingsRequest` | 28 | `0:controlSessionId` int64, `8:correlationId` int64, `16:fromRecordingId` int64, `24:recordCount` int32 | — |
| 9 | `ListRecordingsForUriRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:fromRecordingId` int64, `24:recordCount` int32, `28:streamId` int32 | `channel` ASCII |
| 10 | `ListRecordingRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 11 | `ExtendRecordingRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:streamId` int32, `28:sourceLocation` SourceLocation | `channel` ASCII |
| 12 | `RecordingPositionRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 13 | `TruncateRecordingRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:position` int64 | — |
| 14 | `StopRecordingSubscriptionRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:subscriptionId` int64 | — |
| 15 | `StopPositionRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 16 | `FindLastMatchingRecordingRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:minRecordingId` int64, `24:sessionId` int32, `28:streamId` int32 | `channel` ASCII |
| 17 | `ListRecordingSubscriptionsRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:pseudoIndex` int32, `20:subscriptionCount` int32, `24:applyStreamId` BooleanType, `28:streamId` int32 | `channel` ASCII |
| 18 | `BoundedReplayRequest` | 52 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:position` int64, `32:length` int64, `40:limitCounterId` int32, `44:replayStreamId` int32, `48:fileIoMaxLength` int32 (v7+) | `replayChannel` ASCII |
| 19 | `StopAllReplaysRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 50 | `ReplicateRequest` | 36 | `0:controlSessionId` int64, `8:correlationId` int64, `16:srcRecordingId` int64, `24:dstRecordingId` int64, `32:srcControlStreamId` int32 | `srcControlChannel` ASCII; `liveDestination` ASCII |
| 51 | `StopReplicationRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:replicationId` int64 | — |
| 52 | `StartPositionRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 53 | `DetachSegmentsRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:newStartPosition` int64 | — |
| 54 | `DeleteDetachedSegmentsRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 55 | `PurgeSegmentsRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:newStartPosition` int64 | — |
| 56 | `AttachSegmentsRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 57 | `MigrateSegmentsRequest` | 32 | `0:controlSessionId` int64, `8:correlationId` int64, `16:srcRecordingId` int64, `24:dstRecordingId` int64 | — |
| 58 | `AuthConnectRequest` | 16 | `0:correlationId` int64, `8:responseStreamId` int32, `12:version` version_t optional | `responseChannel` ASCII; `encodedCredentials` bytes |
| 60 | `ChallengeResponse` | 16 | `0:controlSessionId` int64, `8:correlationId` int64 | `encodedCredentials` bytes |
| 61 | `KeepAliveRequest` | 16 | `0:controlSessionId` int64, `8:correlationId` int64 | — |
| 62 | `TaggedReplicateRequest` | 52 | `0:controlSessionId` int64, `8:correlationId` int64, `16:srcRecordingId` int64, `24:dstRecordingId` int64, `32:channelTagId` int64, `40:subscriptionTagId` int64, `48:srcControlStreamId` int32 | `srcControlChannel` ASCII; `liveDestination` ASCII |
| 63 | `StartRecordingRequest2` | 28 | `0:controlSessionId` int64, `8:correlationId` int64, `16:streamId` int32, `20:sourceLocation` SourceLocation, `24:autoStop` BooleanType | `channel` ASCII |
| 64 | `ExtendRecordingRequest2` | 36 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:streamId` int32, `28:sourceLocation` SourceLocation, `32:autoStop` BooleanType | `channel` ASCII |
| 65 | `StopRecordingByIdentityRequest` | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 66 | `ReplicateRequest2` (v6+) | 68 | `0:controlSessionId` int64, `8:correlationId` int64, `16:srcRecordingId` int64, `24:dstRecordingId` int64, `32:stopPosition` int64, `40:channelTagId` int64, `48:subscriptionTagId` int64, `56:srcControlStreamId` int32, `60:fileIoMaxLength` int32 (v7+), `64:replicationSessionId` int32 (v8+) | `srcControlChannel` ASCII; `liveDestination` ASCII; `replicationChannel` ASCII; `encodedCredentials` bytes (v8+) |
| 67 | `MaxRecordedPositionRequest` (v9+) | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |
| 68 | `ArchiveIdRequest` (v9+) | 16 | `0:controlSessionId` int64, `8:correlationId` int64 | — |
| 104 | `PurgeRecordingRequest` (v5+) | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |

### Enum encodings and later versions

- `ControlResponseCode` (i32) is OK 0, ERROR 1, RECORDING_UNKNOWN 2, SUBSCRIPTION_UNKNOWN 3.
- `SourceLocation` (i32) is LOCAL 0, REMOTE 1. Use LOCAL for a sending-side UDP spy and REMOTE for a receiving-side network subscription. The Archive resolves IPC independently of source location.
- `BooleanType` (i32) is FALSE 0, TRUE 1.
- `RecordingSignal` (i32) is START 0, STOP 1, EXTEND 2, REPLICATE 3, MERGE 4, SYNC 5, DELETE 6, REPLICATE_END 7.
- `RecordingState` (i32) is INVALID 0, VALID 1. Schema v10 adds DELETED 2.
- `version_t` is an optional i32 semantic version (`major<<16 | minor<<8 | patch`), null 0. Archive position, length and timestamp sentinels are −1.
- Aeron 1.47.0 uses Archive schema **101 v10**. Replay and bounded replay add an optional token, and ReplicateRequest2 adds a source response channel. Response-mode replay acquires a token via template 105. A token binds a recording to its requesting control session and expires after the connect timeout. [official: ArchiveConductor.java @1.47.0]

| Id | Template | Fixed bytes | Fixed fields at body-relative offsets | Groups and data in wire order |
|---|---|---:|---|---|
| 6 | `ReplayRequest` | 56 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:position` int64, `32:length` int64, `40:replayStreamId` int32, `44:fileIoMaxLength` int32 (v7+), `48:replayToken` int64 (v10+) | `replayChannel` ASCII |
| 18 | `BoundedReplayRequest` | 60 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64, `24:position` int64, `32:length` int64, `40:limitCounterId` int32, `44:replayStreamId` int32, `48:fileIoMaxLength` int32 (v7+), `52:replayToken` int64 (v10+) | `replayChannel` ASCII |
| 66 | `ReplicateRequest2` (v6+) | 68 | `0:controlSessionId` int64, `8:correlationId` int64, `16:srcRecordingId` int64, `24:dstRecordingId` int64, `32:stopPosition` int64, `40:channelTagId` int64, `48:subscriptionTagId` int64, `56:srcControlStreamId` int32, `60:fileIoMaxLength` int32 (v7+), `64:replicationSessionId` int32 (v8+) | `srcControlChannel` ASCII; `liveDestination` ASCII; `replicationChannel` ASCII; `encodedCredentials` bytes (v8+); `srcResponseChannel` ASCII (v10+) |
| 105 | `ReplayTokenRequest` (v10+) | 24 | `0:controlSessionId` int64, `8:correlationId` int64, `16:recordingId` int64 | — |

### ArchiveException error codes (carried in `ControlResponse.relevantId` when code = ERROR)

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
| Purge Recording | invalidate the descriptor in the catalog and schedule all its segment files for deletion |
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

[official: ArchiveConductor.extendRecordingSession @1.44.0] The driver applies transport/position checks when the new Image becomes available. A mismatch produces INVALID_EXTENSION (9); extending an active recording is separately rejected. On success Archive sends an EXTEND signal.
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
- `length` sets the replay end position relative to the start, subject to the recording bounds. Archive can emit the whole last aligned frame when its start is below a non-frame-aligned limit. Use `NULL_LENGTH` (−1) to replay the entire available range and follow a live recording. [official: ReplaySession.java:346–409 @1.44.0]
- `replayChannel` and `replayStreamId` - where Archive publishes; the app must subscribe

`startBoundedReplay()`: like startReplay but also takes `limitCounterId` = id of a **Counter in cnc.dat** queried by the replay to determine how far it may read; the counter may advance during the replay.
With a limit counter, Archive recomputes the readable end from the counter. The requested end position bounds which frame may start next.

### 8.6 Stop Replay
Takes `replaySessionId` (returned by `startReplay()`).

### 8.7 Detach Segments
Params: `recordingId`, `startPosition` (the new start). New startPosition must be:
- the **start of a Segment file**
- At least the end of the first segment that contains the current recording start.
- No later than the segment base containing the stop position or the current recording position. Segment alignment is relative to the recording start term.
- No later than the segment base of each active replay for this recording.

If valid, only the Catalog `startPosition` is updated; nothing else. Detached files are no longer accessed by Archive; user may move/compress them.

### 8.8 Attach Segments

[official: ArchiveConductor.attachSegments @1.44.0] The reverse walk uses files of exactly the configured segment length. The OK response returns the number of attached segments.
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
The recording must be stopped and have no active replay. Archive sets the descriptor state to INVALID in 1.44.0, removes the entry from the in-memory index and schedules the segment files for deletion. [official: ArchiveConductor.java:1052–1092; Catalog.invalidateRecording @1.44.0]

### 8.11 Truncate Recording
Params `recordingId`, `newStopPosition`. Validation:
- **no active replays**
- Recording **has a stopPosition** (not active)
- newStopPosition between startPosition and stopPosition **inclusive** and **on a Frame boundary**

If valid: Catalog stopPosition = newStopPosition. If it is not at a Segment-file start, everything after it in that file is **zeroed**; any **whole Segment files after it are deleted**. If `newStopPosition == startPosition`, all Segment files are deleted but **the Recording remains in the Catalog**.

### 8.12 Replication

[official: ReplicationSession.java @1.44.0] The destination connects to the source control channel, replicates the recording descriptor or uses an existing destination descriptor, resolves the source position, extends the destination recording, requests replay and waits for the replay Image. It can follow the source or attempt live join when a live destination was requested. Archive tracks progress and emits REPLICATE, EXTEND, SYNC or MERGE as applicable, followed by REPLICATE_END when it closes. Replication is coordinated by the destination Archive.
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

[official: RecordingSession.java:31–38,139–272 and RecordingWriter.java @1.44.0] Normal recording progresses from INIT to RECORDING, INACTIVE and STOPPED. Writer initialization failure transitions directly from INIT to STOPPED. Archive updates the recording position after writing a block. Checksumming uses the DATA frame’s session id field. Replay regenerates padding.

`RecordingSession` reads from a Log Buffer through its **`Image`** ([Image.java](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Image.java)) and writes via a **`RecordingWriter`** ([RecordingWriter.java](https://github.com/aeron-io/aeron/blob/master/aeron-archive/src/main/java/io/aeron/archive/RecordingWriter.java)) to Segment files. [src: aeron-archive/recording]

- Polling uses **`blockPoll()` with a `BlockHandler`** (blocks of fragments), not the regular one-fragment-at-a-time `poll()`. The BlockHandler is the RecordingWriter, which writes each block to disk. It knows the Segment length and creates a new file each time the current one is full.
- **BlockHandlers are never called with a block spanning a Term boundary**. Segment length is a multiple of Term length so a block never needs a mid-block file switch.
- After each block is written, the **`rec-pos`** counter is updated with the new position.
- Recording writes DATA in fragment blocks. A padding block writes the PAD header only, skipping the unused bytes while advancing by the full aligned padding length. With a configured record checksum, DATA stores the checksum in place of the session id.

### 10.1 Worked example (5-step animation)
TermLength 2 MB; Log Buffer has three Terms; metadata InitialTermId 1005; Segment length = 2 x Term = 4 MB. Diagram shows ActiveTermCount 0..3 and TermIds 1003..1008 (partition Term 0/1/2 reuse as the Publication wraps: TermId 1005,1006,1007,1008 in successive terms; 1003/1004 are the earlier ids shown for the log partitions).
1. Empty log buffer with 3 Terms of 2 MB; first segment will record from Publication start: `rec-pos` = 0; filename `0-0.rec`.
2. Publication writes to Term 0; RecordingSession receives messages from its Image and writes them to the segment; `rec-pos` advanced after each write (snapshot, not one batch).
3. More DATA blocks are copied. At the end of Term 1 the recorder writes the PAD header and advances across the full padding length.
4. At the end of Term 1 the segment is full -> new segment starting at **4 MB (4194304)** into the Recording, which is the start of Term 2: `0-4194304.rec`.
5. Publication wraps to Term 0 again; RecordingSession continues copying into the second segment; new segments are created as needed.
[src: aeron-archive/recording]

### 10.2 Recording signals and events
- When a User Application starts or stops a Recording, a **`RecordingSignalEvent`** is sent to **it** on its Control Response Channel.
- **Recording Events Channel**. When enabled, the Archive creates an exclusive publication on the configured URI. The default URI is dynamic UDP MDC. Other valid publication channels can be configured. The RecordingSession sends the following events. [official: ArchiveConductor.java:150–151 @1.44.0]

| Event | Fields | Notes |
|---|---|---|
| `RecordingStarted` | recordingId, channel, streamId, sessionId, startPosition, sourceIdentity (e.g. `aeron:ipc` or host:port) | |
| `RecordingProgress` | recordingId, startPosition, position | Offered after recording progress advances. A failed offer is retried with the latest position, so events can skip intermediate writes. |
| `RecordingStopped` | recordingId, startPosition, stopPosition | |
[src: aeron-archive/recording]

### 10.3 Recorder counters (cnc.dat, from AeronStat)
The Recorder can contain many RecordingSessions each with a RecordingWriter. After each write a RecordingWriter reports bytes written and time taken (nanos) to the Recorder, which maintains three counters:
```
  44:              120,048 - archive-recorder max write time in ns - archiveId=1
  45:               31,744 - archive-recorder total write bytes - archiveId=1
  46:            1,353,831 - archive-recorder total write time in ns - archiveId=1
```
Archive uses the id configured on its Context or through `aeron.archive.id`, falling back to the Archive’s Aeron client id when unset. In this sample the counter allocation ids are 44–46. [official: Archive.java:2580–2586,3485–3495 @1.44.0]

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

**Step 2 (Archive creates Replay Publication)**: `ArchiveConductor.startReplay()` checks the Catalog contains the recordingId, loads a **RecordingSummary** (startPosition and, if no longer active, stopPosition). `replayPosition` checked to be **aligned on a frame boundary: a multiple of 32**, and **at or after the recording start, and strictly below the stop position when stopped**. ExclusivePublication created asynchronously; its current **`termId` and `termOffset`** are set from the replayPosition (or RecordingSummary startPosition if not set); **`initialTermId` and `termLength`** from the RecordingSummary. CreateReplayPublicationSession added.

**Step 3**: on creation `newReplaySession()` adds a ReplaySession to the Replayer; CreateReplayPublicationSession marks itself done.

**Step 4 (ReplaySession INIT)**: Replayer runs on its own thread by default, calling `doWork()` on each ReplaySession. INIT: computes which Segment file contains replayPosition and opens it. When replayPosition exceeds the recording start and differs from the current stop position, it is validated to be at the start of a Fragment: instead of walking from the start of a Term, it checks that a frame header at that position has the correct **streamId, termId and termOffset**:
- `termOffset` = replayPosition **mod** termLength (from RecordingSummary)
- `termId` = calculated from replayPosition using initialTermId and termLength using `initialTermId + (int)(replayPosition >>> log2(termLength))`
- `streamId` = straight from the RecordingSummary

After validating, ReplaySession asks the ControlSession (on the ArchiveConductor thread) to send ControlResponse OK containing the request's `correlationId` and `replaySessionId`:
```
final long replaySessionId = ((long)(replayId++) << 32) | (replayPublication.sessionId() & 0xFFFF_FFFFL);
```
- **Lower 32 bits** = sessionId of the Replay Publication (client uses it to subscribe so it only receives messages from that sessionId).
- **Upper 32 bits** = `replayId`, unique within the ArchiveConductor, **starts at 1**, incremented per replay.
- The **whole** `replaySessionId` is needed for other operations such as stop replay.

ReplaySession starts in INIT, opens and checks the segment, and waits for the replay publication to connect to a subscription. The default Archive connect timeout is 5 s. A missing segment or unconnected subscription can end the attempt with an error and transition to INACTIVE.

**Step 5**: `replay()` -> client creates a Subscription on replayChannel/replayStreamId including the sessionId from the lower 32 bits of replaySessionId (so it connects, putting the session in REPLAY) and returns it. `startReplay()` -> client returns the whole `replaySessionId` to the app.
[src: aeron-archive/start-replay]

### 11.3 ReplaySession states and fields
The states are INIT → REPLAY → INACTIVE → DONE. Error, abort, disconnect and normal completion transition to INACTIVE. A subsequent duty cycle closes the segment and sets DONE. [official: ReplaySession.java:76–83 and doWork @1.44.0]

REPLAY state: each Replayer `doWork()` publishes more Fragments to the Replay Publication from the Segment file if it can accept them.

Fields and initialisation (replay of an active Recording behaves like a bounded replay whose bounding Counter is the recording's `rec-pos`):

| Field | Meaning | Initialisation |
|---|---|---|
| `replayPosition` | where the replay reads from next | `RecordingDescriptor.startPosition`, or the request `position` if set |
| `limitPosition` | a **Counter** whose value bounds how far to replay | **bounded replay**: counter from the request; else **active Recording**: its `rec-pos` counter; else (stopped): null |
| `stopPosition` | current position replay will stop at (NOT the descriptor's stopPosition); re-evaluated when reached if there is a limit Counter | `limitPosition` counter value if there is one, else the Recording stopPosition |
| `replayLimit` | Absolute bound for starting the next frame | Replay start plus the clamped requested length. A frame starting below the bound can extend past it. An open-ended replay with a counter uses Long.MAX_VALUE here and the counter bounds reads. |
[src: aeron-archive/replaying]

### 11.4 The replay cycle (7-step animation, normalised)
Setup: Log Buffer at top is the **Replay ExclusivePublication** (metadata set at creation: InitialTermId 1005, ActiveTermCount 0, TermLength 2 MB, tail counter of the Term where the next message goes from RecordingDescriptor and request). Below: two segments `0-0.rec` and `0-4194304.rec` from the recording example. Replaying from the start; limitPosition = rec-pos (so the Recording is still active); stopPosition = current position to stop at.
1. Read from the Segment into the **ReplayBuffer** (**1 MB by default**), up to the **end of the current Term**, no more than the ReplayBuffer length, and no further than stopPosition. Here: first 1 MB of `0-0.rec`, filling the buffer.
2. Walk complete DATA frames, verifying checksums if configured before replacing session id and stream id for the replay publication. A PAD frame ends the data batch. The replayer recreates the PAD with `appendPadding(frameLength − 32)`.
3. Offer complete aligned DATA frames to the replay publication as a block within one term. Each frame can be a fragment of a larger application message. Advance replay position only after a successful offer. On back pressure retry from the same position.
4. The next read starts at the first unoffered frame, including any incomplete trailing frame from the previous read.
5. Repeat: rewrite IDs, offer. Next read gets the final message fragments and padding at the end of the first Term.
6. Then the next Term in the same way; at the end of a Segment file, the next Segment file is opened, etc.
7. At `stopPosition`: **if there is a limit Counter, read it and update stopPosition**. For an active Recording `rec-pos` keeps advancing so stopPosition keeps advancing = **tailing the end of an active Recording**. **If no limit Counter** (Recording stopped), at stopPosition the session goes to 'done', stops, is removed from the Replayer.
[src: aeron-archive/replaying]

### 11.5 ReplayBuffer

A positive per-request `fileIoMaxLength` must be at least the recorded MTU. The Archive can reject a smaller value before opening the replay publication. [official: ArchiveConductor.java:662–680 @1.44.0]
A **single buffer in `Archive.Context` shared by all ReplaySessions** (each reads a Segment file into it before publishing). All ReplaySessions are invoked one after another by the Replayer on the same thread, so sharing is safe. Length = **`aeron.archive.file.io.max.length=1MB`**; it is wrapped in a smaller `UnsafeBuffer` for a specific ReplaySession if the session was configured with a smaller **`fileIoMaxLength`**; a larger `fileIoMaxLength` is **ignored**. [src: aeron-archive/replaying]

### 11.6 StreamIds, SessionIds, Checksums on replay
In replayed DATA, Archive verifies the stored session id as a checksum when replay verification is configured, then sets the replay publication’s stream and session ids. A PAD ends the DATA batch and is regenerated with `appendPadding`. [official: ReplaySession.java:366–409 @1.44.0]

### 11.7 Replayer counters (cnc.dat)
After each Segment read, bytes read and time are reported to the Replayer **even if the offer to the Publication fails**:
```
 47:                    0 - archive-replayer max read time in ns - archiveId=1
 48:                    0 - archive-replayer total read bytes - archiveId=1
 49:                    0 - archive-replayer total read time in ns - archiveId=1
```
[src: aeron-archive/replaying]

---

## 12. Replay Merge

`ReplayMerge` uses UDP and belongs to the Archive client. An active recording supplies replay history while a manual multi-destination subscription joins the live stream.

**Goal**: a live stream is being recorded; a client wants to consume live but from an earlier position. It first listens to the **Recording** (replay). When near the **Live** position (a moving target) it listens to **both** Recording and Live streams, which are written into the **same underlying Image log buffer**. When the Recording stream catches up with Live, the Recording stream is stopped and the client continues on Live only (merged). Same technique is used in **Aeron Cluster** when a follower catches up to live Log messages from the leader but needs to start from an earlier position in the Log Recording.

**Problem**: the Frame Header at the start of each message carries **StreamId and SessionId** (selecting which Image log buffer) and the **position** to write at. Both senders (Archive replay and Live sender) must use the *same StreamId and SessionId*. But each wants its **own Publication log buffer** (the Live log buffer holds the latest messages; Archive streams from disk possibly far behind, so it can't use the Live log buffer). **Aeron Transport allows only one Publication log buffer per Channel+StreamId+SessionId combination**; once the Live Publication exists, Archive cannot create a second one for the replay to the same Channel/StreamId/SessionId. `ConcurrentPublication`s would allow it but would **interleave** messages from both senders in one log buffer - not wanted.

**Solution**: **different Channels**. The Subscription listens on **two Receive Channel endpoints (ports)** for the same StreamId and SessionId; senders use different Channels, creating a separate Publication log buffer for each. The receive endpoints are called **destinations** (from the Publication's point of view). A **Multi-Destination Subscription (MDS)** is created **without an endpoint**; destinations are added later. It needs the **`control-mode`** parameter, e.g. `aeron:udp?control-mode=manual`.

**Live-join threshold**: the recorded-position target minus the image position must be at most `min(termBufferLength / 4, 32 MiB)`. Both publications use the same session and stream ids and are received into one image.

States: RESOLVE_REPLAY_PORT → GET_RECORDING_POSITION → REPLAY → CATCHUP → ATTEMPT_LIVE_JOIN → MERGED. RESOLVE_REPLAY_PORT resolves an ephemeral destination port before asking Archive for the recording position. FAILED handles progress timeout or other failures, and CLOSED handles resource closure. [official: ReplayMerge.java:49–64 and state methods @1.44.0]

---

## 13. Configuration and counters

[official: Archive.Configuration and AeronArchive.Configuration @1.44.0]

| property | default | meaning | evidence (T44 line / T47 line) |
|---|---|---|---|
| aeron.archive.dir | `aeron-archive` (relative to CWD) | recordings, catalog | Archive.java:233,240 / 243,251 |
| aeron.archive.mark.file.dir | null (= archive dir) | mark file (`archive-mark.dat`; link file `archive-mark.lnk`) location | :245 / 257; ArchiveMarkFile.java:80,85 @ T47 |
| aeron.archive.segment.file.length | 128 MiB | recording segment size | :251-258 / 264-272 |
| aeron.archive.low.storage.space.threshold | 128 MiB (= segment length) | | :263-270 / 278-286 |
| aeron.archive.file.sync.level | 0 (0 page cache, 1 data force, 2 data+metadata force) | | :280-287 / 297-305 |
| aeron.archive.catalog.file.sync.level | = file sync level (0) | | :297-304 / 316-324 |
| aeron.archive.file.io.max.length | 1 MiB | max single IO | :223-228 / 231-237 |
| aeron.archive.threading.mode | DEDICATED (enum ArchiveThreadingMode: INVOKER, SHARED, DEDICATED) | | :309 / 330; ArchiveThreadingMode.java:28-38 @ T47; Archive.java:702 |
| aeron.archive.idle.strategy / .recorder.idle.strategy / .replayer.idle.strategy | org.agrona.concurrent.BackoffIdleStrategy (recorder/replayer default to the archive idle strategy if unset) | | :314-331 / 336-356 |
| aeron.archive.max.concurrent.recordings | 20 | | :339-347 / 365-374 |
| aeron.archive.max.concurrent.replays | 20 | | :353-359 / 381-388 |
| aeron.archive.max.catalog.entries | 8192 (8*1024) (legacy; superseded by catalog.capacity) | | :369-377 / 399-408 |
| aeron.archive.catalog.capacity | 1 MiB (Catalog.DEFAULT_CAPACITY = 1024*1024; min = CatalogHeader block length) | initial catalog file size, grows | :383-390 / 415-423; Catalog.java:117-118 |
| aeron.archive.connect.timeout | 5 s | | :395-403 / 429-438 |
| aeron.archive.session.liveness.check.interval | 1 s (NEW in 1.47.0, not in 1.44.0) | | T47 :446-456 |
| aeron.archive.replay.linger.timeout | = driver publicationLingerTimeoutNs (5 s) | | :408-416 / 462-471 |
| aeron.archive.conductor/recorder/replayer.cycle.threshold | 1000 ms each (**100 ms in master**) | | :422-447 / 478-508 |
| aeron.archive.dir.delete.on.start | false | | :452 / 514; Archive.java:861 @ T47 |
| aeron.archive.replication.channel | Unset; required by Archive.Context.conclude(), including for IPC-only or replay-only deployments | | Archive.java:1056–1059 @1.44.0 |
| aeron.archive.authenticator.supplier | io.aeron.security.DefaultAuthenticatorSupplier | | :462-468 / 526-533 |
| aeron.archive.authorisation.service.supplier | AuthorisationService.ALLOW_ALL by default | | Archive.java:480–481 @1.44.0 |
| aeron.archive.error.buffer.length | 1 MiB | | :496-501 / 563-569 |
| aeron.archive.record.checksum / aeron.archive.replay.checksum | null (none) | class name or alias (Crc32, Crc32c) | :507,513 / 576,583 |
| aeron.archive.id | NULL_VALUE (derived from archive when unset) | | :519 / 590; Archive.java:980 |
| aeron.archive.control.channel.enabled | true | disables the UDP control channel when false | :527 / 599; Archive.java:969 |
| aeron.archive.conductor/recorder/replayer.cpu.affinity | master only (default -1) | | M Archive.java |

| property | default | evidence (T47 AeronArchive.java) |
|---|---|---|
| aeron.archive.control.channel | Unset; set the server channel when UDP control is enabled. Set the client request channel to a reachable control listener. | 2612,2813-2816 |
| aeron.archive.control.stream.id | 10 | 2618-2624 |
| aeron.archive.local.control.channel | `aeron:ipc` at 1.44.0; `aeron:ipc?term-length=64k` at 1.47.0 | AeronArchive.Configuration |
| aeron.archive.local.control.stream.id | 10 (= CONTROL_STREAM_ID_DEFAULT) | 2642-2648 |
| aeron.archive.control.response.channel | null - client must supply | 2666 |
| aeron.archive.control.response.stream.id | 20 | 2672-2678 |
| aeron.archive.recording.events.channel | `aeron:udp?control-mode=dynamic\|control=localhost:8030` | 2684-2692 |
| aeron.archive.recording.events.stream.id | 30 | 2699-2705 |
| aeron.archive.recording.events.enabled | false | 2711-2717 |
| aeron.archive.control.term.buffer.sparse | true | 2723-2730 |
| aeron.archive.control.term.buffer.length | 64 KiB | 2736-2742 |
| aeron.archive.control.mtu.length | = driver mtuLength() (1408) | 2748-2754 |
| aeron.archive.message.timeout | 10 s | 2600-2606 |
| aeron.archive.client.name / aeron.archive.message.retry.attempts (3) | master only | M AeronArchive.java |

Counters/files: catalog file `archive.catalog` (Archive.java:220 @ T47), mark file `archive-mark.dat`.

---

**Counter types** [official: AeronCounters.java:145–212 @1.44.0]. (AeronCounters.java:145-212 @1.44): type ids ARCHIVE_RECORDING_POSITION 100 (rec-pos; key: recordingId i64 @0, sessionId i32 @8, sourceIdentityLength i32 @12, sourceIdentity ascii @16, archiveId i64 after it; label "rec-pos: <recId> <sessionId> <streamId> <strippedChannel> - archiveId=N"), ERROR_COUNT 101, CONTROL_SESSIONS 102 ("Archive Control Sessions"), MAX_CYCLE_TIME 103, CYCLE_TIME_THRESHOLD_EXCEEDED 104 (conductor/recorder/replayer variants share ids), RECORDER_MAX_WRITE_TIME 105, RECORDER_TOTAL_WRITE_BYTES 106, RECORDER_TOTAL_WRITE_TIME 107, REPLAYER_MAX_READ_TIME 108, REPLAYER_TOTAL_READ_BYTES 109, REPLAYER_TOTAL_READ_TIME 110, RECORDING_SESSION_COUNT 111 ("Archive Recording Sessions"), REPLAY_SESSION_COUNT 112 ("Archive Replay Sessions"). Labels: "archive-conductor max cycle time in ns: <THREADING_MODE>", "archive-recorder max write time in ns", etc.; all suffixed " - archiveId=N".

## Expert FAQ

1. **What is the file name format of a Segment file?** `<recordingId>-<segmentFileBasePosition>.rec`, where the second number is the Publication position of the first byte in the file, e.g. `0-262144.rec`.
2. **What is the default Segment file length and valid range?** Default 128 MB; must be a power of 2 from 64 KB to 1 GB inclusive, and must hold at least one Term of the recorded Publication.
3. **How many Terms does a Segment hold?** A power-of-2 number (1, 2, 4, 8, 16...). Term 64 KB with 4 Terms -> 262,144 bytes.
4. **Is there a header in a Segment file?** No. No file header, no segment metadata. First/last byte of the file are first/last byte of a Term buffer; all metadata is in the Catalog.
5. **If recording starts at position 98,304 with 64 KB Terms and 4-Term segments, what is the file name and what is in the first half?** `0-65536.rec` (position 65,536 = start of Term 1); the first 32,768 bytes of the file are zeros; startPosition 98,304 is stored in the Catalog. (Offset in file = 98,304 - 65,536 = 32,768, DERIVED.)
6. **How are checksums stored without enlarging the file?** The checksum overwrites the DATA frame header's sessionId field; on replay sessionId/streamId are rewritten to the replay Publication's anyway.
7. **What are the catalog sentinels?** stopPosition is −1 while active, stopTimestamp is −1 when unset.
8. **What do the first two RecordingDescriptor fields do?** On a list response they identify the current control session and request. On-disk values are not reliable identifiers for that query; extending a recording can update them.
9. **What is the difference between strippedChannel and originalChannel?** original = the channel param from StartRecording (not updated on Extend); stripped = original with unnecessary fields removed, used by Archive to create the recording Subscription.
10. **What does sourceIdentity contain?** `aeron:ipc` or host:port of the source.
11. **How does Archive repair the Catalog after a crash?** At startup, for each descriptor with missing stopPosition, it opens the last Segment file, walks fragments until the next Frame header length is 0, sets stopPosition to the end of the last fragment and stopTimestamp to the current time.
12. **How does Archive stop two instances sharing a directory?** The mark file `archive-mark.dat` header timestamp is updated every second; at startup, if the timestamp is within the last 10 seconds, Archive exits with an error.
13. **What does `archive-mark.dat` contain?** Section 1: MarkFileHeader (schema aeron-archive-mark-codecs.xml, with the 1 Hz timestamp). Section 2: error log wrapped by a DistinctErrorLog.
14. **Where is the archive directory by default?** `aeron-archive` under the working directory when Archive starts; configurable.
15. **Default Archive threading mode and thread counts?** DEDICATED (3 threads: conductor, recorder, replayer). SHARED = 1, INVOKER = 0.
16. **Who invokes the Media Driver if the driver is in INVOKER mode inside ArchivingMediaDriver?** The ArchiveConductor.
17. **Does the AeronArchive client need a thread?** No. It has no Conductor and needs no extra thread (unlike the Aeron Transport client).
18. **What are the default control channels?** At 1.44.0 the local Archive listener is aeron:ipc on stream 10. UDP listener support is enabled, with an unset channel and stream 10. Set both request and response channel URIs when connecting the client; response stream defaults to 20.
19. **How can the UDP control channel be disabled?** `aeron.archive.control.channel.enabled=false` (property from the defaults listing; see issue #1416).
20. **What is the first message a client sends and what does it contain?** `AuthConnectRequest` with the Control Response Channel URI and StreamId.
21. **How is the controlSessionId delivered to the client?** In the first `ControlResponse` sent by the ControlSession once its ExclusivePublication (to the response channel) is created and connected; the client stores it and puts it in every request.
22. **What does SourceLocation do?** LOCAL on UDP records the sending publication via a spy. REMOTE records the received Image. Archive determines IPC recording independently of this value.
23. **What are the preconditions to Extend a Recording?** Stopped; same streamId; extension start position == stopPosition; initialTermId, termLength and mtuLength match the original.
24. **How do I make the extended Publication start at the right position?** Use `ChannelUriStringBuilder().initialPosition(stopPosition, initialTermId, termBufferLength).mtu(mtuLength)` on the channel and start the recording before publishing.
25. **What is the rec-pos counter initialised to?** The Image's join position (the Sender position when the Spy was created; 0 in the example). It is advanced after each written block.
26. **Why does Archive use blockPoll() instead of poll()?** It writes whole blocks of fragments at once; blocks never span a Term boundary and Segment length is a multiple of Term length, so no mid-block file switch.
27. **How many RecordingSessions per Subscription?** One per Image/Log Buffer; a Subscription with several Images gets several RecordingSessions.
28. **When is RecordingProgress emitted?** The recorder offers it when progress advances. If the offer fails, it retries at the latest recorded position, so individual writes may be coalesced.
29. **What counters does the Recorder maintain?** Maximum write time, total bytes written and total write time (allocation ids 44–46 in the example). The archive id uses the Context/property value if set, with the Aeron client id as the fallback.
30. **And the Replayer?** archive-replayer max read time (47), total read bytes (48), total read time (49); reported after every read even if the offer fails.
31. **What alignment must replayPosition satisfy?** 32-byte alignment, at or after the start and strictly before the stop for a stopped recording. The replay validates the actual frame header where required.
32. **How is termOffset computed for replay validation?** replayPosition mod termLength (RecordingSummary).
33. **How is the replaySessionId built?** `((long)(replayId++) << 32) | (replayPublication.sessionId() & 0xFFFF_FFFFL)`; replayId starts at 1 per ArchiveConductor; lower 32 bits = sessionId the client subscribes with.
34. **What happens if the client never subscribes to the replay?** After the connect timeout (5 s by default), the session reports an error and goes through INACTIVE to DONE.
35. **What is a bounded replay?** A replay limited by the value of the requested CnC counter, in addition to its requested length. The counter can advance while the replay runs.
36. **How does a replay of an active recording tail it?** limitPosition = the recording's rec-pos counter; at stopPosition it re-reads the counter and updates stopPosition, so it advances as the recording grows. A stopped recording has no counter, so the session ends at stopPosition ('done').
37. **How big is the ReplayBuffer and can a session enlarge it?** 1 MB default (`aeron.archive.file.io.max.length`); a smaller per-session fileIoMaxLength wraps a smaller UnsafeBuffer; a larger one is ignored. It is shared by all ReplaySessions (single Replayer thread).
38. **What happens on BACK_PRESSURED?** Replay position stays at the first unoffered frame. The next read retries from there. Complete aligned DATA frames can include individual fragments.
39. **Why are DATA headers rewritten on replay?** To deliver on the replay publication’s session and stream. When replay verification is configured, the replayer checks the checksum before rewriting the header. It appends padding anew.
40. **What are the Detach Segments preconditions?** Choose a recording-relative segment boundary beyond the first segment and at or before the segments containing the stop/recording position and all active replay positions.
41. **What does Purge Segments do differently from Detach?** Same checks, but also deletes the files.
42. **How does Attach Segments decide where to stop?** It walks back by segment length from the current first file; stops when a file is missing, or after a first-file whose first fragment isn't at file start (found by scanning 32-byte boundaries for a non-zero frame length).
43. **Truncate to startPosition?** Deletes all Segment files but keeps the Recording in the Catalog.
44. **Truncate preconditions?** No active replays; Recording stopped; startPosition <= newStopPosition <= stopPosition and on a Frame boundary. Rest of the file is zeroed, later whole files are deleted.
45. **Purge Recording preconditions?** Stopped and not being replayed.
46. **How does replication work?** Destination Archive gets the request, creates a ReplicationSession which starts a local RecordingSession and uses an Archive client to ask the source Archive to replay into that Subscription.
47. **Why can't Replay Merge use the same channel for live and replay?** Only one Publication log buffer per Channel+StreamId+SessionId; ConcurrentPublications would interleave senders. So two destinations (different channels) on a manual-control-mode Multi-Destination Subscription with the same StreamId/SessionId.
48. **When does ReplayMerge add the live destination?** When the gap to the target is at most min(term length / 4, 32 MiB).
49. **Which transports can ReplayMerge use?** It supports UDP streams. Ordinary replay can also use IPC if the subscriber is local.
50. **Is Replay Merge an Archive control request?** No; it is client-side logic in the `ReplayMerge` class.
51. **How do I find an existing Recording at startup?** List Recordings (Catalog query) and filter on `originalChannel`/`strippedChannel`, ideally using an `alias=` channel parameter.
52. **What happens in Archive when startRecording is called?** Spy Subscription (LOCAL) + AvailableImageHandler, ControlResponse OK; handler adds RecordingDescriptor, creates rec-pos, RecordingSession -> Recorder, sends RecordingSignal.START.
53. **Can a Segment file contain data from before the recording started?** No data, but zeros: the file starts at the Term start, so bytes before startPosition are zero.

---

## Quick reference

| Item | Value |
|---|---|
| Segment filename | `<recordingId>-<segmentFileBasePosition>.rec` |
| Segment length | Configured power of two, 64 KiB to 1 GiB, default 128 MiB. Effective length is at least the recording term length. |
| Catalog file | `archive.catalog`: 32-byte file header; entry = 32-byte entry header + 80-byte descriptor + three strings and padding. Entry-size alignment 64 B (legacy 1024 B). |
| Mark file | `archive-mark.dat` (MarkFileHeader + DistinctErrorLog); timestamp every 1 s; startup exits if timestamp < 10 s old |
| Default dir | `aeron-archive` under working dir |
| Sentinels | stopPosition -1 (active); stopTimestamp -1 (unset) |
| Frame alignment | 32 bytes (replayPosition multiple of 32) |
| Control defaults | UDP enabled with no channel default, request stream 10. Local Archive listener: `aeron:ipc`, stream 10 at 1.44.0. Client response stream 20. |
| Threading | INVOKER 0 / SHARED 1 / DEDICATED 3 (default) |
| ReplayBuffer | 1 MB (`aeron.archive.file.io.max.length`) |
| Replay connect timeout | 5 s -> INACTIVE |
| ReplaySession states | INIT → REPLAY → INACTIVE → DONE. A length of −1 requests the entire available range. |
| Replay length | The position check uses each frame’s start. Replay can send the complete final DATA frame across a non-frame-aligned bound. |
| replaySessionId | upper 32 = replayId (from 1), lower 32 = replay Publication sessionId |
| SourceLocation | LOCAL 0 for a sending-side UDP spy, REMOTE 1 for a receiving-side UDP subscription. IPC is resolved independently. |
| Recorder counters | 44 max write ns, 45 total write bytes, 46 total write ns (example ids) |
| Replayer counters | 47 max read ns, 48 total read bytes, 49 total read ns (example ids) |
| Recording events | RecordingStarted / RecordingProgress / RecordingStopped (disabled by default, configured publication URI, dynamic UDP MDC by default) |
| Padding and progress | The recorder writes the PAD header and advances across the full padding. Progress notifications can coalesce. |
| ReplayMerge live join | UDP manual MDS, gap ≤ min(term length / 4, 32 MiB) |
| Session creation | AuthConnectRequest -> ControlSession(controlSessionId) -> ControlResponse(OK) |
| Recording example | TermLength 2 MB, InitialTermId 1005, segment 4 MB: `0-0.rec`, `0-4194304.rec` |
| Archive wire schema | 101 v9 at 1.44.0, v10 at 1.47.0. ReplayRequest id 6, BoundedReplayRequest id 18. |
| Valid stopped replay start | 32-byte aligned, at or after recording start and strictly before stop |
