# Aeron layouts, counters, and implementation reference

This reference collects byte layouts, enum values, counters, and defaults from the tagged Aeron source and schemas. Offsets are in bytes. The Transport and Archive baseline is 1.44.0, and the Cluster baseline is 1.47.0. Entries marked upstream refer to the 1.55.0-SNAPSHOT source at commit `ee13f85`. [Aeron 1.44.0](https://github.com/aeron-io/aeron/tree/1.44.0) · [Aeron 1.47.0](https://github.com/aeron-io/aeron/tree/1.47.0) · [Upstream snapshot](https://github.com/aeron-io/aeron/tree/ee13f85cb6cf64b47ded11e67592fd91526e9e69)

---

## Transport memory and files (1.44.0)

### Constants / frame layouts
Frame alignment 32; DATA header 32; MAX_MESSAGE_LENGTH 16 MiB (FrameDescriptor.java:57,62). `frameLength` stored is UNALIGNED length; during a claim it is written negative (-length) then ordered-put positive on commit (aeron_mpsc_rb.c:131 for ring buffer; same idea for log).

Frame type (uint16 at offset 6): PAD 0x00, DATA 0x01, NAK 0x02, SM 0x03, ERR 0x04, SETUP 0x05, RTTM 0x06, RES 0x07, ATS_DATA 0x08, ATS_SM 0x09, ATS_SETUP 0x0A (Java; C 1.44.0 swaps), RSP_SETUP 0x0B, EXT 0xFFFF; version 0 (HeaderFlyweight.java:45-115; aeron_udp_protocol.h:160-175).

Common prefix (all frames): 0 frameLength int32; 4 version int8; 5 flags uint8; 6 type uint16 (MIN_HEADER_LENGTH=8).

| Frame | total | fields (offset: name type) | flags |
|---|---|---|---|
| DATA / PAD (header) | 32 | 8 termOffset i32; 12 sessionId i32; 16 streamId i32; 20 termId i32; 24 reservedValue i64; payload at 32 | B 0x80, E 0x40, EOS 0x20, (master) REVOKED 0x10. Unfragmented = 0xC0. PAD: type 0, only header sent over network |
| SETUP | 40 | 8 termOffset; 12 sessionId; 16 streamId; 20 initialTermId; 24 activeTermId; 28 termLength; 32 mtu; 36 ttl (all i32) | 0x80 SEND_RESPONSE_SETUP; (1.47+) 0x40 GROUP |
| SM (status message) | 36 (+8 optional) | 8 sessionId; 12 streamId; 16 consumptionTermId; 20 consumptionTermOffset; 24 receiverWindow (i32 each); 28 receiverId i64; optional 36 groupTag i64 (app-specific feedback) | 0x80 SEND_SETUP, 0x40 END_OF_STREAM |
| NAK | 28 | 8 sessionId; 12 streamId; 16 termId; 20 termOffset; 24 length (i32) | none |
| RTTM | 40 | 8 sessionId; 12 streamId; 16 echoTimestamp i64; 24 receptionDelta i64; 32 receiverId i64 | 0x80 REPLY |
| ERR (1.47+/master; not in Java at 1.44.0) | 40 + text | 8 sessionId; 12 streamId; 16 receiverId i64; 24 groupTag i64; 32 errorCode i32; 36 errorStringLength i32; 40 text ASCII, max 1023 B | 0x08 HAS_GROUP_ID |
| RSP_SETUP | 20 | 8 sessionId; 12 streamId; 16 responseSessionId | |
| RES (resolution entry, not a frame header) | | 0 resType i8 (1=IPv4 name,2=IPv6); 1 flags (0x80 SELF); 2 udpPort u16; 4 ageInMs i32; 8 address (4 or 16 B), then nameLength i16, name (max 512) | |
Evidence: protocol/*Flyweight.java in the tagged Java client and aeron_udp_protocol.h:25-125 @1.44.0; master ErrorFlyweight.java:63-111.

### Log buffer file and metadata (LogBufferDescriptor.java:196-225)
The file begins with three term buffers and ends with the 4,096-byte metadata section, starting at `fileLength - 4096`. File-page alignment can leave padding between the terms and metadata. Offsets below are relative to the metadata section. [official: MappedRawLog.java, LogBuffers.java @1.44.0]
| Off | Size | Field |
|---|---|---|
| 0x00 | 8 | tail counter 0 (rawTail: hi32 termId, lo32 termOffset) |
| 0x08 | 8 | tail counter 1 |
| 0x10 | 8 | tail counter 2 |
| 0x18 | 4 | active term count |
| 0x1C-0x7F | | pad (to 2 cache lines = 128) |
| 0x80 | 8 | end-of-stream position (Long.MAX_VALUE until EOS) |
| 0x88 | 4 | is connected (0/1) |
| 0x8C | 4 | active transport count |
| 0x90-0xFF | | pad |
| 0x100 | 8 | registration / correlation id |
| 0x108 | 4 | initial term id |
| 0x10C | 4 | default frame header length |
| 0x110 | 4 | MTU length |
| 0x114 | 4 | term length |
| 0x118 | 4 | page size |
| 0x11C-0x13F | | pad (1 cache line from 0x100.. block starts at 0x140) |
| 0x140 | up to 128 (header used = 32) | default frame header (LOG_DEFAULT_FRAME_HEADER_MAX_LENGTH = 128) |
LOG_META_DATA_LENGTH = align(0x140 + 128 = 448, 4096) = 4096. File length: `computeLogLength(termLength, pageSize)` = `align(3*termLength + 4096, pageSize)` when termLength < 1 GiB; for 1 GiB terms: `3*termLength + align(4096, pageSize)` (avoids int overflow) (LogBufferDescriptor.java:602-610).
Math: `indexByTermCount = count % 3`; `indexByTerm = (termId-initialTermId) % 3`; `position = ((termId - initialTermId) << bitsToShift) + termOffset` (int subtraction then widened: handles wrap); `termId = (int)(position >>> bits) + initialTermId`; positionBitsToShift = log2(termLength). Rotation: next tail's expected old termId = nextTermId-3 is CAS'd to packTail(nextTermId,0), then CAS activeTermCount (rotateLog:665-687). termId(rawTail) = (int)(rawTail>>32); termOffset = min(low32, termLength) because tail can overshoot.

### cnc.dat (CncFileDescriptor.java:20-165; CNC_FILE = "cnc.dat")
| Off | Size | Field | Default |
|---|---|---|---|
| 0 | 4 | cnc version (SemanticVersion 0.2.0 = 0x200) | |
| 4 | 4 | to-driver length | 1 MiB + 768 = 1,049,344 |
| 8 | 4 | to-clients length | 1 MiB + 128 = 1,048,704 |
| 12 | 4 | counters metadata length | 4 MiB (4 x values) |
| 16 | 4 | counters values length | 1 MiB (`aeron.counters.buffer.length`, max 500 MiB) |
| 20 | 4 | error log length | 1 MiB (`aeron.error.buffer.length`) |
| 24 | 8 | client liveness timeout ns | 10 s (`aeron.client.liveness.timeout`) |
| 32 | 8 | driver start timestamp (epoch ms) | |
| 40 | 8 | driver PID | |
META_DATA_LENGTH=48; END_OF_METADATA_OFFSET=128; sections follow in order: to-driver, to-clients, counters metadata, counters values, error log; file length = align(128 + sum, filePageSize). Default total 8,389,632 -> 8,392,704 (page 4 KiB). Defaults: Configuration.java:156,166,173-203,297-302.

### Ring buffer (MPSC, to-driver) trailer: ***after*** data; capacity (power of 2) = length - 768 (aeron_rb.h:25-50; aeron_mpsc_rb.c:22-31; cpp RingBufferDescriptor.h:40-60)
Trailer offsets from end of data: +128 tail position i64; +256 head cache position i64; +384 head position i64; +512 correlation counter i64 (nextCorrelationId); +640 consumer heartbeat i64 (epoch ms); total 768 (TRAILER_LENGTH = 64*12). First 128 B is pad. Record: 0 length i32 (negative while being written; record length incl. 8 B header, unaligned), 4 msgTypeId i32 (must be >=1; -1 = padding), payload at 8; record alignment 8; max message = capacity/8.
### Broadcast buffer (to-clients) trailer: after data, 128 B: +0 tail intent i64; +8 tail i64; +16 latest i64; rest pad (aeron_broadcast_descriptor.h:25-45). Record: length i32, msgTypeId i32, alignment 8 (= header length); max message capacity/8; padding type -1.

### Counters (cpp CountersReader.h:244-290; C counters_manager; driver Configuration.java:2018)
Value record (128 B, in values buffer, at counterId × 128). Offset 0 value, 8 registrationId, 16 ownerId, 24 referenceId, all i64 in Agrona 1.21.1 and Aeron C 1.44.0. The C++ CounterValueDefn omits the named referenceId member.
Metadata record (512 B; counterId*512): 0 state i32 (0 UNUSED, 1 ALLOCATED, -1 RECLAIMED); 4 typeId i32; 8 freeToReuseDeadline i64 (NOT_FREE_TO_REUSE = Long.MAX); 16 key[112]; 128 labelLength i32; 132 label[380] (MAX_KEY_LENGTH 112, MAX_LABEL_LENGTH 380). Max counters = valuesLength/128 = 8192 default. `aeron.counters.free.to.reuse.timeout` governs reuse delay (Configuration.java:~495).

### Loss report (loss-report.dat; LossReport.java:60-165): each entry, aligned to 64 (ENTRY_ALIGNMENT = CACHE_LINE_LENGTH): 0 observationCount i64; 8 totalBytesLost i64; 16 firstObservationTimestamp ms i64; 24 lastObservationTimestamp ms i64; 32 sessionId i32; 36 streamId i32; 40 channel (i32 length + ASCII, then padded to 4) followed by source (i32 length + ASCII). observationCount written last with ordered put (entry visible when >0). Default file 1 MiB (`aeron.loss.report.buffer.length`). File: `<aeronDir>/loss-report.dat` (LossReportUtil.java:33).
### Distinct error log (C: aeron_distinct_error_log.h:30-40; same as Agrona DistinctErrorLog): entry header 24 B: 0 length i32 (header+text, written last/ordered); 4 observationCount i32; 8 lastObservationTimestamp i64 (ms); 16 firstObservationTimestamp i64; 24 encoded exception text (ASCII, i.e. stack trace); record alignment 8. Timestamps epoch ms.

### Directories, files, defaults (1.44.0)
- Aeron dir default: Linux with /dev/shm present: `/dev/shm/aeron-<user.name>`; otherwise `<java.io.tmpdir>/aeron-<user>`  (macOS: tmpdir; Windows: tmpdir) (CommonContext.java:446-462; C: aeron_fileutil.c:813-816 always `/dev/shm/aeron-%s` on Linux). Property `aeron.dir`; `aeron.dir.delete.on.start` (default false), `.delete.on.shutdown`, `.warn.if.exists`. NOTE: the chapter says the whole dir is deleted on every clean start; in code the driver deletes the dir after the active-driver check (default behaviour: it re-creates; `aeron.dir.delete.on.start` forces an immediate delete without the liveness check). Driver timeout `aeron.driver.timeout` 10 s.
- Files: cnc.dat, loss-report.dat, publications/<regId>.logbuffer, images/<regId>.logbuffer (extension ".logbuffer").
- Sparse: `aeron.term.buffer.sparse.file` default FALSE (C context default false). Non-sparse: driver touches one byte per page. `aeron.file.page.size` default 4096 (4 KiB..1 GiB, power of 2).
- Term length: `aeron.term.buffer.length` default 16 MiB (network); `aeron.ipc.term.buffer.length` default 64 MiB; channel params `term-length`, `mtu`. `aeron.low.file.store.warning.threshold` default 10 x term length.
- MTU: `aeron.mtu.length` default 1408; `aeron.ipc.mtu.length` default = same 1408; valid: > 32 (HEADER_LENGTH), <= 65504 (MAX_UDP_PAYLOAD_LENGTH), multiple of 32; must be <= initial window (`aeron.rcv.initial.window.length` default 128 KiB) and <= SO_SNDBUF (Configuration.java:1869-1904,1957). maxPayloadLength = mtu - 32.
- Threading: `aeron.threading.mode` INVOKER (0 threads) / SHARED (1) / SHARED_NETWORK (2: conductor + sender/receiver) / DEDICATED (3, default). C driver accepts the same names (aeron_driver_context.c:171-190).
- Timeouts: publication linger 5 s; image liveness 10 s; publication unblock 15 s (must be > client liveness 10 s > timer interval 1 s); publication connection 5 s; timer interval 1 s; status message timeout 200 ms; heartbeat 100 ms (Configuration.java:287-348,491,572,232).

---

## Transport publications and protocol (1.44.0)

### Client <-> driver command/event ids (`client/command/ControlProtocolEvents.java`)
Client -> driver: ADD_PUBLICATION 0x01, REMOVE_PUBLICATION 0x02, ADD_EXCLUSIVE_PUBLICATION 0x03, ADD_SUBSCRIPTION 0x04, REMOVE_SUBSCRIPTION 0x05, CLIENT_KEEPALIVE 0x06, ADD_DESTINATION 0x07, REMOVE_DESTINATION 0x08, ADD_COUNTER 0x09, REMOVE_COUNTER 0x0A, CLIENT_CLOSE 0x0B, ADD_RCV_DESTINATION 0x0C, REMOVE_RCV_DESTINATION 0x0D, TERMINATE_DRIVER 0x0E.
Driver -> client (broadcast): ON_ERROR 0x0F01, ON_AVAILABLE_IMAGE 0x0F02, ON_PUBLICATION_READY 0x0F03, ON_OPERATION_SUCCESS 0x0F04, ON_UNAVAILABLE_IMAGE 0x0F05, ON_EXCLUSIVE_PUBLICATION_READY 0x0F06, ON_SUBSCRIPTION_READY 0x0F07, ON_COUNTER_READY 0x0F08, ON_UNAVAILABLE_COUNTER 0x0F09, ON_CLIENT_TIMEOUT 0x0F0A.

Layouts (all little endian, offsets from message body start; ring buffer record header precedes):
| message | fields (offset: type) |
|---|---|
| ADD_PUBLICATION / ADD_EXCLUSIVE_PUBLICATION (PublicationMessageFlyweight) | 0 clientId i64; 8 correlationId i64; 16 streamId i32; 20 channelLength i32; 24 channel ASCII |
| ADD_SUBSCRIPTION (SubscriptionMessageFlyweight) | 0 clientId i64; 8 commandCorrelationId i64; 16 registrationCorrelationId i64 (for sub it is the registration id arg; NULL_VALUE for plain add); 24 streamId i32; 28 channelLength i32; 32 channel |
| REMOVE_PUBLICATION/REMOVE_SUBSCRIPTION/REMOVE_COUNTER (RemoveMessageFlyweight) | 0 clientId; 8 correlationId; 16 registrationId i64 |
| CLIENT_KEEPALIVE / CLIENT_CLOSE (CorrelatedMessageFlyweight) | 0 clientId i64; 8 correlationId i64 |
| ADD/REMOVE_DESTINATION, ADD/REMOVE_RCV_DESTINATION (DestinationMessageFlyweight) | 0 clientId; 8 correlationId; 16 registrationCorrelationId (pub/sub registration id); 24 channelLength i32; 28 channel |
| ADD_COUNTER (CounterMessageFlyweight) | 0 clientId; 8 correlationId; 16 counterTypeId i32; 20 keyLength i32; 24 key bytes; then labelLength i32 (aligned to 4) + label |
| TERMINATE_DRIVER | 0 clientId; 8 correlationId; 16 tokenLength i32; 20 token |
| ON_PUBLICATION_READY / ON_EXCLUSIVE_PUBLICATION_READY (PublicationBuffersReadyFlyweight) | 0 correlationId i64; 8 registrationId i64; 16 sessionId i32; 20 streamId i32; 24 publicationLimitCounterId i32; 28 channelStatusIndicatorId i32; 32 logFileLength i32; 36 logFileName ASCII |
| ON_SUBSCRIPTION_READY | 0 correlationId i64; 8 channelStatusIndicatorId i32 (12 bytes) |
| ON_AVAILABLE_IMAGE (ImageBuffersReadyFlyweight) | 0 correlationId i64 (image registrationId); 8 sessionId i32; 12 streamId i32; 16 subscriptionRegistrationId i64; 24 subscriberPositionId i32; 28 logFileLength i32 + name; then sourceIdentityLength i32 + source identity |
| ON_UNAVAILABLE_IMAGE (ImageMessageFlyweight) | 0 correlationId i64; 8 subscriptionRegistrationId i64; 16 streamId i32; 20 channelLength i32; 24 channel |
| ON_OPERATION_SUCCESS | 0 correlationId i64 (8 bytes) |
| ON_ERROR (ErrorResponseFlyweight) | 0 offendingCommandCorrelationId i64; 8 errorCode i32; 12 messageLength i32; 16 message |
| ON_COUNTER_READY / ON_UNAVAILABLE_COUNTER (CounterUpdateFlyweight) | 0 correlationId i64; 8 counterId i32 |
| ON_CLIENT_TIMEOUT | 0 clientId i64 |

Master (1.55.0-SNAPSHOT) additions: client->driver ADD_STATIC_COUNTER 0x0F (1.45), REJECT_IMAGE 0x10 (1.47), REMOVE_DESTINATION_BY_ID 0x11 (1.49), GET_NEXT_AVAILABLE_SESSION_ID 0x12 (1.49); driver->client ON_STATIC_COUNTER 0x0F0B (1.45), ON_PUBLICATION_ERROR 0x0F0C (1.47), ON_NEXT_AVAILABLE_SESSION_ID 0x0F0D (1.49) (`aeron-client/.../ControlProtocolEvents.java` @master, `@since` tags). Note: ADD_SUBSCRIPTION is 0x04 and driver ids start at 0x0F01, so 0x0F (ADD_STATIC_COUNTER) cannot clash with them.
ErrorCode (`client/ErrorCode.java` @1.44.0): UNUSED 0, INVALID_CHANNEL 1, UNKNOWN_SUBSCRIPTION 2, UNKNOWN_PUBLICATION 3, CHANNEL_ENDPOINT_ERROR 4, UNKNOWN_COUNTER 5, UNKNOWN_COMMAND_TYPE_ID 6, MALFORMED_COMMAND 7, NOT_SUPPORTED 8, UNKNOWN_HOST 9, RESOURCE_TEMPORARILY_UNAVAILABLE 10, GENERIC_ERROR 11, STORAGE_SPACE 12; master adds IMAGE_REJECTED 13, PUBLICATION_REVOKED 14.

### Wire frames (`client/protocol/*.java` @1.44.0; little endian; all frames start with the 8-byte common header)
Common header (HeaderFlyweight): 0 frame_length i32; 4 version i8 (0); 5 flags u8; 6 type u16. Types: PAD 0x00, DATA 0x01, NAK 0x02, SM 0x03, ERR 0x04, SETUP 0x05, RTTM 0x06, RES 0x07, ATS_DATA 0x08, ATS_SM 0x09, ATS_SETUP 0x0A, RSP_SETUP 0x0B, UNCONNECTED_STREAM 0x0C, EXT 0xFFFF. (Chapter calls PAD a "frame type" but gives no value; DATA/PAD share the 32-byte DATA header.)
| frame | length | fields after common header (offset) |
|---|---|---|
| DATA / PAD (DataHeaderFlyweight) | 32 header | 8 termOffset i32; 12 sessionId i32; 16 streamId i32; 20 termId i32; 24 reserved value i64; payload at 32. Flags: BEGIN 0x80, END 0x40, EOS 0x20 (BEGIN_AND_END 0xC0, with EOS 0xE0). A heartbeat is a 32-byte header-only DATA datagram with the encoded frame_length set to 0. The termId and termOffset encode the sender position. |
| SETUP (SetupFlyweight) | 40 | 8 termOffset; 12 sessionId; 16 streamId; 20 initialTermId; 24 activeTermId; 28 termLength; 32 mtuLength; 36 ttl. Flag SEND_RESPONSE_SETUP 0x80. |
| SM (StatusMessageFlyweight) | 36 (+ optional ASF/group tag from 36) | 8 sessionId; 12 streamId; 16 consumptionTermId; 20 consumptionTermOffset; 24 receiverWindowLength i32; 28 receiverId i64; 36 application specific feedback / group tag (8 bytes when tagged). Flags SEND_SETUP 0x80, END_OF_STREAM 0x40. |
| NAK (NakFlyweight) | 28 | 8 sessionId; 12 streamId; 16 termId; 20 termOffset; 24 length i32 |
| RTTM (RttMeasurementFlyweight) | 40 | 8 sessionId; 12 streamId; 16 echoTimestampNs i64; 24 receptionDelta i64; 32 receiverId i64. Flag REPLY 0x80. Receiver sends request (no REPLY flag), sender echoes with REPLY; receiver computes `rtt = now - echoTimestamp - receptionDelta`. |
| RSP_SETUP (ResponseSetupFlyweight) | 20 | 8 sessionId; 12 streamId; 16 responseSessionId (response channels, 1.44) |
| RES (resolution entry, name resolver gossip) | per entry | 0 resType u8 (IP4_MD 0x01, IP6_MD 0x02); 1 flags (SELF 0x80); 2 udpPort u16; 4 ageInMs i32; 8 address (4 or 16 bytes); then name length + name (max 512) |
ERR frame type exists (0x04) but is unused by the Java driver in these paths (not verified further).
Note the SM `consumption` position = the receiver's min(sub-pos) at last schedule (`PublicationImage.sendPendingStatusMessage`, `:696-708`). Wiki (Transport-Protocol-Specification.md:324) says a suggested initial window is "no more than 1/4 term"; CODE uses min(initial window, termLength/2) - code wins. Wiki line 258/262: heartbeat is a zero-length DATA frame, S (EOS) bit only in heartbeats.

### Timers and periodic duties (1.44.0 code; identical constants in C driver: `aeron_network_publication.h:38-39`, `aeron_driver_receiver.h:27`, `aeron_publication_image.h:35`)
| item | value | evidence |
|---|---|---|
| SETUP resend (publication, until first SM, or while SETUP elicited) | 100 ms | `Configuration.PUBLICATION_SETUP_TIMEOUT_NS` :567 |
| Heartbeat (only when no data, after first SM) | 100 ms | `PUBLICATION_HEARTBEAT_TIMEOUT_NS` :572; `NetworkPublication.heartbeatMessageCheck` :804 |
| Pending-setup (receiver saw data but no SETUP) retry | 1 s (`PENDING_SETUPS_TIMEOUT_NS`) then SM with SEND_SETUP flag | `Configuration.java:562`, `Receiver.java:343-353` |
| SM timeout (periodic SM when idle) | 200 ms `aeron.rcv.status.message.timeout` | :227-232 |
| SM also sent when | min(sub-pos) advanced > windowLength/4 beyond last SM position (`CongestionControl.threshold = window>>2`), window changed, or CC forces it | `PublicationImage.java:546-556` |
| Sender polls control socket (SM/NAK/RTTM) | when nothing sent, every `aeron.send.to.status.poll.ratio` (6) sends, or every smTimeout/2 (100 ms) | `Sender.java:~120-135` |
| Sender connection timeout | 5 s since last SM -> hasReceivers=false (checked each Sender cycle) | :343-348; `NetworkPublication.java:589,710` |
| Timer interval (Conductor onTimeEvent: isConnected, blocked check, state machines) | 1 s `aeron.timer.interval` | :486-491 |
| Image liveness | 10 s `aeron.image.liveness.timeout` (last packet; also LINGER->DONE cap) | :308-313 |
| Publication linger | 5 s `aeron.publication.linger.timeout` (LINGER state, ends early on SM with EOS) | :287-292; `NetworkPublication.java:1033-1039` |
| Unblock | 15 s | :333-338 |
| Client liveness | 10 s `aeron.client.liveness.timeout` | :297-302 |
| Untethered window limit / resting | 5 s / 10 s; window-limit = `(senderPos - termWindowLength) + termWindowLength/4` | :638-656; `NetworkPublication.java:~935` |
| Counter free-to-reuse | 1 s | :496-501 |
| MDC destination timeout (dynamic and manual) | 5 s without SM/activity -> removed (dynamic) / re-resolved (manual) | `SendChannelEndpoint.java:70,807,952` |
| Flow-control receiver timeout (min/tagged) | 5 s `aeron.flow.control.receiver.timeout` (URI `fc=...,t:5s`) | :692-697 |

### Flow control and congestion control algorithms
Sender side (`FlowControl` impls, selected by `fc=` URI or `aeron.unicast.flow.control.strategy` default `UnicastFlowControl`, `aeron.multicast.flow.control.strategy` default `MaxMulticastFlowControl`; `Configuration.java:420-437`):
- unicast / `max`: `snd-lmt = max(snd-lmt, consumptionPosition + receiverWindowLength)` from the latest SM (`UnicastFlowControl.onStatusMessage`; `MaxMulticastFlowControl.java:89`, so the FASTEST receiver drives it). Never decreases. Max retransmit length multiple: unicast 16, max 4 windows.
- `fc=min` tracks receivers by ID and removes expired or EOS receivers. On a status message it can raise the sender limit using the minimum tracked right edge. On idle it can lower the limit to the minimum right edge of the remaining receivers. An empty tracked set keeps the existing limit.
- `fc=tagged` applies the same rules to matching group tags. Configure the tag and optional minimum with `g:<tag>/<minSize>` and the timeout with `t:<timeout>`. A publication is connected when it has the required receivers or when spies are configured to simulate connection and a spy is present.
- The chapter's statement `snd-lmt = f(min(sub-pos), window)` is true of unicast only in the sense of consumption position of the SM; the SM's position is the receiver-side min(sub-pos).
Receiver side congestion control (`aeron.CongestionControl.supplier`, URI `cc=`; default `DefaultCongestionControlSupplier`):
- `static` (default, `StaticWindowCongestionControl`): window fixed = `min(rcv-wnd or initialWindowLength, termLength/2)`, never measures RTT.
- `cubic` starts at the smaller of 10 MTUs and the configured maximum window. It reduces the window on loss and follows a cubic curve on growth. The update interval stays at the configured initial RTT. Optional RTT probes use a timeout four times the greater of the current RTT and initial RTT. See chapter 02 for parameters. [official: CubicCongestionControl.java:122–135,197–251 @1.44.0]

### NAK / retransmit / loss
- Receiver Conductor `LossDetector.scan` finds first gap between rebuild position and hwm; when a new gap appears a deadline is set: unicast `aeron.nak.unicast.delay` default 100 us (retry delay = delay * `aeron.nak.unicast.retry.delay.ratio` default 100 = 10 ms) via `StaticDelayGenerator`; per-channel `nak-delay` URI overrides; multicast `OptimalMulticastDelayGenerator(maxBackoff=aeron.nak.multicast.max.backoff 10 ms, groupSize=aeron.nak.multicast.group.size 10)`. On expiry `onGapDetected` -> `PublicationImage` stores loss (termId, termOffset, length) with seqlock counters, writes/updates loss-report entry, and the Receiver (`processPendingLoss`) sends NAK if the stream is reliable, else (`reliable=false`) fills the gap itself (`tryFillGap`, counter LOSS_GAP_FILLS). Unreliable streams never NAK.
- Sender `RetransmitHandler.onNak`: validates offset (invalid -> INVALID_PACKETS counter), clamps retransmit length by `flowControl.maxRetransmissionLength` (16 receiver windows unicast), ignores NAKs overlapping an active DELAYED/LINGERING action, max 16 concurrent actions (`MAX_RETRANSMITS_DEFAULT`, throws "maximum number of active RetransmitActions reached"); delay = `aeron.retransmit.unicast.delay` (default 0 -> resend immediately), then LINGER `aeron.retransmit.unicast.linger` (10 ms) during which duplicate NAKs are ignored; counters RETRANSMITS_SENT etc.
- Loss report file `loss-report.dat` (1 MiB `aeron.loss.report.buffer.length`), entry aligned to 64 B: 0 observationCount i64; 8 totalBytesLost i64; 16 firstObservationTimestamp i64 (ms); 24 lastObservationTimestamp i64; 32 sessionId i32; 36 streamId i32; 40 channel (len-prefixed ASCII) then source (len-prefixed ASCII). (`driver/reports/LossReport.java`.)
- The chapter's "(deadline not given)" is therefore 100 us (1.44-1.48) and 1 us in 1.49+ (see B).

### Transport driver properties (defaults @1.44.0, `Configuration.java` line)
| property | default | line |
|---|---|---|
| aeron.term.buffer.length | 16 MiB (min 64 KiB, max 1 GiB; power of 2) | 121-126 |
| aeron.ipc.term.buffer.length | 64 MiB | 131-136 |
| aeron.mtu.length / aeron.ipc.mtu.length | 1408 (multiple of 32; max 64 KiB-ish) | 462-478 |
| aeron.rcv.initial.window.length | 128 KiB | 208-222 |
| aeron.publication.term.window.length / aeron.ipc.publication.term.window.length | 0 = termLength/2 | 318-326 |
| aeron.rcv.status.message.timeout | 200 ms | 227-232 |
| aeron.send.to.status.poll.ratio | 6 | 237-242 |
| aeron.socket.so_rcvbuf / so_sndbuf / multicast.ttl | 128 KiB / 0 (OS) / 0 | 257-282 |
| aeron.publication.linger.timeout | 5 s | 287-292 |
| aeron.client.liveness.timeout | 10 s | 297-302 |
| aeron.image.liveness.timeout | 10 s | 308-313 |
| aeron.publication.unblock.timeout | 15 s | 333-338 |
| aeron.publication.connection.timeout | 5 s | 343-348 |
| aeron.timer.interval | 1 s | 486-491 |
| aeron.counters.free.to.reuse.timeout | 1 s | 496-501 |
| aeron.tether.subscriptions / aeron.reliable.stream | true / true | 86,91 |
| aeron.untethered.window.limit.timeout / resting.timeout | 5 s / 10 s | 638-656 |
| aeron.nak.unicast.delay / .retry.delay.ratio / aeron.nak.multicast.group.size / .max.backoff | 100 us / 100 / 10 / 10 ms | 577-613 |
| aeron.retransmit.unicast.delay / .linger | 0 / 10 ms | 617-632 |
| aeron.flow.control.receiver.timeout | 5 s | 692-697 |
| aeron.driver.resource.free.limit | 10 | 247-252 |
| aeron.publication.reserved.session.id.low / high | -1 / 1000 | 530-547 |
| aeron.conductor.buffer.length / aeron.clients.buffer.length | 1 MiB + ring/broadcast trailer | 151-166 |
| aeron.counters.buffer.length / error.buffer.length / loss.report.buffer.length | 1 MiB each | 173-203 |
| aeron.driver.{conductor,sender,receiver}.cycle.threshold | 1 s | 735-760 |
| aeron.driver.reresolution.check.interval | 1 s | 725-730 |
| aeron.CongestionControl.supplier, aeron.{unicast,multicast}.flow.control.strategy | static, Unicast/MaxMulticast | 420-437,525 |
Wiki Configuration-Options.md agrees on 200 ms SM timeout, 5 s connection, 15 s unblock; The 1.44.0 driver lacks the separate `aeron.untethered.linger.timeout` property. Upstream master in the 1.55.0-SNAPSHOT source examined here defines it, with an unset value falling back to publication linger.
Hard-coded (not configurable): command drain limit 1, command queue capacity 1024, PENDING_SETUPS 1 s, SETUP 100 ms, heartbeat 100 ms, SM_EOS_MULTIPLE 5, MAX_RETRANSMITS 16, MDC DESTINATION_TIMEOUT 5 s.

### Lifecycle state machines
- NetworkPublication / IpcPublication: ACTIVE -> DRAINING (when last ref removed: `decRef`, pub-lmt set to producer position, EOS position written) -> LINGER (once sender/spies have consumed everything; blocked data unblocked during DRAINING) -> DONE. Network LINGER ends on SM carrying EOS (unicast only) or `publication.linger.timeout` 5 s; then `cleanupPublication`. IPC LINGER -> DONE next cycle. (`NetworkPublication.java:985-1043,1060-1085`; `IpcPublication.java:280-320`)
- PublicationImage: INIT -> ACTIVE (Receiver `activate`) -> DRAINING (on `deactivate`/EOS-drain/liveness timeout; receiver sends EOS SMs) -> LINGER (drained and 5*SM timeout elapsed; image removed from dispatcher, client notified unavailable) -> DONE (no subscribers or imageLiveness timeout 10 s in LINGER). (`PublicationImage.java:444-476,660-672,840-870`)
- Untethered subscription: ACTIVE -> LINGER -> RESTING -> ACTIVE (rejoin), driven by window-limit timeout 5 s, then resting 10 s.
- `isConnected` (log metadata): network true on first SM and flow control hasRequiredReceivers, recomputed each 1 s timer tick (`updateConnectedStatus`); also true with spies when `aeron.spies.simulate.connection`.

### Publication API constants
Offer results: NOT_CONNECTED -1, BACK_PRESSURED -2, ADMIN_ACTION -3, CLOSED -4, MAX_POSITION_EXCEEDED -5 (`client/Publication.java:57-82`). maxPayloadLength = MTU - 32; maxMessageLength = min(termLength/8, 16 MiB) (`FrameDescriptor.computeMaxMessageLength`:120; MAX_MESSAGE_LENGTH 16 MiB :57). Chapter omits ADMIN_ACTION (term rotation / race, retry) and MAX_POSITION_EXCEEDED (2^31 * termLength).

### MDC (control modes, `driver/media/ControlMode.java`, `UdpChannel.java:152-206`, `SendChannelEndpoint.java:70,107-115,689-960`)
ControlMode = NONE, DYNAMIC, MANUAL, RESPONSE (response channels, newer). Dynamic requires `control=` (UdpChannel throws otherwise, :167). `ManualSndMultiDestination`: destinations from add/removeDestination commands (ADD_DESTINATION 0x07, REMOVE_DESTINATION 0x08; subscriber side ADD_RCV_DESTINATION 0x0C/0x0D), SMs matched by address; stale endpoints re-resolved every 5 s. `DynamicSndMultiDestination`: a destination is added when an SM arrives from an unknown (receiverId, port) (receivers send SM with SETUP flag to the control address), removed after 5 s without SM. Sender sends each frame once per destination. SM of multi-destination: EOS is not used for end-of-linger. Counter `snd-... destinations` (MdcDestinations).

---

## Archive (1.44.0 and 1.47.0)
### Catalog file `archive.catalog`
- Opened READ/WRITE/CREATE/SPARSE, mmapped; initial capacity `aeron.archive.catalog.capacity` default 1 MiB (Catalog.DEFAULT_CAPACITY=1024*1024), min = 32; max Integer.MAX_VALUE; growth x1.5 until >= needed (Catalog.java:113-120, 840-885). Legacy `aeron.archive.max.catalog.entries` default 8192 is @Deprecated.
- Layout: [CatalogHeader 32 B][entry][entry]...; no index on disk (index built in memory by scanning: buildIndex). Scan ends at first entry with length<=0 (wrapDescriptorAtOffset returns -1).
- CatalogHeader (SBE msg id 20, blockLength 32): version int32 @0 = SemanticVersion compose(3,1,0)=0x030100; length int32 @4 = 32; nextRecordingId int64 @8; alignment int32 @16; reserved int8 @31. New catalog: alignment = CACHE_LINE_LENGTH = 64 (Catalog.java:219-226). If alignment field is 0 (pre-1.x legacy) alignment=DEFAULT_ALIGNMENT 1024 and first entry at 1024 (Catalog.java:305-316). Catalog major must equal ArchiveMarkFile.MAJOR_VERSION(3) else "incompatible catalog file version".
- Entry = RecordingDescriptorHeader (id 21, blockLength 32) at entry offset: length int32 @0 (= entryLength - 32, includes alignment padding); state int32 @4 (0 INVALID, 1 VALID); checksum int32 @8 (checksum of descriptor bytes if `aeron.archive.record.checksum`-style Checksum supplied to Catalog else 0); reserved int8 @31. Descriptor starts at entry+32.
- RecordingDescriptor (id 22) fixed block 80 bytes, offsets from descriptor start: controlSessionId int64 @0, correlationId @8, recordingId @16, startTimestamp @24 (epoch ms), stopTimestamp @32 (-1=NULL_TIMESTAMP), startPosition @40, stopPosition @48 (-1 = NULL_POSITION active), initialTermId int32 @56, segmentFileLength @60, termBufferLength @64, mtuLength @68, sessionId @72, streamId @76; then var-data each uint32 length + ASCII: strippedChannel (@80), originalChannel, sourceIdentity.
- Entry length = align(32 + 7*8 + 6*4 + 3*4 + len(stripped)+len(original)+len(source), alignment) (Catalog.recordingDescriptorFrameLength, :1008-1016). Typical channel sizes => 128 bytes with 64 alignment for short strings.
- Mutation primitives: startPosition/stopPosition/stopTimestamp written in place with ordered/volatile puts (Catalog.java:750-780); invalidate sets state=INVALID (recordingId removed from in-memory index); forceWrites per `aeron.archive.catalog.file.sync.level` (0/1/2).
- Startup repair (refreshCatalog(fixOnRefresh=true), only for the writable Archive-open ctor): for each VALID entry with stopPosition==-1: list "<id>-*.rec" files, choose highest position in name; none -> stopPosition=startPosition; else computeStopPosition scans fragments of that file (starting at startTermOffset if the file is the first one) from offset until frameLength<=0 or min(segmentLength,file size), using 1 MiB chunks; a last fragment straddling a 4096-byte page boundary is validated with the checksum (if configured) else the archive fails with "Found potentially incomplete last fragment ... Run `ArchiveTool verify`"; stopTimestamp=epochClock.time(). (Catalog.java:1056-1110, 1224-1320). Tools: ArchiveTool, CatalogTool (verify, checksum, migrate, describe, dump...) exist in P/java/io/aeron/archive/. Migrations ArchiveMigration_0_1/1_2/2_3 handle old versions.
### Enums (codecs.xml, int32 encoding)
ControlResponseCode: OK 0, ERROR 1, RECORDING_UNKNOWN 2, SUBSCRIPTION_UNKNOWN 3.
SourceLocation: LOCAL 0, REMOTE 1. BooleanType: FALSE 0, TRUE 1.
RecordingSignal: START 0, STOP 1, EXTEND 2, REPLICATE 3, MERGE 4, SYNC 5, DELETE 6, REPLICATE_END 7.
RecordingState: INVALID 0, VALID 1 (+DELETED 2 @1.47).
version_t int32 optional nullValue 0 min 2 max 16777215 (semantic version compose).
ArchiveException error codes (ControlResponse.relevantId when code=ERROR): GENERIC 0, ACTIVE_LISTING 1, ACTIVE_RECORDING 2, ACTIVE_SUBSCRIPTION 3, UNKNOWN_SUBSCRIPTION 4, UNKNOWN_RECORDING 5, UNKNOWN_REPLAY 6, MAX_REPLAYS 7, MAX_RECORDINGS 8, INVALID_EXTENSION 9, AUTHENTICATION_REJECTED 10, STORAGE_SPACE 11, UNKNOWN_REPLICATION 12, UNAUTHORISED_ACTION 13, REPLICATION_CONNECTION_FAILURE 14 (client/ArchiveException.java:29-99). For RECORDING_UNKNOWN relevantId = recordingId. For OK responses relevantId carries the result (e.g. subscriptionId for StartRecording, replaySessionId for Replay, position for position queries, count for attach/migrate).
NULL_VALUE -1: NULL_POSITION, NULL_TIMESTAMP, NULL_LENGTH.
### Mark file `archive-mark.dat` (+ `archive-mark.lnk` when `aeron.archive.mark.file.dir` used)
Total = 8192 (HEADER_LENGTH) + errorBufferLength (default 1 MiB, `aeron.archive.error.buffer.length`). Error log = DistinctErrorLog at byte 8192 (header.headerLength=8192, errorBufferLength). On restart existing errors are saved to a text file and zeroed; pid rewritten.
MarkFileHeader (aeron-archive-mark-codecs.xml, schema id 100 v1, template 200, blockLength 128, little-endian): version int32 @0 (written LAST by signalReady() = 3.1.0 =0x030100; readers wait for non-zero); activityTimestamp int64 @8 (ms, ordered put every 1000 ms by ArchiveConductor); startTimestamp @16; pid @24; controlStreamId int32 @32; localControlStreamId @36; eventsStreamId @40; headerLength int32 @44 (=8192); errorBufferLength int32 @48; [@master/v2: archiveId int64 @56 optional null=-1]; remaining bytes to 128 reserved; then var-data at offset 128: controlChannel, localControlChannel, eventsChannel, aeronDirectory (each uint32 length + ASCII; empty/null written as length 0). Sum must fit in 8192 else ArchiveException.
Liveness: new Archive on existing file: if activityTimestamp within LIVENESS_TIMEOUT_MS (10 s) of now => startup fails (agrona MarkFile with timeoutMs); version major must equal 3. Capacity mismatch -> ArchiveException.
### Configuration properties (system property, default) - Archive.Configuration unless noted
aeron.archive.dir = "aeron-archive"; aeron.archive.mark.file.dir = (unset, uses archive dir); aeron.archive.segment.file.length = 134217728 (128 MiB); aeron.archive.file.io.max.length = 1048576 (power of 2, >= 64K); aeron.archive.low.storage.space.threshold = 128 MiB (new recordings rejected below -> STORAGE_SPACE); aeron.archive.file.sync.level = 0; aeron.archive.catalog.file.sync.level = 0; aeron.archive.threading.mode = DEDICATED; aeron.archive.idle.strategy = org.agrona.concurrent.BackoffIdleStrategy; aeron.archive.recorder.idle.strategy / replayer.idle.strategy = (unset -> use conductor strategy); aeron.archive.max.concurrent.recordings = 20; aeron.archive.max.concurrent.replays = 20; aeron.archive.catalog.capacity = 1 MiB; aeron.archive.max.catalog.entries = 8192 (deprecated); aeron.archive.connect.timeout = 5s (duration); aeron.archive.replay.linger.timeout = driver publicationLingerTimeout (default 5 s); aeron.archive.conductor.cycle.threshold / recorder.cycle.threshold / replayer.cycle.threshold = 1000 ms; aeron.archive.dir.delete.on.start = false; aeron.archive.replication.channel = (null default; required when the server Archive context concludes); aeron.archive.authenticator.supplier = io.aeron.security.DefaultAuthenticatorSupplier; aeron.archive.authorisation.service.supplier = allow-all; aeron.archive.error.buffer.length = 1 MiB; aeron.archive.record.checksum / aeron.archive.replay.checksum = (unset; FQCN of io.aeron.archive.checksum.Checksum, built-ins Crc32, Crc32c); aeron.archive.id = configured archive ID, with the Archive’s Aeron client ID as the fallback; aeron.archive.control.channel.enabled = true.
AeronArchive.Configuration (shared client/server): aeron.archive.message.timeout = 10 s; aeron.archive.control.channel = (null); aeron.archive.control.stream.id = 10; aeron.archive.local.control.channel = aeron:ipc; aeron.archive.local.control.stream.id = 10; aeron.archive.control.response.channel = (null); aeron.archive.control.response.stream.id = 20; aeron.archive.recording.events.channel = "aeron:udp?control-mode=dynamic|control=localhost:8030"; aeron.archive.recording.events.stream.id = 30; aeron.archive.recording.events.enabled = false; aeron.archive.control.term.buffer.sparse = true; aeron.archive.control.term.buffer.length = 64 KiB; aeron.archive.control.mtu.length = driver mtu (1408).
Driver-side relevant: aeron.spies.simulate.connection (record with no subscribers; wiki Aeron-Archive.md).
Note: ReplayRequest.fileIoMaxLength (v7) per-session buffer; must be >= recording mtuLength else error.
### Archive control protocol

The [Archive chapter](03-archive.md#8-archive-control-messages-and-operations) contains the versioned wire layouts and control session lifecycle.

### ReplayMerge (client/ReplayMerge.java, same @1.44/1.47/master)
Constants: LIVE_ADD_MAX_WINDOW=32 MiB; REPLAY_REMOVE_THRESHOLD=0; MERGE_PROGRESS_TIMEOUT default 5 s (ctor arg overridable); only UDP; subscription must be multi-destination (control-mode=manual), not thread safe, do not share the AeronArchive client.
State machine (doWork; each non-terminal state calls checkProgress -> TimeoutException "ReplayMerge no progress: state=X" if now > timeOfLastProgress + timeout; any exception -> FAILED):
1 RESOLVE_REPLAY_PORT: wait subscription.resolvedEndpoint() (replay dest uses wildcard port) -> replace in replayChannelUri -> GET_RECORDING_POSITION.
2 GET_RECORDING_POSITION: send RecordingPositionRequest; response relevantId = nextTargetPosition; if NULL_POSITION send StopPositionRequest instead; when a position obtained -> REPLAY.
3 REPLAY: send ReplayRequest(recordingId, startPosition, length=Long.MAX_VALUE, replayChannel, streamId); response relevantId = replaySessionId, isReplayActive=true -> CATCHUP.
4 CATCHUP: wait image for (int)replaySessionId on the subscription; when image.position() >= nextTargetPosition -> ATTEMPT_LIVE_JOIN; image closed -> IllegalStateException.
5 ATTEMPT_LIVE_JOIN: query RecordingPosition again -> new nextTargetPosition (if NULL_POSITION retry). Then (a) if !isLiveAdded and nextTarget - imagePosition <= min(termBufferLength/4, 32 MiB): asyncAddDestination(liveDestination), isLiveAdded=true, back to CATCHUP; (b) else if isLiveAdded and nextTarget - imagePosition <= 0 and image.activeTransportCount() >= 2: asyncRemoveDestination(replayDestination), StopReplayRequest(replaySessionId) -> MERGED; else back to CATCHUP.
6 MERGED (terminal OK; isMerged), FAILED (terminal), CLOSED (close(): removes replay destination if not merged, stops replay if active).
Constructor takes (subscription, archive, replayChannel, replayDestination, liveDestination, recordingId, startPosition[, epochClock, mergeProgressTimeoutMs]); poll() = doWork()+image.poll.
### Counters (AeronCounters.java:145-212 @1.44): type ids ARCHIVE_RECORDING_POSITION 100 (rec-pos; key: recordingId i64 @0, sessionId i32 @8, sourceIdentityLength i32 @12, sourceIdentity ascii @16, archiveId i64 after it; label "rec-pos: <recId> <sessionId> <streamId> <strippedChannel> - archiveId=N"), ERROR_COUNT 101, CONTROL_SESSIONS 102 ("Archive Control Sessions"), MAX_CYCLE_TIME 103, CYCLE_TIME_THRESHOLD_EXCEEDED 104 (conductor/recorder/replayer variants share ids), RECORDER_MAX_WRITE_TIME 105, RECORDER_TOTAL_WRITE_BYTES 106, RECORDER_TOTAL_WRITE_TIME 107, REPLAYER_MAX_READ_TIME 108, REPLAYER_TOTAL_READ_BYTES 109, REPLAYER_TOTAL_READ_TIME 110, RECORDING_SESSION_COUNT 111 ("Archive Recording Sessions"), REPLAY_SESSION_COUNT 112 ("Archive Replay Sessions"). Labels: "archive-conductor max cycle time in ns: <THREADING_MODE>", "archive-recorder max write time in ns", etc.; all suffixed " - archiveId=N".
### Misc facts
Segment file name: Archive.segmentFileName(recordingId, position) = recordingId + "-" + position + ".rec"; deleted/detached-pending files use ".del" suffix. segmentFileBasePosition = startTermBase + floor((pos - startTermBase)/segLen)*segLen where startTermBase = startPosition - (startPosition & (termLength-1)) (client/AeronArchive.java:135-143). New recording RecordingSignal.START sent after Catalog add; max concurrent 20 recordings/replays else MAX_RECORDINGS/MAX_REPLAYS; low storage -> STORAGE_SPACE. SourceLocation LOCAL prepends "aeron-spy:" only when channel is UDP (ArchiveConductor.java:~445). StartRecording returns subscription registrationId (relevantId) and a Subscription is shared per (streamId,channel) key; duplicate -> ACTIVE_SUBSCRIPTION. Replay publication: ExclusivePublication with initialPosition(replayPosition, initialTermId, termLength), mtu from recording, ttl/eos/sparse copied from request URI, linger = request URI value or aeron.archive.replay.linger.timeout. Replay buffer = Context.replayBuffer (fileIoMaxLength, aligned direct); per-request fileIoMaxLength smaller wraps a slice, larger ignored. Truncate/purge preconditions: no replay on the recording (ACTIVE_RECORDING), stopped; truncate position 32-aligned and in [start, stop]. Migrate segments: src stopped, matching stream params, contiguous (src.stop==dst.start or src.start==dst.stop), join aligned to segment boundary; moves files, dst start/stop extended, src stop set to src start, signal DELETE.

---

## Cluster architecture (1.47.0)

### Consensus Module configuration (system property only; no env vars) @1.47.0
Context setter in brackets. Source CM line = constant. "-" = no default (null/unset).
| property | default | CM line |
|---|---|---|
| aeron.cluster.member.id | 0 | 403-409 |
| aeron.cluster.appointed.leader.id | -1 (NULL_VALUE; none; test only) | 418-425 |
| aeron.cluster.members | - (required; ConsensusModule.Context.clusterMembers must be set) | 440, 1614 |
| aeron.cluster.member.endpoints | "" (this member's 5 endpoints; used to pick this member) | 478-484 |
| aeron.cluster.consensus.endpoints | "" (backup/standby use) | 447-453 |
| aeron.cluster.ingress.channel (AeronCluster.Configuration name, read by CM) | - REQUIRED ("ingressChannel must be specified"); template w/o endpoint, endpoint taken from members | AC:1105; CM:1750 |
| aeron.cluster.ingress.stream.id | 101 | AC:1123 |
| aeron.cluster.ingress.fragment.limit | 50 | 374-380 |
| aeron.cluster.ingress.ipc.allowed | false | 386-392 |
| aeron.cluster.egress.channel (CM field egressChannel) | - (clients supply) | AC:1146 |
| aeron.cluster.log.channel | `aeron:udp?term-length=64m` (no endpoint => MDC; must not contain init-term-id/term-id/term-offset) | 459-466; 4348-4360 |
| aeron.cluster.log.stream.id | 100 | 490-496 |
| aeron.cluster.consensus.channel | `aeron:udp?term-length=64k` (master: `aeron:udp`) | 528-535 |
| aeron.cluster.consensus.stream.id | 108 | 541-547 |
| aeron.cluster.replication.channel | "" - effectively required (wiki Tutorial: "added in 1.33.0 and is a required parameter"; endpoint must be reachable, e.g. `aeron:udp?endpoint=host:0`) | 553; wiki Cluster-Tutorial.asciidoc:553-557 |
| aeron.cluster.follower.catchup.channel | `aeron:udp` (UDP_CHANNEL; endpoint = member catchup endpoint) | 559-566 |
| aeron.cluster.leader.archive.control.channel | `aeron:udp?term-length=64k` | 572-579 |
| aeron.cluster.snapshot.channel / .stream.id (shared property names with CSC) | `aeron:ipc?alias=snapshot` / CM 107 | 501-506 |
| aeron.cluster.service.count | 1 | 642-648 |
| aeron.cluster.max.sessions | 10 | 654-660 |
| aeron.cluster.session.timeout | 10 s | 666-672 |
| aeron.cluster.leader.heartbeat.timeout | 10 s | 678-684 |
| aeron.cluster.leader.heartbeat.interval | 200 ms | 690-696 |
| aeron.cluster.startup.canvass.timeout | 60 s | 703-710 |
| aeron.cluster.election.timeout | 1 s | 716-722 |
| aeron.cluster.election.status.interval | 100 ms | 728-734 |
| aeron.cluster.termination.timeout | 10 s | 775, 807-808 |
| aeron.cluster.cycle.threshold | 1 s (1000 ms) | 782-788 |
| aeron.cluster.total.snapshot.threshold | 1 s | 794-802 |
| aeron.cluster.error.buffer.length | ClusterMarkFile.ERROR_BUFFER_MIN_LENGTH | 763-769 |
| aeron.cluster.authenticator.supplier | io.aeron.security.DefaultAuthenticatorSupplier (auth off) | 739-740 |
| aeron.cluster.authorisation.service.supplier | "" -> DEFAULT_AUTHORISATION_SERVICE_SUPPLIER = allow only BackupQuery | 745-757 |
| aeron.cluster.wheel.tick.resolution | 8 ms (constant is 8 ms; the @Config annotation says 4 ms - code value wins) | 813-820 |
| aeron.cluster.ticks.per.wheel | 128 | 826-834 |
| aeron.cluster.timer.service.supplier | io.aeron.cluster.WheelTimerServiceSupplier (alt: PriorityHeapTimerServiceSupplier) | 857-876 |
| aeron.cluster.file.sync.level | 0 (0 normal, 1 data, 2 data+metadata) | 845-851 |
| aeron.cluster.replication.progress.timeout / .interval | 10 s / unset (NULL_VALUE) (since 1.41.0) | 891-909 |
| aeron.cluster.accept.standby.snapshots | false | 915-916 |
| aeron.cluster.clock | io.aeron.cluster.MillisecondClusterClock (since 1.44.0) | 925 |
| aeron.cluster.consensus.module.agent.role.name | "" -> "consensus-module-<clusterId>-<memberId>" | 882; 1707-1709 |
| aeron.cluster.consensus.module.extension | none (since 1.45.0; requires service count 0) | 932; 2000-2005 |
| aeron.cluster.id | 0 (CSC) | CSC:171-177 |
| aeron.cluster.dir | "aeron-cluster" | CSC:298-304 |
| aeron.cluster.idle.strategy | org.agrona.concurrent.BackoffIdleStrategy | CSC:530-533 |
Context-only (no property): appVersion default SemanticVersion(0,0,1) (CM:1467); useAgentInvoker false (CM:1549; own thread default). Env vars: none.

### Clustered Service container (CSC) and Cluster client (AC) @1.47.0
| property | default | line |
|---|---|---|
| aeron.cluster.id | 0 | CSC:171 |
| aeron.cluster.service.id | 0 (contiguous from 0) | CSC:183 |
| aeron.cluster.service.name | "clustered-service" | CSC:195-201 |
| aeron.cluster.service.class.name | - | CSC:208 |
| aeron.cluster.replay.channel / .stream.id | `aeron:ipc` / 103 | CSC:214-232 |
| aeron.cluster.control.channel | `aeron:ipc?term-length=128k` | CSC:238-244 |
| aeron.cluster.service.stream.id | 104 (CM->service) | CSC:250-256 |
| aeron.cluster.consensus.module.stream.id | 105 (service->CM) | CSC:262-268 |
| aeron.cluster.snapshot.channel / .stream.id | `aeron:ipc?alias=snapshot` / 106 | CSC:274-292 |
| aeron.cluster.dir / .services.dir / .mark.file.dir | "aeron-cluster" / - / - | CSC:298-317 |
| aeron.cluster.service.error.buffer.length | 1 MiB | CSC:323-329 |
| aeron.cluster.service.responder | true | CSC:335-341 |
| aeron.cluster.log.fragment.limit | 50 | CSC:347-353 |
| aeron.cluster.service.cycle.threshold | 1 s | CSC:368 |
| aeron.cluster.service.snapshot.threshold (since 1.44.0) | 1 s | CSC:385 |
| aeron.cluster.service.delegating.error.handler | "" | CSC:360 |
| aeron.cluster.standby.snapshot.enabled | false (removed from CSC in master) | CSC:537 |
Cluster client AeronCluster.Configuration:
| aeron.cluster.message.timeout | 5 s | AC:1073-1079 |
| aeron.cluster.ingress.endpoints | null (`0=host:port,1=...`, unicast only) | AC:1091-1097 |
| aeron.cluster.ingress.channel | null (required; template, or multicast) | AC:1105-1111 |
| aeron.cluster.ingress.stream.id | 101 | AC:1117-1123 |
| aeron.cluster.egress.channel | null (required; e.g. `aeron:udp?endpoint=host:0`, port 0 = ephemeral since 1.30.0). Wiki Configuration-Options.md:1734 says default `aeron:udp?endpoint=localhost:0` - NOT what code does | AC:1140-1146 |
| aeron.cluster.egress.stream.id | 102 | AC:1152-1158 |
| aeron.cluster.client.name | none (since 1.49.0, master only) | wiki :1749 |

### Members string (authoritative)
`memberId,ingress,consensus,log,catchup,archive[,archiveResponse[,egressResponse]]|next...` split on `|` then `,` (CMem:557-600). 6..8 fields else ClusterException("invalid member value"). memberId must be an integer. Trailing `|` tolerated (String.split drops the empty tail; samples emit one: BasicAuctionClusteredServiceNode.java:104-118). Javadoc order: ingress, consensus, log, catchup, archive (CMem:538; CM:431). `member.endpoints` = same without leading id, exactly 5 fields (CMem:620-635). Catchup endpoint javadoc: "recommended a port of 0 is used" (CMem:447-449).

### Official port / stream / channel table
Sample ports (not library defaults), member m: base 9000+100m: archive-control +1, ingress +2, consensus +3, log +4, catchup(transfer) +5, (+6 log control: BasicAuction only, unused). Single-node sample also uses 9000 base (SingleNodeCluster.java:62). Egress: client `aeron:udp?endpoint=localhost:0` (BasicAuctionClusterClient.java:231). Sample channels: archive control `aeron:udp?term-length=64k|endpoint=host:port` (udpChannel, :75-83); ingress `aeron:udp?term-length=64k` (:152 region); replication `aeron:udp?endpoint=host:0`.
| stream | id | default channel | property |
|---|---|---|---|
| clustered log | 100 | aeron:udp?term-length=64m (MDC) | aeron.cluster.log.stream.id |
| ingress | 101 | none | aeron.cluster.ingress.stream.id |
| egress | 102 | none | aeron.cluster.egress.stream.id |
| service log replay | 103 | aeron:ipc | aeron.cluster.replay.stream.id |
| CM->service | 104 | aeron:ipc?term-length=128k | aeron.cluster.service.stream.id |
| service->CM | 105 | same | aeron.cluster.consensus.module.stream.id |
| service snapshot | 106 | aeron:ipc?alias=snapshot | aeron.cluster.snapshot.stream.id (CSC) |
| CM snapshot | 107 | same | same property (CM) |
| consensus | 108 | aeron:udp?term-length=64k (master aeron:udp) | aeron.cluster.consensus.stream.id |
| archive control req/resp | 10 / 20 | local aeron:ipc?term-length=64k | AeronArchive.Context |

### Other verified structure
- Enums: EventCode OK0 ERROR1 REDIRECT2 AUTHENTICATION_REJECTED3 CLOSED4; CloseReason CLIENT_ACTION0 SERVICE_ACTION1 TIMEOUT2; SnapshotMark BEGIN0 SECTION1 END2; ClusterTimeUnit 0/1/2; AdminRequestType SNAPSHOT0; AdminResponseCode OK0 ERROR1 UNAUTHORISED_ACCESS2 (XML:30-70). ClusterSession.Action CLIENT,BACKUP,HEARTBEAT,STANDBY_SNAPSHOT (ClusterSession.java:44-47). ConsensusModule.State INIT0 ACTIVE1 SUSPENDED2 SNAPSHOT3 ... (CM:99-119). SNAPSHOT_TYPE_ID CM = 1 (CM:368). Protocol CM-CM 1.0.0 (CM:343-355).
- Cluster/AppendPosition/CommitPosition message layout: see C (XML:488-505; both "keep under 32-8=24 bytes").
- Single-node: no special code path except Election (not re-verified).
### Control toggle and log action
"ClusterControl.ToggleState (counter `Cluster control toggle`): INACTIVE0, NEUTRAL1, SUSPEND2, RESUME3, SNAPSHOT4, SHUTDOWN5, ABORT6, STANDBY_SNAPSHOT7; set only from NEUTRAL (compareAndSet). SBE ClusterAction (log message): SUSPEND0 RESUME1 SNAPSHOT2 + `flags` (1 = standby snapshot). SHUTDOWN = SNAPSHOT action followed by orderly stop; ABORT = stop without snapshot." (ClusterControl.java:40-155; ConsensusModuleAgent.java:2420-2470; NodeControl.java:40-60 has its own ToggleState with REPLICATE_STANDBY_SNAPSHOT.)

---

## Cluster client, files, counters, and tools (1.47.0)

### cluster-mark.dat / cluster-mark-service-N.dat (ClusterMarkFile.java, mark-codecs.xml; identical at 1.47.0 and master)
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
  Error log (DistinctErrorLog) starts at offset headerLength (8192), length errorBufferLength. Schema id 110, version 2, semanticVersion 5.4. Files written by older code (no SBE header) detected by templateId/schemaId check -> headerOffset 0.
- ClusterTool reads memberId, serviceStreamId, consensusModuleStreamId, aeronDirectory, controlChannel (ClusterMarkFile.loadControlProperties).

### node-state.dat (NodeStateFile.java; schema aeron-cluster-node-state-codecs.xml id 112 version 10; unchanged in master)
- File name `node-state.dat`, created 1 MiB (1<<20) mapped. Everything 8-byte aligned.
- Offset 0: NodeStateHeader (block 8): version int32 (= ClusterMarkFile.SEMANTIC_VERSION), padding int32. NO leading SBE message header for the file header.
- Then entries each with a 16-byte message header (blockLength u16, templateId u16, schemaId u16, version u16, frameLength int32, padding int32) then body; next entry at align(frameLength, 8).
- Entry 1 @8: CandidateTerm template 301: candidateTermId int64 @24 (volatile, 8-aligned), timestamp int64 @32, logPosition int64 @40; frameLength=16+24=40. Initial values all -1 (NULL_VALUE).
- Footer @48: nodeStateFooter template 304 (header only, frameLength 16).
- Schema also defines ClusterMembers template 303 (leadershipTermId int64, memberId int32, highMemberId int32, var ASCII clusterMembers) but NodeStateFile at 1.47.0 and master does not write it (DERIVED from absence in code).
- Update: updateCandidateTermId writes logPosition, timestamp, then candidateTermId volatile; proposeMaxCandidateTermId only raises. Sync (`force()`) when fileSyncLevel > 0.

### recording.log (RecordingLog.java 1.47.0)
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
Rules: appendTerm throws on duplicate leadershipTermId, and sets previous term's logPosition = new termBaseLogPosition (commitLogPosition). Snapshots are appended per service then CM (order DERIVED, see agent). toString prints `Entry{recordingId=..., leadershipTermId=..., termBaseLogPosition=..., logPosition=..., timestamp=..., serviceId=..., type=TERM|SNAPSHOT|STANDBY_SNAPSHOT, isValid=..., entryIndex=...[, archiveEndpoint=...]}`. Chapter's worked example matches this. Chapter's claim of only TERM|SNAPSHOT is incomplete (STANDBY_SNAPSHOT=2 exists in open-source 1.47.0, not "Premium only" in code).

### ClusterTool (cluster/ClusterTool.java 1.47.0). Usage: `ClusterTool <cluster-dir> <command> [options]`
| command | description |
|---|---|
| describe | prints all descriptors in the mark file(s) |
| pid | prints PID of cluster component |
| recovery-plan `<service count>` | prints recovery plan |
| recording-log | prints recording log |
| sort-recording-log | reorder entries to match in-memory order |
| seed-recording-log-from-snapshot | new recording log from latest valid snapshot (term base/log positions zero; old saved as recording.log.bak) |
| errors | prints Aeron and cluster component error logs |
| list-members | leader memberId, active and passive members |
| backup-query `[delay]` | get or set time of next backup query |
| invalidate-latest-snapshot | mark latest snapshot invalid so previous loads |
| snapshot | triggers snapshot on leader |
| standby-snapshot | triggers snapshot on standby nodes (listed in javadoc usage; NOT registered in COMMANDS map at 1.47.0 - check master) |
| suspend / resume | suspend / resume appending to log |
| shutdown | orderly stop with snapshot |
| abort | stop without snapshot |
| describe-latest-cm-snapshot | contents of latest valid CM snapshot |
| is-leader | exit code 0 if leader (active leader in closed election), 1 if not, -1 if no mark file |
System props: `aeron.cluster.tool.timeout` (default 0), `aeron.cluster.tool.delay`, `aeron.cluster.tool.replay.channel` (default aeron:ipc), `aeron.cluster.tool.replay.stream.id` (default 103).

### Client config (AeronCluster.Configuration 1.47.0)
| prop | default |
|---|---|
| aeron.cluster.message.timeout | 5 s (connect deadline and message timeout) |
| aeron.cluster.ingress.endpoints | null |
| aeron.cluster.ingress.channel | null |
| aeron.cluster.ingress.stream.id | 101 |
| aeron.cluster.egress.channel | null |
| aeron.cluster.egress.stream.id | 102 |
Client->CM protocol version 0.3.0. SessionConnectRequest carries correlationId, responseStreamId (egress stream), version, responseChannel (resolved), encodedCredentials. ClusterAction SUSPEND 0/RESUME 1/SNAPSHOT 2 (SBE) differ from ToggleState codes. CloseReason CLIENT_ACTION 0, SERVICE_ACTION 1, TIMEOUT 2. sendKeepAlive(): SessionKeepAlive(leadershipTermId, clusterSessionId); returns false if back-pressured; can fail during leadership change.

### Counter type ids and labels (aeron-client/.../AeronCounters.java @1.47.0; label from ConsensusModule.java:1782-1900, ClusterCounters.java)
Counter key = int32 clusterId (container counters: clusterId int32 + serviceId int32). Label = `<name> - clusterId=<n>` (+ ` serviceId=<n>`), versioned ones (errors counters) append ` version=x commit=y`.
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
(labels for 208-211, 214, 220-231, 240 not individually re-verified except 208-210 which are in ClusterBackup.java:781-793; the others are DERIVED from constant names.) Archive counters: 100 recording position (rec-pos), 101 error count, 102 control sessions, 103 max cycle time, 104 cycle threshold exceeded, 105 recorder max write time, 106 recorder total write bytes, 107 recorder total write time, 108 replayer max read time, 109 replayer total read bytes, 110 replayer total read time, 111 recording session count, 112 replay session count (113 control session in master).

### Enum ordinals (1.47.0 = master)
- ConsensusModule.State: INIT 0, ACTIVE 1, SUSPENDED 2, SNAPSHOT 3, QUITTING 4, TERMINATING 5, CLOSED 6.
- ElectionState: INIT 0, CANVASS 1, NOMINATE 2, CANDIDATE_BALLOT 3, FOLLOWER_BALLOT 4, LEADER_LOG_REPLICATION 5, LEADER_REPLAY 6, LEADER_INIT 7, LEADER_READY 8, FOLLOWER_LOG_REPLICATION 9, FOLLOWER_REPLAY 10, FOLLOWER_CATCHUP_INIT 11, FOLLOWER_CATCHUP_AWAIT 12, FOLLOWER_CATCHUP 13, FOLLOWER_LOG_INIT 14, FOLLOWER_LOG_AWAIT 15, FOLLOWER_READY 16, CLOSED 17.
- Cluster.Role: FOLLOWER 0, CANDIDATE 1, LEADER 2.
- ClusterSession.State (ordinal order): INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, REJECTED, OPEN, CLOSING, INVALID, CLOSED. ClusterSession.Action: CLIENT, BACKUP, HEARTBEAT, STANDBY_SNAPSHOT.
- ToggleState: see A1.
- SBE enums (aeron-cluster-codecs.xml): EventCode OK0 ERROR1 REDIRECT2 AUTHENTICATION_REJECTED3 CLOSED4; CloseReason CLIENT_ACTION0 SERVICE_ACTION1 TIMEOUT2; ClusterAction SUSPEND0 RESUME1 SNAPSHOT2; SnapshotMark BEGIN0 SECTION1 END2; ChangeType JOIN0 QUIT1; ClusterTimeUnit MILLIS0 MICROS1 NANOS2; AdminRequestType SNAPSHOT0; AdminResponseCode OK0 ERROR1 UNAUTHORISED_ACCESS2.
- ClusterBackup states: BACKUP_QUERY 0, SNAPSHOT_RETRIEVE 1, LIVE_LOG_RECORD 2, LIVE_LOG_REPLAY 3, UPDATE_RECORDING_LOG 4, BACKING_UP 5, RESET_BACKUP 6, CLOSED 7 (ClusterBackupAgent state enum in ClusterBackup.java).

### ClusterBackup configuration (ClusterBackup.Configuration @1.47.0)
| property | default |
|---|---|
| aeron.cluster.backup.catchup.endpoint | "" |
| aeron.cluster.backup.catchup.channel | aeron:udp?alias=backup\|cc=cubic\|so-sndbuf=512k\|so-rcvbuf=512k\|rcv-wnd=512k |
| aeron.cluster.backup.interval | 1 hour |
| aeron.cluster.backup.response.timeout | 5 s |
| aeron.cluster.backup.progress.timeout | 10 s |
| aeron.cluster.backup.cool.down.interval | 30 s |
| aeron.cluster.backup.source.type | ANY. The available values are ANY, LEADER, and FOLLOWER (ClusterBackup.SourceType). |
| cluster.backup.initial.replay.start | BEGINNING (ReplayStart) |
Backup mark file uses componentType BACKUP(3); a CM can start on a BACKUP mark file (ClusterMarkFile type check). ClusterTool `backup-query [delay]` reads/sets next query deadline stored in the backup mark file.

---

## Consensus Module and Clustered Service (1.47.0)
### ConsensusModule.State (CL/ConsensusModule.java:96-127; code must equal ordinal)
INIT 0 starting/recovering; ACTIVE 1 ingress+timers appended; SUSPENDED 2; SNAPSHOT 3; QUITTING 4; TERMINATING 5; CLOSED 6. Counter type CONSENSUS_MODULE_STATE_TYPE_ID. CM onStart sets ACTIVE after Election object created and `election.doWork` run once (ConsensusModuleAgent.java:~311).
### ClusteredService callbacks (1.47.0)
onStart(Cluster, Image snapshotImage); onSessionOpen(ClientSession, long timestamp); onSessionClose(ClientSession, long timestamp, CloseReason); onSessionMessage(ClientSession, long timestamp, DirectBuffer, int offset, int length, Header); onTimerEvent(long correlationId, long timestamp); onTakeSnapshot(ExclusivePublication); onRoleChange(Cluster.Role newRole) (called when role changes: on joinActiveLog and closeLog->FOLLOWER); onTerminate(Cluster) (called from terminate() on ServiceTerminationPosition and from onClose if still active); default onNewLeadershipTermEvent(leadershipTermId, logPosition, timestamp, termBaseLogPosition, leaderMemberId, logSessionId, TimeUnit timeUnit, appVersion); default int doBackgroundWork(long nowNs). Sending/scheduling from onStart/onTerminate/onRoleChange/doBackgroundWork throws ClusterException (checkForValidInvocation, lifecycle names).
Cluster interface: memberId, role, logPosition, aeron, context, getClientSession(long), clientSessions(), forEachClientSession, boolean closeClientSession(long), time(), timeUnit(), boolean scheduleTimer(long correlationId,long deadline), boolean cancelTimer(long), offer(DirectBuffer,int,int), offer(DirectBufferVector[]), tryClaim(int,BufferClaim), idleStrategy(). Service-originated offers use clusterSessionId = serviceId in the SessionMessageHeader (CSA.offer). ClientSession: id, responseStreamId, responseChannel, encodedPrincipal, close(), isClosing(), offer x2, tryClaim.
### CSA flow facts
- ClusteredService.onNewLeadershipTermEvent throws AgentTerminationException if app version incompatible (CSA.onNewLeadershipTermEvent).
- Snapshot load checks appVersion compatibility (AppVersionValidator) and takes timeUnit from marker.
- Snapshot take: archive.startRecording on snapshot channel/stream (default aeron:ipc?alias=snapshot, stream 106), snapshotState (START marker, ClientSession*, END marker) then service.onTakeSnapshot, await recording; then ServiceAck(logPosition, clusterTime, ackId++, relevantId=recordingId (NULL_VALUE on failure), serviceId). Snapshot happens only if flags==DEFAULT or flags & standbySnapshotFlags.
- JoinLog ack: ack(logPosition, clusterTime, id, NULL_VALUE, serviceId); termination ack same. ServiceAck fields (proxy.ack): logPosition, timestamp, ackId, relevantId, serviceId.
- Idle: Cluster.idleStrategy() returns agent itself (idle() also runs doIdleWork: tick + doBackgroundWork). CS thread idle strategy property aeron.cluster.idle.strategy (CSC.java:530).
### ClusteredServiceContainer config (defaults, CL/service/ClusteredServiceContainer.java)
aeron.cluster.id 0; aeron.cluster.service.id 0; aeron.cluster.service.name "clustered-service"; aeron.cluster.service.class.name; aeron.cluster.replay.channel aeron:ipc, replay.stream.id 103; aeron.cluster.control.channel aeron:ipc?term-length=128k; aeron.cluster.service.stream.id 104; aeron.cluster.consensus.module.stream.id 105; aeron.cluster.snapshot.channel aeron:ipc?alias=snapshot; snapshot.stream.id 106; aeron.cluster.dir "aeron-cluster"; aeron.cluster.services.dir; aeron.cluster.mark.file.dir; aeron.cluster.service.error.buffer.length 1 MiB; aeron.cluster.service.responder true; aeron.cluster.log.fragment.limit 50; aeron.cluster.service.cycle.threshold 1000 ms; aeron.cluster.service.snapshot.threshold 1000 ms (since 1.44.0); aeron.cluster.idle.strategy; aeron.cluster.standby.snapshot.enabled; aeron.cluster.service.delegating.error.handler.
### ConsensusModule config (defaults, CL/ConsensusModule.java:337-934)
ingress.fragment.limit 50; ingress.ipc.allowed false; member.id 0; appointed.leader.id -1; members; consensus.endpoints ""; log.channel aeron:udp?term-length=64m; member.endpoints ""; log.stream.id 100; snapshot channel/stream (CM default 107 vs service 106); consensus.channel aeron:udp?term-length=64k; consensus.stream.id 108; replication.channel; follower.catchup.channel aeron:udp; leader.archive.control.channel aeron:udp?term-length=64k; service.count 1; max.sessions 10; session.timeout 10 s; leader.heartbeat.timeout 10 s; leader.heartbeat.interval 200 ms; startup.canvass.timeout 60 s; election.timeout 1 s; election.status.interval 100 ms; termination.timeout 10 s; cycle.threshold 1000 ms; total snapshot duration threshold; wheel.tick.resolution 8 ms; ticks.per.wheel 128; file.sync.level 0; timer.service.supplier default WheelTimerServiceSupplier (alt PriorityHeapTimerServiceSupplier); error.buffer.length; authenticator.supplier; authorisation.service.supplier; replication.progress.timeout 10 s; replication.progress.interval; accept.standby.snapshots false; aeron.cluster.clock (default MillisecondClusterClock; also NanosecondClusterClock); consensus module extension class. Conclude check: startupCanvassTimeout / leaderHeartbeatTimeout must be >= 2.
Protocol semantic version 1.0.0 (Configuration.PROTOCOL_*). Session-limit messages: "concurrent session limit", "session failed authentication", "invalid client version".
### Slow tick details (1.47.0 ConsensusModuleAgent.slowTickWork :2276)
Leader work only when election==null; checkClusterControlToggle (SUSPEND, SNAPSHOT, STANDBY_SNAPSHOT, SHUTDOWN, ABORT, RESUME when suspended) runs regardless of ACTIVE for RESUME; pending sessions/checkSessions/hasActiveQuorum only when state==ACTIVE; TERMINATING: canTerminate -> closeAndTerminate. Follower: leader-heartbeat check only in ACTIVE|SUSPENDED and no terminationPosition. Node toggle (REPLICATE_STANDBY_SNAPSHOT) only in ACTIVE.
Closing sessions: checkSessions -> OPEN & timed out => closing(TIMEOUT), appendSessionClose, send CLOSED event, add to uncommittedClosedSessions; CLOSING sessions are retried.

### Snapshot record order

For template IDs and field layouts, see the [Cluster message reference](08-cluster-messages.md).

CM snapshot recording order (ConsensusModuleAgent.snapshotState): SnapshotMarker BEGIN(typeId 1,index 0,timeUnit,appVersion) | ConsensusModule | ClusterSession* (only OPEN or CLOSING) | Timer* (timerService.snapshot) | for each tracker: PendingMessageTracker + its pending SessionMessageHeader messages | SnapshotMarker END | (extension snapshot data if any). Service snapshot (CSA.snapshotState): BEGIN(typeId 2) | ClientSession* (all, ordered by id) | END | app data via onTakeSnapshot.
recordingLog snapshot entries: services appended with serviceId = N-1..0 then CM with serviceId -1 (SERVICE_ID = Aeron.NULL_VALUE).
### Cluster.Role: FOLLOWER 0, CANDIDATE 1, LEADER 2 (CL/service/Cluster.java:60-66; counter value = code). CM role starts FOLLOWER.
### Pending service messages
Service offers (Cluster.offer/tryClaim) are sent on the CM stream as SessionMessageHeader with clusterSessionId = serviceId (CSA.offer). CM.onServiceMessage -> tracker[serviceId].enqueueMessage: assigns `clusterSessionId = nextServiceSessionId++` (negative id space: initial logServiceSessionId = serviceSessionId(serviceId, Long.MIN_VALUE)), skips if id <= logServiceSessionId (de-dup after replays), stamps timestamp=Long.MAX_VALUE, appends to ExpandableRingBuffer (throws "pending service message buffer at capacity" if full). Leader poll(): `messageAppender` appends to Log via LogPublisher with cluster time, records the append position into the message timestamp field, ++uncommittedMessages. On commit sweepLeaderMessages removes messages with appendPosition <= commit position and sets logServiceSessionId to that message's id. Followers: onReplaySessionMessage with clusterSessionId < 0 -> sweepFollowerMessages (drops pending up to that id; serviceId from `PendingServiceMessageTracker.serviceId(id)`). The tracker reconciles pending service messages against log replay and committed progress; verify() on snapshot load checks ids are contiguous (FATAL "snapshot has incorrect pending message").
### Mark-file liveness and snapshot identifiers

ClusteredServiceContainer uses a 10 s mark-file liveness timeout. Snapshot type IDs are 1 for the Consensus Module and 2 for the service. The Consensus Module uses service ID −1.

---

## Elections (1.47.0)

### ElectionState (counter type `ConsensusModule.Configuration.ELECTION_STATE_TYPE_ID`; counter value = code = ordinal; `ElectionState.get(counter)` returns CLOSED if counter closed)
| ord | state | role set on entry | entry action (in `state()`/handlers) | work in doWork | exits |
|---|---|---|---|---|---|
| 0 | INIT | - | ctor sets counter INIT, increments election count counter | `init()`: first time: prepareForNewLeadership unless node startup; later: stopLogReplication, stopCatchup, prepareForNewLeadership, logSessionId=NULL, stopReplay, close logSubscription; `candidateTermId=max(nodeState.candidateTermId, leadershipTermId)` | -> CANVASS (multi) / -> LEADER_LOG_REPLICATION (single). Also constructor jumps straight to LEADER_LOG_REPLICATION when single-node (1.47) |
| 1 | CANVASS | FOLLOWER; `resetMembers()` (members reset, thisMember term/logPosition set from own, leaderMember=null) | - | every electionStatusInterval(100 ms) publishCanvassPosition(logLeadershipTermId, appendPosition, leadershipTermId, memberId) to others (lazily creating publications); skip candidacy if passive/not appointed; if unanimousCandidate OR (now>=deadline AND quorumCandidate) -> set nominationDeadline=now+rand*(electionTimeout/2) | NOMINATE; FOLLOWER_BALLOT (onRequestVote positive); CANVASS (onNewLeadershipTerm log term mismatch); FOLLOWER_LOG_REPLICATION / FOLLOWER_REPLAY (onNewLeadershipTerm). deadline = isExtendedCanvass ? stateEntry+startupCanvassTimeout(60 s) : lastLeaderUpdate+leaderHeartbeatTimeout(10 s) |
| 2 | NOMINATE | - | - | at nominationDeadline: `candidateTermId = nodeState.proposeMaxCandidateTermId(candidateTermId+1, logPosition, nowMs)`; `becomeCandidate` (self vote TRUE/ballotSent, others vote=null, candidateTermId NULL); else every 100 ms republish CanvassPosition | CANDIDATE_BALLOT; FOLLOWER_BALLOT (onRequestVote) |
| 3 | CANDIDATE_BALLOT | CANDIDATE | - | unanimous? -> leaderMember=this, leadershipTermId=candidateTermId -> LEADER_LOG_REPLICATION; else if now >= stateEntry+electionTimeout(1 s): quorumLeader? -> LEADER_LOG_REPLICATION : CANVASS; else send RequestVote(logLeadershipTermId, appendPosition, candidateTermId, memberId) to each member not yet ballotSent | LEADER_LOG_REPLICATION; CANVASS; FOLLOWER_BALLOT (onRequestVote positive); FOLLOWER_LOG_REPLICATION/FOLLOWER_REPLAY (onNewLeadershipTerm with leadershipTermId==candidateTermId) |
| 4 | FOLLOWER_BALLOT | - | - | `now >= stateEntry + electionTimeout` -> CANVASS | CANVASS; FOLLOWER_LOG_REPLICATION/FOLLOWER_REPLAY (onNewLeadershipTerm, leadershipTermId==candidateTermId); stays on further positive onRequestVote (state(FOLLOWER_BALLOT) is a no-op if already, so the 1 s timer is NOT restarted) |
| 5 | LEADER_LOG_REPLICATION | LEADER; `logSessionId = agent.addLogPublication(appendPosition)` | - | thisMember.logPosition=appendPosition; quorumPosition=agent.quorumPosition(); NewLeadershipTerm every 200 ms; CommitPosition if quorum advanced or 200 ms; if quorumPosition >= appendPosition -> LEADER_REPLAY | LEADER_REPLAY |
| 6 | LEADER_REPLAY | - | first cycle: if logPosition<appendPosition create LogReplay(logPosition,appendPosition) else -> LEADER_INIT; `isLeaderStartup=isNodeStartup`; `resetLogPositions(NULL_POSITION)`; thisMember term/logPosition=appendPosition | `logReplay.doWork()`; when done: stopReplay, logPosition=appendPosition -> LEADER_INIT; also NewLeadershipTerm/CommitPosition on 200 ms | LEADER_INIT |
| 7 | LEADER_INIT | - | - | `agent.joinLogAsLeader(leadershipTermId, logPosition, logSessionId, isLeaderStartup)`; `updateRecordingLog` (ensureCoherent, logLeadershipTermId=leadershipTermId); -> LEADER_READY (single cycle, blocking waits inside agent) | LEADER_READY |
| 8 | LEADER_READY | - | - | `agent.updateLeaderPosition(now, appendPosition)`; NewLeadershipTerm every 200 ms; check recorded voters’ positions, or quorum positions after the heartbeat deadline; `appendNewLeadershipTermEvent` then `electionComplete(now)` | CLOSED |
| 9 | FOLLOWER_LOG_REPLICATION | FOLLOWER | - | see FOLLOWER_LOG_REPLICATION below | CANVASS; (error) INIT |
| 10 | FOLLOWER_REPLAY | FOLLOWER | - | create LogReplay(logPosition, appendPosition) if logPosition<appendPosition; on done stopReplay, logPosition=appendPosition | FOLLOWER_CATCHUP_INIT if catchupJoinPosition!=NULL else FOLLOWER_LOG_INIT |
| 11 | FOLLOWER_CATCHUP_INIT | - | - | create logSubscription if null (MDC manual, tags, session-id=logSessionId, group=true, rejoin=false, alias=log-cm) + add catchup destination; resolve ":0" port; `sendCatchupPosition`; on success `agent.catchupInitiated(now)` -> AWAIT; else after 10 s TimeoutException | FOLLOWER_CATCHUP_AWAIT |
| 12 | FOLLOWER_CATCHUP_AWAIT | - | - | `image = logSubscription.imageBySessionId(logSessionId)`; if present: `verifyLogJoinPosition` (joinPosition must == logPosition else ClusterEvent), `tryJoinLogAsFollower(image, isLeaderStartup)` -> CATCHUP; channelStatus ERRORED -> ClusterException; 10 s -> TimeoutException | FOLLOWER_CATCHUP |
| 13 | FOLLOWER_CATCHUP | - | - | `agent.catchupPoll(catchupCommitPosition)` (see FOLLOWER_CATCHUP below); add live destination when near; exit when commit-pos >= catchupJoinPosition && >= catchupCommitPosition && catchupLogDestination==null && agent state != SNAPSHOT; sets appendPosition=logPosition=position | FOLLOWER_LOG_INIT |
| 14 | FOLLOWER_LOG_INIT | - | - | if logSubscription==null: only when `logSessionId != NULL_SESSION_ID` create subscription + live destination -> FOLLOWER_LOG_AWAIT; else (subscription exists) -> FOLLOWER_READY | FOLLOWER_LOG_AWAIT / FOLLOWER_READY |
| 15 | FOLLOWER_LOG_AWAIT | - | - | image present -> verifyLogJoinPosition, tryJoinLogAsFollower; success: appendPosition=logPosition=image.joinPosition, `updateRecordingLog` -> FOLLOWER_READY; 10 s TimeoutException ("failed to join live log (as follower)"); ERRORED channel -> ClusterException | FOLLOWER_READY |
| 16 | FOLLOWER_READY | - | - | offer AppendPosition(leadershipTermId, logPosition, memberId, FLAG_NONE=0) to leader; on success electionComplete -> CLOSED; 10 s TimeoutException ("ready follower failed to notify leader") | CLOSED |
| 17 | CLOSED | - | - | no-op | - |

### Timeouts / properties (ConsensusModule.Configuration, 1.47.0 and master identical)
| property | default | use |
|---|---|---|
| aeron.cluster.election.timeout | 1 s (:716-722) | CANDIDATE_BALLOT quorum check/timeout, FOLLOWER_BALLOT timeout, nomination delay bound (half) |
| aeron.cluster.election.status.interval | 100 ms (:728-734) | CanvassPosition publish interval (CANVASS, NOMINATE) |
| aeron.cluster.startup.canvass.timeout | 60 s (:703-710) | first CANVASS of node-startup election |
| aeron.cluster.leader.heartbeat.timeout | 10 s (:678-684) | non-startup canvass quorum-candidate wait; LEADER_READY quorum wait; replicationDeadline; CATCHUP_INIT/AWAIT, LOG_AWAIT, FOLLOWER_READY timeouts; follower/leader election triggers; catchup no-progress (catchupPoll: no append position update for >10 s while ACTIVE -> ClusterEvent) |
| aeron.cluster.leader.heartbeat.interval | 200 ms (:690-696) | NewLeadershipTerm / CommitPosition republish; follower replication AppendPosition |
| aeron.cluster.appointed.leader.id | -1 (:418-425) | only that member nominates |
| aeron.cluster.log.channel / log.stream.id | `aeron:udp?term-length=64m` / 100 (:466,496) | Log |
| aeron.cluster.replay.channel / replay.stream.id | `aeron:ipc` / 103 (service/ClusteredServiceContainer.java:214-232) | LogReplay |
| aeron.cluster.consensus.channel / stream.id | `aeron:udp?term-length=64k` / 108 (:535-547) | consensus messages |
| aeron.cluster.follower.catchup.channel | default UDP channel (:559-566) | leader's catchup Replay uses this URI with endpoint=catchupEndpoint, session-id=logPublisher.sessionId, linger=0, eos=false, replay stream = logStreamId (100) (ConsensusModuleAgent.java:1081-1088) |

### FOLLOWER_LOG_REPLICATION exact behaviour (Election.java:842-903)
1. logReplication==null: if appendPosition < replicationStopPosition create `agent.newLogReplication(leader.archiveEndpoint(), leader.archiveResponseEndpoint(), leaderRecordingId, replicationStopPosition, now)`, set `replicationDeadlineNs = now+leaderHeartbeatTimeout`; else (already there) `updateRecordingLogForReplication(...)` -> CANVASS.
2. Else poll archive events + logReplication.poll; `replicationDone = hasReplicationEnded && hasStopped`; publish AppendPosition(leadershipTermId, replicationPosition) if position advanced, or equal and 200 ms elapsed.
3. On done: if `replicationCommitPosition >= appendPosition` -> record, `appendPosition = logReplication.position()`, stopLogReplication, updateRecordingLogForReplication(replicationLeadershipTermId, replicationTermBaseLogPosition, replicationStopPosition) -> CANVASS; else if now >= replicationDeadlineNs -> TimeoutException("timeout awaiting commit position") -> INIT.
4. Deadline refreshed by CommitPosition from leader AND by NewLeadershipTerm from the leader while in this state. RecordingSignal events are fed to logReplication unless INIT.

### Message x state matrix straight from code (1.47.0)
Agent dispatch first: with `election != null` message goes to Election, else agent rules (last column).
| Message | INIT | CANVASS | NOMINATE | CAND_BALLOT | FOLL_BALLOT | LEADER_LOG_REPL | LEADER_REPLAY/INIT | LEADER_READY | FOLL_LOG_REPL | FOLL_REPLAY | FOLL_CATCHUP_* | FOLL_LOG_INIT/AWAIT/READY | no election (agent) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| CanvassPosition | ignore | record member (term,pos); clear gracefulClosedLeader if sender; leader reply if msg term < own | same | same | same | same + THROW ClusterEvent if msg term > own | record/reply only | same + THROW | record/reply | record/reply | record/reply | record/reply | LEADER: reply NewLeadershipTerm if msg term <= own (stop its catchup replay first); else ignore |
| RequestVote | ignore (also ignored if passive or self-candidate) | neg if cand<=own; neg(+node-state, +NLT if leader) if own log more recent; else positive -> FOLLOWER_BALLOT | same | same | same (stays) | first two rules apply (negative), no positive | same | same | same | same | same | same | `candidateTermId > leadershipTermId` -> enterElection |
| Vote | ignore | - | - | records (needs candidateTermId==own, candidateMemberId==self) | - | - | - | - | - | - | - | - | ignore |
| NewLeadershipTerm | ignore | processed if the log term matches; mismatched logLeadershipTermId -> CANVASS | no-op | processed if leadershipTermId==candidateTermId | processed if ==candidateTermId | refresh nothing (ignored; guard: ignored if leader==self same term) | ignored | ignored | refresh replicationDeadline if from current leader | ignored | ignored | ignored | FOLLOWER+same term+same leader: notifiedCommitPosition=max, timeOfLastLogUpdate; term > own -> enterElection; also timeOfLastLeaderUpdate if term >= own; version check -> unexpectedTermination if incompatible |
| AppendPosition | ignore | if msg term <= own: set follower term/logPosition/timeOfLastAppendPosition; trackCatchupCompletion | same | same | same | same (this is how quorum is built) | same | same | same | same | same | same | LEADER and msg term <= own: same |
| CommitPosition | ignore | (nothing) | - | - | - | - | - | THROW if msg term > own | FOLL_LOG_REPL & from leader: replicationCommitPosition=max; deadline refresh | - | FOLL_CATCHUP & same term & catchupJoinPosition set & from leader: catchupCommitPosition=max | - | FOLLOWER same term same leader -> notifiedCommitPosition; term > own -> enterElection; timeOfLastLeaderUpdate if term >= own |
| NewLeadershipTermEvent (log, replayed) | ignore | - | - | - | - | - | - | - | - | process | process (FOLLOWER_CATCHUP only) | - | agent handles live |
| CatchupPosition | agent | | | | | | | | | | | | LEADER, msg term <= own, follower has no catchup replay session: archive.startReplay(logRecordingId, msg.logPosition, Long.MAX_VALUE, followerCatchupChannel+endpoint/session-id/linger=0/eos=false, logStreamId); stores sessionId+correlationId (ConsensusModuleAgent.java:1072-1092). Note: runs also DURING election because the agent handler is unconditional |
| StopCatchup | agent | | | | | | | | | | | | if msg term == agent leadershipTermId and followerMemberId==self: async remove catchupLogDestination (:1094-1105) |
| TerminationPosition / TerminationAck | agent only; TerminationPosition: FOLLOWER & same term sets terminationPosition and (blocks heartbeat election trigger); TerminationAck: LEADER, same term, logPosition>=terminationPosition (:1107-1135) | | | | | | | | | | | | |
| RecordingSignalEvent | ignored in INIT | passed to logReplication if non-null | | | | | | | log replication progress | | | | STOP for logRecordingId while ACTIVE & no election -> enterElection("log recording stopped", eos flag) |

### FOLLOWER_CATCHUP details
- `catchupPoll(limit)` (only when agent state ACTIVE/SUSPENDED): poll logAdapter up to min(appendPosition counter, limit); if 0 fragments and image closed -> ClusterEvent("unexpected image close during catchup"); `updateFollowerPosition(leader publication, now, leadershipTermId, appendPosition, APPEND_POSITION_FLAG_CATCHUP=1)`; `commitPosition.proposeMaxOrdered(logAdapter.position())`; no append-position progress for 10 s while ACTIVE -> ClusterEvent("no catchup progress ...") -> INIT (ConsensusModuleAgent.java:1893-1926).
- Near test: image.position() >= position - min(termBufferLength>>2, 32*1024*1024); `position = max(catchupJoinPosition, catchupCommitPosition)` (ConsensusModuleAgent.java:1928-1940, ReplayMerge.java:49). Live destination added only if `liveLogDestination()==null`.
- Leader `trackCatchupCompletion`: if follower has catchupReplaySessionId OR msg flags & CATCHUP, and follower.logPosition >= logPublisher.position(): stop archive replay (if correlation id set, retries until offer succeeds) then StopCatchup (retry until offered) (:1863-1885). `APPEND_POSITION_FLAG_NONE=0, _CATCHUP=1` (:73-74).

### electionComplete (ConsensusModuleAgent.java:1826-1861)
leadershipTermId=election.leadershipTermId; LEADER: timeOfLastLogUpdate=now-heartbeatInterval, timerService time, `ClusterControl.ToggleState.activate(controlToggle)` (=NEUTRAL(1); INACTIVE=0), `prepareSessionsForNewTerm(election.isLeaderStartup())`; FOLLOWER: reset log/append-position timers, localLogChannel=null; BOTH: nodeControlToggle activate, new RecoveryPlan, notifiedCommitPosition=commitPosition counter=election.logPosition, `updateMemberDetails(election.leader())`, `connectIngress()`, extension callback, `election = null`.

### joinLog (JoinLog template 40: logPosition, maxLogPosition, memberId, logSessionId, logStreamId, isStartup(BooleanType), role int32, logChannel varAscii)
- Leader (`joinLogAsLeader`): channel = (ipc|`aeron:udp`) + `?tags=<logPublicationChannelTag>|session-id=<logSessionId>|alias=log`; StartRecording SourceLocation.LOCAL; wait rec-pos counter; localLogChannel = `aeron-spy:`+channel unless IPC; JoinLog(logPosition, Long.MAX_VALUE, memberId, sessionId, logStreamId, isStartup, LEADER, localLogChannel); blocks until ServiceAck (ConsensusModuleAgent.java:1651-1674).
- Follower (`tryJoinLogAsFollower`): if logSubscriptionId==NULL start recording of the subscription channel REMOTE; wait rec-pos counter; give image to logAdapter; JoinLog(image.joinPosition, Long.MAX_VALUE, ..., FOLLOWER, subscription channel) and block for ServiceAck (:1696-1757).

### Quorum math (ClusterMember.java)
quorumThreshold(n) = (n>>1)+1 (3->2, 4->3, 5->3); quorumPosition = the (threshold)-th highest member logPosition; hasQuorumAtPosition(1.47) counts members with `leadershipTermId == term && logPosition >= position` >= threshold. appendPosition = what is written/recorded in local Archive recording (rec-pos counter); committed = quorumPosition (position reached by a majority), published as CommitPosition; commit-pos counter gates the service.

### handleError / error flow
`handleError(now, ex)`: `ctx.countedErrorHandler().onError(ex)` (increments errors counter), `logPosition = commitPositionCounter`, state(INIT) (1.47 rethrows AgentTerminationException/InterruptedException). ClusterEvent/TimeoutException(WARN) are the normal "abort election and restart" signals. Called from agent duty-cycle catch (ConsensusModuleAgent.java:2010-2013 region, and wherever election.doWork throws).

---

## Cluster schemas (1.47.0)

See the [Cluster message reference](08-cluster-messages.md) for schema 111 v12 templates and layouts.

### Other schemas
- Mark file (id 110, version 2): MarkFileHeader template 200, blockLength attribute **128**; fields version i32, componentType (ClusterComponentType UNKNOWN0 CONSENSUS_MODULE1 CONTAINER2 BACKUP3 STANDBY4 sV1), activityTimestamp i64, startTimestamp i64, pid i64, candidateTermId i64, archiveStreamId, serviceStreamId, consensusModuleStreamId, ingressStreamId, memberId, serviceId, headerLength, errorBufferLength, clusterId (i32); var ascii: aeronDirectory, controlChannel, ingressChannel, serviceName, authenticator, servicesClusterDir (sV1). (mark-codecs.xml:1-61, unchanged in master.)
- Node state (id 112, version 10): header composite has extra `frameLength` int32 and `padding` int32 (16-byte header). Messages: nodeStateHeader 300 {version i32, padding i32}, candidateTerm 301 {candidateTermId i64, timestamp i64, logPosition i64}, ClusterMembers 303 {leadershipTermId i64, memberId i32, highMemberId i32, vA clusterMembers}, nodeStateFooter 304 (empty). (node-state-codecs.xml:1-53, unchanged in master.)

### Streams / who sends (supplement)
Ingress 101: client -> member ingress endpoint (`aeron.cluster.ingress.channel`, `aeron.cluster.ingress.stream.id`). Egress 102: CM and leader service -> client channel from SessionConnectRequest.responseChannel/responseStreamId (property `aeron.cluster.egress.stream.id`). Log 100 (`aeron.cluster.log.stream.id`, default channel `aeron:udp?term-length=64m`). Replay 103. Service 104 and CM 105 on `aeron:ipc?term-length=128k`. Snapshot 107 (`aeron:ipc?alias=snapshot`). Consensus 108 (`aeron.cluster.consensus.stream.id`, `aeron:udp?term-length=64k`).

---

## Worked trace reference (1.47.0)

### RecordingLog recovery plan
`RecoveryPlan{lastLeadershipTermId, lastTermBaseLogPosition, appendedLogPosition, committedLogPosition, snapshots=[...], log=Log{...}}` built by `RecordingLog.createRecoveryPlan(archive, serviceCount, replicatedRecordingId)` (`RecordingLog.java:1076`):
- snapshots: latest valid CM snapshot (+ one per service); if present, lastLeadershipTermId/lastTermBaseLogPosition/appended/committed start from it (`logPosition` of snapshot).
- log: the LAST valid TERM entry that has a recordingId; fields from the entry (recordingId, leadershipTermId, termBaseLogPosition, `logPosition` = the entry's committed logPosition or -1 if still open/uncommitted) and from the Archive recording extent (startPosition, stopPosition, initialTermId, termBufferLength, mtuLength, sessionId). If a snapshot exists, `startPosition` = snapshot.logPosition (replay starts there), else recording start (`:1905`).
- If a log exists: lastLeadershipTermId = log.leadershipTermId; lastTermBaseLogPosition = log.termBaseLogPosition; **appendedLogPosition = log.stopPosition** (-1 when the recording is still being written); **committedLogPosition = log.logPosition if != -1, else the snapshot's logPosition, else 0**.
- Only the LAST term is in the plan; earlier terms are discovered by replaying the recording (NewLeadershipTermEvents in the log). Replay length = appended end (`ReplayRequest position=startPosition length=appended-start`).
- RecordingLog TERM entries: `appendTerm(recordingId, leadershipTermId, termBaseLogPosition, timestamp)` automatically commits the previous term at `termBaseLogPosition` (`:1183-1187`); `commitLogPosition(termId, pos)` is also called at termination (leader after all followers ack/timeout; follower on `terminateOnServiceAck`), and on truncation.
- The worked trace shows two members with the same append position and different persisted term commit markers. The marker records local RecordingLog state. See the [trace analysis](09-cluster-deep-dive-trace.md) for the shutdown sequence.

### Election mechanics in the worked trace (`Election.java` at 1.47.0)
| item | value | line |
|---|---|---|
| CANVASS publish interval | `electionStatusInterval` 100 ms (`aeron.cluster.election.status.interval`) | ConsensusModule.java:734 |
| NOMINATE entry condition | unanimous candidate OR (deadline && quorum candidate); passive member or `appointedLeaderId` != self never nominates | 648-678 |
| NOMINATE delay | `random * electionTimeout/2` (<= 500 ms) | 670 |
| NOMINATE exit | at deadline: candidateTermId = proposeMax(candidateTermId+1) persisted in node-state.dat; `becomeCandidate`; CANDIDATE_BALLOT | 680-690 |
| CANDIDATE_BALLOT | RequestVote to each member until sent; unanimous -> LEADER_LOG_REPLICATION at once; after electionTimeout (1 s) quorum -> leader, else CANVASS | 702-735 |
| FOLLOWER_BALLOT | back to CANVASS if no NewLeadershipTerm within electionTimeout (1 s) | 742-752 |
| LEADER_LOG_REPLICATION | publishes NewLeadershipTerm and CommitPosition (interval), -> LEADER_REPLAY when quorumPosition >= appendPosition | 754-770 |
| LEADER_REPLAY | if logPosition < appendPosition start local log replay; sets isLeaderStartup=isNodeStartup | 772-800 |
| single-node cluster | skips CANVASS: INIT -> LEADER_LOG_REPLICATION directly, candidateTermId = max(leadershipTermId+1, persisted+1) | 125-134, 637 |
| onCanvassPosition | ignored in INIT; leader replies with NewLeadershipTerm only if canvasser's logLeadershipTermId < leader's leadershipTermId | 280-316 |
| onNewLeadershipTerm accepted | in CANVASS, or FOLLOWER_BALLOT/CANDIDATE_BALLOT when leadershipTermId == candidateTermId; picks FOLLOWER_LOG_REPLICATION (follower behind termBase of a *missing* term; one term per CANVASS->REPLICATION cycle as seen in part 6 of the worked trace), FOLLOWER_REPLAY, or FOLLOWER_CATCHUP_INIT paths; truncates log if `nextTermBaseLogPosition < appendPosition` | 397-500 |

### Wire templates in the trace

In the trace’s BoundedLogAdapter messages, IDs 24, 21, 22, and 1 identify NewLeadershipTermEvent, SessionOpenEvent, SessionCloseEvent, and SessionMessageHeader. See the [Cluster message reference](08-cluster-messages.md) for field layouts.

### Termination (ABORT vs SHUTDOWN) mechanics
`checkClusterControlToggle` (leader only): SHUTDOWN appends a ClusterAction SNAPSHOT, state SNAPSHOT, terminationPosition = log position, then terminates after the snapshot ack; ABORT: no snapshot, `ClusterTermination.terminationPosition` publishes TerminationPosition(leadershipTermId, position) to all members, ServiceTerminationPosition to own service, state TERMINATING (`ConsensusModuleAgent.java:2460-2498`). Follower: on `onTerminationPosition` records `terminationPosition`; once its log adapter reaches it, TERMINATING + ServiceTerminationPosition; after service ack -> TerminationAck(leadershipTermId, logPosition, memberId) to leader, commitLogPosition, close (`:1107-1117, 2376-2388, 3478-3492`). Leader terminates when all non-leader members acked or `terminationTimeout` (10 s, `ConsensusModule.java:808`) elapsed. Trace used `ClusterTool abort` equivalent.

### Replication / catch-up facts
- Missing history is fetched one *term* at a time via Archive replication: `ReplicateRequest2(srcRecordingId, dstRecordingId, stopPosition=nextTermBaseLogPosition, srcControlChannel=leader archive, replicationChannel `aeron:udp?endpoint=host:0`)`; the follower's Archive runs a ReplicationSession against the leader's Archive (Auth, ArchiveId, ListRecording, ReplayRequest position=from,length=stop-from with replayStreamId=100 UDP). States FOLLOWER_LOG_REPLICATION -> CANVASS loop, one per missing term, each finished at the next CommitPosition tick. `Election.java:397-500`, `ConsensusModuleAgent.newLogReplication :3097`.
- Then FOLLOWER_REPLAY (local replay 0..appended) -> FOLLOWER_CATCHUP_INIT (sends CatchupPosition with its catchupEndpoint = member catchup port) -> FOLLOWER_CATCHUP_AWAIT (leader starts replay to that endpoint, follower ExtendRecording REMOTE + JoinLog) -> FOLLOWER_CATCHUP (AppendPosition flags=1 when caught up) -> leader StopReplay + StopCatchup -> FOLLOWER_LOG_INIT/READY.

### Archive version constants used by cluster
`AeronArchive` protocol 1.11.0 -> semantic int 68352 (0x010B00). ReplayRequest carries `fileIoMaxLength`, `replayToken` (in trace payloads, -1), `replayChannel`.

### Defaults confirmed (`ConsensusModule.Configuration`)
leader heartbeat timeout 10 s :684; heartbeat interval 200 ms :696; startup canvass 60 s :710; election timeout 1 s :722; election status interval 100 ms :734; session timeout 10 s :672; max concurrent sessions 10 :660; termination timeout 10 s :808; CM slow tick 10 ms (`ConsensusModuleAgent.java:72`); service mark-file update 1 s, liveness 10 s (`ClusteredServiceContainer.java:160,165`). Streams: log 100, snapshot 107, consensus 108.

### SnapshotMarker typeId
CM snapshot typeId = 1 (`ConsensusModule.java:368 SNAPSHOT_TYPE_ID`), index 0 for CM (`ConsensusModuleAgent.java:3394,3425`).
