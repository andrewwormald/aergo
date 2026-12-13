# Chapter 10 - OFFICIAL VERIFICATION ERRATA (overrides chapters 00-09 and SKILL.md CORE rows)

Every claim in chapters 00-09 (distilled from the UNOFFICIAL site theaeronfiles.com) was re-checked against OFFICIAL sources: the Aeron source code at tags 1.44.0 (~late-2023, Transport/Archive) and 1.47.0 (Cluster), master 1.55.0-SNAPSHOT (Dec 2026), and the official wiki (github.com/aeron-io/aeron/wiki), plus the official SBE XML schemas. Where official code and wiki disagree, CODE at the relevant tag wins.

HOW TO USE: if a chapter statement conflicts with this errata, THIS FILE WINS. Each report below has: Summary, A (wrong/misleading claims with evidence), B (stale-in-master = true at the tag, changed since), C (UNVERIFIED/DERIVED/OUTSIDE-SOURCE items now resolved), E (what was verified correct), F (still unverifiable), and sometimes G. The authoritative new content (layouts, tables, defaults) is in chapter 11 (supplements) and chapter 12 (config & defaults).
Caveats: reports were written by separate agents; a few contain leftover self-correction prose - the LATER statement in a report supersedes an earlier one. Items an agent marked unverified remain unverified. Evidence cites path:line at a tag in the aeron-io/aeron repo.


---

# Verification report: Chapter 01 - Transport memory/files (tag 1.44.0)
# Verification report: chapter 01 (Transport: memory, log buffers, cnc.dat)

Primary tag: 1.44.0 (/home/user/aeron-io/aeron-1.44.0). Master = /home/user/aeron-io/aeron. Code wins over wiki.
Not covered (ran out of time / interrupted by rate limit): section 10 source-navigation call chains, section 2-4 concepts (all conceptual, not byte-checkable), the Wiki Transport-Protocol-Specification cross-check, and exact Java Agrona sources (Agrona is not local; I used the Aeron C and C++ ports of the same structs, which are byte-identical by design). `CncFileDescriptor` offsets of sections after the header (lines 200+) were not read; the contiguous-section claim is plausible but unverified by me.

## Summary
Verified-correct: about 60 facts. Wrong/misleading: 6. Stale-in-master: 4. Resolved UNVERIFIED/DERIVED items: 9. Shortfalls: 10 supplements in D.

Top findings
1. Counters: the site's "32768 counters x 128 B in 1 MB" is wrong. Value record = 128 B, metadata record = 512 B, 1 MiB / 128 = 8192 counters max by default (4 MiB metadata / 512 = 8192). The chapter's arithmetic is right. "128 bits" in the page is also wrong (128 bytes).
2. Cache line length used for ALL padding in Aeron/Agrona is 64 B, with "padding" blocks of 2 cache lines = 128 B. The chapter's metadata offsets (0x80, 0x100, 0x140) are correct, but the explanation "padding to cache line" should say 2x64.
3. Ring buffer trailer is 768 B = 12 x 64 and sits AFTER the data (capacity first); broadcast trailer is 128 B after data. The chapter never gives the internal layout (see D).
4. Flag bits: B=0x80, E=0x40, S/EOS=0x20 now CONFIRMED in code (the chapter marked S OUTSIDE-SOURCE). Master adds REVOKED=0x10. Type values: PAD=0, DATA=1, NAK=2, SM=3, ERR=4, SETUP=5, RTTM=6, RES=7, ATS_*=8..0xA, RSP_SETUP=0x0B. Chapter only had PAD=0/DATA=1.
5. Max message length = min(termLength/8, 16 MiB) CONFIRMED (FrameDescriptor.java:57,120-123). Valid term lengths 2^16..2^30 = 15 values CONFIRMED, but the DRIVER DEFAULT term lengths (16 MiB network, 64 MiB IPC), sparse default (false), page size default 4 KiB, MTU validation (>32, <=65504, multiple of 32) are missing from the chapter.

## A. WRONG or MISLEADING claims
| id | location | skill says | official truth | evidence | replacement |
|---|---|---|---|---|---|
| A1 | 7.5 "Page says ... 32768 counters" / SKILL.md KNOWN SOURCE ISSUES | 1 MB holds 32768 counters of 128 B (site); chapter flags it and says 8192 DERIVED | 8192 is authoritative (not just derived). Value record 128 B, metadata record 512 B | cpp CountersReader.h:249-262 (COUNTER_LENGTH=sizeof(CounterValueDefn)=128, METADATA_LENGTH=512); aeron-driver Configuration.java:2018-2020 `countersMetadataBufferLength = values * (METADATA_LENGTH/COUNTER_LENGTH)` =4x; Configuration.java:178 default 1 MiB | "Default 1 MiB values buffer / 128 B = 8192 counters; metadata buffer = 4 x values = 4 MiB (512 B/record). The site's 32768 and '128 bits' are errors." Remove (OUTSIDE-SOURCE) tag: it is confirmed. |
| A2 | 8.3 / 8.4 | "Active term buffer index = ActiveTermCount % 3" | Correct, but note TermId-based variant exists: `indexByTerm = (activeTermId - initialTermId) % 3`; `indexByPosition = (position >>> bitsToShift) % 3` | LogBufferDescriptor.java:518-544 | add the formulas (see D) |
| A3 | 8.10 "A Concurrent Publication reserves space by a CAS ... (page says CAS)" | Page says CAS; chapter notes Java uses getAndAdd | Not CAS: ConcurrentPublication uses atomic fetch-and-add (`getAndAddLong`) on the raw tail; ExclusivePublication uses plain/ordered ops. CAS is used only for rotation (`casRawTail`, `casActiveTermCount`) | ConcurrentPublication.java:359,397,466,509; LogBufferDescriptor.rotateLog:665-687 | "Concurrent: atomic getAndAdd of aligned length to the active tail; Exclusive: non-atomic. Term rotation uses CAS." Faq 12 needs the same fix. |
| A4 | 8.8 table "Flags ... S would be 0x20, OUTSIDE-SOURCE; PAD = 0 OUTSIDE-SOURCE" | tagged outside source | CONFIRMED but incomplete: see D1 flags table | DataHeaderFlyweight.java:43-63; HeaderFlyweight.java:45-105 | drop OUTSIDE-SOURCE tags |
| A5 | 8.7 "IPC MTU can be larger" | OK as stated, but the wiki says IPC MTU "cannot be greater than a network MTU" if recorded and replayed remotely; code default is the same 1408 (`ipcMtuLength` default = MTU_LENGTH_DEFAULT) | Configuration.java:1298; wiki Configuration-Options.md:1032 | note wiki/code wording difference |
| A6 | 6.2 "last heartbeat within 10 seconds -> exit" | OK (`aeron.driver.timeout` default 10 s, CommonContext.java:101-117). But heartbeat is written by the Driver Conductor in `heartbeatAndCheckTimers`, i.e. every timer interval (`aeron.timer.interval` default 1 s) | DriverConductor.java:1404-1407; Configuration.java:491 | Clarify: "once per timer interval (default 1 s)" and name the property `aeron.driver.timeout` |

Minor: chapter 8.1 says "Image log buffer ... one or two small differences in metadata": consistent with code (EOS, isConnected, activeTransportCount written by PublicationImage). OK.

## B. STALE-IN-MASTER
| id | topic | at 1.44.0 | master | evidence |
|---|---|---|---|---|
| B1 | DATA flags | B 0x80, E 0x40, S/EOS 0x20 | adds REVOKED_FLAG 0x10 (`BEGIN_END_EOS_AND_REVOKED_FLAGS`) | master DataHeaderFlyweight.java:68-73; aeron_udp_protocol.h:193 |
| B2 | Setup frame | flags: 0x80 SEND_RESPONSE_SETUP only | adds GROUP_FLAG 0x40 (exists already in 1.47.0 SetupFlyweight.java:45) | master SetupFlyweight.java:49 |
| B3 | ERR frame (type 4) | type reserved in HeaderFlyweight; NO ErrorFlyweight in Java client at 1.44.0 (protocol dir lacks it) | ErrorFlyweight present at 1.47.0 and master (layout in D1) | ls aeron-1.44.0/.../protocol vs aeron-1.47.0; master ErrorFlyweight.java:25-111 |
| B4 | HDR types | 1.44.0 C header also defines UNCONNECTED_STREAM=0x0C and swaps ATS_SETUP(0x09)/ATS_SM(0x0A) vs Java (ATS_SM 0x09, ATS_SETUP 0x0A); master C drops UNCONNECTED_STREAM | aeron_udp_protocol.h @1.44.0 lines ~160-175 vs Java HeaderFlyweight:85-95 (inconsistent between C and Java in 1.44.0; master consistent with Java) |

## C. Resolved UNVERIFIED / DERIVED / OUTSIDE-SOURCE items
| claim | verdict | evidence |
|---|---|---|
| Frame header offsets 0,4,5,6,8,12,16,20,24 (DERIVED) | CONFIRMED | HeaderFlyweight.java:120-135; DataHeaderFlyweight.java:83-103 |
| Tail init: Term0 = InitialTermId, Term1 = I-2, Term2 = I-1 (DERIVED) | CONFIRMED. General rule: tail[i] termId = initialTermId + i - 3 (i>=1), all offsets 0. With a requested position, active tail = packTail(termId, termOffset) and others `(termId+i)-3`, activeTermCount=termId-initialTermId | DriverConductor.java:1695-1725 |
| Metadata offsets (DERIVED from hexdump) | CONFIRMED exactly | LogBufferDescriptor.java:196-225 (offsets in D1). Field widths: activeTermCount int32 @24; isConnected int32 @136; activeTransportCount int32 @140 |
| Page size min/max 4 KiB..1 GiB | CONFIRMED, must be power of two | LogBufferDescriptor.java:55-60, checkPageSize:255-275; Configuration.validatePageSize:1981 |
| Term length 64 KiB..1 GiB, power of 2 | CONFIRMED (15 values) | LogBufferDescriptor.java:40-50, checkTermLength:229-250 |
| Max msg = termLength/8 capped 16 MiB (DERIVED) | CONFIRMED | FrameDescriptor.java:57,120-123 (also C: aeron_compute_max_message_length) |
| Cnc header 48 B, aligned to 128 (DERIVED/UNVERIFIED section alignment) | CONFIRMED header; `END_OF_METADATA_OFFSET = align(48, CACHE_LINE_LENGTH*2)=128`; file length = `align(128 + sum(buffers), filePageSize)` | CncFileDescriptor.java:143-165 (computeCncFileLength). No extra per-section alignment is applied in the length formula. |
| Cnc version 0.2.0 -> int 0x00000200 | CONFIRMED | `SemanticVersion.compose(0,2,0)` CncFileDescriptor.java:~90 |
| Threading default DEDICATED | CONFIRMED (Java: Configuration.threadingMode() returns DEDICATED when property unset; C: default DEDICATED) | Configuration.java:1491-1499 |
| Reliable by default for subscriptions | not re-checked in code this pass; wiki Channel-Configuration says `reliable=true` default | see F |

## E. Verified-correct highlights
Log buffer = 3 partitions + metadata; 64 KiB-1 GiB terms; page 4 KiB..1 GiB; metadata offsets 0,8,16,24,128,136,140,256,264,268,272,276,280,320; metadata length 4096; tail = (termId<<32)|offset; tail init I, I-2, I-1; max msg termLength/8 <=16 MiB; DATA header 32 B, alignment 32; B/E/S flags 0x80/0x40/0x20; type DATA 1 PAD 0; header offsets 0..24; default MTU 1408; cnc header 48 B @ offsets 0,4,8,12,16,20,24,32,40; cnc version 0.2.0; liveness 10 s; trailer sizes 768/128 (0x300/0x80); default cnc length 8,392,704; counters 128/512 B; threading modes and DEDICATED default; loss-report.dat name; 100-byte example (132 -> 160).

## F. Still unverifiable / open
- Wiki Transport-Protocol-Specification.md and Data-Structures.md not cross-compared (wiki likely lags: e.g. may list 0x00-0x07 only).
- Java Agrona sources (RingBufferDescriptor, CountersReader, DistinctErrorLog) not local; C/C++ ports used. Counter value `referenceId` @24 and Agrona's exact DistinctErrorLog layout should be re-checked against Agrona jar.
- "Reliable by default" (subscription) and "directory fully deleted on start" semantics not code-verified; contiguous cnc section order/offsets in CncFileDescriptor lines 200+ not read.
- Master-vs-1.44.0 differences for cnc version (still 0.2.0?) and LogBufferDescriptor not diffed.


---

# Verification report: Chapter 02 - Transport publications/protocol (tag 1.44.0)
# Verification report: chapter 02 Transport publications

Evidence base: tag 1.44.0 (`/home/user/aeron-io/aeron-1.44.0/`), paths abbreviated `driver/` = `aeron-driver/src/main/java/io/aeron/driver/`, `client/` = `aeron-client/src/main/java/io/aeron/`.

## Summary
Top findings so far:
1. SETUP is NOT the only 100 ms frame: HEARTBEAT interval is 100 ms (`Configuration.PUBLICATION_HEARTBEAT_TIMEOUT_NS`), chapter says "not given".
2. SM timeout (default 200 ms) is a config property `aeron.rcv.status.message.timeout`; chapter marks "DERIVED". CONFIRMED (`Configuration.java:227-232`). DRAINING->LINGER = `5 * smTimeout` (`PublicationImage.SM_EOS_MULTIPLE = 5`, line 110/848).
3. PublicationImage states are INIT, ACTIVE, DRAINING, LINGER, DONE (`PublicationImage.java:104`); chapter says active state "name not given" and later states "not described". NetworkPublication/IpcPublication states: ACTIVE, DRAINING, LINGER, DONE (`NetworkPublication.java:108`, `IpcPublication.java:42`).
4. Join position claim is MISLEADING: a new Image joins at the position carried in the SETUP (activeTermId/termOffset), i.e. late joiners do NOT start at 0 (`DriverConductor.java:294-297`). Existing image: `PublicationImage.joinPosition()` = min(rebuildPosition, all sub-pos) (`:814`); IPC: `IpcPublication.joinPosition()` = min(consumerPosition, sub-pos) (`:392`).
5. pub-lmt formulas are simplified: network = `min(snd-pos, spy positions) + termWindowLength`, only ever raised (`NetworkPublication.java:685-692`); IPC = `min(sub-pos)+termWindowLength` but only updated when proposed > tripLimit (tripGain = termWindowLength/8) (`IpcPublication.java:372-377`). termWindowLength = min(termLength/2, `aeron.publication.term.window.length` if non-zero) (`Configuration.producerWindowLength`, :1198-1208); IPC has `aeron.ipc.publication.term.window.length`.
6. Receiver window = `min(initialWindowLength, termLength/2)` (`Configuration.receiverWindowLength` :1217), overridable per channel with `rcv-wnd` URI param (`UdpChannel.receiverWindowLengthOrDefault`, `DriverConductor.java:292`). Property `aeron.rcv.initial.window.length`. Chapter correct but lacks property/override.
7. Gap/NAK timing, unknown to the chapter: unicast NAK delay 100 us (`aeron.nak.unicast.delay`), retry delay = delay * ratio 100 = 10 ms (`aeron.nak.unicast.retry.delay.ratio`); multicast uses OptimalMulticastDelayGenerator (group size 10, max backoff 10 ms). Loss report entry is created on first onGapDetected and updated on each retry (`PublicationImage.java:375-399`).
8. Command ids (ControlProtocolEvents) fully listed in D1; chapter says exclusive publications use "same message" - same flyweight but separate msg type ids (ADD_PUBLICATION 0x01 vs ADD_EXCLUSIVE_PUBLICATION 0x03; ON_PUBLICATION_READY 0x0F03 vs ON_EXCLUSIVE_PUBLICATION_READY 0x0F06).
9. snd-bpe is edge-triggered: incremented once per limit-hit episode after a successful send (`trackSenderLimits`, `NetworkPublication.java:~730-760`), not per sender cycle.
10. SETUP is only sent while `!hasInitialConnection || isSetupElicited`; a receiver can elicit a new SETUP (SM with SETUP flag) (`NetworkPublication.java:566-568`).

## A. WRONG or MISLEADING claims
| id | location | skill says | truth | evidence | replacement |
|---|---|---|---|---|---|
| A1 | 6.6 Join position | "First Subscription to a new Publication: join position 0 ... new Subscription to a Publication that's been publishing a while joins at slowest consumer" | A new Image (network) joins at the SETUP's activeTermId+termOffset position (sender's current position), so a late-joining receiver gets no history. Subscriptions added to an existing Image join at min(rebuildPosition, sub-pos). IPC: min(consumerPosition, sub-pos); `consumerPosition` = max sub-pos seen / publisher join. | `driver/DriverConductor.java:294-297`; `PublicationImage.java:814-823`; `IpcPublication.java:392-400` | "Network Image join = position in SETUP (activeTermId, termOffset). Extra subscription on existing Image: min(rcv-pos, sub-pos...)." |
| A2 | 1.6 / 5.4 pub-lmt network | `snd-pos + termWindowLength`, "half a term" | `min(snd-pos, min spy sub-pos) + termWindowLength`; set only when greater than current limit; termWindowLength = min(termLength/2, aeron.publication.term.window.length if set). When no receivers: limit lowered to snd-pos. Buffer is cleaned to `minConsumerPosition - termBufferLength` in the same step. | `NetworkPublication.java:666-703`, `Configuration.java:1198` | as left |
| A3 | 4.2 step 9 / 1.6 IPC pub-lmt | `min(sub-pos)+termWindowLength` | plus tripLimit hysteresis (`tripGain = termWindowLength>>3`); if no subscribers pub-lmt tripped back to consumerPosition; clean to min(sub-pos). IPC window property `aeron.ipc.publication.term.window.length`. | `IpcPublication.java:113,363-386` | |
| A4 | 6.7 | PublicationImage states "(active, name not given) -> DRAINING -> LINGER" | INIT, ACTIVE, DRAINING, LINGER, DONE. INIT until Receiver `activate()`; LINGER ends when no subscribers remain or imageLivenessTimeout (10 s) elapsed in LINGER -> DONE (cleanupImage). | `PublicationImage.java:104,444-448,840-870` | |
| A5 | 6.7 | Receiver-side disconnect triggers: EOS or 10 s | Also: receive endpoint closed; and EOS is only honoured when all connected transports have sent EOS and rebuild==hwm (`checkEosForDrainTransition`). Receiver sends SMs with EOS flag while DRAINING. | `PublicationImage.java:645-675` | |
| A6 | 5.7 item 8 | snd-bpe incremented whenever sender stopped by snd-lmt | Edge-triggered: only after a send, once until next send (`trackSenderLimits`). | `NetworkPublication.java` sendData | |
| A7 | 2 table | Exclusive publication same message, "distinction not described" | Distinct command ids; `ADD_EXCLUSIVE_PUBLICATION=0x03`, reply `ON_EXCLUSIVE_PUBLICATION_READY=0x0F06`. | `client/command/ControlProtocolEvents.java` | |
| A8 | 2 table | PublicationBuffersReady "log buffer filename (among other things)"; SubscriptionReady "ids" | Exact layouts in D1 (includes sessionId, streamId, pub-lmt counter id, channel status indicator id). ImageReady (ON_AVAILABLE_IMAGE) carries correlationId(image registrationId), sessionId, streamId, subscription registrationId, subscriber position id, log file name and source identity string. | flyweights in `client/command/` | |
| A9 | 7 Heartbeat | "(OUTSIDE-SOURCE) heartbeat is a DATA frame with zero payload"; interval not given | Confirmed: header-only DATA frame (32 B), flags BEGIN|END (0xC0) or with EOS 0xE0; sent only when `hasInitialConnection` and 100 ms since last data/heartbeat. | `NetworkPublication.java:804-830`; `Configuration.java:572` | |
| A10 | 3.4 / 5.3 | SM "carries min(sub-pos)" | SM carries consumption termId+termOffset (position), receiverWindowLength, session/stream id, flags (EOS 0x40 etc.), plus optional receiverId/group tag. Position is `min(sub-pos)` as computed by Conductor (`scheduleStatusMessage(minSubscriberPosition, windowLength)`). OK but layout in D2. | `PublicationImage.java:540-555,696-708` | |

## B. STALE-IN-MASTER
| id | item | at 1.44.0 | master | evidence |
|---|---|---|---|---|
| B1 | `aeron.nak.unicast.delay` default | 100 us | 1 us (`NAK_UNICAST_DELAY_MIN_VALUE_NS = 1000`, new minimum + default) in 1.49.0 | `master Configuration.java:870-880`; `CHANGELOG.adoc:1499` (section 1.49.0) |
| B2 | Client commands/events | up to ADD/REMOVE_RCV_DESTINATION, TERMINATE_DRIVER 0x0E; events to ON_CLIENT_TIMEOUT 0x0F0A | + ADD_STATIC_COUNTER 0x0F, REJECT_IMAGE 0x10, REMOVE_DESTINATION_BY_ID 0x11, GET_NEXT_AVAILABLE_SESSION_ID 0x12; ON_STATIC_COUNTER 0x0F0B, ON_PUBLICATION_ERROR 0x0F0C, ON_NEXT_AVAILABLE_SESSION_ID 0x0F0D | `master ControlProtocolEvents.java` |
| B3 | ErrorCode | 0..12 | + IMAGE_REJECTED 13, PUBLICATION_REVOKED 14 | `master ErrorCode.java:93,98` |
| B4 | pub-lmt update | monotonic raise, clean at same step | still `min consumer + termWindowLength` but now also tracks max spy position and checks term gap before cleaning; same formula | `master NetworkPublication.java:805-830` |
| B5 | Constants SETUP 100 ms, heartbeat 100 ms, SM 200 ms, linger 5 s, liveness 10 s, unblock 15 s, connection 5 s, SM_EOS_MULTIPLE 5, window 128 KiB, MTU 1408, term 16 MiB | as above | UNCHANGED in master (and C driver headers) | `master Configuration.java:154,279,294,404,441,482,500,685,826,831`; `aeron_network_publication.h:38-39` |
| B6 | PublicationImage state machine | INIT, ACTIVE, DRAINING, LINGER, DONE | same enum; DRAINING->LINGER condition extended with an extra OR clause in master | `master PublicationImage.java:1097` |
| B7 | Wiki "Aeron-Archive/Config" mention of `aeron.untethered.linger.timeout` | n/a | wiki-only; master Configuration has no such property | wiki `Configuration-Options.md:807-814` |

## C. Resolved UNVERIFIED/DERIVED/OUTSIDE-SOURCE
| claim | verdict | evidence |
|---|---|---|
| SM timeout 200 ms (DERIVED from 5*SMtimeout=1 s) | CONFIRMED | `Configuration.java:227-232` default 200 ms; `PublicationImage.java:110,848` SM_EOS_MULTIPLE=5 |
| Heartbeat interval not given | RESOLVED: 100 ms | `Configuration.java:572` |
| SETUP 100 ms | CONFIRMED | `Configuration.java:567` `PUBLICATION_SETUP_TIMEOUT_NS` 100 ms |
| Connection timeout 5 s | CONFIRMED `aeron.publication.connection.timeout` | `Configuration.java:343-348`; checked each Sender cycle (`updateHasReceivers` from `send()`, :589) |
| Image liveness 10 s | CONFIRMED `aeron.image.liveness.timeout` | `Configuration.java:308-313` |
| Unblock 15 s | CONFIRMED `aeron.publication.unblock.timeout` | `Configuration.java:333-338` |
| Conductor timer once per second | CONFIRMED `aeron.timer.interval` 1 s | `Configuration.java:486-491` |
| Gap deadline "not given" | RESOLVED: unicast 100 us, retry 10 ms | see D5 |
| RTTM "role UNVERIFIED" | REFINED: receiver sends RTT request, sender replies echo; `PublicationImage.onRttMeasurement` computes `rtt = now - echoTimestamp - receptionDelta` and feeds `congestionControl.onRttMeasurement` | `PublicationImage.java:799-806` |
| Congestion control OUTSIDE-SOURCE (static default, CUBIC optional) | CONFIRMED in principle; details in D4 (pending) | `aeron.CongestionControl.supplier` `Configuration.java:525` |
| Tail counter hex 0x3ed00000000 (DERIVED) | CONFIRMED arithmetic | |
| Replay merge 1/4 term | not checked (archive scope) | |

## E. Verified-correct highlights
SETUP 100 ms; connection timeout 5 s; image liveness 10 s; unblock 15 s; default initial window 128 KB; rcv window = min(window, term/2); UNBLOCKED_PUBLICATIONS semantic; rcv-pos computed by Conductor from max(sub-pos); Image clean to min(sub-pos)-termLength; Publication clean to snd-pos(min consumer)-termBufferLength; IPC clean to min(sub-pos); isConnected set on SM / cleared by 1 s timer; loss report entry; DRAINING->LINGER needs drained and 5*SM timeout.

## F. Open
- C driver not compared line-by-line (only constants SETUP/heartbeat/pending-setup/SM_EOS in headers). 
- ERR frame (0x04) usage not traced; RES frame full layout not traced beyond entry flyweight.
- Master drift of PublicationImage DRAINING->LINGER extra OR-clause not analysed (`master PublicationImage.java:1097`).
- Chapter section 8 (MDC "work in progress") and replay-merge 1/4-term threshold not verified here (Archive code `ReplayMerge`; belongs to chapter 03).
- Not independently verified (no code): the chapter's claims about log buffer file paths `/dev/shm/...` (chapter 01 scope).

## Counts
verified ~45 items; wrong/misleading 10 (A1-A10; A1, A4, A2/A3 most important); stale-in-master 7; resolved DERIVED/UNVERIFIED 12; shortfalls D1-D9 (command/event ids, all frame layouts, timers, flow/congestion control, NAK/retransmit/loss, config defaults, state machines, offer codes, MDC).

## Note on A10
A10 is a refinement, not an error: SM position is the Conductor-scheduled min(sub-pos) (`scheduleStatusMessage(minSubscriberPosition, windowLength)`).


---

# Verification report: Chapter 03 - Archive (tags 1.44.0/1.47.0)
## Summary
Verified-correct: ~45 claims. WRONG/misleading: 12 (A1-A12). Stale-in-master: 7. Resolved UNVERIFIED/OUTSIDE-SOURCE: 12. Big shortfalls: catalog layout, mark file layout, full SBE table (68 templates), enums, config table, error codes, counter type ids, ReplayMerge algorithm.
Top findings:
1. ReplaySession.State is INIT, REPLAY, INACTIVE, DONE (INACTIVE is not terminal) [A1].
2. ReplayMerge states are RESOLVE_REPLAY_PORT, GET_RECORDING_POSITION, REPLAY, CATCHUP, ATTEMPT_LIVE_JOIN, MERGED, FAILED, CLOSED: there is NO STOP_REPLAY state (chapter 12 OUTSIDE-SOURCE guess is wrong) [A8].
3. Catalog: 32-byte CatalogHeader, 32-byte entry header, 80-byte fixed descriptor block + 3 strings, entry alignment 64 (not 1024) for new catalogs [D1].
4. Segment length is max(configured, termLength) (auto raised), segment files are pre-sized via setLength(segmentLength) (sparse), not "must hold >=1 term" validation error [A9].
5. replay `length`: -1 (NULL_LENGTH) = whole/open-ended; Long.MAX_VALUE is clamped to maxLength; start position must be strictly < stopPosition [A5/A10].
6. Replay PAD frames are not copied verbatim: replay stops batch at PAD and calls appendPadding; sessionId/streamId rewritten only on DATA frames [A4].
7. Control channel: no default for aeron.archive.control.channel (null); enabled flag lives in Archive.Configuration; recording events default channel/stream/enabled=false are real properties [A7/D4].
8. Catalog repair only at writable open; handles 4096-byte page straddle; stopTimestamp = now [D1].
9. Both ConnectRequest(2) and AuthConnectRequest(58) exist; ConnectRequest removed from master schema [A3].
10. Control session id starts at random int and increments; error code in ControlResponse.relevantId [D5].

## A (full list; supersedes earlier A table where overlapping)
| id | chapter location | skill says | truth | evidence | replacement |
|---|---|---|---|---|---|
| A1 | 11.3, Quick ref | ReplaySession INIT->REPLAY, terminal INACTIVE, 'done' is outcome | INIT, REPLAY, INACTIVE, DONE. All endings (limit reached, error, abort, publication disconnected) set INACTIVE; doWork then closes segment and sets DONE; isDone()==DONE | P/java/io/aeron/archive/ReplaySession.java:78-81 enum, doWork() INACTIVE->closeRecordingSegment()->DONE; same @1.47,@master | "INIT -> REPLAY -> INACTIVE -> DONE" |
| A2 | 5, 14 | no byte layout; descriptor "variable length derived" | see D1 | Catalog.java | paste D1 |
| A3 | 7.3/13/Quick ref | client sends AuthConnectRequest | ConnectRequest id 2 (no creds, version sinceVersion 2) AND AuthConnectRequest id 58 (version, responseChannel, encodedCredentials). Client AeronArchive uses AuthConnectRequest. @master ConnectRequest is commented out of the schema | P/resources/archive/aeron-archive-codecs.xml; diff 1.47 vs master | note |
| A4 | 10, 11.4 step 2/3, FAQ 39 | PAD frame copied verbatim at replay; all frames get ids rewritten | on replay: DATA frames: checksum verified (over bytes after 32-byte header; compared with frame sessionId field) then sessionId+streamId rewritten; a PAD frame ends the batch, then re-created with publication.appendPadding(frameLength-32). Recording side: checksum NOT applied to padding frames | ReplaySession.java replay() ~L290-345; RecordingWriter.java:117 `null == checksum || isPaddingFrame` | refine |
| A5 | 8.5, 11.3 table, FAQ 35 | length=Long.MAX_VALUE "tail once"; replayLimit=Long.MAX_VALUE with counter | ArchiveConductor.startReplay: if a limit counter exists (bounded replay OR active recording's rec-pos): stopPosition=counter value, maxLength=Long.MAX_VALUE-replayPosition; else stopPosition=descriptor stopPosition, maxLength=stop-replayPosition. replayLength = (length==NULL_LENGTH(-1)) ? maxLength : min(length,maxLength); error if <0. ReplaySession.replayLimit = replayPosition+replayLength. So -1 = whole stream/open-ended; Long.MAX_VALUE is just clamped (same effect). Error if replayPosition > limitPosition | P/java/.../ArchiveConductor.java:615-725; ReplaySession ctor | fix tension |
| A6 | 11.2 step 2 | position must be between start and stop (if set) | must be multiple of 32 (FRAME_ALIGNMENT), >= startPosition, and STRICTLY < stopPosition when recording stopped (>= stop is rejected: "must be less than highest recorded position") | ArchiveConductor.java:1996-2025 isInvalidReplayPosition | refine |
| A7 | 11.2 step 4 | validate header if replayPosition != recording start | condition is `replayPosition > startPosition && replayPosition != stopPosition`; checks via notHeaderAligned(streamId, termId (computeTermIdFromPosition), termOffset); error "position not aligned to a data header" | ReplaySession.java init() | refine |
| A8 | 12 | ReplayMerge states incl. STOP_REPLAY (OUTSIDE-SOURCE) | no STOP_REPLAY. 8 states: RESOLVE_REPLAY_PORT, GET_RECORDING_POSITION, REPLAY, CATCHUP, ATTEMPT_LIVE_JOIN, MERGED, FAILED, CLOSED (identical @1.44,1.47,master) | client/ReplayMerge.java:54-64 | see D6 |
| A9 | 4.2/Quick ref | segment length "must hold at least one Term"; range 64K..1G | Context.conclude validates power of 2 and TERM_MIN_LENGTH(64K)<=len<=TERM_MAX_LENGTH(1G) -> ArchiveException otherwise. Per recording actual = max(ctx.segmentFileLength, image termBufferLength) so small configured values are silently raised. Segment files are created and setLength(segmentLength) (pre-sized, sparse zeros) | Archive.java:1293-1299; ArchiveConductor.java:1757; RecordingWriter.java:217 | refine |
| A10 | 7.2 | `aeron.archive.control.channel` default empty | no default (null); with UDP control enabled and no channel -> ConfigurationException "Archive.Context.controlChannel must be set". control.channel.enabled: only literal "true" enables (default "true"). Also recording events: `aeron.archive.recording.events.channel` default "aeron:udp?control-mode=dynamic|control=localhost:8030", stream 30, `aeron.archive.recording.events.enabled` default false | Archive.java:897,1037-1065; client/AeronArchive.java:2653-2681 | D4 |
| A11 | 7.3 step 8 | ControlSession states "wait pub created -> connected -> sends OK" | ControlSession.State: INIT, CONNECTING, CONNECTED, CHALLENGED, AUTHENTICATED, ACTIVE, INACTIVE, REJECTED, DONE (see D5) | ControlSession.java:46-49 | D5 |
| A12 | 8.10 Purge Recording | descriptor "removed from Catalog" | descriptor header state set to INVALID (entry stays in file, removed from in-memory index; skipped on listing); @1.47 RecordingState adds DELETED=2 | Catalog.java invalidateRecording (~L785); xml 1.47 | refine |
| A13 | 8.3 Extend preconditions | checked at request time | Checks run when the Image becomes available (extendRecordingSession): recording not currently active (ACTIVE_RECORDING), image.joinPosition==stopPosition, initialTermId, termBufferLength, mtuLength equal (INVALID_EXTENSION). streamId implicit. Failure arrives as ControlResponse ERROR with relevantId=error code 9. After success: signal RecordingSignal.EXTEND (not START) | ArchiveConductor.java:1810-1925 | refine |
| A14 | 8.7 Detach | "new start must be higher than current startPosition" | exact: newStart must equal segmentFileBasePosition(startPosition, newStart,...) (segment-aligned relative to the start Term), >= end of the segment containing current startPosition (lowerBound = base+segmentLength), <= segment base of stopPosition (or of active recordedPosition), and not > segmentFileBasePosition of any replay on that recording | ArchiveConductor.java:2031-2090 | refine |
| A15 | 8.8 Attach | "check every 32 bytes" | confirmed in spirit (findTermOffsetForStart); real loop: from startPosition-segmentLength downward while position>=0 and file exists; length must equal segmentLength else ERROR; termOffset==0 -> startPosition=position, continue; else startPosition=position+termOffset, stop. OK response relevantId = number of segments attached | ArchiveConductor.java:1334-1395 | add |
| A16 | 3 | "Standalone configure via system properties only" | Archive.main loads properties files from args then `new Context()` (system properties); programmatic Archive.Context exists for embedded/launch(ctx) | Archive.java main | refine |
| A17 | 9 step 4 | rec-pos "set to join position" | confirmed (position.setOrdered(startPosition=image.joinPosition())); counter type id 100 | ArchiveConductor.java:1742-1790 | add type id |

## B STALE-IN-MASTER
| id | topic | 1.44 | change |
|---|---|---|---|
| B1 | SBE schema version | 9 | 10 @1.47, 14 @master |
| B2 | RecordingState | INVALID0,VALID1 | +DELETED=2 (v10, @1.47) |
| B3 | ReplayRequest/BoundedReplayRequest | no token | replayToken int64 id9 / id10 (v10), new ReplayTokenRequest id105 (v10) |
| B4 | ReplicateRequest2 | | +srcResponseChannel id15 (v10) |
| B5 | master only | | Ping id106 (v11), UpdateChannelRequest id107 (v13, recordingId + channel), clientInfo var-ascii id6 in a request (v12; the one at xml line ~471 of master), ConnectRequest removed |
| B6 | Mark file schema | v1 | v2 master: archiveId int64 optional(null -1) offset 56 id 14 |
| B7 | Archive.Configuration | | check master for additional props (not exhaustively diffed) |
Unchanged across tags: ArchiveMarkFile MAJOR 3, MINOR 1, PATCH 0 (@1.44,1.47,master); Catalog alignment logic; ReplaySession.State; ReplayMerge.State; CONNECT_TIMEOUT 5 s; SEGMENT default 128 MiB; max concurrent 20/20.

## C Resolved UNVERIFIED / OUTSIDE-SOURCE
| claim | verdict | evidence |
|---|---|---|
| ControlResponseCode OK=0, ERROR=1, RECORDING_UNKNOWN=2, SUBSCRIPTION_UNKNOWN=3 | CONFIRMED (no later additions through master) | codecs.xml |
| RecordingSignal START0 STOP1 EXTEND2 REPLICATE3 MERGE4 SYNC5 DELETE6 REPLICATE_END7 | CONFIRMED | codecs.xml |
| property names aeron.archive.dir, segment.file.length, threading.mode, recording.events.channel/stream.id, control.response.channel/stream.id, control.term.buffer.length | CONFIRMED (+ many more, D4). control.response.* are in AeronArchive.Configuration (client) defaults stream 20 | AeronArchive.java:2591-2712 |
| ReplayMerge states list with STOP_REPLAY | WRONG (A8) | |
| replayId starts at 1, formula | CONFIRMED | ArchiveConductor.java:79,766 |
| termId = initialTermId + (pos/termLength) | CONFIRMED (computeTermIdFromPosition(pos, bitsToShift, initialTermId)) | ReplaySession init |
| 5 s replay timeout -> INACTIVE | CONFIRMED but it is aeron.archive.connect.timeout (default 5 s) and applies to: missing segment file, no subscriber connected; also to ControlSession connect/response. Error is sent to client | Archive.java:532; ReplaySession.init |
| "10 s liveness" | CONFIRMED: MARK_FILE_UPDATE_INTERVAL_MS=1000; LIVENESS_TIMEOUT_MS=10*1000; update in ArchiveConductor.java:295 | |
| "ReplayMerge adds live within 1/4 term" | REFINED: nextTargetPosition - imagePosition <= min(termBufferLength>>2, LIVE_ADD_MAX_WINDOW=32 MiB) | ReplayMerge.java:49,546 |
| "Replay channel for sending-end must be UDP (no reason)" | REFINED: not a protocol requirement; ReplayMerge "Merging is only supported with UDP streams". | ReplayMerge javadoc |
| recorder/replayer counters ids 44-49 | sample ids only; real TYPE ids 105-110 (D7) | AeronCounters.java:172-202 |
| checksum reuses sessionId | CONFIRMED (verify uses frameSessionId; data frames only; padding excluded) | |
| Catalog first two fields zero | PARTLY: Catalog entries store controlSessionId=correlationId= not set by addNewRecording (extend sets? catalog.extendRecording(recordingId, controlSessionId, correlationId, sessionId) updates fields incl. sessionId) | Catalog.java extendRecording |

## E Verified-correct highlights
default dir aeron-archive; archive.catalog / archive-mark.dat names; ".rec" suffix and "<recId>-<pos>.rec"; default segment 128 MiB; control stream 10 / local aeron:ipc 10; control.channel.enabled default true; ArchiveThreadingMode INVOKER/SHARED/DEDICATED default DEDICATED; ReplayBuffer 1 MiB default; connect timeout 5 s; replaySessionId formula and replayId start 1; 32-byte frame alignment; StopPosition/Timestamp -1 sentinels; Extend/Truncate/Purge basic semantics; mark file 1 s update/10 s liveness; RecordingDescriptor field list and order (ids 1-16) ; sessionId reused for checksum; Replay message names (ReplayRequest, RecordingSignalEvent, RecordingStarted/Progress/Stopped); rec-pos init = join position; blockPoll recording; start-recording flow.

## F Still unverifiable / open
- Exact per-fragment recording write path wording (blockPoll never spans term) not re-read in RecordingSession (trusted).
- Authenticator/Challenge flow content details (supplier interfaces) not read.
- master diff of Archive.Configuration not exhaustively diffed; master Catalog/Replay behaviour assumed same (spot-checked alignment/state enums).
- ReplicationSession internals (stage list) not verified; chapter 8.12 description only roughly consistent (ReplicationSession exists; tagged subscriptions, stopPosition, replicationChannel in ReplicateRequest2).
- Archive control session heartbeat/timeouts on the server (no server-side idle timeout found in ControlSession beyond connect timeout; client KeepAliveRequest exists) - not fully confirmed.


---

# Verification report: Chapters 04+00 - Cluster architecture/overview (tag 1.47.0)
# Verification report: chapters 04 (cluster architecture) and 00 (overview/glossary)
Primary: tag 1.47.0 (/home/user/aeron-io/aeron-1.47.0); drift: master 1.55.0-SNAPSHOT (/home/user/aeron-io/aeron); wiki /home/user/aeron-io/wiki.
Abbreviations: CM = aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModule.java; CSC = .../cluster/service/ClusteredServiceContainer.java; AC = .../cluster/client/AeronCluster.java; CMem = .../cluster/ClusterMember.java; XML = aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml; SAMPLES = aeron-samples/src/main/java/io/aeron/samples/cluster. All line numbers @1.47.0 unless stated. Not every glossary item was checkable in the time available (see F).

## Summary
- Verified correct: ~45 distinct claims (members-string format/order, endpoint meanings, all election/session timeouts, stream ids 100/101/102/103/104/105/108/10/20, SessionEvent/CloseReason/TimeUnit enums, line-number links Cluster.java#L199/#L246, ClusteredService.java#L80, AeronCluster.java#L483, agent threading, determinism rules (design, not code), quorum math n/2+1, Agent/AgentRunner/Invoker model).
- Wrong/misleading: 7. Stale-in-master: 6. Resolved UNVERIFIED/DERIVED: 8. Shortfalls supplied: 6 (config tables, stream/channel table, port table, members-string extension, enums, drift).
- Unverifiable locally: dynamic-join removal "1.41.0" (no 1.40/1.41 tree available).

Top 10 findings
1. Chapter 04 s2.4/FAQ3 call the 9000+100*m+k port scheme "DERIVED, not stated, no built-in formula". It IS stated in official code and wiki (PORT_BASE 9000, PORTS_PER_NODE 100, offsets 1..5; `calculatePort`). "9m01..9m05" is exactly right. But it exists only in aeron-samples, NOT in the core library: the library has NO default ports, members, ingress channel or egress channel.
2. Library has no default cluster members/ingress/egress: CM conclude throws "clusterMembers must be set" / "ingressChannel must be specified". Wiki Configuration-Options claims egress default `aeron:udp?endpoint=localhost:0` - code default is null (wiki wrong).
3. Majority is strictly more than half: `quorumThreshold(n) = (n>>1)+1` (CMem:862-865). Ch.00/04 wording "majority (at least half)" (copied from site) is wrong for even n (and misleading generally).
4. Glossary "ClusterAction enum SUSPEND, RESUME, SNAPSHOT, SHUTDOWN, ABORT, STANDBY_SNAPSHOT" is wrong: SBE ClusterAction has only SUSPEND0, RESUME1, SNAPSHOT2 (XML:44-48, same in master). The 8-value list is `ClusterControl.ToggleState` (INACTIVE0, NEUTRAL1, SUSPEND2, RESUME3, SNAPSHOT4, SHUTDOWN5, ABORT6, STANDBY_SNAPSHOT7). Standby is a flag (`CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT=1`) on a SNAPSHOT action.
5. Snapshot stream ids: ClusteredServiceContainer default is 106, ConsensusModule default 107 (CSC:292, CM:506). Chapter lists only 107 / "snapshot 107".
6. Members string accepts 6 to 8 comma fields per member (optional archiveResponseEndpoint, egressResponseEndpoint) (CMem:557-600); chapter only knows 6.
7. Standby snapshots are not purely "Premium": OSS 1.47.0 contains StandbySnapshotReplicator, NodeControl, ClusterTool `standby-snapshot`, `aeron.cluster.accept.standby.snapshots`, `CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT`; only the standby *member* product is Premium.
8. Consensus channel default changed: 1.47.0 `aeron:udp?term-length=64k`, master `aeron:udp` (master CM:612). Schema 111 version 12 @1.47.0, 18 @master.
9. Cluster properties are Java system properties only; there are NO environment-variable equivalents for cluster/ConsensusModule/ClusteredService/AeronCluster (grep getenv in aeron-cluster/src/main and samples: none). Ch. gives none; the brief's "env var" column is therefore "n/a".
10. Wiki Cluster-Tutorial sample `ClusterTool list-members` output (lines 913-927: ingress 9003/consensus 9004/log 9005/catchup 9006/archive 9001) is stale vs the code in the same page (ingress=offset 2 -> 9002 ...). Do not use it as the port layout.

## A. WRONG or MISLEADING claims
| id | location | skill says | official truth | evidence | replacement |
|---|---|---|---|---|---|
| A1 | ch04 s2.4 "Port-offset formula ... DERIVED"; "no default port numbers and no built-in formula are stated"; SKILL.md KNOWN ISSUES bullet 2 "formula is derived" | formula derived from table, not stated | Stated explicitly in sample code and wiki. | SAMPLES/tutorial/BasicAuctionClusteredServiceNode.java:57-69 (`PORT_BASE=9000`, `PORTS_PER_NODE=100`, offsets 1 archive,2 client-facing,3 member-facing,4 log,5 transfer,6 log-control(unused), `calculatePort=PORT_BASE+nodeId*PORTS_PER_NODE+offset`); SAMPLES/ClusterConfig.java:45-70,513-515 (same, portBase param); wiki Cluster-Tutorial.asciidoc:377-417 ("Node 0, ports: 9000-9099 ... archive control request port has an offset of 1, so for Node 2 it will have port 9201") | "Sample scheme (official, in aeron-samples + wiki tutorial): port = 9000 + 100*memberId + offset; offset 1 archive-control, 2 ingress (client-facing), 3 consensus (member-facing), 4 log, 5 catchup (called TRANSFER), 6 log-control (declared, unused). It is a sample convention only; the core library has no default ports." |
| A2 | ch04 s2.4 "ports arbitrary; no default"; Quick ref | (ok) but silent that members/ingress are mandatory | CM conclude: members null -> ClusterException; ingressChannel null -> ClusterException; client AC ingress/egress channel defaults null | CM:1614-1616, CM:1750-1752, AC:1097,1111,1146 | add: "No defaults exist; these must always be configured." |
| A3 | ch00 s2.3 table row "Consensus", sec 3.2 note, ch04 s3.2 and s4 step 6 "majority (at least half)" | "at least half" | strict majority, floor(n/2)+1; 3->2, 4->3, 5->3 | CMem:862-865 `quorumThreshold = (memberCount >> 1) + 1`; also :840 and :958 | "CommitPosition = highest position reached by a quorum (n/2+1 members incl. leader); overview wording 'at least half' is loose." |
| A4 | ch00 glossary "ClusterAction" (and SKILL CORE 08 row "ClusterAction SUSPEND, RESUME, SNAPSHOT, SHUTDOWN, ABORT, STANDBY_SNAPSHOT (+ counter INACTIVE, NEUTRAL)") | six-value SBE enum | SBE enum = 3 values (0,1,2). Counter toggle states are a separate Java enum with 8 codes. SHUTDOWN/ABORT are implemented in the CM as toggle -> SNAPSHOT action then terminate / terminate without snapshot | XML:44-48; ClusterControl.java:48-83 (INACTIVE(0) NEUTRAL(1) SUSPEND(2) RESUME(3) SNAPSHOT(4) SHUTDOWN(5) ABORT(6) STANDBY_SNAPSHOT(7)); ConsensusModuleAgent.java:2428-2465 | see D6 |
| A5 | ch04 s2.5 last bullet & FAQ41, SKILL: snapshot 107 only | "snapshot 107" | CM snapshot stream default 107, Clustered-service snapshot default 106 | CM:506, CSC:292 | "snapshot: CM 107, service 106 (aeron.cluster.snapshot.stream.id read by CSC default 106; CM reads the same property name with default 107)". Both read the same property `aeron.cluster.snapshot.stream.id` (CM:1048-1061 delegates to CSC property name), so setting it overrides both. |
| A6 | ch04 s2.4 members string "5 endpoints", ch05/SKILL "6 fields" | exactly 5 endpoints | 5 mandatory + 2 optional (archive response endpoint, egress response endpoint); `parse` accepts 6..8 comma fields; `parseEndpoints` (member.endpoints property) requires exactly 5 | CMem:557-600 (`memberAttributes.length < 6 || 8 < ...` -> "invalid member value"), CMem:620-635 | see D3 |
| A7 | ch04 s7.4 / ch00 glossary "Standby ... Aeron Premium; little detail" | all standby is Premium | OSS contains the active-member side: `aeron.cluster.accept.standby.snapshots` (default false), StandbySnapshotReplicator, NodeControl (REPLICATE_STANDBY_SNAPSHOT toggle), ClusterTool `standby-snapshot`, ClusterSession.Action.STANDBY_SNAPSHOT, SBE StandbySnapshot message; the standby node itself (cluster-standby module) is Premium (wiki Cluster-Standby-Change-Log) | CM:915 prop; ClusterTool.java:51; NodeControl.java:30-60; ClusterSession.java:46; XML:638 | "Standby member = Premium product; the consensus-module side that accepts/replicates standby snapshots is in open source." |
Minor: ch00 s5 glossary "Control Channel ... local `aeron:ipc`" - real client default is `aeron:ipc?term-length=64k` (AeronArchive.java:2636), stream 10/10 and response 20 (:2624,:2648,:2678). SKILL CORE 06 "SessionEvent codes OK, CLOSED, ERROR, REDIRECT" omits AUTHENTICATION_REJECTED (3) (XML:31-35; ch00 glossary is right).

## B. STALE-IN-MASTER
| id | claim (true @1.47.0) | master | evidence |
|---|---|---|---|
| B1 | consensus channel default `aeron:udp?term-length=64k` | `aeron:udp` | CM(master):612 vs 1.47.0 CM:535 |
| B2 | SBE schema 111 version 12 (ch08 says 8, OUTSIDE-SOURCE; 12 is right @1.47.0) | version 18 | XML:5 both trees |
| B3 | `aeron.cluster.standby.snapshot.enabled` on ClusteredServiceContainer.Configuration (CSC:537) | property absent from CSC in master | diff of quoted property names |
| B4 | no CPU affinity / log/consensus control-enable props | new: `aeron.cluster.cpu.affinity`, `aeron.cluster.service.cpu.affinity` (since 1.54.0 per wiki Configuration-Options.md:1712,1722), `aeron.cluster.consensus.control.enable`, `aeron.cluster.log.control.enable`, `aeron.cluster.standby.snapshot.notification.processing.delay`, AeronCluster `aeron.cluster.client.name` (since 1.49.0, wiki :1749) | grep diff |
| B5 | Configuration getters read System properties only | master adds `Configuration.xxx(Properties)` overloads (PropertiesUtil.getInteger) so contexts can be configured from a Properties object; still no env vars | CM(master):1066-1256 |
| B6 | ch00 change-log/"based on 1.47.0" | master is 1.55.0-SNAPSHOT (version.txt); nothing else in ch04 contradicted structurally | version.txt |

## C. Resolved UNVERIFIED / DERIVED / OUTSIDE-SOURCE items
| claim | verdict | evidence |
|---|---|---|
| ch04 2.4 port formula DERIVED | CONFIRMED and now OFFICIAL | A1 |
| ch04 2.5 stream ids log100 ingress101 egress102 snapshot107 consensus108 control 10/20 (OUTSIDE-SOURCE) | CONFIRMED (+ replay 103, service 104, CM 105, service-snapshot 106) | CM:496,506,547; AC:1123,1158; CSC:232,256,268,292; AeronArchive.java:2624,2678 |
| 104 vs 105 mapping (SKILL: "not stated") | CONFIRMED: 104 = CM->service (CM publishes serviceStreamId, service subscribes), 105 = service->CM (CM subscribes consensusModuleStreamId) | ConsensusModuleAgent.java:221-222; ClusteredServiceAgent.java:168-169 |
| ch04 9.5 property names aeron.cluster.members, member.id, ingress.channel, log.channel, id, dir (OUTSIDE-SOURCE) | CONFIRMED | CM:403,440,459; AC:1105; CSC:171,298 |
| "Cluster time default ms, config not named" | CONFIRMED + name: `aeron.cluster.clock` (since 1.44.0), default `io.aeron.cluster.MillisecondClusterClock`; Nanosecond clock exists; enum ClusterTimeUnit MILLIS0/MICROS1/NANOS2 | CM:924-925; XML:56-60 |
| ch04 3.11 prevLogIndex/prevLogTerm "UNVERIFIED" | REFINED: carried by NewLeadershipTerm (logLeadershipTermId + logPosition = "prev"; nextLeadershipTermId/nextTermBaseLogPosition/nextLogPosition describe the next term) and by AppendPosition.leadershipTermId; leaderId = NewLeadershipTerm.leaderMemberId; leaderCommit = CommitPosition{leadershipTermId, logPosition, leaderMemberId}; reply = AppendPosition{leadershipTermId, logPosition, followerMemberId, flags(since v8)}; RequestVote{logLeadershipTermId, logPosition, candidateTermId, candidateMemberId, protocolVersion} | XML:438-505 (ids CanvassPosition 50, RequestVote 51, Vote 52, NewLeadershipTerm 53, AppendPosition 54, CommitPosition 55, CatchupPosition 56, StopCatchup 57) |
| "termBaseLogPosition not defined (OUTSIDE-SOURCE)" | CONFIRMED: log position where the leadership term starts (field in NewLeadershipTerm and RecordingLog) | XML:469-483 |
| dynamic join removed 1.41.0 | UNVERIFIABLE locally. Consistent: 1.44.0 and 1.47.0 CM have no dynamic-join code; leftovers: SBE `ChangeType JOIN/QUIT`, messages deprecated="12" (RemoveMember id35 etc.), BoundedLogAdapter.java:256 `// Removed Dynamic Join`, RecordingLog.java:1118 comment, ClusterMarkFile.java:376 | grep both tags |
| "snapshots manual" | CONFIRMED: `AeronCluster.sendAdminRequestToTakeASnapshot(long correlationId)` AC:483; ClusterTool `snapshot` (ClusterTool.java:50,194); CM toggles ToggleState.SNAPSHOT -> appends ClusterAction SNAPSHOT (CM Agent:2438). No automatic snapshot. | |
| log channel "manual MDC" | CONFIRMED: default log channel has no endpoint => `isLogMdc` (CM:1987-1988); publication adds `control-mode=manual` (ConsensusModuleAgent.java:1616); follower log subscription built with tags + control-mode manual (Election.java:1262-1263) | |

## E. Verified-correct highlights
Members order and meaning; leader/follower redirect via SessionEvent; election/session/heartbeat/canvass timeouts (1 s, 10 s, 200 ms, 60 s, 100 ms, session 10 s, max sessions 10); replay 103 aeron:ipc; consensus 108; log MDC manual; ClusteredServiceContainer always AgentRunner (CSC:78,101), CM optional invoker (CM:244); Cluster.java L199 time(), L246 scheduleTimer, ClusteredService L80 onSessionMessage, AeronCluster L483 snapshot request; Raft mapping (AppendPosition/CommitPosition/NewLeadershipTerm/RequestVote/CatchupPosition/StopCatchup exist with expected fields); DutyCycleStallTracker lives in aeron-driver/.../status (aeron, not Agrona); EventCode/CloseReason/TimeUnit enums; sample ports 9001..9205; ClusteredMediaDriver composes MediaDriver+Archive+CM; `aeron.cluster.clock` ms default.

## F. Still unverifiable / not checked
- Dynamic join removed "in 1.41.0" and PR #1519 (no 1.40/1.41 tree or release notes locally). 1.44.0 already lacks it.
- Raft theory narrative, deep-dive/trace claims, determinism guidance (design advice, not code) - not code-checkable.
- Not checked against code: nomination deadline "random up to 500 ms", LEADER_READY 10 s, catchup 1/4 term (ch07 area); Agrona Agent/IdleStrategy file contents (agrona not in tree); "environment variables" for Java cluster: none found in aeron-cluster/aeron-samples (agrona SystemUtil `aeron.properties` file loading not verified here).
- Wiki Cluster-Component-Model.md was not read in full for port/stream claims (grep of wiki for ports found only Cluster-Tutorial and Configuration-Options hits).


---

# Verification report: Chapter 05 - Cluster client/files/counters/tools (tag 1.47.0)
# Verification report: chapter 05 (cluster client, files, counters, tools)

Source used: tag 1.47.0 (/home/user/aeron-io/aeron-1.47.0) unless stated; master diffs noted. Paths below are relative to aeron-cluster/src/main/ at 1.47.0.

## Summary
Counts: ~35 claims checked and verified, 6 wrong/misleading (section A), 3 stale-in-master (B), ~25 shortfall items supplied (D). Not done: C/ClusterSession/Backup behaviour deep-dive beyond tables; ConsensusModuleAgent snapshot append order not checked.

Top findings so far:
1. ToggleState is NOT just SUSPEND/RESUME/SNAPSHOT. Real values (ClusterControl.java:~45-90): INACTIVE=0, NEUTRAL=1, SUSPEND=2, RESUME=3, SNAPSHOT=4, SHUTDOWN=5, ABORT=6, STANDBY_SNAPSHOT=7. Sample value 1 for control toggle = NEUTRAL.
2. AsyncConnect.State has 7 values incl. DONE, with step numbers CREATE_EGRESS_SUBSCRIPTION=-1, CREATE_INGRESS_PUBLICATIONS=0, AWAIT_PUBLICATION_CONNECTED=1, SEND_MESSAGE=2, POLL_RESPONSE=3, CONCLUDE_CONNECT=4, DONE=5 (client/AeronCluster.java:1834-1863). Chapter lists 6 states.
3. ClusterTool full command list is available (below); chapter says "not listed / not verified". 
4. recording.log byte layout is fully defined (below); chapter has none.
5. cluster-mark.dat and node-state.dat byte layouts are fully defined (below); chapter says gaps.
6. Connect timeout/keepalive: client `aeron.cluster.message.timeout` default 5 s (AeronCluster.java:Configuration MESSAGE_TIMEOUT_DEFAULT_NS = 5s) is the overall connect deadline (checkDeadline throws TimeoutException "cluster connect timeout"); chapter says timeout value not given.

## A. WRONG or MISLEADING
| id | location | skill says | truth | evidence | replacement |
|---|---|---|---|---|---|
| A1 | 3.1 Cluster control toggle / Quick reference ToggleState | "ToggleState: SUSPEND, RESUME, SNAPSHOT" | 8 states, codes == ordinals: INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7. Toggle only succeeds from NEUTRAL (or SUSPEND->RESUME); CM resets to NEUTRAL when done. | cluster/ClusterControl.java (enum ToggleState, `toggle()`) | use the table in D |
| A2 | 1.5 / Quick ref AsyncConnect | 6 states | plus terminal DONE(5); steps -1..5 | AeronCluster.java:1834-1863 | add DONE |
| A3 | 1.5 REDIRECT row | "disconnects any Ingress Publications, creates an Ingress Publication to the leader" | updateMembers(): if a publication to the leaderMemberId already exists it is REUSED (moved to ingressPublication); all others closed; endpoints re-parsed from egress `detail` string; only if none exists is a new one created. Then -> AWAIT_PUBLICATION_CONNECTED | AeronCluster.java:2260-2287 | fix |
| A4 | 1.4/1.5 "one if multicast" | unicast vs multicast | Branch is on `ctx.ingressEndpoints() == null` (single publication on ingressChannel as given, multicast or any) vs non-null (one per endpoint, `endpoint` param substituted only if channel is UDP). If some member publications fail with RegistrationException they are skipped; throws only if ALL fail. | AeronCluster.java:2075-2147 | fix |
| A5 | 1.5 POLL_RESPONSE | EventCode list OK/AUTH_REJECTED/ERROR/REDIRECT | also CLOSED(4) exists and is ignored in connect; ERROR -> ClusterException(detail); AUTHENTICATION_REJECTED -> AuthenticationException(detail). Response only accepted if correlationId matches. EventCode values: OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4 | AeronCluster.java:2204-2243; resources/cluster/aeron-cluster-codecs.xml:32-37 | fix |
| A6 | 2.4.3 | "(candidateTermId ... UNVERIFIED mapping)" | candidateTermId is Raft-style persistent election vote term; held in node-state.dat CandidateTerm (and still also in mark-file header field candidateTermId) | NodeStateFile.java; mark-codecs.xml field 6 | see D |

## C. Resolved UNVERIFIED items
- "ConsensusModule.State 1 = ACTIVE", "ElectionState 17 = CLOSED", "Role LEADER=2": to be confirmed in next pass (see F).
- Header fields of MarkFileHeader: CONFIRMED present (version, activityTimestamp, ctrl channel, stream ids...) - full layout in D.
- ClusterTool other subcommands: CONFIRMED (list in D).
- ClusterBackup: exists; details in F pending.

## E. Verified-correct highlights
- AsyncConnect transitions CREATE_EGRESS->CREATE_INGRESS->AWAIT_CONNECTED->SEND->POLL->CONCLUDE; Challenge -> back to SEND_MESSAGE; OK -> CONCLUDE_CONNECT; follower publications closed in concludeConnect (AeronCluster.java:2289-2309).
- Default stream ids Ingress 101 / Egress 102 match stream annotation in sample.
- recording.log field semantics, serviceId -1, logPosition -1 for active term, previous term logPosition set on next term append.
- Mark file file names, service file prefix, DistinctErrorLog section.


## B. STALE-IN-MASTER (true at 1.47.0, changed later)
| id | item | 1.47.0 | master (1.55.0-SNAPSHOT) |
|---|---|---|---|
| B1 | ClusterTool commands | 17 commands (list in D4) | adds `validate-recording-log` (18 total); evidence: master ClusterTool.java COMMANDS.put list. `standby-snapshot` appears only in the usage javadoc at 1.47.0 (not in COMMANDS map; master map also lacks it) |
| B2 | AeronCounters | cluster type ids 200-240 | adds CLUSTER_SESSION_TYPE_ID=241 (@since 1.49.0), ARCHIVE_CONTROL_SESSION_TYPE_ID 113, PERSISTENT_SUBSCRIPTION_* 114-117, system counter ids 40-45 (publications revoked, images rejected, control protocol version, status messages rejected, native resource agent proxy fails) |
| B3 | ClusterControl | `public class`, ToggleState unchanged | class made final with private ctor; ToggleState, ConsensusModule.State, ElectionState, RecordingLog layout, mark-codecs.xml and node-state-codecs.xml are IDENTICAL in master (diffs empty apart from annotations/javadoc) |

## C. Resolved UNVERIFIED/DERIVED items
| claim | verdict | evidence |
|---|---|---|
| CM state value 1 = ACTIVE | CONFIRMED | ConsensusModule.java State: INIT 0, ACTIVE 1, SUSPENDED 2, SNAPSHOT 3, QUITTING 4, TERMINATING 5, CLOSED 6 |
| Election state 17 = CLOSED | CONFIRMED | ElectionState.java:115 |
| Role 2 = LEADER (FOLLOWER 0, CANDIDATE 1, LEADER 2) | CONFIRMED | service/Cluster.java:56-66 |
| Control toggle sample value 1 | REFINED: 1 = NEUTRAL (idle, ready), not an arbitrary state | ClusterControl.ToggleState |
| Node control toggle (63) "only for standby snapshots (Premium)" | REFINED: type id 233 NODE_CONTROL_TOGGLE_TYPE_ID, used by io.aeron.cluster.NodeControl, whose ToggleState reuses the same mechanism; present in open source 1.47.0 | NodeControl.java:149 |
| Cluster standby snapshots received counter | REFINED: type id 232 CLUSTER_STANDBY_SNAPSHOT_COUNTER_TYPE_ID, created only when standby snapshot enabled | ConsensusModule.java:1860-1868 |
| counter ids are not constants | CONFIRMED (they are cnc counter ids); the stable identifier is the TYPE ID (D6) plus key clusterId | ClusterCounters.java |
| MarkFileHeader contents | CONFIRMED + completed (D1) | |
| ClusterTool other commands | CONFIRMED (D4) | |
| Cluster Backup undocumented | now documented (D7) | |
| candidateTermId in node-state | CONFIRMED (D2) | |
| recording.log "type TERM or SNAPSHOT; standby in Premium" | WRONG: STANDBY_SNAPSHOT=2 is in the open-source RecordingLog at 1.47.0, with archiveEndpoint field | RecordingLog.java:637 |

## E. Verified-correct highlights
- AsyncConnect flow and Challenge/REDIRECT/OK handling; ephemeral egress port resolved via tryResolveChannelEndpointPort in AWAIT_PUBLICATION_CONNECTED.
- Ingress/egress default stream ids 101/102; 5 s message timeout.
- Client does not auto-reconnect (poll-driven; sendKeepAlive may fail in leadership change per javadoc).
- recording.log fields/semantics; example output format matches Entry.toString.
- Counter names in the AeronStat sample match ConsensusModule.java:1788-1900 strings exactly (incl. `Cluster commit-pos:`).
- Counter ids 40-53 in the chapter's sample show Archive after 39 transport counters: matches 1.47.0 (system counters 0-39).

## F. Still unverifiable / open
- Archive snapshot-append order (service entries before CM) not checked in ConsensusModuleAgent.
- Client message timeout use after connect (egress heartbeat/ session timeout `aeron.cluster.session.timeout`, default 10 s presumably) not looked up; chapter says value unknown.
- SourceType middle value and labels of counters 208-211, 214, 220-231 not re-read.
- Whether ClusterMembers (303) record is written by any later code - absent in both trees.
- Wiki Cluster-Tutorial not cross-checked.


---

# Verification report: Chapter 06 - Consensus module & service (tag 1.47.0)
# Verification report: chapter 06 - Consensus Module and Clustered Service (PARTIAL, written early; extended below)
Tag 1.47.0 primary: /home/user/aeron-io/aeron-1.47.0/aeron-cluster/src/main/java/io/aeron/cluster (abbrev. CL/), service/ (CL/service/). Master drift not yet checked.

## Summary
Verified so far: core numbers (10 ms CM slow tick, 1 s mark file, 10 s session/heartbeat timeouts, enums). Wrong/misleading: 6 so far. Shortfalls: ConsensusModule.State (never listed), full config tables, ClusteredService callbacks incl. onRoleChange/onTerminate/onNewLeadershipTermEvent.

Top findings so far:
1. ConsensusModule.State is fully defined: INIT(0), ACTIVE(1), SUSPENDED(2), SNAPSHOT(3), QUITTING(4), TERMINATING(5), CLOSED(6) (CL/ConsensusModule.java:96-127). Chapter says "other values NOT IN SOURCE".
2. ClusteredService has 10 methods; chapter says role change/terminate "NOT IN SOURCE": `void onTimerEvent(long correlationId, long timestamp)`, `void onRoleChange(Cluster.Role newRole)`, `void onTerminate(Cluster cluster)`, default `onNewLeadershipTermEvent(long leadershipTermId,long logPosition,long timestamp,long termBaseLogPosition,int leaderMemberId,int logSessionId,TimeUnit timeUnit,int appVersion)`, default `int doBackgroundWork(long nowNs)` (takes nowNs, returns int; chapter shows no args) (CL/service/ClusteredService.java).
3. CS service mark file name is `cluster-mark-service-<serviceId>.dat` (CL/service/ClusterMarkFile.java:100,542-544) - resolves DERIVED item.
4. CM slow tick is NOT strictly every 10 ms: `slowTickDeadlineNs = slowTickWorkCount > 0 ? nowNs + 1 : nowNs + SLOW_TICK_INTERVAL_NS(10ms)` (CL/ConsensusModuleAgent.java:72,357) - while slow tick does work it runs every duty cycle.
5. Follower log poll limit is min(notifiedCommitPosition, own appendPosition) (ConsensusModuleAgent.java:2387-2388 region, `logAdapter.poll(Math.min(notifiedCommitPosition, limit))`), not just notifiedCommitPosition; then `commitPosition.proposeMaxOrdered(logAdapter.position())`.
6. CSA duty cycle: serviceAdapter is polled only on a clock tick (>1 ms since last), together with termination and RequestServiceAck handling; Aeron invoker + mark-file update (1 s) are also inside the tick; log poll (bounded by commitPosition.get()) and doBackgroundWork run every cycle (CL/service/ClusteredServiceAgent.java doWork/checkForClockTick/pollServiceAdapter).

## A. WRONG / MISLEADING
| id | location | skill says | truth | evidence | replacement |
|---|---|---|---|---|---|
| A1 | s2.5/s9.4/SKILL quick ref "only ACTIVE named" | other State values not in source | 7 states INIT..CLOSED, code==ordinal | CL/ConsensusModule.java:96-127 | table in D |
| A2 | s12 callbacks | onRoleChange/onTerminate not in source; onTimerEvent sig outside-source | see D2; onTimerEvent(long correlationId,long timestamp) confirmed; doBackgroundWork has `long nowNs` param, returns int | ClusteredService.java; CSA.onTimerEvent -> service.onTimerEvent(correlationId, timestamp) | D2 |
| A3 | s5 / SKILL "slow tick every 10 ms" | fixed 10 ms | min 10 ms idle interval; runs next cycle after any slow-tick work | ConsensusModuleAgent.java:357 | "slowTick at most every 10 ms when idle; immediately re-run while it produces work" |
| A4 | s5.3 follower | poll LogAdapter up to notifiedCommitPosition | up to min(notifiedCommitPosition, local appendPosition (or logRecordingStopPosition)) | ConsensusModuleAgent.java consensusWork | fix |
| A5 | s13 CS duty cycle order | serviceAdapter polled every cycle after termination checks | serviceAdapter.poll + JoinLog join + termination check + requested-ack handling happen only inside `if (checkForClockTick(nowNs))`; order: stall tracker; [tick: invoker, commit-pos closed check, markfile 1s, serviceAdapter.poll, joinActiveLog, terminate check, RequestServiceAck]; log poll `logAdapter.poll(commitPosition.get())`; closeLog when 0 polled and isDone; doBackgroundWork | ClusteredServiceAgent.java doWork, pollServiceAdapter | fix |
| A6 | s7.3 / FAQ19 "onConnectRequest etc. get no SessionProxy" | - | Not re-verified yet (see section F); processPendingSessions passes sessionProxy only for onConnectedSession/onChallengedSession (ConsensusModuleAgent.java:2585-2597) - claim CONFIRMED | | |
| A7 | s6.4 Step B.3 "ClusterSession INIT/CONNECTING" | page unverified | Processing loop: INIT/CONNECTING/CONNECTED all re-check response publication connected, then set CONNECTED and call onConnectedSession (repeatedly each slow tick until authenticated/challenged/rejected); CHALLENGED -> onChallengedSession; INVALID sessions closed; pending sessions time out when state != INIT and now > timeOfLastActivity + sessionTimeout | ConsensusModuleAgent.java:2562-2600 | add |
| A8 | s12.3 / SKILL "Followers' stream ids unstated" | 104/105 mapping unknown | SERVICE_STREAM_ID_DEFAULT=104 (CM->service, prop aeron.cluster.service.stream.id), CONSENSUS_MODULE_STREAM_ID_DEFAULT=105 (service->CM, aeron.cluster.consensus.module.stream.id), replay 103, snapshot 106 (CSC) but CM Configuration SNAPSHOT_STREAM_ID_DEFAULT = 107 (ConsensusModule.java:506) | service/ClusteredServiceContainer.java:250-292 | resolve |

## C. Resolved UNVERIFIED items
- CS mark file name: CONFIRMED `cluster-mark-service-<id>.dat`; CM `cluster-mark.dat`; link files `cluster-mark.lnk` style via LINK_FILE_EXTENSION.
- Mark file liveness: LIVENESS_TIMEOUT_MS = 10 * 1000 ms (ClusteredServiceContainer.java:160-165); CM and CS both construct ClusterMarkFile with it; update interval MARK_FILE_UPDATE_INTERVAL_NS = 1 s. CONFIRMED.
- Session timeout 10 s `aeron.cluster.session.timeout` ConsensusModule.java:666-672 CONFIRMED; leader heartbeat timeout 10 s :678-684 CONFIRMED; leader heartbeat interval 200 ms `aeron.cluster.leader.heartbeat.interval` :690-696 (this is the 200 ms CommitPosition/AppendPosition resend - chapter shows it as constant without property).
- Max sessions default 10 `aeron.cluster.max.sessions` :654-660 CONFIRMED.
- Role initial FOLLOWER: CSA `Role role = Role.FOLLOWER`; Cluster.Role FOLLOWER(0), CANDIDATE(1), LEADER(2).
- ClusterSession.State and Action enums EXACT (ClusterSession.java:39-46) CONFIRMED.
- Service Snapshot typeId 2 (ClusteredServiceContainer.java:155), CM 1 (ConsensusModule.java:368) CONFIRMED. index hardcoded 0 CONFIRMED (CSA.snapshotState passes 0).
- CS never stays connected to Archive CONFIRMED (loadSnapshot/onTakeSnapshot use try-with-resources AeronArchive.connect). CM connects in onStart and keeps it.
- onStart with no snapshot: condition is leadershipTermId from RecoveryState != NULL_VALUE -> loadSnapshot(recordingId for serviceId) else onStart(this,null). Startup ack: `consensusModuleProxy.ack(logPosition, clusterTime, id=ackId++ (0), aeron.clientId(), serviceId)`.

## E. Verified-correct highlights
ClusterSession State/Action lists; CM slow tick 10 ms; markfile 1 s, liveness 10 s; session and heartbeat timeouts 10 s; max sessions 10; CS tick 1 ms; MOCKED_OFFER on non-leader (CSA.offer); snapshot typeIds 1/2; ServiceAck at startup; processPendingSessions auth flow; sendRedirects/sendRejections.

## F. Still to verify (not yet done in this partial report)
Snapshot record layouts vs SBE schema (ConsensusModuleSnapshotTaker/Adapter, field order, ClusterSession record, timeOfLastActivity -1), PendingServiceMessageTracker, ServiceAck/TerminationPosition flow, master drift, onIngressMessage timestamp, SessionMessageHeader.

---
# ADDENDUM (second pass; supersedes earlier rows where it conflicts)
Note: A6 above is CONFIRMED-correct (not a wrong claim). Master (1.55.0-SNAPSHOT) checked for drift: ConsensusModule.State, ClusterSession.State/Action, ClusteredService method list, SLOW_TICK 10 ms/`slowTickWork>0 ? now+1`, Math.min(notifiedCommitPosition, limit), CSA doWork structure, session/heartbeat/max-session defaults, snapshot stream defaults (CM 107, CSC 106), SNAPSHOT_TYPE_ID 1 are all UNCHANGED in master. Master only adds things (ConsensusModuleExtension, AllowBackupAndStandbyAuthorisationService, bootstrap state export `ConsensusModuleStateExport`, CSA `runTerminationHooks(ex)`); line numbers shift (e.g. SLOW_TICK at ConsensusModuleAgent.java:124 in master vs :72).

## A (additional WRONG/MISLEADING)
| id | chapter loc | skill says | truth | evidence | fix |
|---|---|---|---|---|---|
| A9 | s6.1/SKILL "SessionEvent codes OK,CLOSED,ERROR,REDIRECT" | 4 codes | 5: OK 0, ERROR 1, REDIRECT 2, AUTHENTICATION_REJECTED 3, CLOSED 4 (SBE int32). `SessionProxy.reject()` sends AUTHENTICATION_REJECTED (detail "session failed authentication"), not ERROR; ERROR is used for version mismatch/session limit | resources/cluster/aeron-cluster-codecs.xml:32-38; ClusterSessionProxy.java:66-68; ConsensusModuleAgent.java onSessionConnect | add code |
| A10 | s6.4 step A.4 | reject if version incompatible or "already at maximum number of ClusterSessions" | only the **major** version must equal AeronCluster protocol major (`PROTOCOL_MAJOR_VERSION != SemanticVersion.major(version)`); limit test is `pendingUserSessions.size() + sessions.size() >= maxConcurrentSessions` (pending count too). Detail strings: "invalid client version <v>, cluster is <v>"; "concurrent session limit" | ConsensusModuleAgent.java:onSessionConnect (~l.652-690) | fix |
| A11 | s4.1 IngressAdapter table (follower: only SessionConnectRequest processed) / FAQ13 | follower ignores everything else | follower forwards ChallengeResponse (ingress) to leader over Consensus (`consensusPublisher.challengeResponse(leaderMember.publication(),...)`); leader accepts it only for pending session in CHALLENGED state (`onChallengeResponseForSession`) | ConsensusModuleAgent.java:803-841 | refine |
| A12 | s9.2 PendingMessageTracker / s9.1 layout | tracker record only | each PendingMessageTracker record is FOLLOWED by its pending messages, each written as a raw SessionMessageHeader (SBE id 1) + payload frame (`tracker.pendingMessages().forEach(this, MAX)`); pendingMessageCapacity written = pendingMessages().size() (not a capacity). ConsensusModule record's nextServiceSessionId/logServiceSessionId/pendingMessageCapacity are copied from tracker[0] (zeros if no services). CM snapshot also writes next-service-session-id "corrected" (logServiceSessionId+1 if none pending) and logs error "Follower has missed N service message(s)... determinism around Cluster::offer" | ConsensusModuleSnapshotTaker.snapshot(tracker,...); ConsensusModuleAgent.snapshotState:3394-3426 | fix layout |
| A13 | s9.3 | sessions closed because timeOfLastActivity -1 | accurate but incomplete: at startup (`isStartup`) `prepareSessionsForNewTerm` sets every OPEN session `closing(CloseReason.TIMEOUT)`; loaded sessions have timeOfLastActivityNs=-1 so next checkSessions (leader, ACTIVE) takes CLOSING branch: appendSessionClose, EgressEvent CLOSED, counts timed-out client if reason TIMEOUT. On non-startup election, OPEN sessions get `connect` + timeOfLastActivity=now + NewLeaderEvent pending. Also, after any snapshot is taken in a running cluster all sessions' timeOfLastActivity is reset to now | ConsensusModuleAgent.java:2226-2262, 3272-3276, ClusterSession.loadSnapshotState:121-140 (closeReason!=NULL_VAL => CLOSING else OPEN) | refine |
| A14 | s5.3 leader step 4 | quorum position from member logPositions | commitPosition = min(quorumPosition(), leader's own appendPosition); sent as CommitPosition when it advances OR `now >= timeOfLastLogUpdate + leaderHeartbeatInterval` (property aeron.cluster.leader.heartbeat.interval, default 200 ms); commit-pos counter set (setOrdered); then sweepUncommittedEntriesTo | ConsensusModuleAgent.updateLeaderPosition:3066-3081 | fix |
| A15 | s3.2 todo for sweepUncommittedEntriesTo | unwritten | sweep = (1) tracker.sweepLeaderMessages (drop pending service messages whose appended position <= commit position, advancing logServiceSessionId), (2) drop uncommittedTimers (pairs of appendPosition,correlationId) <= commit, (3) drop uncommittedClosedSessions with closedLogPosition <= commit. `restoreUncommittedEntries(commitPosition)` on losing leadership re-schedules uncommitted timers (deadline 0), resets tracker messages, and re-adds uncommitted-closed sessions as CLOSING | ConsensusModuleAgent.java:3118-3175 | add |
| A16 | s14 combined/ s12 `index` | fine | but SnapshotMarker.timeUnit & appVersion are SBE sinceVersion=4 optional; ConsensusModule record fields 2-4 sinceVersion=3 optional | aeron-cluster-codecs.xml:660-670,~700 | add |
| A17 | s2.3 #1 / s10.3 | "mark file timestamp within last 10 s => exception" | liveness timeout passed to MarkFile is LIVENESS_TIMEOUT_MS = 10 x MARK_FILE_UPDATE_INTERVAL (=10 000 ms), both CM and CS; also mark file major version must match, existing component type must equal (a BACKUP mark file may be opened by CONSENSUS_MODULE), version -1 means failed previous startup | ClusteredServiceContainer.java:160-165; ClusterMarkFile.java:150-180 | refine |
| A18 | s2.5 onStart steps | order: connect, replicate standby, plan, RecoveryState, load, wait acks, consensus pubs, Election, ACTIVE | 1.47.0 order: AeronArchive.connect; stop last-term recording (`tryStopRecordingByIdentity`); (if no bootstrapState) replicateStandbySnapshotsForStartup + `recoverFromSnapshotAndLog()` (plan, RecoveryState counter, snapshot load, wait for service acks) else recoverFromBootstrapState; add consensus publications (for all members); logNewElection("node started"); `new Election(isNodeStartup=true,...)` and one `election.doWork`; state(ACTIVE); optional extension archive connect; register unavailable-counter handler | ConsensusModuleAgent.java:278-337 | fix |

## C (additional resolved)
- "Role change / terminate callbacks NOT IN SOURCE": RESOLVED, see D2: onRoleChange invoked from CSA.role() when role changes (after joinActiveLog -> activeLog.role; closeLog -> FOLLOWER); onTerminate from terminate() (termination position reached) or onClose if service still active.
- "onTimerEvent signature OUTSIDE-SOURCE": CONFIRMED `(long correlationId, long timestamp)`.
- "ServiceAck wire fields NOT IN SOURCE": RESOLVED: SBE id 33 ServiceAck {logPosition int64 id1, timestamp time_t id2, ackId int64 id3, relevantId int64 id4, serviceId int32 id5}.
- "INVALID semantics / INIT->CONNECTING UNVERIFIED": INVALID sessions (e.g. failed Egress publication) are removed in processPendingSessions/sendRedirects/sendRejections and closed. INIT is initial; the async-connect `isResponsePublicationConnected` moves to CONNECTED (code path: INIT|CONNECTING|CONNECTED all handled the same). REJECTED: `session.reject(eventCode, detail)` -> next processPendingSessions moves it to rejectedUserSessions (BACKUP sessions rejected via authorisationService produce EventCode.AUTHENTICATION_REJECTED, "Not authorised for BackupQuery|Heartbeat|StandbySnapshot").
- "ClusteredService close-session method name NOT IN SOURCE": `Cluster.closeClientSession(long clusterSessionId)` (returns boolean; up to 3 attempts with idle; marks ClientSession closing) and `ClientSession.close()`/`isClosing()`.
- "timer scheduling method NOT IN SOURCE": `Cluster.scheduleTimer(long correlationId, long deadline)` / `cancelTimer(long correlationId)` -> ScheduleTimer/CancelTimer to CM. Deadline in cluster time units. CM `onScheduleTimer` ignores re-scheduling when `expiredTimerCountByCorrelationIdMap` count !=0. Timer service default is a WheelTimerService (tick 8 ms, 128 ticks per wheel) - so timer resolution on the leader is 8 ms by default; PriorityHeapTimerService alternative.
- Cluster time units: ClusterClock default MillisecondClusterClock (property aeron.cluster.clock; NanosecondClusterClock alternative; TimeUnit in `Cluster.timeUnit()`; SBE ClusterTimeUnit MILLIS 0, MICROS 1, NANOS 2; session timeouts are configured in ns and converted: `clusterClock.convertToNanos(timestamp)`).
- Processing of Ingress message timestamp: CONFIRMED overwrite: `logPublisher.appendMessage(leadershipTermId, clusterSessionId, clusterClock.time(), buffer, offset, length)`; must satisfy `leadershipTermId == this.leadershipTermId && role==LEADER`, session != null && isOpen(); on success timeOfLastActivity = timestamp in ns; failed append returns ABORT (retry). Keep-alive updates activity only for OPEN session of current term.
- Termination flow: CM leader ClusterControl ToggleState SHUTDOWN: appends SNAPSHOT action, creates ClusterTermination(deadline = now + aeron.cluster.termination.timeout 10 s), sends TerminationPosition to followers, state SNAPSHOT then TERMINATING after snapshot; ABORT: no snapshot, sets terminationPosition, `serviceProxy.terminationPosition`, TERMINATING. Followers: when logAdapter.position >= terminationPosition -> TERMINATING, serviceProxy.terminationPosition (or terminateOnServiceAck if serviceCount 0). Services: ServiceTerminationPosition stored; in the 1 ms tick when logPosition >= terminationPosition CSA calls onTerminate, sends final ack (up to 5 attempts), throws ClusterTerminationException(isTerminationExpected = logPosition == terminationPosition). QUITTING state: close on ack without snapshot. States ack-driven in onServiceAck (ConsensusModuleAgent.java:1412-1439): SNAPSHOT -> snapshotOnServiceAck, QUITTING -> closeAndTerminate, TERMINATING -> terminateOnServiceAck.
- ServiceAck handling in CM: acks queued per service (`serviceAckQueues[serviceId]`), `captureServiceAck` throws "initial ack already received from service: possible duplicate serviceId" if ackId==0 twice; `ServiceAck.hasReached(logPosition, serviceAckId, queues)` waits until ALL services have an ack with the expected `serviceAckId` at the position; snapshot set complete only if every ack's relevantId (recordingId) != NULL_VALUE ("service=N failed to take snapshot").
- Snapshot take flow (CM): leader checkClusterControlToggle SNAPSHOT -> appendAction(ClusterAction.SNAPSHOT,flags) on Log; state SNAPSHOT; every service reads ClusterActionRequest from Log, takes its snapshot and acks with relevantId=recordingId; when all acked CM `takeSnapshot`: addExclusivePublication(snapshot channel/stream), archive.startRecording(LOCAL), snapshotState, optional extension, await recording complete, then recordingLog.appendSnapshot for services (serviceId descending) then CM (serviceId -1 = SERVICE_ID), `recordingLog.force`, new RecoveryPlan, snapshotCounter++, all sessions' lastActivity = now, state back to ACTIVE (or TERMINATING when clusterTermination != null), control toggle reset on leader. Followers also take snapshots when ClusterActionRequest replayed; STANDBY_SNAPSHOT flag (ConsensusModule.CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT = 1; DEFAULT 0): services snapshot when flags==0 or (flags & standbySnapshotFlags) != 0 (service config aeron.cluster.standby.snapshot.enabled).
- Archive connection: CM Context archiveContext cloned and connected in onStart, kept for life (plus second connection `extensionArchive` if an extension is configured); CS connects only inside loadSnapshot()/onTakeSnapshot() (try-with-resources). CONFIRMED.

## E additional verified-correct
Authenticator/SessionProxy signatures (exact match incl. `long nowMs`); onConnectRequest and onChallengeResponse get no SessionProxy; Authenticator.onConnectedSession/onChallengedSession invoked only after response publication connected; leader heartbeat / session timeout properties; "leader processes before publishing" (onIngressMessage appends directly); follower `commitPosition.proposeMaxOrdered`; MOCKED_OFFER on non-leader; CS tryClaim on follower wraps a scratch buffer; ClusterSession snapshot only OPEN/CLOSING; timeOfLastActivity=NULL_VALUE; CS snapshot END marker before app state; CM State ACTIVE after onStart; archive-connection behaviour.

## F open
- (SBE ids for CloseSession 30, ScheduleTimer 31, CancelTimer 32, ServiceTerminationPosition 42, requestServiceAck 108 were extracted after writing; resolved.)
- Default idle strategies for CM/CS Context; Election-time ServiceAck waiting details (chapter 07 territory); ClusterTool toggle handling and standby (Premium) details not re-checked; `aeron.cluster.timer.service.supplier` behaviour differences not tested.
- Wiki Cluster-Component-Model.md / Cluster-Tutorial.asciidoc not cross-read in this pass.


---

# Verification report: Chapter 07 - Elections (tag 1.47.0)
# Verification report: Chapter 07 Elections (references/07-elections.md + SKILL.md CORE 07)

Primary: tag 1.47.0 (`/home/user/aeron-io/aeron-1.47.0/aeron-cluster/src/main/java/io/aeron/cluster/`, abbreviated `C/`); drift: master 1.55.0-SNAPSHOT (`/home/user/aeron-io/aeron/...`, `M/`). Code wins over wiki; wiki not needed here.

## Summary
Counts: verified ~70 facts; wrong/misleading 11; stale-in-master 9; resolved UNVERIFIED items 12; shortfall areas 9; unverifiable 3.
The chapter's skeleton (18 states, happy paths, 100 ms/1 s/60 s/10 s/200 ms values, vote rules, 1/4 term "near") is correct at 1.47.0. Main weaknesses: (a) no ordinals/ids, (b) several guard conditions are described loosely or wrongly (replication/replay guards, truncation condition, unanimous/quorum definitions, FOLLOWER_LOG_REPLICATION exit, CANVASS reply rules), (c) all the per-state 10 s TimeoutException guards and the error->INIT path are missing, (d) gracefulClosedLeaderId, passive member, appointed leader, isExtendedCanvass mechanics missing, (e) master changed substantially (notifiedCommitPosition, quorumPositionBoundedByLeaderLog, no catchupCommitPosition, CanvassPosition.leadershipTermId now carries candidateTermId, etc.).

Top 10 findings
1. 60 s vs 10 s canvass conflict RESOLVED: 60 s (`startupCanvassTimeoutNs`) applies only to the first CANVASS of an election created with isNodeStartup=true (`isExtendedCanvass`, cleared on first state change away from CANVASS); every other CANVASS uses `timeOfLastLeaderUpdateNs + leaderHeartbeatTimeoutNs` (10 s) - note it is measured from the agent's last leader update, NOT from state entry. (Election.java:651-653, 106, 1279-1282)
2. ElectionState code == ordinal enforced: INIT0 CANVASS1 NOMINATE2 CANDIDATE_BALLOT3 FOLLOWER_BALLOT4 LEADER_LOG_REPLICATION5 LEADER_REPLAY6 LEADER_INIT7 LEADER_READY8 FOLLOWER_LOG_REPLICATION9 FOLLOWER_REPLAY10 FOLLOWER_CATCHUP_INIT11 FOLLOWER_CATCHUP_AWAIT12 FOLLOWER_CATCHUP13 FOLLOWER_LOG_INIT14 FOLLOWER_LOG_AWAIT15 FOLLOWER_READY16 CLOSED17 (ElectionState.java:30-123). Unchanged in master.
3. StopCatchup term id "3 vs 2" RESOLVED: leader echoes the `leadershipTermId` it received in the follower's AppendPosition (`trackCatchupCompletion(follower, leadershipTermId, flags)` -> `stopCatchup(publication, leadershipTermId, follower.id())`, ConsensusModuleAgent.java:1863-1885). The follower ignores it unless `leadershipTermId == this.leadershipTermId && followerMemberId == memberId` (:1094-1105). So the page's 3 is simply what the follower sent (an artefact of that trace), not a fixed rule; a mismatching id would leave the catchup destination in place.
4. Unanimous leader/candidate are NOT "all members": gracefully-closed leader (`gracefulClosedLeaderId`, set when the log image closed at end-of-stream) is excluded from the unanimity count but still counts toward quorum; unanimity additionally needs `votes >= quorumThreshold` (ClusterMember.java:1012-1033, 1145-1166). Missing from chapter.
5. FOLLOWER_LOG_INIT/AWAIT/READY, CATCHUP_INIT/AWAIT all throw TimeoutException(WARN) after `leaderHeartbeatTimeoutNs` (10 s) in-state -> agent handleError -> INIT. FOLLOWER_LOG_REPLICATION: done only when replication ended AND `replicationCommitPosition >= appendPosition`, else TimeoutException at `replicationDeadlineNs`. Chapter lacks (Election.java:895-898, 965-967, 991-998, 1065-1078, 1091-1093).
6. Truncation guard is `NULL_POSITION != nextTermBaseLogPosition && nextTermBaseLogPosition < appendPosition` (follower's log extends past start of next term), then `consensusModuleAgent.truncateLogEntry(logLeadershipTermId, nextTermBaseLogPosition)` and throws ClusterEvent("Truncating Cluster Log...") -> handleError -> INIT (Election.java:432-445, 582-605). Chapter's "next term not empty" is a paraphrase; truncation happens only when onNewLeadershipTerm's log term matches and in CANVASS/ballots states.
7. Election-vs-agent handling of CanvassPosition: outside an election the leader replies NewLeadershipTerm when `logLeadershipTermId <= leadershipTermId` (INCLUDING equal) and first stops any existing catchup replay of that follower (ConsensusModuleAgent.java:856-912); inside an election only when `<` and role==LEADER (Election.java:303-309). Chapter only has the in-election rule.
8. Follower exit of FOLLOWER_CATCHUP also requires `ConsensusModule.State.SNAPSHOT != state`; "near" test is `image.position() >= max(catchupJoinPosition, catchupCommitPosition) - min(termBufferLength>>2, 32 MiB)` - the 32 MiB cap (`ReplayMerge.LIVE_ADD_MAX_WINDOW`) is missing in chapter (ConsensusModuleAgent.java:1928-1940; ReplayMerge.java:49).
9. Follower's cluster *control toggle* is NOT set to NEUTRAL at FOLLOWER_READY completion: `electionComplete` activates `controlToggle` only for LEADER; the node control toggle is activated for both (ConsensusModuleAgent.java:1830-1844). Chapter (5.17, FAQ 33) says follower sets Cluster Control Toggle NEUTRAL.
10. Master (1.55) restructured the catch-up/replay guards: `notifiedCommitPosition` replaces `catchupCommitPosition`/`replicationCommitPosition`; FOLLOWER_REPLAY won't replay beyond leader-notified commit position and can go back to CANVASS; hasQuorumAtPosition now time-bounded; CanvassPosition field 3 now carries candidateTermId. See section B.

## A. WRONG or MISLEADING claims (vs 1.47.0 unless noted)

| id | location | skill says | official truth | evidence | suggested replacement |
|---|---|---|---|---|---|
| A1 | s5.1 INIT / FAQ 2 | INIT itself does: role FOLLOWER, close ingress, remove destinations, close LogAdapter image, close LogPublisher, toggle INACTIVE, stop recording, new RecoveryPlan, close sessions | Those are `consensusModuleAgent.prepareForNewLeadership()`. It is SKIPPED on the very first init when `isNodeStartup` (`isFirstInit`); on later INITs init() additionally does stopLogReplication, stopCatchup (stopAllCatchups; catchupJoinPosition=NULL, commit=0), prepareForNewLeadership, logSessionId=NULL, stopReplay, close logSubscription (awaitLocalSocketsClosed). Sessions: `clearSessionsAfter(logPosition)` then each session disconnected; commit-pos counter set to logPosition; `restoreUncommittedEntries`; waits for rec-pos counter of old log to vanish. Role FOLLOWER is also set when entering CANVASS (`state()` -> `resetMembers()` + role FOLLOWER) | Election.java:607-646, 1275-1288; ConsensusModuleAgent.java:1308-1360 | "INIT (not on first node-startup init) calls prepareForNewLeadership(...); then candidateTermId = max(nodeState.candidateTermId, leadershipTermId); -> CANVASS or, single-node, LEADER_LOG_REPLICATION" |
| A2 | s4.2 INIT | candidateTermId = "higher of leadershipTermId and node-state"; "UNVERIFIED whether written back" | Correct formula; NOT written back in init (read only: `max(nodeStateFile.candidateTerm().candidateTermId(), leadershipTermId)`). | Election.java:634 | confirm |
| A3 | s4.4 / FAQ 13 | isUnanimousLeader = "all members voted for it"; isQuorumLeader = majority with no votes against | Unanimous: every member except `gracefulClosedLeaderId` has candidateTermId==cand and vote TRUE, AND count >= quorumThreshold. Quorum: count of TRUE votes (members whose candidateTermId matches) >= quorumThreshold, and return false if ANY matching vote is FALSE. (A member that did not vote, or has a different candidateTermId, is simply not counted.) | ClusterMember.java:1012-1064 | replace as stated |
| A4 | s4.1 | Unanimous candidate = heard from all other members and highest | Unanimous candidate: for every member except gracefulClosedLeaderId: `logPosition != NULL_POSITION` (heard from) and `compareLog(self, member) >= 0`; plus count >= quorumThreshold. Quorum candidate (after deadline): count of members with known position and compareLog(self,member)>=0 >= quorumThreshold (no "all" requirement; unheard members just aren't counted). compareLog compares (leadershipTermId, logPosition) lexicographically using the ClusterMember.leadershipTermId field, which onCanvassPosition fills from the message's `logLeadershipTermId`. | ClusterMember.java:1145-1190, 1203-1241; Election.java:299-301 | replace |
| A5 | s5.2 / s4.1 | candidate only if "highest term/position"; nomination deadline random up to half election timeout | Also: a member returns early (cannot nominate) if it is a passive member (not in clusterMembers) or `appointedLeaderId != NULL_VALUE && appointedLeaderId != thisMember.id()`. Deadline = `random.nextDouble() * (electionTimeoutNs >> 1)` (0..500 ms by default), added to now at CANVASS->NOMINATE. | Election.java:663-675; property `aeron.cluster.appointed.leader.id` default -1 (ConsensusModule.java:418-425) | add |
| A6 | s5.3 NOMINATE / 5.3 UNVERIFIED conflict | NOMINATE may receive NewLeadershipTerm (example page) vs handler list excludes | `onNewLeadershipTerm` only acts in FOLLOWER_BALLOT/CANDIDATE_BALLOT (with `leadershipTermId == candidateTermId`) or CANVASS. In NOMINATE it does nothing (only the FOLLOWER_LOG_REPLICATION deadline refresh runs). The page's "or NewLeadershipTerm" is inaccurate; the only early exit of NOMINATE is onRequestVote -> FOLLOWER_BALLOT. | Election.java:427-429, 505-508 | CONFLICT RESOLVED: code excludes NOMINATE |
| A7 | s5.4 / s5.5 | candidate sends RequestVote "on entry" | RequestVote is sent from candidateBallot() duty-cycle for each member whose `isBallotSent` is false (self is pre-marked sent by becomeCandidate), retried until publication offer succeeds; only in the else-branch (not on the cycle where it wins/times out). | Election.java:728-738; ClusterMember.java:981-999 | fix |
| A8 | s7.5 step 4/5 + table rows 8/9 | CANVASS->REPLICATION when `appendPosition < termBaseLogPosition`; ->REPLAY when `==` | Code: `if (appendPosition < termBaseLogPosition)` {replication logic} `else` FOLLOWER_REPLAY (i.e. >=). Inside the first branch: requires `nextLeadershipTermId != NULL_VALUE` else throws ClusterException("invalid newLeadershipTerm"); if `appendPosition < nextTermBaseLogPosition` -> replicate rest of log term (stop=nextTermBaseLogPosition, termBase=NULL_VALUE); if `appendPosition == nextTermBaseLogPosition` AND `nextLogPosition != NULL_POSITION` -> replicate whole next term (stop=nextLogPosition, termBase=nextTermBaseLogPosition); if == but nextLogPosition==NULL: NO transition (stays waiting; next NewLeadershipTerm re-evaluates); appendPosition > nextTermBaseLogPosition: no transition either. Also the whole block only runs when `msg.logLeadershipTermId == this.logLeadershipTermId`, else -> CANVASS. | Election.java:427-503 | replace |
| A9 | s7.5 step 3 | catchupJoinPosition = leader logPosition if > follower appendPosition | Correct (`appendPosition < logPosition ? logPosition : NULL_POSITION`), set for every accepted NewLeadershipTerm, BEFORE replication check; also sets leaderMember, isLeaderStartup=msg.isStartup, leadershipTermId, candidateTermId=max(leadershipTermId,candidateTermId), logSessionId, leaderRecordingId. Also ignored if sender is this member in same term, or unknown leader. | Election.java:416-453 | add extras |
| A10 | s5.17 / FAQ 33 | FOLLOWER_READY: Cluster Control Toggle -> NEUTRAL | Only LEADER activates `controlToggle` (NEUTRAL); both roles activate `nodeControlToggle`. | ConsensusModuleAgent.java:1830-1844; ClusterControl.java:143-146 | fix |
| A11 | s5.9 LEADER_READY | exit: "voters caught up or after 10 s quorum caught up" | Exact: `hasVotersAtPosition(members, logPosition, leadershipTermId)` (every member with non-null `vote`, i.e. those that were in the ballot, has logPosition >= position and leadershipTermId equal) OR (`now >= timeOfLastStateChange + leaderHeartbeatTimeoutNs` AND hasQuorumAtPosition). Then `appendNewLeadershipTermEvent` must succeed (offer may back-pressure; retried next cycle) before electionComplete -> CLOSED. Note the 10 s IS the property `aeron.cluster.leader.heartbeat.timeout` (not unnamed). | Election.java:822-840; ClusterMember.java:923-959 | fix; resolves "no named property" |
| A12 | s4.3 rule 2 | negative vote when voter has more recent log; node-state updated only on positive vote | In the "voter's log is more recent" branch code ALSO does `proposeMaxCandidateTermId(candidateTermId, ...)` (updates node-state.dat if higher), then negative vote, and (if LEADER) publishes NewLeadershipTerm to candidate. Rule 3 additionally requires state in {CANVASS, NOMINATE, CANDIDATE_BALLOT, FOLLOWER_BALLOT}; otherwise (e.g. LEADER_*, FOLLOWER_REPLAY...) NO reply at all. onRequestVote is ignored in INIT, for passive members, and when candidateId == self. | Election.java:332-365 | refine; resolves 4.3 item 4 |
| A13 | s2 table "Leader heartbeat timeout ... triggers 3 & 4" and s1.2 triggers | trigger 3: leader "hasn't received AppendPosition from enough followers in the last 10 s" | Correct in effect: leader checks `ClusterMember.hasActiveQuorum(activeMembers, now, leaderHeartbeatTimeoutNs)` -> enterElection("inactive follower quorum"). Follower: `now >= timeOfLastLogUpdateNs + leaderHeartbeatTimeoutNs && terminationPosition==NULL` -> "leader heartbeat timeout" (updated by NewLeadershipTerm or CommitPosition). Trigger 5 (log image closed) passes `isEos` -> gracefulClosedLeaderId=leader id (EOS => leader shut down cleanly). A sixth source: agent receiving CommitPosition/NewLeadershipTerm with higher term while not in election -> enterElection. | ConsensusModuleAgent.java:2300-2345, 2380-2396, 1015-1018, 1066-1069, 920-929, 3220-3262 | add gracefulClosedLeader notion |
| A14 | s9/s7.10 StopCatchup | "(3 vs 2) unexplained" | see Top finding 3 | | |

## B. STALE-IN-MASTER (true at 1.47.0, different in master 1.55.0-SNAPSHOT; compare Election.java diff)

| id | item | 1.47.0 | master | evidence |
|---|---|---|---|---|
| B1 | single-node | Election ctor jumps to LEADER_LOG_REPLICATION (candidateTermId=max(leadershipTermId+1, nodeState+1)); init() also | ctor no longer shortcuts; init() does `candidateTermId += 1; updateCandidateTermId; leaderMember=this; leadershipTermId=candidateTermId` then LEADER_LOG_REPLICATION("single-node cluster leader") | C/Election.java:131-138,636-639; M/Election.java:685-696 |
| B2 | commit position tracking | `catchupCommitPosition` (catchup) and `replicationCommitPosition` (replication) | single `notifiedCommitPosition`, set from NewLeadershipTerm (new `commitPosition` param) and any CommitPosition from the known leader; onCommitPosition no longer checks leadershipTermId (leader previously sent wrong term in CommitPosition) | M/Election.java:566-591, 475 |
| B3 | FOLLOWER_REPLAY | replays [logPosition, appendPosition) | waits (publishFollowerAppendPosition) until notifiedCommitPosition known; goes CANVASS on leader heartbeat timeout or if logPosition >= notifiedCommitPosition; replays up to min(appendPosition, notifiedCommitPosition); after replay if logPosition != appendPosition -> CANVASS | M/Election.java:962-1030 |
| B4 | quorum position | `consensusModuleAgent.quorumPosition()` | `quorumPositionBoundedByLeaderLog(appendPosition, now)`; `updateLeaderPosition(now, appendPosition, quorumPosition)`; NewLeadershipTerm now carries quorumPosition (commit) | M/Election.java:818-889, 1218-1303 |
| B5 | LEADER_READY exit | hasVotersAtPosition OR (10 s AND hasQuorumAtPosition) | single `hasQuorumAtPosition(members, leadershipTermId, logPosition, nowNs, leaderHeartbeatTimeoutNs)` (time-bounded member reachedPosition) | M/Election.java:887-889; M/ClusterMember.java:907-925 |
| B6 | LEADER_REPLAY | resetLogPositions(NULL_POSITION) | removed; thisMember gets `timeOfLastAppendPositionNs` | M/Election.java:850-853 |
| B7 | CanvassPosition.leadershipTermId | sender's leadershipTermId | sender's `candidateTermId` | M/Election.java:1261 |
| B8 | onRequestVote / onCanvassPosition | passive-member check; leader "potential new election" thrown only in LEADER_LOG_REPLICATION/READY | passive check removed; throws whenever role==LEADER and msg term > own leadershipTermId | M/Election.java:303-309, 351 |
| B9 | follower FOLLOWER_LOG_AWAIT | sets appendPosition/logPosition = image.joinPosition after join | those two assignments removed; truncate sets `this.appendPosition = newPosition`; tracing via ClusterTracing; handleError no longer rethrows AgentTermination/Interrupted here; NewLeadershipTerm gains `commitPosition` param; onVote param order changed (candidateTermId moved after logPosition; `voterId`) and no longer records logLeadershipTermId/logPosition directly (via updateMemberLogPosition) | diff |
States enum, ordinals, all defaults (1 s / 60 s / 10 s / 200 ms / 100 ms) UNCHANGED in master (M/ElectionState.java; M/ConsensusModule.java:761-811).

## C. Resolved UNVERIFIED / DERIVED items

| claim | verdict | evidence |
|---|---|---|
| 60 s vs 10 s canvass (state-machine example says 10 s) | REFINED: both right; 60 s only first CANVASS of node-startup election; example is non-startup / or the author simplified | Election.java:651-653 |
| "10 s from state entry" for non-startup canvass | WRONG nuance: measured from agent `timeOfLastLeaderUpdateNs` (last NewLeadershipTerm/CommitPosition with term >= own), not from entering CANVASS | ConsensusModuleAgent.java:986-990, 1049-1053 |
| LEADER_READY 10 s property | CONFIRMED = `aeron.cluster.leader.heartbeat.timeout` | Election.java:828 |
| Nomination deadline up to 500 ms | CONFIRMED (electionTimeout>>1 * random) | :671 |
| CanvassPosition interval 100 ms | CONFIRMED, property `aeron.cluster.election.status.interval` (`electionStatusIntervalNs`), same interval also gates NOMINATE canvass publishing | ConsensusModule.java:728-734; Election.java:655,691 |
| Leader heartbeat interval 200 ms | CONFIRMED, property `aeron.cluster.leader.heartbeat.interval` | ConsensusModule.java:690-696; Election.java:1119,1135 |
| INIT writes candidateTermId back? | WRONG (no) | Election.java:634 |
| Vote fields undocumented | RESOLVED: Vote = candidateTermId i64, logLeadershipTermId i64, logPosition i64, candidateMemberId i32, followerMemberId i32, vote BooleanType (template 52); id 50 CanvassPosition, 51 RequestVote, 53 NewLeadershipTerm, 54 AppendPosition (flags uint8 sinceVersion 8), 55 CommitPosition, 56 CatchupPosition(varAscii catchupEndpoint), 57 StopCatchup, 75 TerminationPosition, 76 TerminationAck, 40 JoinLog, 248 line NewLeadershipTermEvent. (Template ids for 50-57 from codecs xml) | aeron-cluster-codecs.xml:438-520, 573-585, 352-362 |
| Role values 0/1/2 | CONFIRMED FOLLOWER(0) CANDIDATE(1) LEADER(2) | service/Cluster.java:56-66 |
| Catchup "near" 1/4 term length | REFINED: min(termBufferLength>>2, 32 MiB) and relative to max(catchupJoinPosition, catchupCommitPosition) | ConsensusModuleAgent.java:1934 |
| Add live destination only informs receiver | CONFIRMED: `addLiveLogDestination` adds destination to subscription: MDC log channel -> `ChannelUri.createDestinationUri(logChannel, thisMember.logEndpoint())`, else plain logChannel | Election.java:1241-1254 |
| Single-node special-casing "no special code" | WRONG: explicit special case in ctor and init (1.47), init only (master) | B1 |
| 5.12 "Catchup endpoint port 0 resolve" | CONFIRMED: if endpoint ends with ":0" uses `logSubscription.resolvedEndpoint()` port; if not yet resolved, retries; 10 s timeout TimeoutException "failed to send catchup position" | Election.java:943-967 |
| `onTruncateLogEntry` throws | CONFIRMED ClusterEvent (a ClusterException subtype is NOT used) | Election.java:595 |
| Chapter claim "follower truncates/throws when next term not empty" | REFINED, see Top 6 | |

## E. Verified-correct highlights
- 18 states and names; leader/follower/catchup/replication paths; CANVASS-> NOMINATE -> CANDIDATE_BALLOT -> LEADER_LOG_REPLICATION etc. all transitions in table 6 except those flagged in A.
- 1 s / 60 s / 10 s / 200 ms / 100 ms defaults and property names (election.timeout, startup.canvass.timeout, leader.heartbeat.timeout); nomination <= timeout/2.
- Vote rules 1-3 order; positive vote states; FOLLOWER_BALLOT on positive; onVote recording conditions.
- ElectionState counter semantics; replay channel aeron:ipc / stream 103; Log stream 100; role 0/1/2 JoinLog; APPEND_POSITION_FLAG_CATCHUP=1; RequestVote empty-log values (-1/0) come from recording state.
- Replication: stopPosition/termBase captured exactly as chapter says; one term at a time; returns to CANVASS.
- Catchup: MDC manual subscription, catchup destination first then live; StopCatchup removes catchup destination; exit needs both positions and destination removed.
- LEADER_REPLAY resets member positions (1.47); single-node quorum threshold 1.
- onCommitPosition throws in LEADER_READY on higher term; onCanvassPosition throws in LEADER_LOG_REPLICATION/READY.

## F. Still unverifiable / open
1. Template ids of the election messages beyond those I saw in the codecs xml are as listed; chapter itself gives none (added in C).
2. I did not trace `ConsensusModuleAgent.updateLeaderPosition`, `quorumPosition()` internals, LogReplay.java nor RecordingReplication.java in detail (replay/replication mechanics taken as in chapter; only referenced).
3. Whether 1.47.0 SBE schema version of CanvassPosition.protocolVersion (sinceVersion 9) matches example `65536` - 65536 = semantic version 1.0.0 (not checked in code).
4. Master schema field list for NewLeadershipTerm (new commitPosition) not verified in XML; only seen as parameter in M/Election.java:425 and publisher calls.
5. The chapter's diagram/graphics-derived content (sections 3.2, 8.3 diagram order) cannot be verified from code.


---

# Verification report: Chapter 08 - Cluster messages/SBE (tag 1.47.0)
# Verification report: chapter 08 - Cluster messages (SBE)

Truth used: `/home/user/aeron-io/aeron-1.47.0/aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml` (call it X47; schema id=111, **version=12**, semanticVersion 5.4, byteOrder littleEndian), `aeron-cluster-mark-codecs.xml` (id=110, version=2), `aeron-cluster-node-state-codecs.xml` (id=112, version=10). Master (`/home/user/aeron-io/aeron/...`, call it XM) cluster schema is **version=18**. Archive schema (master) id=101, version=14. Java constants from `aeron-cluster/src/main/java/io/aeron/cluster/*` at 1.47.0.
No SBE generated Java sources exist in the tree (generated at build time), so offsets below are computed from XML: SBE lays fields out in **XML declaration order** (not id order), packed with no padding.

## Summary
- Verified correct: ~70 facts (stream ids, enum values for EventCode/CloseReason/AdminRequestType/AdminResponseCode/ClusterTimeUnit, JoinLog.role, field sets of all messages, 768 / 65536 packing, max sessions 10, flag values, etc).
- WRONG/misleading: 9 (see A). Stale-in-master: 8 (see B). Resolved UNVERIFIED items: 12 (C). Shortfalls: full template table with offsets (D), mark/node-state schemas, deprecation/sinceVersion info. aergo bugs: 5 (G).

Top 10:
1. Cluster schema **version is 12 at 1.47.0** (18 in master), not 8. aergo's `SchemaVersion = 8` is stale (G1).
2. **Page order == wire order** for every message. The chapter claim (sec 2.3) that wire order differs for SessionCloseRequest, NewLeaderEvent, Challenge is wrong; it describes aergo bugs (G2-G4).
3. **SessionEvent has `version` on the wire**: int32 (`version_t`, optional, null=0, sinceVersion 6) at offset 32; blockLength = **36**; `detail` var starts at 36. aergo uses 32 (G5).
4. **Challenge has NO leadershipTermId** at any version incl. master; blockLength 16 (correlationId@0, clusterSessionId@8).
5. **BooleanType is an int32 enum (4 bytes)**: FALSE=0, TRUE=1. Resolves the UNVERIFIED size.
6. **ClusterAction enum on wire is only SUSPEND(0) RESUME(1) SNAPSHOT(2)**. SHUTDOWN/ABORT/STANDBY_SNAPSHOT/INACTIVE/NEUTRAL are `ClusterControl.ToggleState` counter values (INACTIVE0 NEUTRAL1 SUSPEND2 RESUME3 SNAPSHOT4 SHUTDOWN5 ABORT6 STANDBY_SNAPSHOT7). STANDBY_SNAPSHOT is `ClusterActionRequest{action=SNAPSHOT, flags=1}`.
7. Template ids for ALL messages are known (1-8, 20-27, 30-35, 40-43, 50-57, 70-81, 100-108); the chapter's "n/s" is shortfall; table in D.
8. Var data: `varAsciiEncoding`/`varDataEncoding` = uint32 length + bytes (maxValue 1073741824); group header = `groupSizeEncoding` {uint16 blockLength, uint16 numInGroup} (4 bytes) - the "UNVERIFIED" guess is CONFIRMED.
9. version_t packing = `SemanticVersion.compose(major,minor,patch)` = (major<<16)|(minor<<8)|patch: client protocol 0.3.0 = 768 (AeronCluster.Configuration PROTOCOL_MAJOR/MINOR/PATCH 0/3/0), consensus protocol 1.0.0 = 65536 (ConsensusModule.Configuration 1/0/0). Chapter correct; the appVersion note is wrong-ish (A7).
10. Several fields in chapter tables are mistyped as `int`/`long` where XML uses `version_t` (int32, optional, minValue 1, maxValue 16777215, nullValue 0) and `flags` types differ: AppendPosition.flags = uint8 (chapter says "byte": OK), ClusterActionRequest.flags = int32.

## A. WRONG or MISLEADING claims

| id | chapter location | skill says | official truth | evidence | suggested replacement |
|---|---|---|---|---|---|
| A1 | 2.1, Quick ref, FAQ 3/4 | Cluster schema version 8 (aergo) | Schema `version="12"` at 1.47.0; `version="18"` in master. The SBE header `version` field carries the encoder's schema version (12 at 1.47.0). | X47:5; XM:5 | "Cluster schema id 111, version 12 (1.47.0) / 18 (master). Message header version = sender's schema version; receivers accept lower/equal acting versions." |
| A2 | 2.3 table + FAQ 41 | wire order differs from page order for SessionCloseRequest (cs@0, term@8), NewLeaderEvent (cs@0, term@8), Challenge (cs@0, corr@8, term@16) | Wire order == XML order == page order. SessionCloseRequest: leadershipTermId@0, clusterSessionId@8. NewLeaderEvent: leadershipTermId@0, clusterSessionId@8, leaderMemberId@16. Challenge: correlationId@0, clusterSessionId@8, no leadershipTermId. | X47:168-173, 182-197 (unchanged in XM) | Delete the "doc order vs wire order" caveat; add note "aergo had these three wrong". |
| A3 | 2.3 SessionEvent row, FAQ 42, 6.2 | version "UNRESOLVED", aergo blockLength 32 | `version` IS on the wire: id=6, `version_t` (int32), optional, sinceVersion=6, at offset 32; blockLength 36; detail var at 36. | X47:139-156 | "SessionEvent blockLength 36: clusterSessionId@0 i64, correlationId@8 i64, leadershipTermId@16 i64, leaderMemberId@24 i32, code@28 i32 (EventCode), version@32 i32 (semver, 768 = 0.3.0; 0 = null), detail var-ascii@36." |
| A4 | 2.2 | boolean size "not stated / UNVERIFIED" | `BooleanType` enum encodingType int32: FALSE=0, TRUE=1 => 4 bytes. Used by Vote.vote, NewLeadershipTerm.isStartup, JoinLog.isStartup, ClusterMembersQuery.extended, RemoveMember.isPassive, (master) ClusterMembersExtendedResponse? no; (master) BackupQuery? no; master adds `isStandby` (HeartbeatResponse? see B), `ackRequired`. | X47:28-31 | as left |
| A5 | 2.2 enum list / 8.5 / FAQ 34 / Quick ref | ClusterAction values include SHUTDOWN, ABORT, STANDBY_SNAPSHOT (+INACTIVE, NEUTRAL) | Wire enum `ClusterAction`: SUSPEND=0, RESUME=1, SNAPSHOT=2 only. The other names are `ClusterControl.ToggleState` (counter) values. STANDBY_SNAPSHOT is signalled via `flags=1` (`CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT = 1`, default 0). SHUTDOWN is implemented as append SNAPSHOT action then terminate; ABORT as terminate with no ClusterActionRequest (ConsensusModuleAgent 2460-2490). | X47:44-48; ClusterControl.java ToggleState; ConsensusModule.java:88,93; ConsensusModuleAgent.java:2428-2490 | Split into two tables (wire enum vs toggle counter). |
| A6 | 8.5 / FAQ 35 | `flags` "int, only set for STANDBY_SNAPSHOT"; fine, but missing: field is optional, sinceVersion 11 | `flags` int32, presence optional, sinceVersion=11, at offset 28. blockLength 32. | X47:245 | add |
| A7 | 2.1 point 3 | NewLeadershipTerm.appVersion "consensus module version"; "likely both user app version; UNVERIFIED" | Both are `version_t appVersion` = the user-assigned **application** version (ConsensusModule Context appVersion default `SemanticVersion.compose(0,0,1)` = 1). The consensus protocol version is only `CanvassPosition/RequestVote.protocolVersion` (1.0.0 = 65536). The page's "consensus module version" for NewLeadershipTerm.appVersion is a doc error. `appVersion=1` logs = compose(0,0,1). | ConsensusModule.java:1470; ClusteredServiceContainer.java:723; X47:483 | "appVersion = application semantic version (default 0.0.1 = 1)". |
| A8 | 2.2 / 7.1 field table | protocolVersion `int`, BackupQuery.version `int` | `version_t`: int32 optional with minValue 1 / maxValue 16777215 (0xFFFFFF) nullValue 0. CanvassPosition/RequestVote.protocolVersion is sinceVersion 9 (NOT optional presence, but sinceVersion). | X47:72-73, 445, 455 | note |
| A9 | 4 master index | HeartbeatRequest/Response, StandbySnapshot "unused in OSS", Challenge on Consensus stream "same template 7" and `ChallengeResponse` id from backup | OK as to templates; but HeartbeatRequest has **no `version` field and fields ids 1,2,4,5 (id 3 skipped)**; StandbySnapshot is `sinceVersion=11` message. In 1.47.0 StandbySnapshot's `archiveEndpoint` is a **data field inside the group**. Chapter table is right in listing it; wire consequence: each group entry is variable length. | X47:623-656 | add D note |
| A10 | 1 (Deprecated list) | "removed in v1.41.0" | In XML these are marked `deprecated="12"` (schema version 12): AddPassiveMember 70, ClusterMembersChange 71, SnapshotRecordingQuery 72, SnapshotRecordings 73, JoinCluster 74, RemoveMember 35 (and MembershipChangeEvent 25, ClusterMembers 106 are NOT flagged deprecated in the XML). ClusterMembers(106) is still a snapshot-format message and also exists in node-state schema as 303. Do not list ClusterMembers/MembershipChangeEvent as simply "deprecated"; they remain defined. | X47:261-272, 344-350, 522-571, 709-715 | "deprecated=12: ids 35,70-74". |

(A4 note: master additions, see B. Ignore the over-long list in the A4 row above; the definitive list of BooleanType fields at 1.47.0 is Vote.vote, NewLeadershipTerm.isStartup, JoinLog.isStartup, ClusterMembersQuery.extended, RemoveMember.isPassive.)

## B. STALE-IN-MASTER (1.47.0 true, master schema version 18; full diff X47 vs XM, owners resolved)
| change in master | detail | evidence |
|---|---|---|
| Schema version 12 -> 18 | | XM:5 |
| new type `position_t` | int64, optional, nullValue -1, minValue 0, sinceVersion 18 | XM:76-77 |
| SessionEvent | + `leaderHeartbeatTimeoutNs` id=8 int64 optional sinceVersion 13 (after `detail`? declared after field id 6/7 block; place at end of fixed fields -> blockLength 44 in master) | XM:157-158 |
| SessionConnectRequest | + data `clientInfo` id=6 varAsciiEncoding sinceVersion 14 (after encodedCredentials) | XM:171 |
| ClusterActionRequest | + `termBaseLogPosition` id=6 position_t sinceVersion 18 optional | XM:252 |
| JoinLog | + `isStandby` id=9 BooleanType sinceVersion 16 optional | XM:369 |
| ServiceTerminationPosition | + `ackRequired` id=2 BooleanType sinceVersion 17 | XM:386 |
| NewLeadershipTerm | + `commitPosition` id=14 int64 sinceVersion 15 | XM:494 |
| BackupQuery-area message at XM:604 | + `logPosition` id=6 int64 optional sinceVersion 16 (owner per awk: BackupQuery; BackupQuery has no logPosition in 1.47 - verify, see F) | XM:604 |
| SnapshotMarker | + `termBaseLogPosition` id=8 position_t sinceVersion 18 optional | XM:681 |
| comment | "Ideally, a client should send a session-keep-alive message as the first message to the new leader." | XM:96 |

## C. Resolved UNVERIFIED / DERIVED / OUTSIDE-SOURCE
| claim | verdict | evidence |
|---|---|---|
| SBE header 8 bytes blockLength,templateId,schemaId,version uint16 LE | CONFIRMED | X47:8-15 |
| schema id 111 | CONFIRMED | X47:4 |
| schema version 8 | WRONG: 12 | X47:5 |
| EventCode 0-4 OK,ERROR,REDIRECT,AUTHENTICATION_REJECTED,CLOSED, int32 | CONFIRMED | X47:32-38 |
| EventCode encoded 4 bytes at offset 28 | CONFIRMED | |
| boolean size | REFINED: int32 enum 4 B | X47:28 |
| group header blockLength u16 + numInGroup u16 | CONFIRMED | X47:16-19 |
| String = uint32 length + ASCII bytes; byte[] = uint32 length + bytes | CONFIRMED (maxValue 1073741824) | X47:20-27 |
| 768 = compose(0,3,0) | CONFIRMED: (0<<16)\|(3<<8)\|0 = 768 ; AeronCluster.java:1066 consts 0/3/0 | |
| 65536 = compose(1,0,0) | CONFIRMED: ConsensusModule.java:335-362 consts 1/0/0 | |
| 68352 = 0x010B00 Archive version 1.11.0 | plausible, Archive chapter; not checked here | |
| template ids 1-8 | CONFIRMED | X47:131-205 |
| JoinLog.role 0 FOLLOWER 1 CANDIDATE 2 LEADER | CONFIRMED | service/Cluster.java:51-66 |
| default max sessions 10 | CONFIRMED `aeron.cluster.max.sessions` default 10 | ConsensusModule.java:654-660 |
| stream defaults log 100, ingress 101, egress 102, replay 103, service 104, consensus-module 105, snapshot 107, consensus 108 | CONFIRMED | ConsensusModule.java:496,506,547; AeronCluster.java:1123,1158; ClusteredServiceContainer.java:232,256,268. Property names: `aeron.cluster.log.stream.id`, `aeron.cluster.ingress.stream.id`, `aeron.cluster.egress.stream.id`, `aeron.cluster.replay.stream.id`, `aeron.cluster.service.stream.id`, `aeron.cluster.consensus.module.stream.id`, `aeron.cluster.consensus.stream.id`; snapshot stream 107 (not listed in chapter: shortfall). |
| channel defaults | consensus `aeron:udp?term-length=64k`; log `aeron:udp?term-length=64m`; control (service/CM IPC) `aeron:ipc?term-length=128k`; replay `aeron:ipc`; snapshot `aeron:ipc?alias=snapshot`; leader archive control `aeron:udp?term-length=64k` | ConsensusModule.java:466,501,535,579; ClusteredServiceContainer.java:220,244 |
| AppendPosition.flags: 1 = catchup | CONFIRMED (`APPEND_POSITION_FLAG_NONE=0`, `_CATCHUP=1`) | ConsensusModuleAgent.java:73-74 |
| ClusterActionRequest.flags: 0 default, 1 standby snapshot | CONFIRMED | ConsensusModule.java:88-93 |
| ClusterMembersQuery.extended hardcoded true in ClusterTool | not re-checked (tool); see F | |
| responseStreamId for BackupQuery = 108 | consistent with ClusterBackupAgent (not re-read) | |

## E. Verified-correct highlights
All field NAMES and types of the chapter's per-message tables match X47 (checked each of 1-8, 20-24, 26, 27, 30-34, 40-43, 50-57, 75-81, 100-107); EventCode/CloseReason/AdminResponseCode/ClusterTimeUnit values; JoinLog.role; max sessions 10; 768/65536; stream id defaults; AppendPosition catchup flag; the 6 log message families; MembershipChange etc deprecated.

## F. Open / unverified
- Exact owning message for some master-only additions (B rows marked "?"): re-check with `sed -n` on XM near lines 157, 252, 369, 386, 494, 604, 681.
- ClusterTool hardcodes extended=true: not re-read here.
- C-side (aeron C driver) irrelevant for cluster.
- Archive embedded messages (ControlResponse etc.) not compared here (Archive chapter).
- Agrona `SemanticVersion.compose` source is not in tree; formula (major<<16 | minor<<8 | patch) is inferred from 768 / 65536 matching constants 0.3.0 / 1.0.0 (consistent with logs).

## G. aergo discrepancies (/home/user/aergo/cluster_messages.go, cluster_sbe.go)
| # | aergo | truth | impact |
|---|---|---|---|
| G1 | `SchemaVersion = 8` | 12 (1.47.0), 18 (master) | header says an older schema; Java acting-version logic then ignores sV9+ fields (e.g. protocolVersion) - low impact for client messages, but stale |
| G2 | SessionCloseRequest writes clusterSessionId@0, leadershipTermId@8 (lines ~126-160) | leadershipTermId@0, clusterSessionId@8 | Java CM decodes swapped values: close request carries wrong session id -> not found / ignored (session times out instead). **Real bug** unless proven otherwise |
| G3 | NewLeaderEvent decode: clusterSessionId@0, leadershipTermId@8 | leadershipTermId@0, clusterSessionId@8 | client learns wrong term/session |
| G4 | Challenge: clusterSessionId@0, correlationId@8, leadershipTermId@16, blockLength 24 | correlationId@0, clusterSessionId@8, blockLength 16, no leadershipTermId | decode swaps ids; "v8+" comment wrong (not in any schema version); decoder reads offset 16 (inside var-data length) |
| G5 | SessionEvent blockLength 32, no `version` field, comment "36 bytes" | blockLength 36, version@32 | Decoding real events uses header blockLength so works; **encoding** (tests/mocks) emits a message whose detail sits at 32, which a Java decoder at acting version >=6 would misread |
| G6 | EventCode values 0-4 | match | OK (recent fix #26) |
| G7 | ChallengeResponse and SessionConnectRequest field order/offsets | match XML | OK |
| G8 | SessionConnectRequest.version int32 = 0x000300 | matches AeronCluster PROTOCOL_SEMANTIC_VERSION 0.3.0 | OK |
| G9 | no templates for 26/27 AdminRequest/Response, 20-24 etc | n/a (client lib) | AdminRequest offsets in D if wanted |

Caveat for G2-G4: determined purely from XML ordering rules; confirm against a live Java cluster before changing (aergo CHANGELOG #25 notes suggest swapped layouts were deliberately re-ported, so check why).


---

# Verification report: SKILL.md CORE rows + Chapter 09 trace (tag 1.47.0)
# Verification report: SKILL.md (CORE + KNOWN SOURCE ISSUES) and chapter 09 (cluster deep-dive trace)

Code used: /home/user/aeron-io/aeron-1.47.0 (the tag the cluster pages/trace describe); master (/home/user/aeron-io/aeron, 1.55.0-SNAPSHOT) only for STALE flags. Paths below are relative to `aeron-1.47.0/` unless stated. `CM` = `aeron-cluster/src/main/java/io/aeron/cluster`.

SCOPE HONESTY: the first pass was interrupted by a rate limit. CORE 04-08 and chapter 09 were checked in depth. CORE 01-03 (transport/archive) were only spot-checked on constants (section E). Their byte-layout rows are NOT fully verified here (see F).

## Summary
- Verified correct: ~45 claims (E). Wrong/misleading: 7 (A). Stale-in-master: 3 (B). Resolved INFERENCE items: 14 (C). Shortfalls with supplements: 8 (D). Open: 6 (F).

Top findings:
1. CORE 08 "Cluster schema id / version 111 / 8" is wrong for 1.47.0: schema id 111, **version 12** (`aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml:4-5`). Master: version 18, semanticVersion 5.4.
2. CORE 08 "ClusterAction: SUSPEND, RESUME, SNAPSHOT, SHUTDOWN, ABORT, STANDBY_SNAPSHOT (+ counter INACTIVE, NEUTRAL)" mixes two enums. SBE `ClusterAction` (wire, codecs.xml:44-48) has only SUSPEND 0, RESUME 1, SNAPSHOT 2. SHUTDOWN/ABORT/STANDBY_SNAPSHOT are `ClusterControl.ToggleState` counter values (INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7; `CM/ClusterControl.java:43-90`).
3. Trace "stop without snapshot" = ToggleState.ABORT (`ConsensusModuleAgent.java:2487-2498`, no snapshot, TERMINATING, sends TerminationPosition + ServiceTerminationPosition). SHUTDOWN (`:2460`) appends a SNAPSHOT action first.
4. The "60 s canvass" is NOT a general 10-s-vs-60-s rule on the first CANVASS. It applies to every CANVASS *entered during node startup* until the first state change out of CANVASS (`Election.java:106,651-653,1281`: `isExtendedCanvass = isNodeStartup`, cleared on first leaving CANVASS). Afterwards the deadline is `timeOfLastLeaderUpdate + leaderHeartbeatTimeout` (10 s). Early exit: unanimous (every member's position heard) skips any timeout; with a member missing, quorum + deadline needed. Not a hard "no shortcut".
5. "No challenge when credentials empty" is imprecise: default `DefaultAuthenticatorSupplier` never challenges and authenticates any credentials; the challenge round-trip only happens with a custom Authenticator.
6. Leader CommitPosition is NOT a reply to AppendPosition. It is sent when commit advances or on the leader's own 200 ms timer (`ConsensusModuleAgent.java:3066-3084`); follower AppendPosition on change or 200 ms (`:2921-2946`). The "1-2 ms after" pairing in the trace is timing coincidence/phase-lock, not causation.
7. RecoveryPlan: `committedLogPosition=0` with `log.logPosition=-1` is by construction (`RecordingLog.java:1105`: committed = log.logPosition if != -1 else snapshot logPosition or 0); `appendedLogPosition = log.stopPosition` (so -1 while recording is live). `appendTerm` itself auto-commits the previous term at the new termBaseLogPosition (`RecordingLog.java:1183-1187`).
8. `ServiceAck.relevantId=37` on the first ack is `aeron.clientId()` of the service's Aeron client (`service/ClusteredServiceAgent.java:767`), not a magic constant. Other acks: join-log -> NULL_VALUE (-1), snapshot -> recordingId.
9. `CommitPosition leadershipTermId=-1` during LEADER_LOG_REPLICATION is not a sentinel by design: `publishCommitPosition` uses the *agent's* `leadershipTermId` field (`ConsensusModuleAgent.java:3086-3092`), which is only updated when the election completes (-1 after a restart).
10. `NewLeadershipTerm.isStartup=FALSE` in LEADER_LOG_REPLICATION is because `Election.isLeaderStartup` is only set to `isNodeStartup` in `leaderReplay` (`Election.java:792`); before that it is default false. Not "different election".

## A. WRONG or MISLEADING claims

| id | location | skill says | official truth | evidence | replacement text |
|---|---|---|---|---|---|
| A1 | SKILL CORE 08 Quick ref | "Cluster schema id / version 111 / 8 (OUTSIDE-SOURCE: aergo)" | id 111, version 12 at 1.47.0; 18 (semantic 5.4) at master | `aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml:4-5` @1.47.0; same file in master | "Cluster SBE schema id 111, version 12 @1.47.0 (18 in 1.55 master). Archive schema 101." |
| A2 | CORE 08 `ClusterAction` row | lists SHUTDOWN, ABORT, STANDBY_SNAPSHOT as ClusterAction values | wire enum ClusterAction = SUSPEND 0, RESUME 1, SNAPSHOT 2 only; the rest are control-toggle counter states | codecs.xml:44-48; `CM/ClusterControl.java:43-90` | "ClusterAction (SBE): SUSPEND 0, RESUME 1, SNAPSHOT 2. ClusterControl.ToggleState (counter): INACTIVE 0, NEUTRAL 1, SUSPEND 2, RESUME 3, SNAPSHOT 4, SHUTDOWN 5, ABORT 6, STANDBY_SNAPSHOT 7." CORE 05 "ToggleState SUSPEND, RESUME, SNAPSHOT" is incomplete: add SHUTDOWN, ABORT, STANDBY_SNAPSHOT. |
| A3 | CORE 07 + KNOWN ISSUES "Canvass timeout: 60 s on the first CANVASS after startup, otherwise 10 s" | | 60 s applies while `isExtendedCanvass` (set from isNodeStartup, cleared on the first transition out of CANVASS, including re-entry later). Else deadline = last leader update + `aeron.cluster.leader.heartbeat.timeout` (10 s). The deadline only matters when not all members have canvassed: unanimous candidate -> immediate NOMINATE. | `Election.java:106,648-678,1281` | "CANVASS exits to NOMINATE when (a) every member's position is known and this node's log is >= all (isUnanimousCandidate), or (b) deadline passed AND quorum known (isQuorumCandidate). Deadline = startup.canvass.timeout (60 s) for a node-startup election until it first leaves CANVASS; afterwards 10 s since last leader update." |
| A4 | CORE 07 "Leader heartbeat interval 200 ms (NewLeadershipTerm; CommitPosition if changed or 200 ms)" and ch09 "AppendPosition/CommitPosition double as heartbeats ... CommitPosition reply ~2 ms later" | implies CommitPosition answers AppendPosition | Independent timers. Leader: CommitPosition when commit advances OR 200 ms since its last publish (`updateLeaderPosition`). Follower: AppendPosition when position advances OR 200 ms since last send. In an election the leader uses `publishCommitPositionOnInterval`. Commit = min(quorumPosition, leader's own append). | `ConsensusModuleAgent.java:2921-2946, 3066-3084`; `Election.java:1129-1144` | state they are independent and tied only by observation |
| A5 | ch09 dd1 D.Insights ("election cannot complete until a quorum is joined"; "NewLeadershipTerm is sent repeatedly ... first FALSE later TRUE") | explanation of isStartup is "same startup election after replay" | isLeaderStartup is a field defaulting false, set to `isNodeStartup` in `leaderReplay`; followers copy it from the received message (`onNewLeadershipTerm`: `this.isLeaderStartup = isStartup`) and pass it to JoinLog.isStartup. isStartup=TRUE means "this election happened at node start-up (cluster cold start)", which makes the new leader close all OPEN sessions with TIMEOUT instead of keeping them. | `Election.java:56,448,792,815,981`; `ConsensusModuleAgent.java:1835,2227-2239` | see C |
| A6 | ch09 A2/C4 "no challenge when credentials empty" (and dd2 A2 "Credentials are empty, so no Challenge/Authenticate exchange") | | Default authenticator never challenges, accepts anything: `DefaultAuthenticatorSupplier` (`onConnectRequest`/`onChallengeResponse` are no-ops, session is authenticated at once with empty principal). Challenge/ChallengeResponse only occur if a custom `Authenticator` calls `ClusterSessionProxy.challenge`. | `aeron-client/src/main/java/io/aeron/security/DefaultAuthenticatorSupplier.java:53-60` | "No challenge because the default Authenticator authenticates every connect request, whatever the credentials." |
| A7 | ch09 A2 (dd3) "Node-1 closes the CM without receiving a TerminationAck ... matches asymmetry" and the "no leader commitLogPosition" inference | leader exits without commit | In code the leader ALWAYS commits the term when it terminates through the normal path: `onTerminationAck` / `slowTick` TERMINATING branch / `terminateOnServiceAck` all call `recordingLog.commitLogPosition(leadershipTermId, terminationPosition)` before `closeAndTerminate`. `ClusterTermination.canTerminate` needs all non-leader members to have acked or `terminationTimeout` (10 s default) elapsed. Trace shows node-1 closing ~13 ms after TerminationPosition with node-0 down, no commit line: so node-1 did NOT leave via those paths (e.g. closed via the harness/ConsensusModule close). Cause is not determinable from code; treat as open. | `ConsensusModuleAgent.java:1118-1138, 2300-2325, 3478-3492`; `ClusterTermination.java:38-57`; `ConsensusModule.java:808` | mark as "unexplained, contradicts code on the normal path" |

## B. STALE-IN-MASTER
| id | claim (true @1.47.0) | what changed | evidence |
|---|---|---|---|
| B1 | schema version 12 / SBE ids above | master schema version 18, semanticVersion 5.4 | master `aeron-cluster-codecs.xml:4-6` |
| B2 | Archive protocol version 68352 = 1.11.0 | verify master (not re-checked); 1.47 value is 1.11.0 | `aeron-archive/.../client/AeronArchive.java:2574-2586` @1.47.0 |
| B3 | ClusterAction/ToggleState as in A2 | master `ClusterAction` enum no longer shows SHUTDOWN etc. in XML either (only SUSPEND matched in master grep); ToggleState unchanged names | master xml grep |

## C. Resolved [INFERENCE] / UNVERIFIED / DERIVED items
| claim | verdict | evidence / correct explanation |
|---|---|---|
| dd3: 60 s wait is `aeron.cluster.startup.canvass.timeout` (default 60 s) | CONFIRMED | `ConsensusModule.java:710,1129`; `Election.java:651` |
| dd3: nomination delay is random so members do not nominate simultaneously | CONFIRMED, refined: `delayNs = random * (electionTimeout >> 1)` => 0..500 ms with default 1 s | `Election.java:670-672` |
| dd3/dd4/dd5: CANDIDATE_BALLOT lasts ~1 s because waiting for missing vote, then quorum wins | CONFIRMED | `candidateBallot`: unanimous -> immediate; else after `electionTimeout` (1 s, `ELECTION_TIMEOUT_DEFAULT_NS`) quorum -> LEADER_LOG_REPLICATION, else back to CANVASS. `Election.java:702-722`. dd1 8 ms win = unanimous (3/3). |
| dd1 "node-1 wins by timing, not member-id priority" | CONFIRMED | winner = first whose random nomination deadline expires; `appointedLeaderId` only if configured (`Election.java:662`). Vote granted unless candidateTermId <= own candidateTermId or candidate log older (`onRequestVote`). |
| candidateTermId = "last term + 1" | REFINED | `nominate`: `candidateTermId = nodeStateFile.proposeMaxCandidateTermId(candidateTermId + 1, ...)`; initial `candidateTermId = max(nodeState.candidateTerm, leadershipTermId)` on entering CANVASS. So it can exceed leadershipTermId+1 after failed elections; persisted in node-state.dat. `Election.java:634,680-690` |
| First-ever start candidateTermId=-1 -> 0 | CONFIRMED | leadershipTermId starts at NULL_VALUE (-1) so first candidate term 0 |
| dd3 "A follower only gets NewLeadershipTerm in response to canvass from leader; node-2 never answers" | CONFIRMED, refined: the reply is sent only if the replier is LEADER and the canvasser's `logLeadershipTermId < leader's leadershipTermId` | `Election.java:296-316` |
| dd3 "CommitPosition leadershipTermId=-1 is odd" | REFINED (not a sentinel): agent's leadershipTermId still -1 until election completes | `ConsensusModuleAgent.java:3086-3092` |
| dd3 NewLeadershipTermEvent logPosition=96 means "end position / committed point" | WRONG framing; REFINED | The event's `logPosition` field = position at which the event is placed; the 96 B figure is event frame size (32 frame hdr + 8 SBE hdr + 48 block = 88 -> aligned 96). NewLeadershipTermEvent block: 4x int64 + 4x int32 = 48 (codecs.xml:248-259). The trace's logPosition 96/2944/4160 = termBase + 96, i.e. the log position after the event was appended (the leader passes `logPosition` after append); treat as "term-base + event size". |
| +128 for SessionOpenEvent, +96 for SessionCloseEvent / messages | CONFIRMED, DERIVED from layout: SessionOpenEvent 32 + 8 + block 36 (3 int64 + time_t + int32) + 4+len(responseChannel) + 4+len(principal); for `aeron:udp?endpoint=localhost:NNNNN` (34 chars) = 118 -> align 32 = 128. It is channel-length dependent (longer channel => 160). SessionCloseEvent: 32+8+block 28 (3 int64 + int32) = 68 -> 96 (hmm: 68 aligns to 96). SessionMessageHeader: 32+8+24 = 64 + app payload (24 B bid) = 88 -> 96: application-size dependent. NewLeadershipTermEvent 88 -> 96. | codecs.xml:131-137, 217-259; frame alignment 32 |
| dd2: OK sent at append, before commit | CONFIRMED by trace; code appends open to log then sends OK via `appendSessionToLogAndSendOpen` | (trace stack) |
| dd1: second archive connection at startup for standby snapshots | CONFIRMED, unconditional | `ConsensusModuleAgent.java:292,3784-3800`: `replicateStandbySnapshotsForStartup()` always runs when no bootstrap state; closed on completion |
| dd3: `StopRecordingByIdentityRequest` at restart cleans stale recording | CONFIRMED | `ConsensusModuleAgent.java:285-288` `archive.tryStopRecordingByIdentity(lastTermRecordingId)`; absent on first-ever start (matches dd1) |
| ExtendRecording on restart vs StartRecording first time | CONFIRMED | first term has no recording id -> StartRecording; later `logRecordingId != NULL` -> Extend (same recordingId 0 across all terms in trace); log publication created at `term-offset = position % termLength` with `init-term-id` (trace channels). |
| dd5b catch-up: leader replays to follower with `length=Long.MAX`, stops on flags=1 caught-up | CONFIRMED | `onCatchupPosition`: `archive.startReplay(logRecordingId, logPosition, Long.MAX_VALUE, channel[endpoint=catchupEndpoint,session-id=log session,linger=0,eos=false], logStreamId)` `ConsensusModuleAgent.java:1072-1092`; `trackCatchupCompletion` stops the replay when `follower.logPosition >= logPublisher.position()` and (catchupReplaySessionId set or flags catchup) `:1863-1880`; `StopCatchup` sent after |
| `AppendPosition flags=1` = APPEND_POSITION_FLAG_CATCHUP | CONFIRMED (field `flags` uint8, sinceVersion 8) | codecs.xml:488-497; `Election.java:43` imports APPEND_POSITION_FLAG_NONE; catchup constant in ConsensusModuleAgent |
| protocolVersion 65536 = 1.0.0 | CONFIRMED | `ConsensusModule.java:343-363` major 1 minor 0 patch 0 |
| client version 768 = 0.3.0 | CONFIRMED | `client/AeronCluster.java:1047-1059` |
| archive version 68352 = 1.11.0 | CONFIRMED (this was "computed from number, not stated") | `AeronArchive.java:2574-2586` |
| Streams 104 service (CM->svc) / 105 consensus-module (svc->CM), 100 log, 108 consensus | CONFIRMED (KNOWN ISSUES "mapping not stated") | `ClusteredServiceContainer.java:256 SERVICE_STREAM_ID_DEFAULT=104`, `:268 CONSENSUS_MODULE_STREAM_ID_DEFAULT=105`; `ConsensusModule.java:496 LOG=100`, `:506 SNAPSHOT=107`, `:547 CONSENSUS=108`. Replay stream 103 and ingress/egress 101/102: not re-checked here |
| leader service joins via `aeron-spy:` | CONFIRMED | `ConsensusModuleAgent.java:1665 localLogChannel = isIpc ? channel : SPY_PREFIX + channel` |
| `relevantId=37` | RESOLVED: service Aeron clientId | `ClusteredServiceAgent.java:767` |
| RecoveryPlan semantics | RESOLVED, see D1 | `RecordingLog.java:1076-1115, 1836-1930` |
| session TIMEOUT closes at start of each new term | CONFIRMED, refined: only when the election was a node START-UP election (isStartup=TRUE); for a mid-run election OPEN sessions are re-connected (`session.connect`) and get a fresh activity time | `ConsensusModuleAgent.java:2227-2260` |
| dd3 "leader keeps sending CommitPosition to dead node-0 with no error" | CONFIRMED; leader only checks `hasActiveQuorum` (itself + followers with append within heartbeat timeout >= quorum) so 2/3 stays leader | `ClusterMember.java:837-854`; `ConsensusModuleAgent.java:2310` |
| dd2 "commit with leader + 1 follower in 3-node cluster" | CONFIRMED | `quorumPosition` = ranked[len-1] over all member logPositions including the leader's own (`ClusterMember.java:874-899`) |

## E. Verified-correct highlights
- CORE 04: quorum 3->2; Raft mapping; streams 100/108; sample ports are only sample; ClusterSession State/Action enums (`ClusterSession.java:39-47`) = CORE 06 rows exactly; `MOCKED_OFFER` exists (`service/ClientSession.java:32`).
- CORE 06: session timeout 10 s, heartbeat timeout 10 s, CM slow tick 10 ms, mark-file 1 s/10 s; JoinLog fields; SnapshotMarker; ClusterSession.Action.
- CORE 07: canvass interval 100 ms, election timeout 1 s, nomination <= 500 ms, startup canvass 60 s, heartbeat 200 ms, logStreamId 100, JoinLog role 0/2, leader heartbeat 10 s, quorum-wins-at-1 s no-veto rule, "onNewLeadershipTerm accepted in CANVASS and ballot states".
- CORE 08: EventCode OK0/ERROR1/REDIRECT2/AUTHENTICATION_REJECTED3/CLOSED4; CloseReason 0/1/2; ClusterTimeUnit; AdminRequestType SNAPSHOT / AdminResponseCode OK,ERROR,UNAUTHORISED_ACCESS; template ids 1-8; protocol 768 (0.3.0), consensus 65536; max clients 10; session event field order incl. optional version.
- CORE 05: ToggleState names exist; heartbeat interval; CNC/mark file names not re-checked.
- CORE 01 spot checks: TERM_MIN 64 KiB / MAX 1 GiB; page min 4 KiB / max 1 GiB; metadata length = page (4096) so file end 0x31000 for 64 KiB terms; MTU default 1408; DATA header 32; to-clients 1 MiB + 128 trailer; counters values 1 MiB (so 8192 x 128 B, SKILL's arithmetic note is correct); error log 1 MiB.
- CORE 02 spot checks: image liveness 10 s, client liveness 10 s, unblock timeout 15 s, publication connection timeout 5 s, initial window 128 KiB.
- CORE 03 spot checks: segment length default 128 MiB; file I/O max length default 1 MiB (`Archive.java:231,272`).
- Trace: template ids 24/21/22/1; version numbers; JoinLog stream/role/maxLogPosition semantics; leader aeron-spy; ExtendRecording on restart; standby-snapshot connection; replay length covers multiple terms; quorum = leader+1 follower; REDIRECT detail = ingress endpoint list of all members, sent from slowTick (10 ms tick explains the 18-21 ms delay: `ConsensusModuleAgent.java:72,357`).

## F. Still unverifiable / open
1. Why leader node-1 closed without commitLogPosition 13 ms after TerminationPosition with node-0 down (A7).
2. Why the leader's CommitPosition lands 1-3 ms after each follower AppendPosition in the trace (no code coupling found; likely phase locking or an instrumented build "TafLogger").
3. CORE 01-03 byte-layout rows (cnc header 48 B/aligned 128, metadata offsets 0x80/0x88/0x8C/0x100.., frame header offsets, term-window formulas, SETUP interval 100 ms, "5 x SM timeout" linger, replaySessionId bit layout, Archive counters) were not checked in this pass; assign to the Transport/Archive verifiers.
4. Replay stream 103 / replay channel `aeron:ipc` default and ingress/egress stream ids 101/102 (client config): not located in this pass.
5. Archive control stream 10 / 20 and recording-signal EXTEND/REPLICATE_END codes: not enumerated.
6. SessionOpenEvent exact block length 36 and frame math are DERIVED from XML (no sbe-generated check run).

## G. Confidence notes
- Election.java line ranges in D2 for FOLLOWER_BALLOT / LEADER_LOG_REPLICATION / LEADER_REPLAY (742-800) were read directly; the onNewLeadershipTerm branch list (397-500) was read only up to the FOLLOWER_LOG_REPLICATION decision, the remaining branches (REPLAY / CATCHUP_INIT) are described from the trace plus method names, not read line by line.
- B2/B3 were not checked against master beyond the schema header and one grep; treat as unverified.
- A7 and F1 are explicitly open; do not paste A7 as fact into the skill without more investigation.
