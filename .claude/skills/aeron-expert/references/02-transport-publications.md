# Chapter 02 - Aeron Transport: IPC and Network Publications, Protocol and Flow

This chapter uses the Java Media Driver in Aeron **1.44.0** as its baseline. Tagged source references identify implementation or schema evidence. Later behavior and worked examples carry their own labels.

Sources: theaeronfiles.com pages `aeron-transport/ipc-publications/connecting`, `aeron-transport/ipc-publications/sending-and-receiving`, `aeron-transport/network-publications/connecting`, `.../sending`, `.../receiving`, `aeron-transport/multiple-destinations` (Aeron late-2023). Tags such as `[src: net/connecting]` map to those pages (`ipc/connecting`, `ipc/send-recv`, `net/connecting`, `net/sending`, `net/receiving`, `mdc`).

Network examples assume an ordinary unicast publication with one receiver and no spies, unless stated. Channel URIs and context values can override property defaults.

---

## 0. Vocabulary and the cast of agents

This section fixes the actors and objects used by every sequence later.

| Actor / object | Where it runs | Role |
|---|---|---|
| Application thread | client process | Calls Aeron Client API (`addPublication`, `addExclusivePublication`, `addSubscription`, `offer`, `tryClaim`, `poll`). |
| Client Conductor | client process (part of Client API; application thread loops in it while waiting for a response, until a timeout) | Writes commands to the to-driver buffer; polls the to-clients buffer; creates Publication/Subscription/Image API objects. |
| Driver Conductor | media driver, own duty cycle | Polls the to-driver buffer; creates log buffers, counters, endpoints, `NetworkPublication`/`IpcPublication`/`PublicationImage`, links; updates `pub-pos`/`pub-lmt`; detects gaps; updates `rcv-pos`; cleans log buffers; once-per-second timers; writes responses to to-clients buffer. |
| Sender | media driver thread | Services `NetworkPublication`s: sends SETUP, DATA/PAD frames, heartbeats; polls `SendChannelEndpoint`s for SM, NAK, RTTM from receivers; sets `snd-pos`, `snd-lmt`, `snd-bpe`. |
| Receiver | media driver thread | Polls `ReceiveChannelEndpoint`s; handles SETUP, DATA, PAD, RTTM (inbound); copies packets into Image log buffers; updates `rcv-hwm`; sends NAKs and SMs on request of the conductor. |

Shared memory objects (all in `cnc.dat` unless stated):
- **to-driver buffer** = a `ManyToOneRingBuffer` (Agrona) used for client -> driver commands. Also the single source of unique ids: `nextCorrelationId()` is taken from it. [src: net/connecting] https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/ringbuffer/ManyToOneRingBuffer.java
- **to-clients buffer** = a broadcast buffer written with a `BroadcastTransmitter` (Agrona); driver -> all clients. Messages for other clients are ignored by a client. [src: net/connecting] https://github.com/aeron-io/agrona/blob/master/agrona/src/main/java/org/agrona/concurrent/broadcast/BroadcastTransmitter.java
- **counters** section of cnc.dat: all `pub-*`, `snd-*`, `rcv-*`, `sub-pos`, `rcv-channel` counters, plus system-wide counters.
- **Publication log buffer**: `.../publications/<registrationId>.logbuffer` (e.g. `/dev/shm/.../publications/23.logbuffer` on Linux). 3 terms + metadata.
- **Image log buffer**: `.../images/<registrationId>.logbuffer` (e.g. `images/51.logbuffer`). Replica of the publication log buffer on the receiving machine. Metadata is NOT replicated over the wire; it is initialised with static data (StreamId, SessionId etc.); the **tail counters and activeTermCount are not used in an Image**. [src: net/receiving]
- **loss-report.dat**: file where the Driver Conductor records gaps that persist past their deadline. [src: net/receiving]

**registrationId**: "just a unique id for something created within Aeron". The Driver Conductor reuses the client's `correlationId` of the add-publication/add-subscription command as the registrationId of the created object. Images (which are created by the driver, not by a client command) get their registrationId by calling `nextCorrelationId()` on the to-driver ring buffer too. Because there is one id source, registrationIds show the creation order of objects across the whole driver. [src: net/connecting]

In the worked examples: Publication correlationId/registrationId = **23**, Subscription = **47**, Image = **51**; initialTermId = **1005**. [src: net/connecting, net/sending]

### Object-type quick map (Java driver/client classes cited by the source)

| Concept | Class | URL |
|---|---|---|
| Network publication in driver | `NetworkPublication` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/NetworkPublication.java |
| IPC publication in driver | `IpcPublication` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/IpcPublication.java |
| Send endpoint (UDP channel for sending; also receives SM/NAK/RTTM) | `SendChannelEndpoint` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/media/SendChannelEndpoint.java |
| Receive endpoint (UDP channel for receiving) | `ReceiveChannelEndpoint` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/media/ReceiveChannelEndpoint.java |
| Driver-side image | `PublicationImage` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/PublicationImage.java |
| Subscription registration (network) | `NetworkSubscriptionLink` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/NetworkSubscriptionLink.java |
| Subscription registration (IPC) | `IpcSubscriptionLink` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/IpcSubscriptionLink.java |
| `rcv-channel` counter type | `ReceiveChannelStatus` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/status/ReceiveChannelStatus.java |
| Client publication (multi-thread) | `ConcurrentPublication` | https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ConcurrentPublication.java |
| Client publication (single thread) | `ExclusivePublication` | https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/ExclusivePublication.java |
| Client subscription | `Subscription` | https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/Subscription.java |
| Callbacks | `AvailableImageHandler`, `UnavailableImageHandler` | https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/AvailableImageHandler.java , https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/java/io/aeron/UnavailableImageHandler.java |
| Unicast flow control | `UnicastFlowControl` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/UnicastFlowControl.java |
| Initial window default | `Configuration.INITIAL_WINDOW_LENGTH_DEFAULT` | https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/main/java/io/aeron/driver/Configuration.java |

---

## 1. Counters, positions and limits (the flow-control model)

This section is the single catalogue of every counter named by the six pages. Positions are **absolute byte counts starting at 0** (not term-relative). There are three chains: the *publisher side* (pub-*), the *sender side* (snd-*, network only), the *receiver/subscriber side* (rcv-*, sub-pos).

### 1.1 Publication-side counters (created by Driver Conductor; exist for both network and IPC publications)

| Counter | Meaning | Written by | Used as input? |
|---|---|---|---|
| `pub-pos` | Publisher position: position after the last Frame written (absolute bytes). Set by the Driver Conductor to the current tail counter (TC0 in the examples; the active term's tail) in the background. | Driver Conductor (tail counters are advanced by the application) | NO - "recorded in the cnc.dat file for info, but is not used as input into anything". Just easier than digging out the tail counter. |
| `pub-lmt` | Publisher admission limit. The client compares the starting position with this limit. A successful offer can advance beyond it when the reserved frames cross the limit. | Driver Conductor | Client offer and tryClaim |

### 1.2 Sending-side counters (network publications only; no `snd-*` for IPC)

| Counter | Meaning | Written by |
|---|---|---|
| `snd-pos` | Sender's position: position the Sender has sent up to (absolute bytes). | Sender (after sending a packet). |
| `snd-lmt` | Sender flow-control limit. The send path stops at this bound and records transitions into flow control with `snd-bpe`. | Sender |
| `snd-bpe` | Sender back-pressure events. Counted once after a successful send until a subsequent send can rearm the counter. Also increments the system `SENDER_FLOW_CONTROL_LIMITS` counter. | Sender |

### 1.3 Receiving-side counters (per Image; stored in cnc.dat; keyed by the *Image's* registrationId)

| Counter | Meaning | Written by |
|---|---|---|
| `rcv-pos` | Highest **contiguous** position the Receiver has reached rebuilding the Image (no gaps). Frames can be read up to this. | Driver Conductor (walks forward; see 6.5). |
| `rcv-hwm` | Highest absolute position the Receiver has reached **including gaps** - a literal high-water mark; there may be missing frames below it. | Receiver on every packet insertion ("incremented" on DATA receipt). |

### 1.4 Subscription-side counter

| Counter | Meaning |
|---|---|
| `sub-pos` | Position up to which a Subscription has returned fragments to the application **from one particular Image**. One `sub-pos` per (Subscription, Image) pair; registrationId = the Subscription's registrationId (e.g. `sub-pos(47)`). A Subscription "does not have any counters of its own per se". The final act of a poll is updating `sub-pos`. |
| `rcv-channel` | `ReceiveChannelStatus` counter returned in SubscriptionReady, holding the 'connected' status of the `ReceiveChannelEndpoint`. |

### 1.5 Related system counters named in these pages

| System counter | When incremented |
|---|---|
| `SENDER_FLOW_CONTROL_LIMITS` | whenever any publication's `snd-bpe` is incremented |
| `UNBLOCKED_PUBLICATIONS` | when a blocked message (tryClaim never committed, >15 s) is replaced with a PAD frame |
| `SHORT_SENDS` | when the Sender fails to send the complete packet (a short UDP send) |

### 1.6 Limit formulas (the heart of flow control)

[official: NetworkPublication.java:666–703; IpcPublication.java:340–400; Configuration.java:1198–1228 @1.44.0] In the no-spy unicast example, the network consumer position is `snd-pos`. In a deployment with spies the driver takes the minimum of sender and spy positions. For IPC, the limit update is hysteretic and uses the slowest current subscriber. The IPC consumer position tracks the maximum observed subscriber position and never moves backwards.

| Limit | Formula | Who computes |
|---|---|---|
| `snd-lmt` (network) | output of the flow-control algorithm (e.g. `UnicastFlowControl`) fed with `min(sub-pos)` and `receiverWindowLength` from the latest SM (`min(sub-pos) + receiverWindowLength` is the plain unicast intent (DERIVED); source only says "puts ... into a flow control algorithm ... sets snd-lmt to the result") | Sender thread on SM receipt |
| `pub-lmt` (network, required receivers or simulated connections with a spy) | `min(snd-pos, spy positions...) + termWindowLength`, applied when above the current limit | Driver Conductor |
| `pub-lmt` (network, neither connection condition met) | `snd-pos` (no room to publish) | Driver Conductor |
| `pub-lmt` (IPC, connected) | `min(sub-pos) + termWindowLength`, applied when above the trip limit; then the trip limit is raised by a further eighth of the window | Driver Conductor |
| `receiverWindowLength` in SM | Default: `Configuration.INITIAL_WINDOW_LENGTH_DEFAULT` = **128 KB**, or **half a term length, whichever is smallest**, unless overridden | Receiver / PublicationImage |
| Image clean position | `min(sub-pos) - termLength` | Driver Conductor (receiver side) |
| Network publication clean position | Minimum of sender and participating local spy positions, minus one term. Without participating spies, the bound is `snd-pos - termBufferLength`. | Driver Conductor (sender side) |
| IPC publication clean position | up to `min(sub-pos)` (more aggressive) | Driver Conductor |
| Conductor rebuild walk start | Maximum of the previous rebuild position and the highest subscriber position | Driver Conductor |
| Join position | New receiver Image uses SETUP position; an additional subscription joins an existing image at the minimum of rebuild and subscriber positions | Driver Conductor |

Back-pressure chain (network): slow Subscriber -> low `min(sub-pos)` in SM -> `snd-lmt` doesn't advance -> `snd-pos` stuck -> `pub-lmt = snd-pos + termWindowLength` in this no-spy example stuck -> publisher gets `BACK_PRESSURED`. "A slow Subscriber ultimately causes back-pressure on the publisher." [src: net/sending, ipc/send-recv] The Driver Conductor linking pub-lmt to snd-pos is what ties the ability to publish to the ability to send.

---

### 1.7 Sender and receiver control strategies

[official: FlowControl implementations; StaticWindowCongestionControl.java; ext/CubicCongestionControl.java @1.44.0]

Sender side (`FlowControl` impls, selected by `fc=` URI or `aeron.unicast.flow.control.strategy` default `UnicastFlowControl`, `aeron.multicast.flow.control.strategy` default `MaxMulticastFlowControl`; `Configuration.java:420-437`):
- unicast / `max`: `snd-lmt = max(snd-lmt, consumptionPosition + receiverWindowLength)` from the latest SM (`UnicastFlowControl.onStatusMessage`; `MaxMulticastFlowControl.java:89`, so the FASTEST receiver drives it). Never decreases. Max retransmit length multiple: unicast 16, max 4 windows.
- `min` tracks each receiver’s advertised position plus window and removes stale or EOS receivers. On status messages, it holds the current limit until the group minimum is met, then uses the greater of the current limit and the tracked minimum. With an empty eligible group it uses the incoming status message’s position plus window for that comparison. On idle, a nonempty eligible group can reduce the limit to the tracked minimum, subject to the temporary setup limit. [official: AbstractMinMulticastFlowControl.java:158–191,241–291 @1.44.0]
- `tagged` uses the same limit and idle rules for receivers whose status message has the matching group tag. Configure it via `fc=tagged,g:<tag>[/<minSize>],t:<timeout>`. The receiving URI uses `rgtag=` or `aeron.receiver.group.tag`; the sender defaults come from `aeron.flow.control.group.tag` and `aeron.flow.control.group.min.size` (0). The required-receiver count participates in the publication connection check.

Receiver side congestion control (`aeron.CongestionControl.supplier`, URI `cc=`; default `DefaultCongestionControlSupplier`):
- `static` (default, `StaticWindowCongestionControl`): window fixed = `min(rcv-wnd or initialWindowLength, termLength/2)`, never measures RTT.
- `cubic` measures its window in MTUs, with `maxCwnd = receiverWindowLength / MTU` and `cwnd = min(10, maxCwnd)` initially. On loss it sets `w_max = cwnd`, computes `K = cbrt(w_max × 0.2 / 0.4)`, reduces the window to `max(1, floor(cwnd × 0.8))`, and forces a status message. Growth follows the cubic curve with optional TCP mode. The window-update interval stays at the configured initial RTT (100 µs by default). RTT probes are optional; their timeout is four times the greater of the measured and initial RTT. [official: CubicCongestionControl.java:122–135,197–202,218–251 @1.44.0]

## 2. Client <-> driver command and event sequence (CnC protocol as seen in these pages)

All client/driver coordination goes through `cnc.dat`: client -> driver via the **to-driver** `ManyToOneRingBuffer`, driver -> client(s) via the **to-clients** broadcast buffer, counters in the counters section. Message names used by the source:

| Direction | Message name (as in source) | Contents mentioned in source |
|---|---|---|
| client → driver | PublicationMessageFlyweight | ADD_PUBLICATION (0x01) or ADD_EXCLUSIVE_PUBLICATION (0x03); both carry channel, stream id and correlation id. |
| client -> driver | `SubscriptionMessage` ("add subscription") | Channel, StreamId (implied), correlationId (e.g. 47). |
| driver → client | PublicationBuffersReadyFlyweight | ON_PUBLICATION_READY (0x0F03) or ON_EXCLUSIVE_PUBLICATION_READY (0x0F06); carries correlation and registration ids, session and stream ids, limit and channel status counter ids, and log filename. |
| driver -> client | `SubscriptionReady` | registrationId (47); for network subscriptions also the id of the `rcv-channel` counter (`ReceiveChannelStatus`). For IPC the source mentions only registrationId 47. |
| driver -> client (unsolicited) | `ImageReady` (e.g. `ImageReady(47, 51)` network, `ImageReady(47, 23)` IPC) | subscription registrationId, image/publication registrationId, log buffer filename, id of the `sub-pos` counter. One `ImageReady` per interested Subscription. |
| driver -> client (unsolicited) | "Image no longer available" message (name not given; source says "a message to the ClientConductor to tell it that the Image is no longer available") | triggers `UnavailableImageHandler`. |

Client conductor behaviour:
- Gets `correlationId = nextCorrelationId()` from the to-driver ring buffer, writes the command, then the **application thread loops in the Client Conductor (until a timeout) polling the to-clients buffer for a response carrying that correlationId**. Responses for other clients/correlationIds are ignored.
- Unsolicited messages (ImageReady, image-unavailable) are picked up when the Client Conductor next polls the to-clients buffer.
- The Publication API object **opens the log buffer file and maps it into memory**; after that, publishing is directly into shared memory (no further driver message per message).
- Image objects on the client are **per Subscription** even if there is a single log buffer file (two Subscriptions => two Image objects over one log buffer).

---

### 2.1 Command and event ids and packed fields

[official: client/command/ControlProtocolEvents.java and flyweight classes @1.44.0]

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
| ON_AVAILABLE_IMAGE (ImageBuffersReadyFlyweight) | 0 correlationId i64 (image registrationId); 8 sessionId i32; 12 streamId i32; 16 subscriptionRegistrationId i64; 24 subscriberPositionId i32; 28 logFileLength i32 + name; then pad the name to 4-byte alignment before sourceIdentityLength i32 + source identity |
| ON_UNAVAILABLE_IMAGE (ImageMessageFlyweight) | 0 correlationId i64; 8 subscriptionRegistrationId i64; 16 streamId i32; 20 channelLength i32; 24 channel |
| ON_OPERATION_SUCCESS | 0 correlationId i64 (8 bytes) |
| ON_ERROR (ErrorResponseFlyweight) | 0 offendingCommandCorrelationId i64; 8 errorCode i32; 12 messageLength i32; 16 message |
| ON_COUNTER_READY / ON_UNAVAILABLE_COUNTER (CounterUpdateFlyweight) | 0 correlationId i64; 8 counterId i32 |
| ON_CLIENT_TIMEOUT | 0 clientId i64 |

The driver ErrorCode values are UNUSED 0, INVALID_CHANNEL 1, UNKNOWN_SUBSCRIPTION 2, UNKNOWN_PUBLICATION 3, CHANNEL_ENDPOINT_ERROR 4, UNKNOWN_COUNTER 5, UNKNOWN_COMMAND_TYPE_ID 6, MALFORMED_COMMAND 7, NOT_SUPPORTED 8, UNKNOWN_HOST 9, RESOURCE_TEMPORARILY_UNAVAILABLE 10, GENERIC_ERROR 11 and STORAGE_SPACE 12. Later releases add static counter commands (1.45), image rejection (1.47) and further commands. Check ControlProtocolEvents.java and ErrorCode.java at the deployed tag.

## 3. Network publication: connection setup (full numbered sequences)

What this is: A Network Publication (sender side) repeatedly sends a SETUP frame **every 100 ms** until the receiving side answers with a Status Message (SM). The receiving side, once a Subscription exists, listens for SETUP; on receipt it creates an Image and replies with an SM; at that point the connection is established. Creation order of Publication and Subscription does not matter. [src: net/connecting]

### 3.1 Creating a Network Publication (sending machine) - 12 animation steps
1. Application calls `Aeron.addPublication(channel, streamId)` (ConcurrentPublication) or `Aeron.addExclusivePublication(channel, streamId)` (ExclusivePublication). Handled by Client Conductor.
2. Client Conductor takes `correlationId = nextCorrelationId()` from the to-driver `ManyToOneRingBuffer` (say 23) and writes a `PublicationMessage` (Channel, StreamId, correlationId 23) into the to-driver buffer.
3. Application thread loops in the Client Conductor (until a timeout), polling the to-clients buffer for a response with correlationId 23.
4. Driver Conductor duty cycle polls the to-driver buffer and finds the PublicationMessage.
5. Driver Conductor creates a `SendChannelEndpoint` for the Channel if no other Publication has created one already. It manages sending on the underlying `UdpChannel`, and also **receives SM, NAK and RTTM response messages from the Receiver**. It is handed to the Sender.
6. Driver Conductor uses correlationId 23 as registrationId and creates the Publication log buffer using the registrationId in the filename: `.../publications/23.logbuffer`. (`isConnected=false` in the metadata; Terms zeroed.)
7. Driver Conductor creates the publishing counters `pub-pos`, `pub-lmt` and the sending counters `snd-pos`, `snd-lmt`, `snd-bpe`.
8. Driver Conductor creates a `NetworkPublication` object (given references to counters and log buffer).
9. Driver Conductor tells the Sender about it; the Sender adds it to its service list. From now when serviced it **sends a SETUP message on its Channel every 100 ms** until a response.
10. Driver Conductor writes `PublicationBuffersReady` (correlationId 23, registrationId 23, log buffer filename...) to the to-clients buffer via `BroadcastTransmitter`.
11. Client Conductor, on next poll of to-clients, reads the response with correlationId 23 (ignoring other clients' messages).
12. Client Conductor creates the `ConcurrentPublication`/`ExclusivePublication` with registrationId 23; it opens + mmaps the log buffer; returned to the application (usable once connected).

### 3.2 Creating a Subscription (receiving machine) - 9 steps
There is only one kind of Subscription, handling all publication types. Subscriptions are **not thread safe** (one thread only), but multiple Subscriptions for the same Channel+StreamId are allowed.
1. Application calls `Aeron.addSubscription(channel, streamId)`; Client Conductor writes a `SubscriptionMessage` (correlationId say 47) to the to-driver buffer and waits.
2. Driver Conductor polls to-driver and reads the SubscriptionMessage.
3. Because the channel is a network channel it needs a `ReceiveChannelEndpoint` (handles messages from the underlying UDP channel). Created if not already existing (messages for different StreamIds can share a Channel, so an earlier Subscription may have created it).
4. Driver Conductor creates a `NetworkSubscriptionLink` (used to find matching Subscribers whenever a new Publication/Image appears); registrationId = correlationId 47.
5. Driver Conductor tells the Receiver to start looking out for messages on the ReceiveChannelEndpoint for the Subscription's StreamId.
6. Driver Conductor sends `SubscriptionReady` (registrationId 47 + id of the `rcv-channel` counter, a `ReceiveChannelStatus`, giving 'connected' status of the endpoint).
7. If other Subscriptions already exist for the same Channel+StreamId and Image files exist, those Images would be linked to this Subscription now (not the case in the example).
8. Client Conductor polls to-clients and reads SubscriptionReady.
9. Client Conductor creates the `Subscription` API object and returns it. The app can poll but gets nothing until linked to Image log buffers (happens after the Publication connects).

### 3.3 Setup connection - receiving side (SETUP arrives) - 9 steps
Note: many Network Publications (one or more sending machines) may target the same Channel+StreamId; **each gets its own Image log buffer** on the receiver. Multiple Subscriptions on the receiver share the same Image files.
1. Receiver receives a SETUP frame from the sending machine (matching a Subscription it listens for) and asks the Driver Conductor to **create a Publication Image** (`createPubImage()`), a replica of the sender's log buffer.
2. Driver Conductor creates a `sub-pos` counter for **every SubscriptionLink matching the Channel and StreamId** in the SETUP (registrationId = that Subscription's, e.g. 47). Two subscriptions created before SETUP => two `sub-pos` counters.
3. Driver Conductor creates the Image log buffer file `images/51.logbuffer`. The Image needs its own registrationId (51), obtained via `nextCorrelationId()` from the to-driver ring buffer.
4. Driver Conductor creates `rcv-pos(51)` and `rcv-hwm(51)` counters (keyed by the Image's registrationId).
5. Driver Conductor creates a `PublicationImage` object and gives a reference to the Receiver (so the Receiver can forward data packets to it). It's used by both the Conductor and Receiver threads, which may run on different threads, so care is taken over which parts each uses.
6. Part of the Receiver's duty cycle asks each PublicationImage to send an SM if it needs one; this one hasn't sent one before so it does. The SM contains a **window length** field = how many more bytes the Receiver will accept for this PublicationImage right now.
7. Driver Conductor sends `ImageReady(47, 51)` to the Client Conductor (one per interested Subscription), containing the Image log buffer filename and the `sub-pos` counter id.
8. Client Conductor polls to-clients for unsolicited messages, reads ImageReady, creates an `Image` object (specific to Subscription 47) managing the Image log buffer and `sub-pos` counter.
9. Image added to the Subscription. A Subscription with several Images has a `sub-pos` for each. If `addSubscription()` was given an `AvailableImageHandler` (and `UnavailableImageHandler`), the AvailableImageHandler is called now.

### 3.4 Setup connection - sending side (SM arrives) - 3 steps
1. Sender duty cycle polls each `SendChannelEndpoint` for response messages (SM, NAK, RTTM). On an SM it hands it to the `NetworkPublication` (still on the Sender thread), looked up by **SessionId and StreamId in the message**.
2. SM carries the receiver window field. NetworkPublication (Sender thread) uses it to set `snd-lmt`; if the Sender hits `snd-lmt` it increments `snd-bpe`. It also sets **`isConnected=true`** in the log buffer metadata.
3. Next Driver Conductor duty cycle checking the NetworkPublication sets `pub-lmt = snd-pos + termWindowLength` in this no-spy example (0 + half a term). Connected: client can publish. After connecting, the Receiver sends SMs periodically so the Sender can raise `snd-lmt`.

### 3.5 Multiple Publications to one Subscription
A second Publication for the same Channel+StreamId with a **different SessionId** (i.e. an Exclusive Publication, or one from a different machine) sends its own SETUP; the receiver creates a **new Image** (different SessionId) linked to the existing Subscription. Application `poll()` polls each connected Image **round-robin (first one differs each time)**. [src: net/connecting] (The receiving page says "non-predictable order".)

### 3.6 Connection protocol summary (ASCII timeline)
```
 Sending machine                                        Receiving machine
 app:addPublication -> to-driver(PublicationMessage#23)
 DriverConductor: SendChannelEndpoint, 23.logbuffer, pub-*/snd-*,
                  NetworkPublication, tell Sender
 DriverConductor: to-clients(PublicationBuffersReady#23)
 Sender --SETUP (every 100 ms)--------------------------->  (no sub yet: ignored/ no image)
                                                             app:addSubscription -> to-driver(SubscriptionMessage#47)
                                                             DriverConductor: ReceiveChannelEndpoint, NetworkSubscriptionLink#47
                                                             to-clients(SubscriptionReady#47, rcv-channel counter id)
 Sender --SETUP-------------------------------------------> Receiver -> createPubImage
                                                             images/51.logbuffer, sub-pos(47), rcv-pos(51), rcv-hwm(51), PublicationImage
 Sender <------------------------- SM (window length)------- Receiver (PublicationImage asked to send SM)
 Sender: snd-lmt set, isConnected=true                       to-clients(ImageReady(47,51)) -> Image added to Subscription 47
 DriverConductor: pub-lmt = snd-pos + termWindowLength
 app can publish; Sender sends DATA; Receiver sends SMs periodically
```

---

## 4. IPC publication: connection setup

What this is: An IPC publication (`aeron:ipc` channel) is a "subset of Network Publication functionality": same log buffer file, same client protocol, but no Sender, no Receiver, no SETUP/SM/NAK, no `snd-*` and no `rcv-*` counters. The Subscription reads **directly from the Publication log buffer**, which "is identical in content to an Image log buffer". "Connected" status is tracked via `isConnected` in the log buffer metadata but not by network messages. [src: ipc/connecting]

### 4.1 Creating an IPC Publication (Publication before Subscription) - 9 steps
1. Application calls the Client API to create a publication with a Channel URI starting `aeron:ipc`; Client Conductor gets `nextCorrelationId()` (23), writes a `PublicationMessage` into cnc.dat's to-driver buffer (`addPublication()`).
2. Driver Conductor reads the message.
3. As for network publications it creates a Publication log buffer (`publications/23.logbuffer`); `isConnected=false` in metadata (for IPC this tracks whether a Subscription exists for the Publication).
4. Driver Conductor creates the publishing counters `pub-pos` and `pub-lmt` only ("There are no Sending related counters").
5. Driver Conductor creates an `IpcPublication` (given refs to counters + log buffer).
6. Driver Conductor writes `PublicationBuffersReady` (correlationId 23, registrationId 23, log buffer filename, ...) to to-clients via the BroadcastTransmitter.
7. Driver Conductor checks whether any Subscriptions already exist for this Publication; if yes they are linked (same process as in 4.2). None in this example.
8. Client Conductor's next poll of to-clients reads `PublicationBuffersReady` with correlationId 23.
9. Client Conductor creates the Concurrent/ExclusivePublication (registrationId 23), maps the file, returns it (publishable once connected to a Subscription).

### 4.2 Creating an IPC Subscription - 9 steps
1. App calls `Aeron.addSubscription(channel, streamId)`; Client Conductor writes `SubscriptionMessage` (correlationId say 47) to to-driver; waits.
2. Driver Conductor reads the SubscriptionMessage and creates an `IpcSubscriptionLink`; used to find matching Subscribers whenever a new Publication is created; registrationId 47.
3. Driver Conductor sends `SubscriptionReady` (registrationId 47).
4. Client Conductor reads it, creates `Subscription` API object, returns it. Polling yields nothing yet - not linked to any Publication log buffer.
5. Driver Conductor looks for matching `IpcPublication`s (finds 23). It creates a **`sub-pos`** counter (for this Subscription/Publication pair) and sets **`isConnected=true`** in the Publication log buffer metadata.
6. Driver Conductor sends `ImageReady(47, 23)` ("Image (Publication 23) is ready for Subscription 47"), containing the Publication log buffer filename and the `sub-pos` counter id.
7. Client Conductor reads the ImageReady from the unsolicited stream and creates an `Image` object (specific to Subscription 47; more Subscriptions => an Image object each, still one log buffer).
8. Image added to Subscription; polling now returns fragments in the Publication log buffer.
9. On the next Driver Conductor duty cycle for the IpcPublication, with `isConnected` true, it sets `pub-lmt = min(sub-pos) + termWindowLength` once the candidate limit crosses the trip limit. Publisher can now publish since `pub-lmt > pub-pos` and `isConnected` is true. The IpcPublication has direct access to the `sub-pos` counters (same machine).

### 4.3 IPC vs Network differences (comprehensive)

| Aspect | Network publication | IPC publication |
|---|---|---|
| Channel | `aeron:udp?...` | `aeron:ipc` |
| Driver object | `NetworkPublication` + `PublicationImage` (receiver side) | `IpcPublication` only |
| Subscription link | `NetworkSubscriptionLink` | `IpcSubscriptionLink` |
| Endpoints | `SendChannelEndpoint`, `ReceiveChannelEndpoint` | none |
| Sender/Receiver agents | yes | not involved |
| Setup frames | SETUP every 100 ms, SM, NAK, RTTM | none |
| Counters | pub-pos, pub-lmt, snd-pos, snd-lmt, snd-bpe; rcv-pos, rcv-hwm; sub-pos; rcv-channel | pub-pos, pub-lmt; sub-pos |
| Log buffers | publications/N.logbuffer + images/M.logbuffer | publications/N.logbuffer only (Subscription reads it directly) |
| pub-lmt | `min(snd-pos, participating spy positions) + termWindowLength` when eligible | `min(sub-pos) + termWindowLength` |
| Cleaning | up to the minimum sender/participating-spy position minus one term (retain a term for retransmits). Image cleaned independently to `min(sub-pos) - termLength` | up to `min(sub-pos)` (more aggressive) |
| `isConnected` set by | Driver uses receiver requirements or configured simulated connections with a spy | Driver Conductor when linking Subscription |
| Retransmit/NAK | yes | n/a |

IPC sending/receiving: "pretty much like a Network Publication, without the network parts... no weird gotchas": read the network sending/receiving sections and remove the Sender, the Receiver, Status Messages, all `snd-*` and all `rcv-*` counters. [src: ipc/send-recv]

---

## 5. Publication log buffer and sending (network) - the lifecycle

What this is: how a Publication log buffer evolves from creation through publishing, sending, flow-control updates, cleaning, and disconnect. (Log buffer file layout details are in another chapter - "Log Buffers" page; only what these pages state is recorded here.)

### 5.1 Initial state [src: net/sending]
- Terms zeroed. Metadata: `isConnected=false`, `activeTermCount=0`, `initialTermId` = random number (e.g. 1005). Tail counters TC0, TC1, TC2 are in the metadata.
- **Each tail counter holds the TermId in the top 32 bits and the TermOffset in the low 32 bits.** TC0 starts at `0x3ed00000000` (TermId 1005 = 0x3ED, TermOffset 0). (Hex check: 1005 = 0x3ED; `0x3ED << 32` = `0x3ED_00000000` - DERIVED.)
- Counters: `pub-pos`, `pub-lmt` (publishing); `snd-pos`, `snd-lmt`, `snd-bpe` (sending).
- If the app tried to publish now: `pub-pos == pub-lmt` so it fails; returns `NOT_CONNECTED` because `isConnected` is false (if connected it would return `BACK_PRESSURED`).
- Only an SM can change anything at this stage.

### 5.2 Four significant events (may occur in any order or concurrently; usually different threads)
1. the application attempts to publish a message;
2. the Sender attempts to send some data;
3. the Sender receives a Status Message and updates some counters;
4. the Driver Conductor updates some counters and/or cleans part of the log buffer.

### 5.3 Sender receives a Status Message
Facts:
- Most data flows Sender -> Receiver. The Receiver occasionally sends an SM, providing flow control and back-pressure. **An SM is NOT sent to ack each packet.** An SM is also sent in response to a SETUP, to establish the connection.
- SM contains: the **minimum Subscriber position (slowest)** `min(sub-pos)` and **`receiverWindowLength`**, which unless overridden = `Configuration.INITIAL_WINDOW_LENGTH_DEFAULT` (**128 KB**) or **half a term length, whichever is smallest**.
- Also SM identifies the publication by SessionId + StreamId (Sender looks up the NetworkPublication by these). SM "window length" field = bytes receiver will accept at this moment.
Steps:
1. Sender polls `SendChannelEndpoint`, finds an SM, gives it to the NetworkPublication (Sender thread).
2. NetworkPublication sets `isConnected = true`.
3. Puts `min(sub-pos)` and `receiverWindowLength` into the flow control algorithm (e.g. `UnicastFlowControl`) and sets `snd-lmt` to the result. A lagging Subscriber on the receiving side therefore limits what the Sender can send.
After the first SM: Publication is connected, `snd-lmt` has room, but the application still cannot publish because `pub-lmt` is still zero: it would get `BACK_PRESSURED` (since connected). **The Driver Conductor must run to set `pub-lmt`.** `min(sub-pos)` is zero (nothing sent).

### 5.4 Driver Conductor updates publisher counters
Each Conductor duty cycle, for each NetworkPublication:
1. `pub-pos = TC0` (current tail counter; the app advances the tail, the conductor republishes it as `pub-pos` in the background).
2. When the required receivers are present or spies simulate a connection with at least one spy: `pub-lmt = min(snd-pos, spy positions...) + termWindowLength` when the candidate limit exceeds the current limit. As the Sender advances, so does publisher's limit. An offer can start below pub-lmt and end above it. The sender limits transmission using snd-lmt.
3. Also cleans old data (see 5.9).

### 5.5 Application publishes
1. The publication reserves space for the whole aligned message, including headers and fragmentation. Concurrent writers use atomic fetch-and-add on the active raw tail. The exclusive writer tracks its term offset locally and updates the tail with an ordered write.
2. For each fragment in turn: write the **frame header with a NEGATIVE frame length**, then the fragment body, then **rewrite the length as positive** (this publishes the frame).
3. Consumers (Sender for network; Subscription for IPC) treat a **positive frame length as the signal that a frame is completely written**. They cannot use the tail counter or `pub-pos` since those indicate reserved space only.

### 5.6 offer(), tryClaim(), blocked messages
- `offer()`: the app writes a message to its own buffer and passes it; `offer()` copies into the log buffer (one copy). May **fragment** long messages.
- `tryClaim()`: app passes the message length; Aeron reserves space, writes the frame header with negative length, returns a `BufferClaim` wrapping that area; app writes into it and calls `commit()`, which rewrites the length positive. Zero-copy. **No fragmentation:** the app must not write messages longer than `MTU - Frame header length` (Frame header is 32 bytes per the Log Buffers page).
- **Blocked message**: tryClaim reserved but app never called `commit()` (or failed). If blocked for **over 15 seconds**, the Driver Conductor unblocks by **replacing it with a PAD frame of the same length**; this is why the length is written negative first (not zero). PAD frames are ignored by Subscriptions. Each unblock increments system counter `UNBLOCKED_PUBLICATIONS`.
- `offer()` could fail in the same way but is unlikely (it only copies bytes from a temp buffer); it still writes the negative length first, so both methods behave the same.

### 5.7 Sender sends data
1. Sender looks for Frames starting at `snd-pos`; reads the first 32 bits (frame length) at `snd-pos`.
2. If positive: skip forward that many bytes **after aligning to the 32-byte alignment** and repeat ("like following a linked list of Frame lengths").
3. Stop at: a zero or negative frame length (no more frames), end of term, `snd-lmt`, or the max MTU length.
4. If it found frames, send them **in a single UDP packet**, then update `snd-pos` (e.g. sent 2 of 3 messages because all wouldn't fit in the MTU).
5. It always sends **whole Frames**, so every packet starts with a Frame header; the header acts as a network header (Receiver reads it to find which Image and where to insert).
6. If it fails to send the whole packet: increment `SHORT_SENDS`.
7. After initial connection, the sender emits a 32-byte DATA heartbeat after 100 ms without data or another heartbeat. The encoded frame length is zero.
8. If the available window is too small, the sender records flow control only while the counter is armed by a previous successful send, then disarms it. A later successful send arms it again.

### 5.8 Subsequent SMs
At some point the Receiver sends another SM with new `min(sub-pos)` and `receiverWindowLength`; Sender recomputes `snd-lmt`. If a Subscriber had read only one of two messages, `snd-lmt` advances less, restricting sending. Conductor next sets `pub-pos = TC0`, `pub-lmt = snd-pos + termWindowLength` in this no-spy example (example: 3 messages written, 2 sent: `TC0` and `snd-pos` advanced).

### 5.9 Cleaning (sender side)
- Driver Conductor zeroes old data to prepare the buffer for reuse when Terms rotate.
- A network publication cleans to the minimum of the sender and all spy positions minus one term while it has the required receivers or a spy simulates connection. If it is ineligible and the driver reduces the publisher limit, it cleans through sender position minus one term. The no-spy case uses the sender position. [official: NetworkPublication.java:666–703 @1.44.0]
- Cleaning need not stop at a frame boundary, so the first non-zero bytes in a log buffer are unlikely to be a Frame header.
- NOT done as "wear one, wash one, dry one" (clean one term while using another); now "smaller, more frequent cleans". That is why much of a log buffer file is zeros when debugging.
- Publication and Image log buffers are cleaned at different rates, so oldest messages in one may already be zeroed in the other. [log-buffers page]

### 5.10 Sender-side disconnect (receiver silent or restarted)
This example assumes that spies do not simulate a connection. The connection timeout is 5 seconds since the last SM. The default Conductor timer interval is one second.
1. While servicing each NetworkPublication to send data, the Publication checks if time since the last SM > **5 s**. If so it sets `hasReceivers = false`.
2. When neither the required receiver nor the simulated spy condition holds, the Conductor lowers pub-lmt to snd-pos if the existing limit is higher (no more room for the client to publish).
3. At its resource check, the Conductor updates the publication’s connected flag and log metadata from those same conditions.
4. Client's next write finds no space due to `pub-lmt` and checks why: still connected => `BACK_PRESSURED`; else `NOT_CONNECTED`.
5. The client may keep trying (always fails). If the receiver reconnects, the SM it sends increases `pub-lmt`, giving room, re-establishing the connection.

---

## 6. Receiving (network) - Image, Receiver, Subscription

What this is: The Receiver rebuilds an Image log buffer by copying packets to the position described by each packet's own header; the Driver Conductor tracks gaps/NAKs/SM calculations; Subscriptions read the Image.

### 6.1 Image / Subscription cardinality and counters
- Potential many-to-many between Subscriptions and Images (per Cardinalities page).
- Each Image has `rcv-pos` and `rcv-hwm` (specific to the Image; stored in cnc.dat). A Subscription has a `sub-pos` for each linked Image; each Subscription may be at a different position within an Image.
- Image metadata isn't really used by Subscriptions; initialised with static data (StreamId, SessionId), not copied from sender; tail counters and `activeTermCount` unused.
- Initially: Terms zeroed; `rcv-pos`, `rcv-hwm`, `sub-pos` at the start. A `poll()` returns **0** and never invokes the FragmentHandler; **`poll()` never returns an error code** (unlike publishing), even before linking to any Image.

### 6.2 Five significant events
1. Receiver receives a packet starting with a **DATA, PAD or RTTM** frame and gives it to the Image;
2. the application polls the Subscription;
3. the Driver Conductor looks for gaps, updates `rcv-pos`, cleans the log buffer and calculates the next SM values;
4. the Receiver sends a NAK for a gap detected by the Driver Conductor;
5. the Receiver sends an SM using values calculated by the Driver Conductor.
(A SETUP from a new Publication creating a new Image is out of scope for this single-image view.)

### 6.3 Receiver receives a DATA frame - steps
1. Receiver polls `ReceiveChannelEndpoint`, gets a packet starting with a DATA frame.
2. Uses **StreamId and SessionId** in the frame header to find the Image; passes packet to Image.
3. Image reads **TermId and TermOffset** from the first DATA frame header in the packet and **copies the whole packet** to that position. Safe because multi-frame packets always come from contiguous Frames in the sender's log buffer; later frames "get a free ride" without processing.
4. Because each packet describes its own position, **out-of-order packets are handled by just copying each to its indicated position**; no holding area.
5. `rcv-hwm` updated to highest position written; `rcv-pos` is NOT updated by the Receiver (hot path - get back to receiving).
6. **PAD frames** are handled like DATA frames; a PAD frame is always at the end of a packet and **only the PAD frame header is sent - the zero payload is not transmitted**.
7. Receiver checks each Image to see if the Driver Conductor requested a **NAK**; if so it sends the NAK. The Sender should retransmit the missing Frame(s), which the Receiver handles like any other (insert at correct position).
8. Receiver checks each Image to see if the Conductor requested an **SM**; if so it uses the Conductor-calculated values (min(sub-pos), window length) and sends it.

### 6.4 Application polls the Subscription
1. Subscription polls each of its Images (non-predictable order).
2. Reads the Image at `sub-pos`. First 32 bits = frame length; **positive => frame present** (DATA or PAD). Zeros => no message (terms start zeroed; old frames cleaned before reuse).
3. DATA: fragment passed to the app's `FragmentHandler`. PAD: ignored.
4. `fragmentLimit` (poll parameter) = max fragments to return; reaching it stops reading the Image (e.g. 1).
5. Last action: update `sub-pos` to the position read up to.

### 6.5 Driver Conductor duty on an Image
1. Check rebuild status/gaps: walk `rcv-pos` forward frame by frame until reaching `rcv-hwm` or a gap (missing frames).
2. Start at the maximum of the current rebuild position and the highest subscriber position. The loss detector scans forward from there and the conductor advances rebuild progress. [official: PublicationImage.java:509–538 @1.44.0]
3. If `rcv-pos != rcv-hwm` a gap exists: remember it with a **deadline time**. If still present when the deadline passes: copy gap info into the Image **and write an entry in `loss-report.dat`**. The Receiver is responsible for checking each Image for gap info and sending the **NAK**. The default initial unicast delay is 100 µs and the repeat delay is 10 ms.
4. If no gaps: `rcv-pos = rcv-hwm`.
5. If the slowest Subscription `min(sub-pos)` advanced beyond some threshold (typically beyond a quarter of the window; a changed window or a forced update can also schedule an SM): (a) clean the log buffer to `min(sub-pos) - termLength` (retaining a Term of data behind the slowest Subscription) and (b) schedule the next SM: store `min(sub-pos)` and `windowLength` in the Image for the Receiver to pick up and send.

### 6.6 Join position

[official: DriverConductor.java:287–310; PublicationImage.java:814–823; IpcPublication.java:392–400 @1.44.0]

- A new network Image starts at the absolute sender position computed from the SETUP's active term id and term offset. The Receiver does not request the publication's historical bytes as part of SETUP.
- An additional subscription on an existing local Image joins at the minimum of the rebuild position and the current subscriber positions.
- IPC joins at the minimum of the publication's consumer position and current local subscriber positions. With no current subscriber, it uses the consumer position.

### 6.7 Receiver-side disconnect and PublicationImage state machine
An active image begins draining when all tracked transports signal EOS and the rebuilt position reaches the high-water mark. A closed receive endpoint and packet-liveness timeout also lead to deactivation. The default image liveness timeout is 10 s. [official: PublicationImage.java:440–476,645–675,840–870 @1.44.0]
Steps:
1. When the Receiver services each PublicationImage it first checks whether it is still connected.
2. Packet-liveness expiry or endpoint closure removes the image from packet dispatch before it is deactivated. Clean EOS follows a different path. Once all tracked transports signal EOS and rebuild reaches the high-water mark, the image enters DRAINING and can remain in dispatch while the receiver services it. [official: DataPacketDispatcher.java:236–259; PublicationImage.java:647–671 @1.44.0]
3. Once per second the DriverConductor checks timers on resources including PublicationImages. When the Image is drained (all Subscriptions read all remaining messages) **and** has been in DRAINING for at least **five times the configured SM timeout (1 s with the 200 ms default)**, it moves to **LINGER**.
4. On DRAINING -> LINGER the DriverConductor messages the ClientConductor that the Image is no longer available => `UnavailableImageHandler` is called by the ClientConductor on any Subscription having one.
5. The client may still poll the Subscription; returns nothing (unless another sender's PublicationImage is linked). If the sender reconnects with a new SETUP, a **new PublicationImage** is added and linked, and the Subscription resumes.

State sequence: INIT → ACTIVE → DRAINING → LINGER → DONE. A draining image still serviced by the receiver can publish EOS status messages until removal. LINGER finishes when no subscribers remain or the image liveness timeout elapses.

### 6.8 State/timeout table (all values from the pages)

| Item | Value | Notes |
|---|---|---|
| SETUP send interval | 100 ms | until SM response [src: net/connecting] |
| Sender connection timeout (last SM) | 5 s | sets hasReceivers=false |
| Conductor resource-timer check | once per second | NetworkPublication, PublicationImage |
| Image liveness timeout | 10 s | last packet received |
| DRAINING min time | Five SM timeouts (1 s by default) | then LINGER if drained |
| Blocked message unblock | >15 s | replaced with PAD; UNBLOCKED_PUBLICATIONS |
| Default receiver window | 128 KB or half term, smallest | INITIAL_WINDOW_LENGTH_DEFAULT |
| termWindowLength | Half a term by default and maximum | pub-lmt headroom |

---

### 6.9 Loss detection and retransmission

[official: LossDetector.java; PublicationImage.java; RetransmitHandler.java @1.44.0]

- Receiver Conductor `LossDetector.scan` finds first gap between rebuild position and hwm; when a new gap appears a deadline is set: unicast `aeron.nak.unicast.delay` default 100 us (retry delay = delay * `aeron.nak.unicast.retry.delay.ratio` default 100 = 10 ms) via `StaticDelayGenerator`; per-channel `nak-delay` URI overrides; multicast `OptimalMulticastDelayGenerator(maxBackoff=aeron.nak.multicast.max.backoff 10 ms, groupSize=aeron.nak.multicast.group.size 10)`. On expiry `onGapDetected` -> `PublicationImage` stores loss (termId, termOffset, length) with seqlock counters, writes/updates loss-report entry, and the Receiver (`processPendingLoss`) sends NAK if the stream is reliable, else (`reliable=false`) fills the gap itself (`tryFillGap`, counter LOSS_GAP_FILLS). Unreliable streams never NAK.
- Sender `RetransmitHandler.onNak`: validates offset (invalid -> INVALID_PACKETS counter), clamps retransmit length by `flowControl.maxRetransmissionLength` (16 receiver windows unicast), ignores NAKs overlapping an active DELAYED/LINGERING action, up to 16 concurrent retransmit actions by default in the Java driver; delay = `aeron.retransmit.unicast.delay` (default 0 -> resend immediately), then LINGER `aeron.retransmit.unicast.linger` (10 ms) during which duplicate NAKs are ignored; counters RETRANSMITS_SENT etc.
- Loss report file `loss-report.dat` (1 MiB `aeron.loss.report.buffer.length`), entry aligned to 64 B: 0 observationCount i64; 8 totalBytesLost i64; 16 firstObservationTimestamp i64 (ms); 24 lastObservationTimestamp i64; 32 sessionId i32; 36 streamId i32; 40 channel (len-prefixed ASCII) then source (len-prefixed ASCII). (`driver/reports/LossReport.java`.)

The initial unicast NAK delay default drops to 1 µs in 1.49.0. Check the deployed receiver's channel settings before interpreting gaps between retransmits.

## 7. Frame types and fields mentioned in these pages

The pages mention these frame types and fields but do not give their byte layouts (see the Log Buffers page/chapter for the 32-byte DATA header). Everything below is what is stated.

| Frame | Direction | What the source says |
|---|---|---|
| SETUP | Sender -> Receiver | Sent every 100 ms by each NetworkPublication until the receiver replies with an SM. Triggers Image creation at receiver (new Image per SessionId). Identifies the publication (Channel, StreamId, SessionId - the receiver matches Channel+StreamId to SubscriptionLinks). |
| DATA | Sender -> Receiver | 32-byte header (Log Buffers page): frame length, BES flags, term offset, TermId, StreamId, SessionId etc. Several whole contiguous Frames per UDP packet up to MTU; every packet starts with a frame header. Header contains **StreamId, SessionId** (find Image), **TermId and TermOffset** (placement), and the **EOS** flag (end of stream) in flags. Heartbeats are sent when idle. |
| PAD | Sender -> Receiver | Fills the end of a term (or replaces a blocked message). Only the PAD header is sent over the network; receiver treats like DATA. Ignored by Subscriptions. |
| Status Message (SM) | Receiver -> Sender | `min(sub-pos)` (consumer position), `receiverWindowLength`; looked up by SessionId + StreamId. Also reply to SETUP. Periodic; not per-packet ack. |
| NAK | Receiver -> Sender | Sent by Receiver for a gap the Conductor has detected (and deadline expired). Sender retransmits the missing frame(s). |
| RTTM | both | Receiver requests a measurement; sender echoes with the REPLY flag. Receiver computes elapsed time minus the sender reception delta and passes the result to congestion control. |
| Heartbeat | Sender → Receiver | Header-only DATA datagram with an encoded frame length of 0. Sent after initial connection when idle, by default every 100 ms. |

Receiver-side reaction summary: a packet starting with DATA/PAD/RTTM is given to the Image; SETUP creates an Image; NAK and SM are *sent* by the Receiver; Sender-side endpoint *receives* SM, NAK, RTTM.

Sender flow control and receiver congestion control use the SM consumption position and receiver window. The implementation details are below.

---

### 7.1 Header fields and offsets

[official: client/protocol/*Flyweight.java and NetworkPublicationThreadLocals.java:40–69 @1.44.0]

Common header (HeaderFlyweight): 0 frame_length i32; 4 version i8 (0); 5 flags u8; 6 type u16. Types: PAD 0x00, DATA 0x01, NAK 0x02, SM 0x03, ERR 0x04, SETUP 0x05, RTTM 0x06, RES 0x07, ATS_DATA 0x08, ATS_SM 0x09, ATS_SETUP 0x0A, RSP_SETUP 0x0B, UNCONNECTED_STREAM 0x0C, EXT 0xFFFF. (Chapter calls PAD a "frame type" but gives no value; DATA/PAD share the 32-byte DATA header.)

| frame | length | fields after common header (offset) |
|---|---|---|
| DATA / PAD (DataHeaderFlyweight) | 32 header | 8 termOffset i32; 12 sessionId i32; 16 streamId i32; 20 termId i32; 24 reserved value i64; payload at 32. Flags: BEGIN 0x80, END 0x40, EOS 0x20 (BEGIN_AND_END 0xC0, with EOS 0xE0). Heartbeat = DATA with frame_length 0 (32-byte datagram), termId/termOffset = highest sent position. |
| SETUP (SetupFlyweight) | 40 | 8 termOffset; 12 sessionId; 16 streamId; 20 initialTermId; 24 activeTermId; 28 termLength; 32 mtuLength; 36 ttl. Flag SEND_RESPONSE_SETUP 0x80. |
| SM (StatusMessageFlyweight) | 36 (+ optional ASF/group tag from 36) | 8 sessionId; 12 streamId; 16 consumptionTermId; 20 consumptionTermOffset; 24 receiverWindowLength i32; 28 receiverId i64; 36 application specific feedback / group tag (8 bytes when tagged). Flags SEND_SETUP 0x80, END_OF_STREAM 0x40. |
| NAK (NakFlyweight) | 28 | 8 sessionId; 12 streamId; 16 termId; 20 termOffset; 24 length i32 |
| RTTM (RttMeasurementFlyweight) | 40 | 8 sessionId; 12 streamId; 16 echoTimestampNs i64; 24 receptionDelta i64; 32 receiverId i64. Flag REPLY 0x80. Receiver sends request (no REPLY flag), sender echoes with REPLY; receiver computes `rtt = now - echoTimestamp - receptionDelta`. |
| RSP_SETUP (ResponseSetupFlyweight) | 20 | 8 sessionId; 12 streamId; 16 responseSessionId (response channels, 1.44) |
| RES (resolution entry, name resolver gossip) | per entry | 0 resType u8 (IP4_MD 0x01, IP6_MD 0x02); 1 flags (SELF 0x80); 2 udpPort u16; 4 ageInMs i32; 8 address (4 or 16 bytes); then a 2-byte name length and name bytes, with entry size aligned to 8 |

The Java 1.44.0 sources reserve type 4 (ERR). Later versions define an ErrorFlyweight. See §8.8 in the transport memory chapter for release-specific header flags.

## 8. Multiple Destinations (MDC)

[official: UdpChannel.java, SendChannelEndpoint.java and ControlMode.java @1.44.0] Dynamic control requires a control endpoint. An SM from a new receiver identity and port establishes a dynamic destination. The dynamic tracker expires a destination after five seconds without updates. Manual destinations come from add/remove commands and stale endpoints are subject to re-resolution. RESPONSE mode uses the response channel's session handshake. Receive-side add/remove commands have their own ids (§2.1).

What this is: Two different features share the "multiple destinations" name: (A) **MDC Publications** - the sender sends to multiple receiving machines; (B) **Multi-Destination Subscriptions** - one Subscription listens on multiple endpoints (used by Replay Merge). [src: mdc] Wiki reference: https://github.com/aeron-io/aeron/wiki/Multiple-Destinations

### 8.1 MDC publications: modes (planned diagrams)
An MDC publication is in either **dynamic** or **manual** mode. Three intended diagrams:
1. Normal publication/subscription: show channel string; SMs and NAKs flow to the publication's endpoint.
2. **Dynamic mode**: publication has a control address, e.g. `aeron:udp?control=localhost:40456|control-mode=dynamic`. SMs and NAKs go to the control address, **along with requests to add new subscriptions**. Subscriptions must specify the `control` address in addition to their own `endpoint` address for receiving data, e.g. subscription channel `aeron:udp?endpoint=localhost:40457|control=192.168.0.1:40456|control-mode=dynamic`.
3. **Manual mode**: the publishing side uses `Publication.addDestination(endpoint)` / `removeDestination(endpoint)`. Example publication channel `aeron:udp?control=localhost:40456|control-mode=manual`; subscriptions **don't need to specify the `control` address**. Example on the publishing side: `Publication.addDestination("aeron:udp?endpoint=localhost:30567")`.

### 8.2 MDC publications: connection model
- Reverse of normal: instead of the Sender sending SETUP to the single Receiver, the Sender **sets up a control channel and listens for Receivers adding themselves** to the Sender.
- On each new message the Sender sends to **all attached Receivers**. **Not broadcast/multicast: n messages are sent for n attached Receivers** (n unicast sends).
- Note "More than one Subscription for an Image on the receiving machine" is separate: MDC is about sending to multiple receiving machines.

### 8.3 Multi-destination Subscriptions
- Normally an Image log buffer is identified by Channel + StreamId + SessionId. The Channel a Receiver listens on for a Subscription is a **destination**.
- A Multi-Destination Subscription has several destinations (e.g. endpoints of Channel 1 and Channel 2, Stream 4); it is **created with no destinations, and destinations can be added/removed later**.
- Diagram: Machine 1 has Publication 1 (Channel 1, Stream 4, Session 56) and Publication 2 (Channel 2, Stream 4, Session 56) with their own publication log buffers; Sender sends over Channel 1 and Channel 2; on Machine 2 the Receiver rebuilds **one** Image log buffer (Channels 1 & 2, Stream 4, Session 56) for Subscription 1.
- This is NOT a ConcurrentPublication (many Publication objects writing one Publication log buffer, replicated to one Image). It is multiple Publication log buffers replicated into **one** Image log buffer, raising questions (competition, overwrite, positions far apart not fitting the same term in the Image).
- It's used in the very constrained scenario of **Replay Merge** (covered in the Archive chapter): Channel 1 = live stream also recorded in Aeron Archive; Subscription 1 wants to start from an earlier position, so it first **replays the recording on Channel 2** (live Channel 1 destination not added yet).
- Safe because messages from Channel 2 at a given position are **identical** to the originals on Channel 1 at that position, so no conflicting content.
- Merge algorithm:
  1. Subscription starts with only Channel 2 as a destination and consumes messages faster than live progresses.
  2. When the Channel 2 position is within **min(term length / 4, 32 MiB)** of the recording position target, the live Channel 1 destination is added; both channels write into the Image. Channel 2 writes earlier positions than Channel 1.
  3. Eventually Channel 2 messages meet the start of Channel 1 messages; then the Channel 2 destination is removed, leaving only live Channel 1.

---

## 9. Consolidated step-by-step: a message's full journey (network)

(Composite of the above; each step already sourced.)
1. App `offer()`/`tryClaim()`: checks `pub-lmt` vs `pub-pos` (+`isConnected`) -> BACK_PRESSURED / NOT_CONNECTED or proceeds.
2. A concurrent publication reserves aligned bytes with atomic fetch-and-add on the raw tail. An exclusive publication advances its local position and updates the tail with ordered writes. The writer publishes the positive frame length after writing the body.
3. Driver Conductor: `pub-pos = tail`; `pub-lmt = snd-pos + termWindowLength` in this no-spy example.
4. Sender: reads frame lengths from `snd-pos`; packs contiguous whole frames up to MTU/term end/`snd-lmt`; sends one UDP packet; sets `snd-pos`; on the first limit encounter after a successful send: increment `snd-bpe` and `SENDER_FLOW_CONTROL_LIMITS`; if idle: heartbeat.
5. Receiver: finds Image by StreamId+SessionId; copies the packet to TermId/TermOffset position; `rcv-hwm` = highest written.
6. The receiver-side conductor starts the rebuild scan at the greater of its existing rebuild position and the largest subscriber position. It records timed-out gaps, cleans old data, and schedules status messages.
7. Receiver: sends NAK if requested; sends SM if scheduled.
8. Sender: gets SM -> flow control -> `snd-lmt`; gets NAK -> retransmits.
9. Subscription `poll()`: reads at `sub-pos`; positive length => deliver DATA, skip PAD; updates `sub-pos`.
10. Back-pressure loop closes via SM -> `snd-lmt` -> `snd-pos` -> `pub-lmt`.

---

## 10. Transport properties and API return values

[official: Configuration.java; Publication.java:57–82 @1.44.0]

| property | default | line |
|---|---|---|
| aeron.term.buffer.length | 16 MiB (min 64 KiB, max 1 GiB; power of 2) | 121-126 |
| aeron.ipc.term.buffer.length | 64 MiB | 131-136 |
| aeron.mtu.length / aeron.ipc.mtu.length | 1408 (multiple of 32; max 65,504 B) | 462-478 |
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

Publication return values are NOT_CONNECTED −1, BACK_PRESSURED −2, ADMIN_ACTION −3, CLOSED −4 and MAX_POSITION_EXCEEDED −5. ADMIN_ACTION can arise while rotating terms. The maximum position is `termLength × 2^31`. The single-frame payload limit is `MTU − 32` and the message limit is `min(termLength / 8, 16 MiB)`.

An untethered subscription goes ACTIVE → LINGER → RESTING → ACTIVE as the driver detaches it from live flow control and later permits it to rejoin. In 1.44.0 there is no separate `aeron.untethered.linger.timeout` property. Later source defines it independently. [official: NetworkPublication.java:927–983 and Configuration.java:638–656 @1.44.0; master Configuration.java:972–977,1976–1978]

## Expert FAQ

1. **How often does a Network Publication send SETUP and until when?** Every 100 ms (while serviced by the Sender), until the receiving side answers with a Status Message. [net/connecting]
2. **Does it matter whether the Publication or the Subscription is created first?** No. Once both exist and the Receiver gets a SETUP, an Image is created and an SM is returned. [net/connecting]
3. **Where does a registrationId come from?** The correlationId of the client's add command (taken via `nextCorrelationId()` from the to-driver ManyToOneRingBuffer) becomes the registrationId; Images, created by the driver, call `nextCorrelationId()` themselves. A single id source reveals creation order. [net/connecting]
4. **What is the name of the file for publication id 23 and image id 51?** `.../publications/23.logbuffer` and `.../images/51.logbuffer` (e.g. under `/dev/shm/...` on Linux). [net/connecting]
5. **Which messages go over the to-driver and to-clients buffers during `addPublication`?** `PublicationMessage` (Channel, StreamId, correlationId) -> to-driver ring buffer; `PublicationBuffersReady` (correlationId, registrationId, log filename...) -> to-clients broadcast buffer.
6. **Which counters does a network publication create, and an IPC publication?** Network: `pub-pos`, `pub-lmt`, `snd-pos`, `snd-lmt`, `snd-bpe` (plus `rcv-pos`/`rcv-hwm` and `sub-pos` on the receiving side per Image/Subscription). IPC: only `pub-pos`, `pub-lmt` (+ `sub-pos` per subscription). [net/connecting, ipc/connecting]
7. **What does `SubscriptionReady` contain?** registrationId (e.g. 47) and for network channels the id of the `rcv-channel` (`ReceiveChannelStatus`) counter reflecting the endpoint's connected status. [net/connecting]
8. **What does `ImageReady` contain and who gets one?** Subscription registrationId + image registrationId (e.g. 47, 51), the image log buffer filename and the `sub-pos` counter id; one per interested Subscription. [net/connecting]
9. **Why can't the app publish right after the first SM?** `snd-lmt` is set and `isConnected=true`, but `pub-lmt` is still 0; the Driver Conductor must run to set `pub-lmt = snd-pos + termWindowLength` in this no-spy example. Until then the offer returns `BACK_PRESSURED`. [net/sending]
10. **Why NOT_CONNECTED vs BACK_PRESSURED?** Both mean `pub-pos` has hit `pub-lmt`; the client then checks `isConnected`: false -> NOT_CONNECTED, true -> BACK_PRESSURED. [net/sending]
11. **What is the default receiver window?** `INITIAL_WINDOW_LENGTH_DEFAULT` = 128 KB or half a term length, whichever is smaller (unless overridden). [net/sending]
12. **What is `termWindowLength`?** The publication headroom. A zero configured window selects half the term; a positive setting is capped at half the term. The network and IPC settings are separate.
13. **Does `pub-pos` affect anything?** No - informational only; the tail counter is the real publisher position. `pub-lmt` is the input. [net/sending]
14. **What is in an SM?** `min(sub-pos)` (slowest subscriber position) and `receiverWindowLength`, addressed by SessionId + StreamId; also sent in response to SETUP; not an ack of each packet. [net/sending]
15. **How is `snd-lmt` computed?** The Sender passes `min(sub-pos)` and `receiverWindowLength` from the SM to a flow-control algorithm (e.g. `UnicastFlowControl`) and sets `snd-lmt` to the result. [net/sending]
16. **What is `snd-bpe`?** The sender records an event when it first encounters a flow-control limit after sending. The next successful send rearms the counter. The same recorded event increments `SENDER_FLOW_CONTROL_LIMITS`.
17. **How is the tail counter encoded and what is TC0's initial value for initialTermId 1005?** TermId in top 32 bits, TermOffset in the low 32: `0x3ed00000000`. [net/sending]
18. **Why is the frame length written negative first?** Reserved-but-unwritten frames are marked by a negative length so consumers don't read them (positive length = completely written) and so a stuck tryClaim can be unblocked by replacing it with a PAD of the same length (a zero length could not carry the size). [net/sending]
19. **When is a blocked message unblocked, and how is it observable?** After 15 s blocked, the Driver Conductor replaces it with a PAD frame of identical length and increments `UNBLOCKED_PUBLICATIONS`. [net/sending]
20. **Is fragmentation supported with `tryClaim()`?** No; the app must keep messages <= `MTU - frame header length` (header 32 bytes). `offer()` fragments. [net/sending]
21. **How does the Sender decide what goes in a packet?** Walks frame lengths from `snd-pos` (aligned to 32 bytes) until zero/negative length, end of term, `snd-lmt`, or max MTU; sends contiguous whole frames in one UDP packet. [net/sending]
22. **What increments `SHORT_SENDS`?** Failure to send a complete packet. [net/sending]
23. **What does the Sender do when it has nothing to send?** After initial connection it sends a heartbeat after 100 ms without data or another heartbeat.
24. **How far back is a network publication cleaned?** The bound is the minimum of sender and participating spy positions minus a term, retaining data for retransmits. [official: NetworkPublication.java:677–702 @1.44.0]
25. **How does the Image clean?** To `min(sub-pos) - termLength`, independent of the Publication buffer (so the oldest message in the two can differ). [net/receiving, log-buffers]
26. **How does IPC cleaning differ?** More aggressive: up to `min(sub-pos)`, as there is no retransmit need. [ipc/send-recv]
27. **How does the sender detect receiver loss and what are the numbers?** The 5 s SM timeout clears `hasReceivers`. Without the required receivers or simulated spy connection, the driver lowers pub-lmt to snd-pos and clears the connected flag at its resource check.
28. **How does the receiver detect sender loss?** It can drain after EOS on all tracked transports and a complete rebuild, on endpoint close, or after the configured packet liveness timeout. See §6.7.
29. **What is the difference between `rcv-pos` and `rcv-hwm`?** `rcv-pos` is the highest contiguous (gap-free) position (readable up to there); `rcv-hwm` is the highest position seen including past gaps. If they differ there's a gap. [net/receiving]
30. **Who updates `rcv-pos`?** The conductor advances it from the greater of the existing rebuild position and greatest subscriber position. The receiver updates `rcv-hwm` as packets arrive.
31. **How are gaps turned into NAKs?** Conductor notes the gap with a deadline; if still present at the deadline it copies gap info into the Image and adds a `loss-report.dat` entry; the Receiver checks each Image for gap info and sends the NAK; the Sender retransmits; the retransmit is inserted at its position like any other packet. [net/receiving]
32. **How does the Receiver handle out-of-order packets?** It copies each packet to the TermId/TermOffset position in its first frame header; no holding area. [net/receiving]
33. **Why are PAD frames small on the wire?** Only the PAD header is sent; the zero payload is not transmitted; PAD is always at the end of a packet. [net/receiving]
34. **What is the join position?** The first subscriber to a newly created receiver Image starts at the SETUP term/offset. Additional subscribers to that Image use its minimum safe position. An IPC subscriber starts at the minimum of consumer and subscriber positions.
35. **Is a Subscription's poll order across images deterministic?** No: round-robin with a varying first Image ("non-predictable"). [net/connecting, net/receiving]
36. **Does `poll()` ever return an error?** No; returns the fragment count (0 if nothing, even before linked to any Image). [net/receiving]
37. **Are the Image log buffer's metadata tail counters used?** No; neither `activeTermCount`; the metadata is initialised with static values (StreamId, SessionId...). [net/receiving]
38. **What happens when two Subscriptions share an Image?** Each has its own `sub-pos` and its own client-side Image object; Conductor creates a `sub-pos` for each matching SubscriptionLink on image creation; the conductor walks from `max(sub-pos)` and cleans/SMs with `min(sub-pos)`. [net/connecting, net/receiving]
39. **Is there an `rcv-*` or Sender involvement for IPC?** No: the Conductor reads `sub-pos` directly: `pub-lmt = min(sub-pos) + termWindowLength`. [ipc/send-recv]
40. **What sets `isConnected` for IPC?** The Driver Conductor sets it true when it links a matching Subscription (creating `sub-pos`). [ipc/connecting]
41. **What's the difference between MDC and a multi-destination subscription?** MDC publication = sender fan-out to many receiving machines via control address / manual destinations (n unicast copies, not broadcast). Multi-destination subscription = one Subscription with several destination endpoints rebuilding a single Image from multiple publication log buffers; used for Replay Merge. [mdc]
42. **Dynamic vs manual MDC control mode?** Dynamic: pub `control=host:port|control-mode=dynamic`; subs specify `endpoint=` and `control=` and add themselves; SMs/NAKs go to the control address. Manual: pub `control-mode=manual`, publisher calls `addDestination`/`removeDestination`; subs needn't give `control`. [mdc]
43. **When is the live destination added during Replay Merge?** When the replay (Channel 2) position is within 1/4 term length of live; the replay destination is removed after it meets the start of the live data. [mdc]
44. **How do I debug an apparently stuck publisher?** Check `isConnected` in metadata, `pub-pos` vs `pub-lmt`, `snd-pos` vs `snd-lmt`, `snd-bpe` and system counter `SENDER_FLOW_CONTROL_LIMITS`; on receiver check `rcv-pos` vs `rcv-hwm` vs `sub-pos` and loss-report.dat. (Synthesis of source facts.)
45. **Why does a log buffer look mostly zero?** Terms start zeroed, and the conductor clears behind the applicable consumer position before reuse. See §1.6.
46. **How many Sender/Receiver/Conductor threads touch a PublicationImage?** The Conductor and the Receiver (possibly different threads) - parts of it are partitioned between them. [net/connecting]
47. **Who sets `isConnected=true` on a network publication and who on IPC?** Sender thread (via NetworkPublication on SM receipt) vs Driver Conductor.

## Quick reference

| Item | Value |
|---|---|
| SETUP interval | 100 ms |
| Sender connection timeout | 5 s since the last SM clears receiver presence. The driver reduces pub-lmt to snd-pos when neither receiver requirements nor the simulated spy condition is met. |
| Conductor resource timer check | Every 1 s by default. Rechecks connection state and timeouts. |
| Image liveness timeout | 10 s since last packet |
| DRAINING → LINGER | Drained and five configured SM timeouts elapsed (1 s with the 200 ms default) |
| Blocked tryClaim unblock | > 15 s -> PAD, UNBLOCKED_PUBLICATIONS++ |
| Default receiver window | min(128 KB, termLength/2) |
| Publication window | Half a term by default; configured positive window capped at half a term |
| Offer position check | Java checks the starting position against pub-lmt. An accepted offer can end above the current limit. |
| Network pub-lmt | `min(snd-pos, spy positions...) + termWindowLength` while eligible, otherwise reduced to `snd-pos` |
| IPC pub-lmt | `min(sub-pos) + termWindowLength` on crossing the trip limit. With no subscribers, reduced to the consumer position. |
| snd-lmt | Flow-control strategy applied to receiver positions and windows; min/tagged can also lower the limit on idle. |
| Publication clean point | Minimum sender and participating spy positions minus a term. The sender position supplies the bound when no spy participates. IPC cleans to minimum subscriber position or consumer position. |
| Image clean point | `min(sub-pos) - termLength` |
| Conductor rebuild start | max(current rebuild position, highest subscriber position) |
| Tail counter | TermId in high 32, TermOffset in low 32; TC0 start 0x3ed00000000 for TermId 1005 |
| Frame alignment | 32 bytes; DATA header 32 bytes |
| tryClaim max | MTU - 32 |
| Counters | pub-pos, pub-lmt, snd-pos, snd-lmt, snd-bpe, rcv-pos, rcv-hwm, sub-pos, rcv-channel |
| System counters | SENDER_FLOW_CONTROL_LIMITS, UNBLOCKED_PUBLICATIONS, SHORT_SENDS |
| Files | publications/<regId>.logbuffer, images/<regId>.logbuffer, loss-report.dat, cnc.dat |
| Client->driver | PublicationMessage, SubscriptionMessage (to-driver ManyToOneRingBuffer) |
| Driver->client | PublicationBuffersReady, SubscriptionReady, ImageReady, image-unavailable (to-clients BroadcastTransmitter) |
| Frames | SETUP, DATA, PAD, SM, NAK, RTTM, heartbeat (idle) |
| PublicationImage states | INIT → ACTIVE → DRAINING → LINGER → DONE |
| MDC dynamic example | `aeron:udp?control=localhost:40456\|control-mode=dynamic` ; sub `aeron:udp?endpoint=localhost:40457\|control=192.168.0.1:40456\|control-mode=dynamic` |
| MDC manual example | `aeron:udp?control=localhost:40456\|control-mode=manual` ; `addDestination("aeron:udp?endpoint=localhost:30567")` |
| ReplayMerge live join | Gap ≤ min(term length / 4, 32 MiB); see Archive chapter |
| Heartbeat wire encoding | 32-byte DATA header with encoded frame length 0, BEGIN/END flags and optional EOS |
| New network image | Starts at SETUP term id and offset; an extra subscriber on an existing image joins at the minimum of rebuild/subscriber positions |
| NAK delays in 1.44.0 | 100 µs initial unicast delay; 10 ms retry with default ratio |
