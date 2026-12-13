# Chapter 12 - OFFICIAL CONFIGURATION, DEFAULTS, COUNTERS AND WIKI-vs-CODE DISCREPANCIES

Source: aeron-io/aeron code at 1.44.0 (primary), 1.47.0, master; wiki Configuration-Options. Java driver/Archive/Cluster read SYSTEM PROPERTIES only; env vars exist only in the C driver (see section 5 and corrections at its end).

# v10 - Configuration and defaults reference (official sources)

Scope: shortfall-filler. Authoritative CONFIGURATION AND DEFAULTS for the Media Driver (Java + C), client Context, Archive, Cluster (consensus module, service container, client, backup, sample ClusterConfig), plus counters. Built from code, with the official wiki compared.

## Conventions and how to read this
- Roots: `T44` = /home/user/aeron-io/aeron-1.44.0, `T47` = /home/user/aeron-io/aeron-1.47.0, `M` = /home/user/aeron-io/aeron (master 1.55.0-SNAPSHOT), `W` = /home/user/aeron-io/wiki.
- Evidence is `path:line @ tag`. Short names: `Config.java` = `aeron-driver/src/main/java/io/aeron/driver/Configuration.java`; `Archive.java` = `aeron-archive/src/main/java/io/aeron/archive/Archive.java`; `AeronArchive.java` = `.../archive/client/AeronArchive.java`; `CM.java` = `aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModule.java`; `CSC.java` = `.../cluster/service/ClusteredServiceContainer.java`; `AC.java` = `.../cluster/client/AeronCluster.java`; `C ctx` = `aeron-driver/src/main/c/aeron_driver_context.c`.
- JAVA components read SYSTEM PROPERTIES only (agrona SystemUtil: `getSizeAsInt` accepts k/m/g suffixes, `getDurationInNanos` accepts ns/us/ms/s suffixes). There are NO per-property environment variables in Java. A properties file / URL can be passed as CLI arg(s) to `MediaDriver.main` and is loaded into system properties.
- The C driver reads ENVIRONMENT VARIABLES; `-Dname=value` args and properties files given to `aeronmd` are converted to env vars by upper-casing and replacing '.' with '_' (`aeronmd.c:58,74-76,105`; `aeron-client/src/main/c/util/aeron_properties_util.c:151-170`). So "environment variable" column below = that mapping (Java-property upper-cased), except where C code uses a different literal (flagged in section 5).
- Default values shown are for 1.44.0 unless marked. Where master differs it is listed in the "changed" column / section 7.
- Time/size: ns = nanoseconds, defaults converted for readability.

---

## 1. Media Driver (Java) - `Configuration.java` + `MediaDriver.Context`

### 1.1 Directory, lifecycle, logging

| property | env var (C mapping) | default | meaning | evidence |
|---|---|---|---|---|
| aeron.dir | AERON_DIR | `/dev/shm/aeron-<user.name>` on Linux when /dev/shm exists, else `<java.io.tmpdir>/aeron-<user.name>` | driver directory (CnC, loss report, log buffers) | CommonContext.java:127,446-462,490 @ T44 (aeron-client/src/main/java/io/aeron/) |
| aeron.driver.timeout | AERON_DRIVER_TIMEOUT | 10000 ms | client considers driver dead if CnC heartbeat older than this | CommonContext.java:101-117 @ T44 |
| aeron.print.configuration | AERON_PRINT_CONFIGURATION | false | print config at conclude() | Config.java:60,801 @ T44 (moved to CommonContext in 1.47) |
| aeron.dir.warn.if.exists | AERON_DIR_WARN_IF_EXISTS | false | warn if dir already exists | Config.java:65,823 |
| aeron.dir.delete.on.start | AERON_DIR_DELETE_ON_START | false | delete dir on start | Config.java:71,835 |
| aeron.dir.delete.on.shutdown | AERON_DIR_DELETE_ON_SHUTDOWN | false | delete dir on close | Config.java:76,846 |
| aeron.use.windows.high.res.timer | n/a (Java only) | false | Windows timer | Config.java:81 |
| aeron.enable.experimental.features | AERON_ENABLE_EXPERIMENTAL_FEATURES | false | gate experimental features (since 1.44.0) | CommonContext.java:139 @ T44; C ctx:343 |
| aeron.perform.storage.checks | AERON_PERFORM_STORAGE_CHECKS | true | check free space before creating logs | Config.java:116,890 |
| aeron.low.file.store.warning.threshold | AERON_LOW_FILE_STORE_WARNING_THRESHOLD | 10 x term default = 160 MiB (167772160) | warn when file store free space < this | Config.java:141-146 |
| aeron.file.page.size | AERON_FILE_PAGE_SIZE | 4096 (power of 2, [4 KiB, 1 GiB]) | filesystem page size used for alignment | Config.java:106-111,1981; LogBufferDescriptor.java:66,71 |
| aeron.term.buffer.sparse.file | AERON_TERM_BUFFER_SPARSE_FILE | **false** (Java and C @ 1.44.0, 1.47.0); **true in master** | sparse log files | Config.java:859 @ T44; M Config.java:1522; C ctx:282 @ T44, :181 @ M |
| aeron.threading.mode | AERON_THREADING_MODE | DEDICATED (enum INVOKER, SHARED, SHARED_NETWORK, DEDICATED) | threads: INVOKER=0 threads (caller invokes composite), SHARED=1, SHARED_NETWORK=2 (sender+receiver share, conductor separate), DEDICATED=3 | Config.java:481,1491-1499; ThreadingMode.java |
| aeron.timer.interval | AERON_TIMER_INTERVAL | 1 s | conductor timeout-check period | Config.java:486-491 |
| aeron.driver.resource.free.limit | AERON_DRIVER_RESOURCE_FREE_LIMIT | 10 (1 in master) | max resources freed per conductor cycle | Config.java:247-252 @ T44; M changed to 1 |
| aeron.driver.async.executor.threads | AERON_DRIVER_ASYNC_EXECUTOR_THREADS | 1 (0 => caller-runs executor) | async DNS/etc executor | Config.java:788,1570 |
| aeron.driver.termination.validator | AERON_DRIVER_TERMINATION_VALIDATOR (C values "deny"/"allow") | DefaultDenyTerminationValidator | authorise remote termination | Config.java:666,1912; C ctx:1187 |
| aeron.driver.stream.session.limit | AERON_DRIVER_STREAM_SESSION_LIMIT | Integer.MAX_VALUE | max sessions per stream; NOT in 1.44.0 (added 1.47.0) | Config.java:1076-1081 @ T47 |

### 1.2 Buffer lengths and CnC layout

| property | default | notes | evidence |
|---|---|---|---|
| aeron.term.buffer.length | 16 MiB (16777216) | UDP publication term; term length valid range: power of 2, 64 KiB (TERM_MIN_LENGTH) .. 1 GiB (TERM_MAX_LENGTH) | Config.java:121-126; LogBufferDescriptor.java:56,61,231-240 |
| aeron.ipc.term.buffer.length | 64 MiB (67108864) | IPC publication term | Config.java:131-136 |
| aeron.publication.term.window.length | 0 => effective window = term/2; if set, min(value, term/2) | max publisher lead over consumers (UDP) | Config.java:318,1039,1198-1208 |
| aeron.ipc.publication.term.window.length | 0 => term/2 | IPC | Config.java:323,1050 |
| aeron.rcv.initial.window.length | 128 KiB (131072); effective = min(value, term/2); must be >= mtu and <= SO_RCVBUF | receiver initial window | Config.java:208-222,1217,1869; Config.java:1938-1979 |
| aeron.conductor.buffer.length | 1 MiB + RingBufferDescriptor.TRAILER_LENGTH (768) | to-driver MPSC ring; min = default | Config.java:151-156 |
| aeron.clients.buffer.length | 1 MiB + BroadcastBufferDescriptor.TRAILER_LENGTH (128) | to-clients broadcast; min = default | Config.java:161-166 |
| aeron.counters.buffer.length | **1 MiB @ 1.44.0 and 1.47.0; 8 MiB in master**; max 500 MiB | counter VALUES buffer; metadata buffer = values x (METADATA_LENGTH/COUNTER_LENGTH) (agrona: 512/128 = 4x; agrona jar not present locally so the 512/128 constants are from agrona knowledge) | Config.java:173-183,2018 @ T44; M Config.java:224 |
| aeron.error.buffer.length | **1 MiB @ 1.44.0/1.47.0; 4 MiB in master** | distinct error log | Config.java:188-193 @ T44; M :246 |
| aeron.loss.report.buffer.length | 1 MiB | loss report file | Config.java:198-203 |
| CnC file length | align(END_OF_METADATA_OFFSET + conductor + toClients + countersMetadata + countersValues + error, filePageSize) | validated <= Integer.MAX_VALUE | MediaDriver.java Context.conclude() (~line 600-650) @ T44 |

### 1.3 Network, MTU, sockets

| property | default | notes | evidence |
|---|---|---|---|
| aeron.mtu.length | 1408 | must be > 32 (data header length), <= 65504 (MAX_UDP_PAYLOAD_LENGTH), multiple of 32 (FRAME_ALIGNMENT); must be <= initial window and <= SO_SNDBUF | Config.java:456-470,1885-1906 |
| aeron.ipc.mtu.length | 1408 (same constant as UDP, NOT 64 KiB) | | Config.java:476,1296-1299 @ T44 (IPC_MTU_LENGTH_DEFAULT introduced 1.47.0) |
| aeron.socket.so_rcvbuf | 128 KiB | 0 = OS default | Config.java:257-262 |
| aeron.socket.so_sndbuf | 0 (OS default) | | Config.java:267-272 |
| aeron.socket.multicast.ttl | 0 (OS default) | | Config.java:277-282 |
| aeron.socket.tos | not in 1.44/1.47; master only (default NULL_VALUE) | | M Config.java:386 |
| aeron.rcv.status.message.timeout | 200 ms | max interval between SMs | Config.java:227-232 |
| aeron.send.to.status.poll.ratio | 6 | | Config.java:237-242 |
| aeron.sender.wildcard.port.range / aeron.receiver.wildcard.port.range | null (OS ephemeral) | "low high" range | Config.java:775-780 |
| aeron.receiver.group.consideration | INFER | | Config.java:101,914 |
| aeron.rejoin.stream | true | | Config.java:671,1090 |
| aeron.reliable.stream | true | default `reliable` | Config.java:91,879 |
| aeron.tether.subscriptions | true | default `tether` | Config.java:86,868 |
| aeron.spies.simulate.connection | false | | Config.java:355,903 |
| aeron.publication.reserved.session.id.low / .high | -1 / 1000 | session ids not auto-assigned inside [low,high] | Config.java:530-547 |

### 1.4 Timeouts

| property | default | meaning | evidence |
|---|---|---|---|
| aeron.client.liveness.timeout | 10 s | client considered dead if no keepalive; written into CnC header | Config.java:297-302 |
| aeron.publication.connection.timeout | 5 s | publication reports not-connected if no SM | Config.java:343-348 |
| aeron.image.liveness.timeout | 10 s | image goes inactive if no data/heartbeat | Config.java:308-313 |
| aeron.publication.linger.timeout | 5 s | linger after last ref removed | Config.java:287-292 |
| aeron.publication.unblock.timeout | 15 s | unblock a stalled (uncommitted) publisher | Config.java:333-338 |
| aeron.untethered.window.limit.timeout | 5 s | untethered sub at window limit -> move to linger (1.44+: window-limit then resting) | Config.java:638-644 |
| aeron.untethered.resting.timeout | 10 s | resting before re-join | Config.java:650-656 |
| aeron.untethered.linger.timeout | master only (default NULL_VALUE = use publication linger) | | M Config.java:977 |
| aeron.counters.free.to.reuse.timeout | 1 s | | Config.java:496-501 |
| aeron.driver.reresolution.check.interval | 1 s | | Config.java:725-730 |
| aeron.name.resolver.threshold | 5 s | | Config.java:765-770 |
| aeron.driver.conductor/sender/receiver.cycle.threshold | 1000 ms each (**100 ms in master**) | duty-cycle threshold counters | Config.java:735-760 @ T44; M changed |
| PENDING_SETUPS_TIMEOUT / PUBLICATION_SETUP_TIMEOUT / PUBLICATION_HEARTBEAT_TIMEOUT | 1000 ms / 100 ms / 100 ms constants (not configurable) | | Config.java:562-572 |
| validation | unblock > client liveness > timer interval; untethered timeouts > timer interval | ConfigurationException otherwise | Config.java:2030-2075 |

### 1.5 Loss recovery / flow control

| property | default | evidence |
|---|---|---|
| aeron.nak.unicast.delay | 100 us @ 1.44.0 and 1.47.0; master: NAK_UNICAST_DELAY_MIN_VALUE_NS = 1000 ns (1 us) | Config.java:597-602 @ T44; M :870,880 |
| aeron.nak.unicast.retry.delay.ratio | 100 | Config.java:607-612 |
| aeron.nak.multicast.max.backoff | 10 ms (all versions) | Config.java:587-592 @ T44; M :859 |
| aeron.nak.multicast.group.size | 10 | Config.java:577-582 |
| aeron.retransmit.unicast.delay | 0 | Config.java:617-622 |
| aeron.retransmit.unicast.linger | 10 ms | Config.java:627-632 |
| max retransmits (active) | 16 (MAX_RETRANSMITS_DEFAULT @ 1.44.0; renamed aeron.max.resend / MAX_RESEND_DEFAULT = 16, max 256 in 1.47+) | Config.java:661 @ T44; T47 :871-877 |
| aeron.unicast.flow.control.strategy | io.aeron.driver.UnicastFlowControl | Config.java:420-425 |
| aeron.multicast.flow.control.strategy | io.aeron.driver.MaxMulticastFlowControl | Config.java:431-436 |
| aeron.unicast.FlowControl.supplier / aeron.multicast.FlowControl.supplier | none -> DefaultUnicast/DefaultMulticastFlowControlSupplier | Config.java:442-447,1789-1840 |
| aeron.CongestionControl.supplier | none -> DefaultCongestionControlSupplier -> StaticWindowCongestionControl (CC param `cc=cubic` selects Cubic) | Config.java:525,1842; DefaultCongestionControlSupplier.java:50-52 |
| aeron.flow.control.group.tag | legacy `aeron.PreferredMulticastFlowControl.asf` default hex "FFFFFFFFFFFFFFFF" read little-endian => -1 | Config.java:681,1113-1119; PreferredMulticastFlowControl.java:35-42 |
| aeron.flow.control.group.min.size | 0 | Config.java:686,1128 |
| aeron.flow.control.receiver.timeout | **5 s** (legacy `aeron.MinMulticastFlowControl.receiverTimeout`) | Config.java:692-697,1139-1144 @ T44, T47, M |
| aeron.receiver.group.tag | null | Config.java:676,1101 |
| aeron.SendChannelEndpoint.supplier / aeron.ReceiveChannelEndpoint.supplier | DefaultSend/ReceiveChannelEndpointSupplier | Config.java:506-511,1735-1780 |
| aeron.flow.control.sm.applicationSpecificFeedback | empty (deprecated) | Config.java:519,1718 |

### 1.6 Idle strategies and name resolution

| property | default | evidence |
|---|---|---|
| aeron.sender.idle.strategy / aeron.receiver.idle.strategy / aeron.conductor.idle.strategy / aeron.sharednetwork.idle.strategy / aeron.shared.idle.strategy | org.agrona.concurrent.BackoffIdleStrategy: maxSpins 10, maxYields 20, minPark 1000 ns, maxPark 1 ms | Config.java:360-415,1648-1709 |
| names accepted | agrona ALIAS strings or FQCN (`agentIdleStrategy` switch); Controllable needs a status counter (counter id CONTROLLABLE_IDLE_STRATEGY = 22) | Config.java:1582-1640. Alias literal strings come from agrona (not locally available); C driver aliases are verified: "sleep-ns","yield","spin","noop","backoff" (aeron-client/src/main/c/aeron_agent.c:289-293 @ T44) |
| aeron.driver.resolver.name / .interface / .bootstrap.neighbor | null / null / null (wiki says name defaults to canonical host name) | Config.java:705-720 |

---

## 2. Aeron client Context (`Aeron.Context`, `CommonContext`)

| property | env var (C client) | default | meaning | evidence |
|---|---|---|---|---|
| aeron.dir | AERON_DIR | see 1.1 | | CommonContext.java:127,490 |
| aeron.driver.timeout | AERON_DRIVER_TIMEOUT | 10000 ms | | CommonContext.java:101-117; C aeron_context.c:34 |
| aeron.client.idle.sleep.duration | AERON_CLIENT_IDLE_SLEEP_DURATION | 16 ms (conductor SleepingMillisIdleStrategy) | | Aeron.java:669-684,771,922 @ T44; C aeron_context.c:37 |
| (awaiting idle strategy) | - | SleepingMillisIdleStrategy(1 ms) | used while blocking on driver responses | Aeron.java:674,925-927 |
| keepAliveInterval | - | 500 ms (constant, no property); must be < client liveness timeout from CnC (else ConfigurationException) | | Aeron.java:689,865,935-938; C aeron_context.c:35 |
| interServiceTimeout | - | read from CnC (= driver client liveness timeout) | | Aeron.java:866,935 |
| aeron.client.resource.linger.duration | AERON_CLIENT_RESOURCE_LINGER_DURATION | 3 s | | Aeron.java:695-700; C aeron_context.c:36 |
| aeron.client.close.linger.duration | - | 0 | | Aeron.java:707-712 |
| aeron.pre.touch.mapped.memory | AERON_CLIENT_PRE_TOUCH_MAPPED_MEMORY | false | | Aeron.java:720-725; C aeron_context.c:38 |
| aeron.client.name | AERON_CLIENT_NAME | "" | name shown in client heartbeat counter | Aeron.java:732 |
| useConductorAgentInvoker | - | false | | Aeron.java:844; C aeron_context.c:33 |
| threadFactory | - | `Thread::new` | | Aeron.java:871 |
| errorHandler | - | DEFAULT_ERROR_HANDLER: print stack trace; exit process if DriverTimeoutException | | Aeron.java:742 |
| aeron.secure.random.algorithm | - | added in 1.47.0 (CommonContext SECURE_RANDOM_ALGORITHM_DEFAULT) | | T47 CommonContext.java |
| aeron.debug.timeout | - | debugger-friendly timeout multiplier | | CommonContext.java:107 |

---

## 3. Archive

All Java system properties; no env vars. `Archive.Configuration` (Archive.java) and `AeronArchive.Configuration` (client/AeronArchive.java).

### 3.1 Archive.Context (server)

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
| aeron.archive.replication.channel | null (must be set to use replicate) | | :457 / 520; :871 |
| aeron.archive.authenticator.supplier | io.aeron.security.DefaultAuthenticatorSupplier | | :462-468 / 526-533 |
| aeron.archive.authorisation.service.supplier | default allows all? (DEFAULT_AUTHORISATION_SERVICE_SUPPLIER; see Archive.java:480 @ T44 / 546 @ T47) | | |
| aeron.archive.error.buffer.length | 1 MiB | | :496-501 / 563-569 |
| aeron.archive.record.checksum / aeron.archive.replay.checksum | null (none) | class name or alias (Crc32, Crc32c) | :507,513 / 576,583 |
| aeron.archive.id | NULL_VALUE (derived from archive when unset) | | :519 / 590; Archive.java:980 |
| aeron.archive.control.channel.enabled | true | disables the UDP control channel when false | :527 / 599; Archive.java:969 |
| aeron.archive.conductor/recorder/replayer.cpu.affinity | master only (default -1) | | M Archive.java |

### 3.2 AeronArchive.Configuration (control channels, shared by server and client)

| property | default | evidence (T47 AeronArchive.java) |
|---|---|---|
| aeron.archive.control.channel | **null** - must be supplied (server `Archive.Context.controlChannel`, client `controlRequestChannel`) | 2612,2813-2816 |
| aeron.archive.control.stream.id | 10 | 2618-2624 |
| aeron.archive.local.control.channel | `aeron:ipc?term-length=64k` | 2630-2636 |
| aeron.archive.local.control.stream.id | 10 (= CONTROL_STREAM_ID_DEFAULT) | 2642-2648 |
| aeron.archive.control.response.channel | null - client must supply | 2666 |
| aeron.archive.control.response.stream.id | 20 | 2672-2678 |
| aeron.archive.recording.events.channel | `aeron:udp?control-mode=dynamic|control=localhost:8030` | 2684-2692 |
| aeron.archive.recording.events.stream.id | 30 | 2699-2705 |
| aeron.archive.recording.events.enabled | false | 2711-2717 |
| aeron.archive.control.term.buffer.sparse | true | 2723-2730 |
| aeron.archive.control.term.buffer.length | 64 KiB | 2736-2742 |
| aeron.archive.control.mtu.length | = driver mtuLength() (1408) | 2748-2754 |
| aeron.archive.message.timeout | 10 s | 2600-2606 |
| aeron.archive.client.name / aeron.archive.message.retry.attempts (3) | master only | M AeronArchive.java |

Counters/files: catalog file `archive.catalog` (Archive.java:220 @ T47), mark file `archive-mark.dat`.

---

## 4. Cluster

### 4.1 ConsensusModule.Configuration (T47 `CM.java`)

| property | default | meaning | evidence |
|---|---|---|---|
| aeron.cluster.id | 0 | cluster id (also on CSC) | CSC.java:171-177 |
| aeron.cluster.member.id | 0 | | CM.java:403-409 |
| aeron.cluster.appointed.leader.id | NULL_VALUE (-1) | | :418-425 |
| aeron.cluster.members | "" | `memberId,ingress:port,consensus:port,log:port,catchup:port,archive:port` entries joined with `|` | :428-440 (javadoc) |
| aeron.cluster.consensus.endpoints | "" | for backup/standby | :447-453 |
| aeron.cluster.member.endpoints | "" | dynamic membership | :478-484 (removed dynamic join props in 1.47 vs 1.44: `aeron.cluster.members.ignore.snapshot`, `aeron.cluster.dynamic.join.interval` (1 s) existed @ T44) |
| aeron.cluster.ingress.channel | CM context uses AeronCluster.Configuration.ingressChannel() = null default; must be supplied (endpoint substituted from members for unicast) | | AC.java:1105-1111 |
| aeron.cluster.ingress.stream.id | 101 | | AC.java:1117-1123 |
| aeron.cluster.egress.channel / stream id | null / 102 | | AC.java:1140-1158 |
| aeron.cluster.log.channel | `aeron:udp?term-length=64m` | | CM.java:459-466 |
| aeron.cluster.log.stream.id | 100 | | :490-496 |
| aeron.cluster.replay.channel / stream id | `aeron:ipc` / 103 | | CSC.java:214-232 |
| aeron.cluster.control.channel (consensus module <-> services) | `aeron:ipc?term-length=128k` | | CSC.java:238-245 |
| aeron.cluster.service.stream.id | 104 | | CSC.java:250-256 |
| aeron.cluster.consensus.module.stream.id | 105 | | CSC.java:262-268 |
| aeron.cluster.snapshot.channel (CSC) / stream id | `aeron:ipc?alias=snapshot` / 106 | | CSC.java:274-293 |
| snapshot defaults in CM | `aeron:ipc?alias=snapshot` / **107** (CM SNAPSHOT_STREAM_ID_DEFAULT) - note CM:506 = 107 but CM reads `ClusteredServiceContainer.Configuration.SNAPSHOT_STREAM_ID_PROP_NAME` (CM.java:1058-1061) | | CM.java:501-506 |
| aeron.cluster.consensus.channel | `aeron:udp?term-length=64k` (master: `aeron:udp`) | | :528-535 |
| aeron.cluster.consensus.stream.id | 108 | | :541-547 |
| aeron.cluster.replication.channel | null | | :553 |
| aeron.cluster.follower.catchup.channel | UDP_CHANNEL (`aeron:udp`) | | :559-566 |
| aeron.cluster.leader.archive.control.channel | `aeron:udp?term-length=64k` | | :572-579 |
| aeron.cluster.ingress.fragment.limit | 50 | | :374-380 |
| aeron.cluster.ingress.ipc.allowed | false | | :386-392 |
| aeron.cluster.service.count | 1 | | :642-648 |
| aeron.cluster.max.sessions | 10 | | :654-660 |
| aeron.cluster.session.timeout | 10 s | | :666-672 |
| aeron.cluster.leader.heartbeat.timeout | 10 s | | :678-684 |
| aeron.cluster.leader.heartbeat.interval | 200 ms | | :690-696 |
| aeron.cluster.startup.canvass.timeout | 60 s | | :703-710 |
| aeron.cluster.election.timeout | 1 s | | :716-722 |
| aeron.cluster.election.status.interval | 100 ms | | :728-734 |
| aeron.cluster.termination.timeout | 10 s | | :775-808 |
| aeron.cluster.cycle.threshold | 1000 ms (**100 ms master**) | | :782-788 |
| aeron.cluster.total.snapshot.threshold | 1000 ms | | :795-801 |
| aeron.cluster.wheel.tick.resolution | 8 ms | | :814-820 |
| aeron.cluster.ticks.per.wheel | 128 | | :827-834 |
| aeron.cluster.file.sync.level | 0 | | :845-851 |
| aeron.cluster.timer.service.supplier | WheelTimerServiceSupplier (alt: PriorityHeapTimerServiceSupplier) | | :857-876 |
| aeron.cluster.authenticator.supplier / authorisation supplier | DefaultAuthenticatorSupplier / allow-all | | :740-756 |
| aeron.cluster.error.buffer.length | 1 MiB (ClusterMarkFile.ERROR_BUFFER_MIN_LENGTH) | | :763-769; ClusterMarkFile.java:76 |
| aeron.cluster.replication.progress.timeout / .interval | 10 s / 0 | | :895-905 |
| aeron.cluster.accept.standby.snapshots | false | | :910 |
| aeron.cluster.clock | io.aeron.cluster.MillisecondClusterClock (alt NanosecondClusterClock) | | :925 |
| aeron.cluster.consensus.module.agent.role.name | "" | | :887 |
| aeron.cluster.consensus.module.extension | none | 1.47.0+ | :935 |
| aeron.cluster.cpu.affinity | master only | | M |
| appVersion | SemanticVersion.compose(0,0,1) | Context default | CM.java:1470 |
| files | `recording.log`, `cluster-mark.dat`/`.lnk`, `node-state.dat` (1.47) | | RecordingLog.java:621; ClusterMarkFile.java:92,96; NodeStateFile.java:76 |

### 4.2 ClusteredServiceContainer.Configuration (T47 `CSC.java`)

| property | default | evidence |
|---|---|---|
| aeron.cluster.service.id | 0 | 183-189 |
| aeron.cluster.service.name | "clustered-service" | 195; SERVICE_NAME_DEFAULT |
| aeron.cluster.service.class.name | none | 208 |
| aeron.cluster.dir | `aeron-cluster` | 298-304 |
| aeron.cluster.services.dir | = cluster dir | 311 |
| aeron.cluster.mark.file.dir | null | 317 |
| aeron.cluster.service.error.buffer.length | 1 MiB | 323-329 |
| aeron.cluster.service.responder | true (service sends egress) | 335-341 |
| aeron.cluster.log.fragment.limit | 50 | 347-353 |
| aeron.cluster.service.cycle.threshold | 1000 ms (master 100 ms) | 368-377 |
| aeron.cluster.service.snapshot.threshold | 1000 ms | 385-393 |
| aeron.cluster.idle.strategy | Backoff | 524-530 |
| aeron.cluster.standby.snapshot.enabled | removed in master | 537 |
| aeron.cluster.service.cpu.affinity | master only | M |

### 4.3 AeronCluster.Configuration (client, T47 `AC.java`)

| property | default | evidence |
|---|---|---|
| aeron.cluster.message.timeout | 5 s | 1073-1079 |
| aeron.cluster.ingress.endpoints | null | 1091-1097 |
| aeron.cluster.ingress.channel | null (must be supplied) | 1105-1111 |
| aeron.cluster.ingress.stream.id | 101 | 1117-1123 |
| aeron.cluster.egress.channel | null (must be supplied; wiki claims `aeron:udp?endpoint=localhost:0`, see section 6) | 1140-1146 |
| aeron.cluster.egress.stream.id | 102 | 1152-1158 |
| aeron.cluster.client.name | master only | M |

### 4.4 ClusterBackup.Configuration (T47 `ClusterBackup.java`)

| property | default | evidence |
|---|---|---|
| aeron.cluster.backup.catchup.endpoint | null | 314 |
| aeron.cluster.backup.catchup.channel | `aeron:udp?alias=backup|cc=cubic|so-sndbuf=512k|so-rcvbuf=512k|rcv-wnd=512k` | 320-327 |
| aeron.cluster.backup.interval | 1 hour | 333-339 |
| aeron.cluster.backup.response.timeout | 5 s | 345-351 |
| aeron.cluster.backup.progress.timeout | 10 s | 357,376 |
| aeron.cluster.backup.cool.down.interval | 30 s | 363-370 |
| aeron.cluster.backup.source.type | ANY | 382-388 |
| cluster.backup.initial.replay.start (note: no `aeron.` prefix) | BEGINNING | 535-541 |

### 4.5 ClusterTool

| property | meaning | evidence |
|---|---|---|
| aeron.cluster.tool.timeout, aeron.cluster.tool.delay | tool timeouts | ClusterTool.java:67,73 |
| aeron.cluster.tool.replay.channel / .stream.id (default 103) | | ClusterTool.java:79,97-109 |

### 4.6 Samples `ClusterConfig` helper (aeron-samples/.../samples/cluster/ClusterConfig.java; identical scheme at T44 and T47)

Port scheme: `port = portBase + nodeId * PORTS_PER_NODE + offset` (`calculatePort`, :513-515). No default port base exists in the helper (caller passes it); all samples use `PORT_BASE = 9000` (EchoServiceNode.java:44, tutorial/SingleNodeCluster.java:62, BasicAuctionClusteredServiceNode.java:57).

| constant | value | evidence |
|---|---|---|
| PORTS_PER_NODE | 100 | :45 |
| ARCHIVE_CONTROL_PORT_OFFSET | 1 | :50 |
| CLIENT_FACING_PORT_OFFSET (ingress) | 2 | :55 |
| MEMBER_FACING_PORT_OFFSET (consensus) | 3 | :60 |
| LOG_PORT_OFFSET | 4 | :65 |
| TRANSFER_PORT_OFFSET (catchup) | 5 | :70 |

Members string order produced: `id,ingress,consensus,log,catchup(transfer),archive` per member joined with `|` (:445-449). E.g. base 9000: node0 = ingress 9002, consensus 9003, log 9004, transfer 9005, archive 9001; node1 = +100.
Helper also sets: MediaDriver threadingMode SHARED, termBufferSparseFile true, MinMulticastFlowControlSupplier; Archive controlChannel `aeron:udp?endpoint=<host>:<port base+1>`, localControlChannel `aeron:ipc?term-length=64k`, replicationChannel `aeron:udp?endpoint=<host>:0`, recordingEventsEnabled false, ArchiveThreadingMode SHARED; aeron dir `<CommonContext aeron dir>-<memberId>-driver`; baseDir `aeron-cluster-<memberId>` (ClusterConfig.java:126-222).

---

## 5. C driver differences (aeron-driver/src/main/c @ T44)

- Configuration source: env vars; `aeronmd [-v] [-Dname=value ...] [propsfile ...]` converts to env (`aeronmd.c`). Java property -> env mapping is upper-case + '.'->'_'. 108 distinct `*_ENV_VAR` macros exist (aeronmd.h, aeronc.h, aeron_driver_agent.h).
- Env var literals that do NOT follow the mechanical mapping from the Java name: `AERON_CLIENTS_BUFFER_LENGTH` (aeronmd.h:96, macro TO_CLIENTS) is fine; `AERON_MIN_MULTICAST_FLOW_CONTROL_RECEIVER_TIMEOUT` (aeronmd.h:508; used at C ctx:969) vs Java `aeron.flow.control.receiver.timeout` -> `AERON_FLOW_CONTROL_RECEIVER_TIMEOUT` (NOT read by C at 1.44.0); `AERON_UNICAST_FLOWCONTROL_SUPPLIER`/`AERON_MULTICAST_FLOWCONTROL_SUPPLIER` (Java prop `aeron.unicast.FlowControl.supplier` upper-cases to AERON_UNICAST_FLOWCONTROL_SUPPLIER - matches); `AERON_CONGESTIONCONTROL_SUPPLIER`.
- Defaults (all in C ctx lines 275-343 @ T44):

| item | C default | Java default (T44) | note |
|---|---|---|---|
| dir | `/dev/shm/aeron-<user>` (aeron_default_path, aeron-client/src/main/c/util/aeron_fileutil.c:813-816) | same on Linux | C hard-codes /dev/shm on Linux path function |
| term sparse file | false (C ctx:282) | false | master both true |
| IPC mtu | 1408 (:288) | 1408 | |
| to-conductor buffer | 1 MiB + ring trailer (aeron_driver_context.h:48) | same | |
| counters / error buffer | 1 MiB / 1 MiB (aeron_driver_context.h:50,52) | same | master 8 MiB / 4 MiB (both) |
| congestion supplier | `aeron_congestion_control_default_strategy_supplier` (:304; master :205) | DefaultCongestionControlSupplier | wiki lists a different string |
| flow control suppliers | `aeron_max_multicast_flow_control_strategy_supplier` / `aeron_unicast_flow_control_strategy_supplier` (:302-303) | | |
| idle strategies | "backoff" (:311,1095-1099); aliases "sleep-ns","yield","spin","noop","backoff" (aeron_agent.c:289-293) - **"busy-spin"/"sleep-ms"/"controllable" are Java names** | | |
| threading mode | DEDICATED; strings SHARED, SHARED_NETWORK, DEDICATED, INVOKER (C ctx:179-195,276) | | |
| flow control receiver timeout | 5 s (:299) | 5 s | env name differs, see above |
| NAK unicast delay | 100 us (:323) | 100 us | |
| NAK multicast max backoff | 10 ms (:322) | 10 ms | |
| resource free limit | 10 (:339) | 10 | master 1 both |
| async executor threads | 1 (:340) | 1 | |
| receiver/sender io vector capacity | 2 / 2 (:336-337) | n/a | C only (`AERON_RECEIVER_IO_VECTOR_CAPACITY`, `AERON_SENDER_IO_VECTOR_CAPACITY`) |
| sender max messages per send | 2 (:338) | n/a | `AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND` |
| driver connect | true (:342) | n/a | `AERON_DRIVER_CONNECT` (C only: connect() UDP sockets) |
| UDP transport bindings | media "default"; interceptors "" (:325-326) | n/a | `AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA`, `AERON_UDP_CHANNEL_OUTGOING/INCOMING_INTERCEPTORS`, loss modules `AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_LOSS_ARGS` / `_FIXED_LOSS_ARGS` |
| name resolver | supplier "default" (aeronmd.h:772); `AERON_NAME_RESOLVER_SUPPLIER`, `_INIT_ARGS`, `AERON_NAME_RESOLVER_CSV_LOOKUP_TABLE_ARGS` | | C only: csv table resolver |
| idle strategy init args | `AERON_*_IDLE_STRATEGY_INIT_ARGS` | n/a | C only |
| cubic cc | `AERON_CUBICCONGESTIONCONTROL_{MEASURERTT,INITIALRTT(100 us),TCPMODE}` | n/a | aeron_congestion_control.c:33 |
| agent hooks | `AERON_AGENT_ON_START_FUNCTION`, `AERON_DRIVER_DYNAMIC_LIBRARIES`, `AERON_EVENT_LOG`, `AERON_EVENT_LOG_DISABLE`, `AERON_EVENT_LOG_FILENAME` | JVM agent props | |
| CPU affinity | `AERON_{CONDUCTOR,SENDER,RECEIVER}_CPU_AFFINITY` = -1 (:341) | Java 1.44 none (master has props) | |
| client (C) | `AERON_DIR`, `AERON_DRIVER_TIMEOUT`(10 s), `AERON_CLIENT_NAME`, `AERON_CLIENT_RESOURCE_LINGER_DURATION` (3 s), `AERON_CLIENT_IDLE_SLEEP_DURATION` (16 ms), `AERON_CLIENT_PRE_TOUCH_MAPPED_MEMORY` (false), keepalive 500 ms | | aeron_context.c:33-38,106-156 |

---

## 6. Wiki vs code discrepancies

Wiki = `/home/user/aeron-io/wiki/Configuration-Options.md` (line numbers are the `| **Default** |` rows). Finding: the wiki matches MASTER (1.55.0-SNAPSHOT) for several values, so it disagrees with the 1.44.0/1.47.0 tags the skill describes. "Code" = value at 1.44.0 (and 1.47.0 unless noted); master given in brackets.

| # | wiki item (line) | wiki says | code says | evidence |
|---|---|---|---|---|
| 1 | Term Buffer Sparse File (~l.640) | true | **false** Java+C @ T44, T47 [master true] | Config.java:859 @ T44; M Config.java:1522; C ctx:282 |
| 2 | Counters Buffer Length (688) | 8 MiB | **1 MiB** @ T44/T47 [master 8 MiB] | Config.java:178 @ T44; M :224 |
| 3 | Error Buffer Length (698) | 4 MiB | **1 MiB** @ T44/T47 [master 4 MiB] | Config.java:193 @ T44; M :246 |
| 4 | NAK Unicast Delay (867) | 1000 ns (1 us) | **100 us** @ T44/T47 [master 1000 ns] | Config.java:602 @ T44; M :870,880 |
| 5 | NAK Multicast Backoff (895) | 60 ms | **10 ms** at all versions | Config.java:592; M :859 |
| 6 | Flow Control Receiver Timeout (1233) | 2 s | **5 s** at all versions, Java and C | Config.java:692; M :1046; C ctx:299 |
| 7 | Resource Free Limit (1369) | 10 | 10 @ T44/T47, **1 in master** | M Config.java; C master :245 |
| 8 | Congestion Control Supplier (C) (1016) | `aeron_static_window_congestion_control_strategy_supplier` | `aeron_congestion_control_default_strategy_supplier` | C ctx:304; M :205 |
| 9 | Untethered Linger Timeout (property + default -1) | listed | property **absent at 1.44.0/1.47.0**; master only | M Config.java:977 |
| 10 | Stream Session Limit | listed | absent at 1.44.0; added 1.47.0 | T47 Config.java:1076 |
| 11 | Conductor/Sender/Receiver cycle thresholds | not in wiki | 1000 ms @ T44/T47, 100 ms master | Config.java:740-760; M |
| 12 | Application Specific Feedback property `aeron.flow.control.sm.applicationSpecificFeedback` | ok | ok (deprecated) | Config.java:519 |
| 13 | Unicast Flow Control Strategy Supplier (Java) (959) | io.aeron.driver.DefaultUnicastFlowControlSupplier | property default is "none"; the Context falls back to DefaultUnicastFlowControlSupplier - consistent | Config.java:1789-1812 |
| 14 | Flow control group tag | -1 | consistent (legacy ASF hex FFFF.. little-endian = -1) | Config.java:1113-1119 |
| 15 | Threading modes | DEDICATED | consistent | Config.java:1491 |
| 16 | Receiver Idle Strategy Init Args (C) property names `aeron.conductor.sender.strategy.init.args`, `aeron.conductor.receiver.strategy.init.args`, `aeron.conductor.sharednetwork.strategy.init.args`, `aeron.conductor.shared.strategy.init.args` | odd names (copy-paste) | C env vars are `AERON_SENDER_IDLE_STRATEGY_INIT_ARGS` etc., i.e. property `aeron.sender.idle.strategy.init.args` | aeronmd.h env list; wiki's own parenthetical env names agree with code, the property names are wrong |
| 17 | Receiver Thread Factory (Java) | Context `conductorThreadFactory()` | should be `receiverThreadFactory()` (wiki typo) | wiki row |
| 18 | Aeron Dir default text | "TMP/TEMP if not Linux otherwise /dev/shm" | matches Java; `-<randomUUID>` suffix not applied by driver itself | CommonContext.java:446-462 |
| 19 | Client Keepalive / Resource Linger etc. | 500 ms, 3 s | consistent | Aeron.java:689,700 |
| 20 | Print Configuration | listed under MediaDriver.Context | at 1.44.0 only a driver `Configuration` property; moved to CommonContext in 1.47.0 (applies to Archive/Cluster too) | Config.java:60 @ T44; T47 CommonContext |
| 21 | Aeron Archive/Cluster options | wiki lists only affinity, session liveness check, control response channel, egress channel (`aeron:udp?endpoint=localhost:0`) | Archive/Cluster have ~60 properties (sections 3-4); egress channel default is **null** in AeronCluster.Configuration and Context requires it | AC.java:1146 |
| 22 | Archive Options | `aeron.archive.session.liveness.check.interval` | absent @ T44; present from 1.47.0; CPU affinity props master only | Archive.java T47:446 |
| 23 | Unicast/multicast flow-control property name `aeron.unicast.flow.control.strategy` flagged "Java Only" | Java only | also not honoured by C (C uses supplier symbol) | C ctx:302-303 |
| 24 | Wiki says IPC MTU 1408 | 1408 | consistent (not 64 KiB) | Config.java:1296 |
| 25 | Media-Driver-Operation.md / Channel-Configuration.md `sparse` param | "overrides aeron.term.buffer.sparse.file" | true | Channel-Configuration.md:19 |

(Items 13,14,15,19,24,25 are checked-consistent entries kept so reviewers know they were compared.)

---

## 7. Version drift summary (1.44.0 -> 1.47.0 -> master)

- Driver: 1.47.0 adds `aeron.driver.stream.session.limit`, IPC_MTU_LENGTH_DEFAULT constant, `aeron.max.resend` (rename of MAX_RETRANSMITS), *_IDLE_STRATEGY_DEFAULT constants, `@Config` annotations; master adds CPU affinity props, `aeron.socket.tos`, `aeron.untethered.linger.timeout`, resolver neighbor intervals/timeouts, `aeron.receiver.poll.to.slow.work.ratio` (default 10), retransmit-receiver-window multiples (unicast 16, multicast 4), native resource agent affinity/idle; master default changes: counters 8 MiB, error 4 MiB, sparse true, NAK unicast delay 1 us, resource free limit 1, cycle thresholds 100 ms.
- Archive: 1.47.0 adds session liveness check; master adds cpu affinity, retry attempts (3), client name; cycle thresholds 100 ms.
- Cluster: 1.47.0 removes dynamic join props (`aeron.cluster.members.ignore.snapshot`, `aeron.cluster.dynamic.join.interval`), adds consensus module extension; master consensus channel `aeron:udp` (was `aeron:udp?term-length=64k`), cycle threshold 100 ms, cpu affinity props, client name, removes `standby.snapshot.enabled`.

---

## 8. Counters

### 8.1 System counters (driver) - `aeron-driver/src/main/java/io/aeron/driver/status/SystemCounterDescriptor.java` @ T44 (lines 31-207). Counter ids = ordinal ids 0..35 allocated at the start of the counters buffer with type id `DRIVER_SYSTEM_COUNTER_TYPE_ID` = 0.

| id | enum | label | 
|---|---|---|
| 0 | BYTES_SENT | Bytes sent |
| 1 | BYTES_RECEIVED | Bytes received |
| 2 | RECEIVER_PROXY_FAILS | Failed offers to ReceiverProxy |
| 3 | SENDER_PROXY_FAILS | Failed offers to SenderProxy |
| 4 | CONDUCTOR_PROXY_FAILS | Failed offers to DriverConductorProxy |
| 5 | NAK_MESSAGES_SENT | NAKs sent |
| 6 | NAK_MESSAGES_RECEIVED | NAKs received |
| 7 | STATUS_MESSAGES_SENT | Status Messages sent |
| 8 | STATUS_MESSAGES_RECEIVED | Status Messages received |
| 9 | HEARTBEATS_SENT | Heartbeats sent |
| 10 | HEARTBEATS_RECEIVED | Heartbeats received |
| 11 | RETRANSMITS_SENT | Retransmits sent |
| 12 | FLOW_CONTROL_UNDER_RUNS | Flow control under runs |
| 13 | FLOW_CONTROL_OVER_RUNS | Flow control over runs |
| 14 | INVALID_PACKETS | Invalid packets |
| 15 | ERRORS | "Errors: " + version info (`formatVersionInfo(VERSION, GIT_SHA)`) |
| 16 | SHORT_SENDS | Short sends |
| 17 | FREE_FAILS | Failed attempts to free log buffers |
| 18 | SENDER_FLOW_CONTROL_LIMITS | Sender flow control limits, i.e. back-pressure events |
| 19 | UNBLOCKED_PUBLICATIONS | Unblocked Publications |
| 20 | UNBLOCKED_COMMANDS | Unblocked Control Commands |
| 21 | POSSIBLE_TTL_ASYMMETRY | Possible TTL Asymmetry |
| 22 | CONTROLLABLE_IDLE_STRATEGY | ControllableIdleStrategy status |
| 23 | LOSS_GAP_FILLS | Loss gap fills |
| 24 | CLIENT_TIMEOUTS | Client liveness timeouts |
| 25 | RESOLUTION_CHANGES | Resolution changes |
| 26 | CONDUCTOR_MAX_CYCLE_TIME | Conductor max cycle time doing its work in ns |
| 27 | CONDUCTOR_CYCLE_TIME_THRESHOLD_EXCEEDED | Conductor work cycle exceeded threshold count |
| 28 | SENDER_MAX_CYCLE_TIME | Sender max cycle time doing its work in ns |
| 29 | SENDER_CYCLE_TIME_THRESHOLD_EXCEEDED | Sender work cycle exceeded threshold count |
| 30 | RECEIVER_MAX_CYCLE_TIME | Receiver max cycle time doing its work in ns |
| 31 | RECEIVER_CYCLE_TIME_THRESHOLD_EXCEEDED | Receiver work cycle exceeded threshold count |
| 32 | NAME_RESOLVER_MAX_TIME | NameResolver max time in ns |
| 33 | NAME_RESOLVER_TIME_THRESHOLD_EXCEEDED | NameResolver exceeded threshold count |
| 34 | AERON_VERSION | "Aeron software: " + version info |
| 35 | BYTES_CURRENTLY_MAPPED | Bytes currently mapped |

Master: no ids 36+ were found in the first 36 enumerated (grep for ids 34-49 in master returned the same entries only up to the tail grep; not exhaustively diffed - see F).

### 8.2 Counter type ids - `aeron-client/src/main/java/io/aeron/AeronCounters.java` @ T44 (lines 44-417)

Driver: SYSTEM_COUNTER 0; PUBLISHER_LIMIT 1 (label `pub-lmt`); SENDER_POSITION 2 (`snd-pos`); RECEIVER_HWM 3 (`rcv-hwm`); SUBSCRIBER_POSITION 4 (`sub-pos`); RECEIVER_POS 5 (`rcv-pos`); SEND_CHANNEL_STATUS 6 (`snd-channel`); RECEIVE_CHANNEL_STATUS 7 (`rcv-channel`); (8 unused); SENDER_LIMIT 9 (`snd-lmt`); PER_IMAGE 10; HEARTBEAT 11 (`client-heartbeat`); PUBLISHER_POS 12 (`pub-pos (sampled)`); SENDER_BPE 13 (`snd-bpe`); LOCAL_SOCKET_ADDRESS_STATUS 14 (`snd-local-sockaddr` / `rcv-local-sockaddr`); NAME_RESOLVER_NEIGHBORS 15; NAME_RESOLVER_CACHE_ENTRIES 16; FLOW_CONTROL_RECEIVERS 17 (`fc-receivers`); MDC_DESTINATIONS 18 (`mdc-num-dest`). Labels from `aeron-driver/.../driver/status/*.java` NAME constants @ T47.
Master adds: SENDER_NAKS_RECEIVED 19, RECEIVER_NAKS_SENT 20, NAME_RESOLVER_BOOTSTRAP_NEIGHBOR 21, plus enterprise-range ids 50-95 (EF_VI, VMA, ATS, DPDK).

Archive (100-112 @ T44): RECORDING_POSITION 100 (`rec-pos`, RecordingPos.java:69); ERROR_COUNT 101; CONTROL_SESSIONS 102; MAX_CYCLE_TIME 103; CYCLE_TIME_THRESHOLD_EXCEEDED 104; RECORDER_MAX_WRITE_TIME 105; RECORDER_TOTAL_WRITE_BYTES 106; RECORDER_TOTAL_WRITE_TIME 107; REPLAYER_MAX_READ_TIME 108; REPLAYER_TOTAL_READ_BYTES 109; REPLAYER_TOTAL_READ_TIME 110; RECORDING_SESSION_COUNT 111; REPLAY_SESSION_COUNT 112. Master adds ARCHIVE_CONTROL_SESSION 113, PERSISTENT_SUBSCRIPTION_STATE 114, _JOIN_DIFFERENCE 115, _LIVE_LEFT_COUNT 116, _LIVE_JOINED_COUNT 117.

Cluster (200-239 @ T44): CONSENSUS_MODULE_STATE 200; NODE_ROLE 201; CONTROL_TOGGLE 202; COMMIT_POSITION 203; RECOVERY_STATE 204 (label prefix "Cluster recovery: leadershipTermId=", RecoveryState.java:69); SNAPSHOT_COUNTER 205; (206 unused); ELECTION_STATE 207; BACKUP_STATE 208; BACKUP_LIVE_LOG_POSITION 209; BACKUP_QUERY_DEADLINE 210; BACKUP_ERROR_COUNT 211; CONSENSUS_MODULE_ERROR_COUNT 212; CLIENT_TIMEOUT_COUNT 213; INVALID_REQUEST_COUNT 214; CLUSTERED_SERVICE_ERROR_COUNT 215; MAX_CYCLE_TIME 216; CYCLE_TIME_THRESHOLD_EXCEEDED 217; CLUSTERED_SERVICE_MAX_CYCLE_TIME 218; CLUSTERED_SERVICE_CYCLE_TIME_THRESHOLD_EXCEEDED 219; STANDBY_STATE 220; STANDBY_ERROR_COUNT 221; STANDBY_HEARTBEAT_RESPONSE_COUNT 222; STANDBY_CONTROL_TOGGLE 223; TRANSITION_MODULE_STATE 224; TRANSITION_MODULE_CONTROL_TOGGLE 225; TRANSITION_MODULE_ERROR_COUNT 226; STANDBY_MAX_CYCLE_TIME 227; STANDBY_CYCLE_TIME_THRESHOLD_EXCEEDED 228; TRANSITION_MODULE_MAX_CYCLE_TIME 229; TRANSITION_MODULE_CYCLE_TIME_THRESHOLD_EXCEEDED 230; STANDBY_SOURCE_MEMBER_ID 231; STANDBY_SNAPSHOT_COUNTER 232; NODE_CONTROL_TOGGLE 233; TOTAL_MAX_SNAPSHOT_DURATION 234; TOTAL_SNAPSHOT_DURATION_THRESHOLD_EXCEEDED 235; CLUSTERED_SERVICE_MAX_SNAPSHOT_DURATION 236; CLUSTERED_SERVICE_SNAPSHOT_DURATION_THRESHOLD_EXCEEDED 237; ELECTION_COUNT 238; LEADERSHIP_TERM_ID 239. Added 1.47.0: BACKUP_SNAPSHOT_RETRIEVE_COUNT 240. Master adds CLUSTER_SESSION 241, SELECTOR 300-303, SEQUENCER 500-570 (enterprise-style).
Note: the spec'd ids ConsensusModule uses are `CONSENSUS_MODULE_STATE_TYPE_ID`=200, `CONTROL_TOGGLE_TYPE_ID`=202, `RECOVERY_STATE_TYPE_ID`=204, `SNAPSHOT_COUNTER_TYPE_ID`=205, `ELECTION_STATE_TYPE_ID`=207 (CM.java:584-616).

---

## A. Items most useful for the skill / key corrections
1. Java has no env vars; only the C driver does (mechanical upper-case mapping, with exceptions such as AERON_MIN_MULTICAST_FLOW_CONTROL_RECEIVER_TIMEOUT).
2. Wiki Configuration-Options.md tracks master, not 1.44/1.47: sparse=true, counters 8 MiB, error 4 MiB, NAK unicast 1 us, resource.free.limit 1.
3. Wiki errors vs ALL versions: NAK multicast backoff (wiki 60 ms, code 10 ms), flow-control receiver timeout (wiki 2 s, code 5 s), C congestion-control supplier symbol, C idle-strategy init-arg property names, receiver thread factory typo, egress channel default (wiki localhost:0, code null).
4. IPC MTU default is 1408 not 64 KiB; IPC term 64 MiB; UDP term 16 MiB; initial window 128 KiB.
5. Cluster stream ids: log 100, ingress 101, egress 102, replay 103, service 104, consensus-module 105, snapshot 106 (CSC) / 107 (CM constant), consensus 108; archive control 10, response 20, recording events 30; ClusterConfig ports base+node*100+{1 archive,2 ingress,3 consensus,4 log,5 transfer}; members string order id,ingress,consensus,log,catchup,archive.

## F. Open / unverified
- Agrona aliases (backoff, busy-spin, sleep-ns, sleep-ms, yield, noop, controllable) and CountersReader METADATA_LENGTH/COUNTER_LENGTH (512/128) are from agrona knowledge; agrona sources/jars are not in the local tree.
- Archive authorisation-service default semantics (Archive.java:480 @ T44, 546 @ T47) not read in detail.
- Master SystemCounterDescriptor ids beyond 35 not fully enumerated.
- C master defaults only spot-checked (sparse, NAK, resource limit, counters, error, congestion symbol).
- Aeron-Archive.md wiki and other wiki pages (Media-Driver-Operation.md, Channel-Configuration.md) were only grepped for config statements, not compared exhaustively.
