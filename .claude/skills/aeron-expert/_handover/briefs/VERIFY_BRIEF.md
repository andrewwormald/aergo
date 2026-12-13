# Verification brief (shared)

## Goal
The skill at /home/user/aergo/.claude/skills/aeron-expert/ was distilled from theaeronfiles.com (an UNOFFICIAL site).
The user now wants it verified against OFFICIAL Aeron material, which is the final source of truth, and wants every
inconsistency and shortfall identified. You verify ONE chapter (or area) and write a report.

## Official ground truth (all local, read-only; do NOT modify them)
- /home/user/aeron-io/aeron-1.44.0/   source tag 1.44.0 (≈ the late-2023 version the site's Transport/Archive pages describe)
- /home/user/aeron-io/aeron-1.47.0/   source tag 1.47.0 (the version the site's Cluster pages describe)
- /home/user/aeron-io/aeron/          master, 1.55.0-SNAPSHOT (newest; use to flag STALE/changed-since)
- /home/user/aeron-io/wiki/           the official Aeron GitHub wiki (Markdown/asciidoc): Transport-Protocol-Specification.md, Data-Structures.md,
  Configuration-Options.md, Media-Driver-Operation.md, Flow-and-Congestion-Control.md, Aeron-Archive.md, Cluster-Tutorial.asciidoc,
  Cluster-Component-Model.md, Channel-Configuration.md, Monitoring-and-Debugging.md, Multiple-Destinations.md, Troubleshooting.md, etc.
  The wiki is documentation, but it can lag the code. Where wiki and code disagree, report both; CODE (at the relevant tag) wins for byte
  layouts, constants and defaults; say which you used.
Useful code locations: aeron-client/src/main/java/io/aeron/logbuffer/{LogBufferDescriptor,FrameDescriptor,HeaderWriter}.java,
aeron-client/src/main/java/io/aeron/command/*, aeron-driver/src/main/java/io/aeron/driver/{Configuration,MediaDriver,...}.java,
agrona-style CnC in aeron-client/.../CncFileDescriptor.java, aeron-archive/src/main/java/io/aeron/archive/{Archive,Catalog,ArchiveMarkFile,ArchiveConductor,...}.java,
aeron-archive/src/main/resources/archive/*.xml (SBE), aeron-cluster/src/main/java/io/aeron/cluster/{ConsensusModule,Election,ElectionState,
ConsensusModuleAgent,ClusterSession,RecordingLog,ClusterMember,ClusterMarkFile,ClusterTool,...}.java, aeron-cluster/src/main/resources/cluster/*.xml (SBE),
aeron-client/src/main/java/io/aeron/protocol/* (frame layouts), aeron-driver C code in aeron-driver/src/main/c if needed. Use Grep liberally.
Also remember: the C driver and Java driver may differ; note it when relevant.

## Inputs
- The chapter under review: /home/user/aergo/.claude/skills/aeron-expert/references/<chapter>.md (large: read it IN FULL in chunks with offset/limit).
- Its verbatim source pages in references/source-pages/ if you need to see the original wording.
- The matching rows in /home/user/aergo/.claude/skills/aeron-expert/SKILL.md (CORE + KNOWN SOURCE ISSUES sections) - verify those too.

## Method
1. Extract every CHECKABLE claim in the chapter: numbers, sizes, offsets, defaults, constants, flag bits, type values, enum values/ordinals,
   state names & transitions, message/template ids, field names/types/order, property names (system property + env var), file names, counter names/ids,
   timeouts, algorithm steps, command names, ports/streams, "X happens when Y". Prioritise what a user will be quizzed on.
2. Verify each against the official sources. Be skeptical: the chapter was written from an unofficial site by agents, some parts are DERIVED/UNVERIFIED/OUTSIDE-SOURCE.
   Resolve every UNVERIFIED/DERIVED/OUTSIDE-SOURCE/(NOT IN SOURCE) tag in the chapter with the authoritative answer.
3. Hunt SHORTFALLS: important official facts that the chapter lacks (e.g. layouts the site never gave, config properties and defaults, enum tables,
   protocol frames, catalog/mark-file layouts, error codes, counters type ids, tool commands, behaviours added in later versions). For gaps, write the
   AUTHORITATIVE content in full (tables with offsets/sizes/types/defaults), with `path:line` evidence. These supplements will be pasted into the skill.
4. Distinguish VERSION DRIFT from ERROR: a claim true at the tag the site describes but changed in master is STALE-IN-MASTER (not wrong).

## Report format (write to the path you are given; Markdown)
# Verification report: <area>
## Summary (counts: verified / wrong / stale-in-master / unverifiable / shortfalls) + top 10 most important findings
## A. WRONG or MISLEADING claims  - table: id | chapter location (heading) | skill says | official truth | evidence (file:line @ tag, or wiki page+section) | suggested replacement text
## B. STALE-IN-MASTER (true at the described tag, changed later) - same columns + what changed and in which version if known
## C. Resolved UNVERIFIED/DERIVED/OUTSIDE-SOURCE items - claim | verdict (CONFIRMED/WRONG/REFINED) | evidence
## D. SHORTFALLS: authoritative supplement content, ready to paste (organised by topic; tables; include evidence per fact)
## E. Verified-correct highlights (short list of the key facts you confirmed, so we know what was checked)
## F. Still unverifiable / open questions
Rules: quote evidence precisely (path:line, and the relevant snippet when short). Never guess - if you cannot find it say so. Do not modify
anything except your report file. Final reply: report path, size, counts, and the 5 most important corrections.
