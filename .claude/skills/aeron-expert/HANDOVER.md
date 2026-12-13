# Handover: `aeron-expert` skill (Aeron Transport / Archive / Cluster knowledge base)

Written 2026-12-13 for the next agent (Codex). Read this file first, then `SKILL.md`.
Everything below is verifiable from the repo and the commands given; nothing here depends on the previous agent's memory.

## 1. What this is and who it is for
- The user (Andrew) wants a **very large, expert-level Claude skill** that can answer deep questions on Aeron: term/log buffers, memory-mapped file layouts, frame headers, Aeron Archive, Aeron Cluster (Raft mapping, elections, SBE messages, ports, counters, files). It is meant to be loaded into an agent's context and used as a Q&A expert, so size is not a concern.
- It started as a distillation of the **unofficial** site https://theaeronfiles.com (90 pages). The user then instructed: **verify it and find inconsistencies/shortfalls, with the official Aeron documentation as the final source of truth**. Then: **rewrite chapters 01-08 with the corrections applied inline** (this is the unfinished task).
- Skill location: `/home/user/aergo/.claude/skills/aeron-expert/` (inside the `andrewwormald/aergo` repo, a pure-Go Aeron cluster client; its `CLAUDE.md` is unrelated to the skill content but explains the repo).
- Git: branch **`claude/intelligent-cray-3yib5f`** in `andrewwormald/aergo` (pushed). **Do not open a pull request unless the user asks.** Do not push to other branches. A stop hook in the previous environment asked to commit and push untracked files; commit messages used trailers `Co-Authored-By` + `Claude-Session`. Adapt to your own attribution rules.
- Last commits: `9e46e59` (archive originals), `e671dcf` (verification: errata/supplements/config + SKILL.md rewrite), `93993a6`, `6e7e755` (initial skill). The `_handover/` folder and this file are added after `9e46e59`.

## 2. Current state of the skill (honest status)
| Path | Status |
|---|---|
| `SKILL.md` (~30 KB) | Done. Has answering protocol, routing table, AUTHORITY AND PRECEDENCE, TOP CORRECTIONS digest, REMAINING CAVEATS, then the "CORE" quick-reference sections pasted from chapters 00-08. **The CORE rows come from the OLD chapters and may be wrong; the TOP CORRECTIONS digest overrides them.** Rebuild CORE after the chapter rewrite. |
| `references/00-overview-and-glossary.md` | Original (unofficial-site) distillation. **Has known errors** (verification report v04: ClusterAction glossary, quorum "at least half", etc.). Not yet corrected. |
| `references/01..08-*.md` | **Original** distillations, still containing the wrong claims listed in `10-official-verification-errata.md`. Rewrite NOT done (see section 5). |
| `references/09-cluster-deep-dive-trace.md` (187 KB) | Concatenation of six independent analyses of the 4 MB "follower offline" trace. Some `[INFERENCE]`s are resolved by verification report v09 (in errata), not yet applied inline. One trace oddity is unexplained (leader closes without commitLogPosition while node-0 is down). |
| `references/10-official-verification-errata.md` (135 KB) | Done (mechanical merge of reports v01-v09: Summary, A wrong, B stale-in-master, C resolved tags, E verified, F open). **Authoritative over chapters 00-09.** Reports contain some leftover self-correction prose: the LATER statement in a report wins. |
| `references/11-official-supplements.md` (119 KB) | Done (section D of every report): official byte layouts, enums, ids, tables from code/schema. |
| `references/12-official-config-and-defaults.md` (46 KB) | Done: properties, defaults, env vars (C driver only), counters, 25 wiki-vs-code discrepancies. |
| `references/_archive-original/` | Pristine copies of the original chapters 01-08 (baseline for the rewrite). |
| `references/source-pages/` (89 files) + `INDEX-source-pages.md` + `source-links/` | Verbatim text of 89 of 90 crawled site pages (the 90th, a 4 MB trace, is only distilled in ch 09), plus GitHub links per page. |
| `_handover/` | This handover's assets (see section 7). |

## 3. Ground truth (re-create it; the previous container's clones are gone)
Official sources, all public (clone with `GIT_LFS_SKIP_SMUDGE=1 git clone --depth 1 ...`; shallow is enough):
```
git clone --depth 1 https://github.com/aeron-io/aeron  aeron                 # master (was 1.55.0-SNAPSHOT, Dec 2026)
cd aeron && git fetch --depth 1 origin tag 1.44.0 && git fetch --depth 1 origin tag 1.47.0
git worktree add ../aeron-1.44.0 1.44.0    # primary truth for Transport + Archive (site's late-2023 pages)
git worktree add ../aeron-1.47.0 1.47.0    # primary truth for Cluster (site says it is based on 1.47.0)
git clone --depth 1 https://github.com/aeron-io/aeron.wiki.git wiki           # official wiki
```
Precedence used and to keep using: **official code/SBE schemas at the relevant tag > official wiki > errata (ch 10) > original chapters > unofficial site.** Where code and wiki disagree, code at the tag wins; ch 12 section 6 lists 25 such disagreements. Always label facts with the version (tag vs master).
Key official files: `aeron-client/src/main/java/io/aeron/logbuffer/{LogBufferDescriptor,FrameDescriptor}.java`, `.../CncFileDescriptor.java`, `aeron-client/.../command/*`, `aeron-driver/.../Configuration.java`, `aeron-archive/src/main/java/io/aeron/archive/{Catalog,ArchiveMarkFile,ReplaySession,...}.java` + `aeron-archive/src/main/resources/archive/*.xml`, `aeron-cluster/src/main/java/io/aeron/cluster/{Election,ElectionState,ConsensusModuleAgent,ClusterSession,RecordingLog,ClusterMember,ClusterTool,...}.java` + `aeron-cluster/src/main/resources/cluster/*.xml`, sample ports in `aeron-samples/src/main/java/io/aeron/samples/cluster/ClusterConfig.java`.
Agrona sources are NOT in the repo; the previous pass used the C/C++ ports for ring buffer/broadcast/counters layouts and some values (counters 512/128 metadata/value record sizes) remain from memory/inference.
To re-crawl the unofficial site (needs `theaeronfiles.com` allowed by the network proxy): `_handover/tools/crawl.py <outdir>`; sitemap.xml is empty so it follows links; it emits `<page>.md` (text with `[DIAGRAM TEXT: ...]` from SVG labels) and keeps the HTML.

## 4. How the skill was built (so you can redo or extend it)
1. Crawl theaeronfiles.com (90 pages) -> text; split the 4 MB follower-offline log into narrative lines + raw payload blocks.
2. 8 Haiku agents wrote per-group gists + "depth targets". 9 Sonnet agents wrote chapters 00-08 (lossless, topic-organised, FAQ + quick reference). 6 Sonnet agents analysed trace slices -> chapter 09.
3. Smoke test: a fresh agent answered 6 questions from the skill only; fixed routing/count/index problems.
4. Verification wave (10 agents): each read one chapter in full and checked claims against the official code/wiki, wrote report `v0X.md` (sections A-F; briefs in `_handover/briefs/VERIFY_BRIEF.md`). Reports -> ch 10/11/12 by script; digest -> SKILL.md.
5. Rewrite wave (8 agents, brief `_handover/briefs/REWRITE_BRIEF.md`): **stopped by the user mid-run**; partial outputs preserved in `_handover/partial-rewrites/` (see section 5).
All of these used Claude subagents. You may do the same with your own parallel workers or do it inline; the briefs are tool-agnostic.

## 5. THE UNFINISHED TASK: rewrite chapters 01-08 with corrections inline
Goal (user's words): "rewrite chapters 01-08 with the corrections applied inline". After it, chapters must be correct and self-contained; chapters 10-12 stay as audit trail.
Method: for each chapter take `references/_archive-original/NN-*.md` + `_handover/raw-verification-reports/v0X.md` (+ `v10-config.md` sections) and produce a new chapter obeying `_handover/briefs/REWRITE_BRIEF.md` (provenance tags `[official: path:line @tag]`, `[wiki: ...]`, `[site]`, `[derived]`, `[master: ...]`; keep all still-correct detail; integrate supplements topically; resolve UNVERIFIED tags; end with Expert FAQ (>=40) + Quick reference + Open/unverified). Mapping:
| Chapter | Report | Partial rewrite on disk (`_handover/partial-rewrites/`) | Notes |
|---|---|---|---|
| 01 transport memory | v01 | 42 KB, sections 1-7 (through `cnc.dat` start); **missing**: rest of cnc.dat, log buffers/terms/metadata/frame layouts, ring/broadcast/counters/loss-report layouts, FAQ, quick ref. Original is 63 KB. | Verifier left open: cnc.dat section order/offsets after header (`CncFileDescriptor.java` past line 200), master diff, wiki Data-Structures/Transport-Protocol-Specification comparison. |
| 02 publications | v02 | none | Open: ERR/RES frame layouts, `aeron.untethered.linger.timeout` at 1.44.0 (wiki lists it; code at 1.44.0/master apparently not), C-vs-Java logic. |
| 03 archive | v03 | 45 KB, sections 1-8 (control protocol started) ; **missing** message tables, enums, state machines, ReplayMerge, config table, FAQ... | Use v03 "draft 2" parts; ignore its first draft. Open: replication session internals, authenticator/challenge, control-session idle timeout, master config diff. |
| 04 cluster architecture | v04 | **89 KB, appears COMPLETE** (11 sections + FAQ + quick reference + glossary corrections + open items) | **Unreviewed**: the agent was stopped; read it, check against REWRITE_BRIEF rules and the canonical facts before adopting. |
| 05 client/files/counters/tools | v05 (headings repeat; read all) | none | Open: snapshot-entry order in recording.log, session timeout default, backup source-type enum, wiki cluster tutorial cross-check. Mark-file offsets are `[derived]` from packed SBE (no generated codecs in tree). |
| 06 consensus module/service | v06 (headings repeat) | 16 KB, sections 1-2 only | Open: default idle strategies, wiki Component-Model cross-check, refresh "Source index" line numbers. |
| 07 elections | v07 | 10 KB, section 1 only | Open: trace `LogReplay`, `RecordingReplication`, `updateLeaderPosition`/`quorumPosition()`. |
| 08 messages | v08 (messy; line "604" note unreliable; section G = aergo discrepancies) | 27 KB, sections 1-4 (framing, streams, index) ; **missing** the per-message table | Re-derive offsets by summing field sizes from `aeron-cluster-codecs.xml` @1.47.0 (schema id 111, version 12; master 18). Previous agent's helper scripts/tables were not preserved (they lived in the scratch dir); regenerate from the XML. |
Partial files were NOT reviewed; treat them as drafts you may reuse or discard.
Then: (a) replace `references/0X-*.md` with the finished rewrites, (b) rebuild the CORE section of `SKILL.md` from the new Quick-reference sections (script: extract `## Quick reference` from each chapter, as done originally), (c) trim SKILL.md's TOP CORRECTIONS/CAVEATS to what is still true, (d) keep ch 10-12 and `_archive-original/`, (e) commit + push.

## 6. Other remaining work (priority order)
1. **Chapter 00 (overview/glossary) and 09 (trace)**: apply corrections inline too (they were not in the user's "01-08" request but contain known-wrong statements: ClusterAction/ToggleState glossary, quorum "at least half", dynamic-join claim (UNVERIFIED), canvass-timeout explanation, RecoveryPlan semantics, `[INFERENCE]` items resolved in v09).
2. **Consistency/alignment pass across all chapters** (the user said "first we need to clean up and align everything"): grep for contradictions, e.g. `32768`, `9m0`, `104`/`105`/`106`/`107` stream ids, `schema.*8`, `CAS`, `10 s`/`60 s` canvass, `STANDBY_SNAPSHOT`, `ClusterAction`, counter ids 44-46 vs 46-48 (sample ids from different dumps, not constants), `1024` catalog alignment, `Premium`. The canonical facts are in SKILL.md "TOP CORRECTIONS" (and `_handover/briefs/REWRITE_BRIEF.md`).
3. **Close open verification items** listed in each report's section F (see ch 10) - above all those in section 5's notes, plus: the dynamic-join-removal version (needs a pre-1.41 tree: fetch tag 1.40.0/1.41.0), the unexplained trace oddity, Agrona-derived numbers, master system counters beyond id 35, Archive authorisation-service default, C driver master defaults.
4. **aergo Go client discrepancies** (report v08 section G, `/home/user/aergo/cluster_messages.go`, `cluster_sbe.go`): the verifier found 5 mismatches vs the official XML (SessionCloseRequest/NewLeaderEvent/Challenge offsets swapped; Challenge has an invented `leadershipTermId` at offset 16; SessionEvent encoded at block length 32 without `version`; `SchemaVersion = 8` stale vs 12). **Untested against a live Java cluster and aergo's git log mentions re-porting fixes. No aergo code was changed. Do not change it without user approval and a live check.**
5. Re-run a **smoke test**: a fresh agent answers (using only the skill) e.g. log-buffer metadata offsets, 32-byte data header, cnc.dat partitioning, cluster default/sample ports + members string, CANVASS behaviour/timeouts, archive segment naming + catalog entry layout, plus new ones from the errata (ToggleState values, SessionEvent codes, ConsensusModule.State, ReplayMerge states). Fix whatever it reports.

## 7. Contents of `_handover/`
- `briefs/VERIFY_BRIEF.md`, `REWRITE_BRIEF.md` (includes canonical facts), `DEPTH_BRIEF.md` (original chapter-writing brief).
- `raw-verification-reports/v01..v09.md, v10-config.md` - the ten raw reports (unmerged; includes drafts and `E` sections).
- `partial-rewrites/` - six unreviewed partial/complete rewrite drafts (01, 03, 04, 06, 07, 08).
- `tools/crawl.py` (site crawler + HTML->text converter), `tools/groups.json` (page grouping used for gists).
Not preserved (were in a temp dir): the crawled HTML and gists; the text pages are in `references/source-pages/`.

## 8. Pitfalls and rules learned
- **Agents hit a 5-hour rate limit** and stopped without saving. Always write outputs in pieces to disk early.
- Verification reports were written by agents under time pressure: some are messy, have repeated headings (v05, v06) or a superseded first draft (v03), and two (v05, v08) said the file changed on disk after their last write - **check any number you rely on against the code**. I spot-checked: counters 8192 max, schema version 12, election ordinals 0-17, `ClusterConfig` port scheme (it is in `aeron-samples`, not the core library). Everything else is as reported by agents.
- Do not present `[derived]`/outside-source items as stated facts; keep the provenance tags.
- Version drift is not error: Transport/Archive pages describe ~1.44 (late 2023), Cluster 1.47.0; master (1.55.0-SNAPSHOT) differs (e.g. schema v18, `notifiedCommitPosition`, REVOKED flag, NAK delay 1 us since 1.49.0, wiki Configuration-Options tracks master not the tags).
- Java driver/Archive/Cluster read **system properties only**; env vars exist only in the C driver (upper-cased, `.`->`_`).
- The site is unofficial and contains real errors (e.g. "32768 counters x 128 bytes in 1 MB"; the correct limit is 8192). Always cross-check numbers in code.
- Network: the cloud sandbox only reached hosts on an allowlist; `theaeronfiles.com` was added to the user's Default environment; official repos were obtained through the session's git proxy. Adapt to your environment.
- The user wants thoroughness over brevity, the official docs as final truth, no PRs unless asked, work pushed to the branch above.

## 9. Definition of done
- Chapters 00-09 contain no statement contradicted by chapters 10-12 / SKILL.md TOP CORRECTIONS; provenance-tagged; version-labelled; each has FAQ + Quick reference.
- SKILL.md CORE rebuilt from the new quick references; routing table accurate; file counts/paths right (`INDEX-source-pages.md`).
- Smoke test passes with no "Skill problems".
- aergo discrepancies reported to the user (not silently "fixed").
- Committed and pushed to `claude/intelligent-cray-3yib5f`.
