# Handover: `aeron-expert` skill (Aeron Transport / Archive / Cluster knowledge base)

Originally written 2026-12-13. Updated after the PR #49 documentation audit. Start with `SKILL.md` for routing and version baselines. [PR #49](https://github.com/andrewwormald/aergo/pull/49)

## 1. What this is and who it is for
- The user (Andrew) wants a **very large, expert-level Claude skill** that can answer deep questions on Aeron: term/log buffers, memory-mapped file layouts, frame headers, Aeron Archive, Aeron Cluster (Raft mapping, elections, SBE messages, ports, counters, files). It is meant to be loaded into an agent's context and used as a Q&A expert, so size is not a concern.
- It started as a distillation of the **unofficial** site https://theaeronfiles.com (90 pages). The user then instructed: **verify it and find inconsistencies/shortfalls, with the official Aeron documentation as the final source of truth**. Then: **rewrite chapters 01-08 with the corrections applied inline**.
- Skill location: `.claude/skills/aeron-expert/` (inside the `andrewwormald/aergo` repo, a pure-Go Aeron cluster client; its `CLAUDE.md` is unrelated to the skill content but explains the repo).
- Git: branch **`claude/intelligent-cray-3yib5f`** in `andrewwormald/aergo` (pushed). **Do not open a pull request unless the user asks.** Do not push to other branches. A stop hook in the previous environment asked to commit and push untracked files; commit messages used trailers `Co-Authored-By` + `Claude-Session`. Adapt to your own attribution rules.
- Last commits: `9e46e59` (archive originals), `e671dcf` (verification: errata/supplements/config + SKILL.md rewrite), `93993a6`, `6e7e755` (initial skill). The `_handover/` folder and this file are added after `9e46e59`.

## 2. Current state of the skill

| Path | Status |
|---|---|
| `SKILL.md` | The answering protocol and route table lead to chapters 00–12. The quick reference is assembled from the current chapters 01–08. |
| `references/00-overview-and-glossary.md` | Audited glossary and overview. Use the topical chapters for implementation guards and exact layouts. |
| `references/01..08-*.md` | Rewritten with inline corrections from the initial reports and the PR #49 audit. |
| `references/09-cluster-deep-dive-trace.md` | Worked analysis of the follower-offline trace. Its persisted term-2 commit-marker asymmetry is documented. The trace leaves the cause open. |
| `references/10-official-verification-errata.md` | Historical reports with source pointers. The tagged implementation resolves disagreements with earlier audit wording. |
| `references/11-official-supplements.md` and `references/12-official-config-and-defaults.md` | Supporting layouts, defaults and wiki comparisons with audited corrections. |
| `references/_archive-original/`, `references/source-pages/`, `references/source-links/` and `_handover/` | Original chapters, source-page copies, links, and verification artifacts. |

## 3. Ground truth (re-create it; the previous container's clones are gone)
Official sources, all public (clone with `GIT_LFS_SKIP_SMUDGE=1 git clone --depth 1 ...`; shallow is enough):
```
git clone --depth 1 https://github.com/aeron-io/aeron  aeron                 # master (was 1.55.0-SNAPSHOT, Dec 2026)
cd aeron && git fetch --depth 1 origin tag 1.44.0 && git fetch --depth 1 origin tag 1.47.0
git worktree add ../aeron-1.44.0 1.44.0    # primary truth for Transport + Archive (site's late-2023 pages)
git worktree add ../aeron-1.47.0 1.47.0    # primary truth for Cluster (site says it is based on 1.47.0)
git clone --depth 1 https://github.com/aeron-io/aeron.wiki.git wiki           # official wiki
```
Use the relevant tagged implementation, schema and dependency sources, followed by versioned official guidance. Chapter 12 indexes differences between the wiki and the releases. Label facts by release or upstream commit.
Key official files: `aeron-client/src/main/java/io/aeron/logbuffer/{LogBufferDescriptor,FrameDescriptor}.java`, `.../CncFileDescriptor.java`, `aeron-client/.../command/*`, `aeron-driver/.../Configuration.java`, `aeron-archive/src/main/java/io/aeron/archive/{Catalog,ArchiveMarkFile,ReplaySession,...}.java` + `aeron-archive/src/main/resources/archive/*.xml`, `aeron-cluster/src/main/java/io/aeron/cluster/{Election,ElectionState,ConsensusModuleAgent,ClusterSession,RecordingLog,ClusterMember,ClusterTool,...}.java` + `aeron-cluster/src/main/resources/cluster/*.xml`, sample ports in `aeron-samples/src/main/java/io/aeron/samples/cluster/ClusterConfig.java`.
Agrona is a separate repository. Use the dependency version selected by the Aeron release for Java ring, broadcast and counter layouts.
To re-crawl the unofficial site (needs `theaeronfiles.com` allowed by the network proxy): `_handover/tools/crawl.py <outdir>`; sitemap.xml is empty so it follows links; it emits `<page>.md` (text with `[DIAGRAM TEXT: ...]` from SVG labels) and keeps the HTML.

## 4. How the skill was built (so you can redo or extend it)
1. Crawl theaeronfiles.com (90 pages) -> text; split the 4 MB follower-offline log into narrative lines + raw payload blocks.
2. 8 Haiku agents wrote per-group gists + "depth targets". 9 Sonnet agents wrote chapters 00-08 (lossless, topic-organised, FAQ + quick reference). 6 Sonnet agents analysed trace slices -> chapter 09.
3. Smoke test: a fresh agent answered 6 questions from the skill only; fixed routing/count/index problems.
4. Verification wave (10 agents): each read one chapter in full and checked claims against the official code/wiki, wrote report `v0X.md` (sections A-F; briefs in `_handover/briefs/VERIFY_BRIEF.md`). Reports -> ch 10/11/12 by script; digest -> SKILL.md.
5. Rewrite wave (8 agents, brief `_handover/briefs/REWRITE_BRIEF.md`): **stopped by the user mid-run**; partial outputs preserved in `_handover/partial-rewrites/` (see section 5).
The briefs preserve how the original review and rewrite were organised.

## 5. Rebuilding and checking the quick reference

1. Update the chapter’s explanation, FAQ and quick-reference rows together. Mark claims with their release and point to the relevant upstream code, schema or dependency.
2. Copy the `## Quick reference` body from each chapter 01–08 into its matching section of `SKILL.md`. Retain the title, release marker and chapter link for each.
3. Recheck fixed blocks, offsets and variable-data headers against the generated Java codecs from the matching release. Use the original trace when checking quoted payloads in chapter 09.
4. Validate the skill front matter, routing links and Markdown tables. Keep any code review findings in the relevant chapter unless client code work is in scope.

## 6. Open questions

Chapter 08 documents the Aergo codec differences. Offline checks with Java-generated frames reproduced Challenge rejection and the NewLeaderEvent term/session swap. Live Java–Go integration remains open. Chapter 09 records the unexplained shutdown asymmetry. See each chapter’s open items for version shifts, alternative drivers and deployment-specific behavior.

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
- The Transport and Archive baseline is 1.44.0. The Cluster baseline is 1.47.0. The reviewed 1.55.0-SNAPSHOT source has later behavior, such as Cluster schema v18. The wiki’s current configuration page can reflect later releases.
- Java driver/Archive/Cluster read **system properties only**; env vars exist only in the C driver (upper-cased, `.`->`_`).
- The site is unofficial and contains real errors (e.g. "32768 counters x 128 bytes in 1 MB"; the correct limit is 8192). Always cross-check numbers in code.
- Network: the cloud sandbox only reached hosts on an allowlist; `theaeronfiles.com` was added to the user's Default environment; official repos were obtained through the session's git proxy. Adapt to your environment.
- The user wants thoroughness over brevity, the official docs as final truth, no PRs unless asked, work pushed to the branch above.
