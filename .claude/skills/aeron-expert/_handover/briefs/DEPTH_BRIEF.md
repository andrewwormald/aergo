# Depth-chapter brief (shared by all chapter writers)

## Purpose
We are building a Claude *skill* that makes an agent the absolute expert on Aeron (Transport, Cluster, Archive),
sourced entirely from https://theaeronfiles.com (an unofficial internals-focused description of Aeron by Chris Smith;
Transport/Archive based on Aeron late-2023, Cluster based on Aeron 1.47.0).
The skill will be loaded into an agent's context and then used to answer detailed questions - byte layouts, memory-map
partitioning, header fields, default ports, state machines, message fields, config properties, counters, etc.
Your job is to write ONE CHAPTER of that skill from your assigned source pages. The chapter must be so complete that
the reader never needs to open the original pages.

## Inputs (all under /tmp/claude-0/s/565958599028/scratchpad/)
- pages/<name>.md : cleaned text of each page (headings, paragraphs, lists, tables with one row per line, code blocks).
  Text of diagrams appears as `[DIAGRAM TEXT: a ; b ; c]` (SVG text nodes in document order - reconstruct the picture
  from them; the original SVG is in html/<name>.md.html if you need to disambiguate geometry/ordering).
  Animated "tab" stepping pages show every step's text inline (e.g. "Intro Step 1 Step 2 ...").
- links/<name>.links.txt : every external hyperlink in the page: `anchor text -> URL` (mostly Aeron GitHub source files
  and wiki pages). KEEP these: in the chapter, cite the Java/C class or file a fact comes from, with its URL, wherever a
  page links to it.
- gists/<group>.md : a Haiku-written summary of the group incl. a "DEPTH TARGETS" list. Read the DEPTH TARGETS section
  first if the file exists (it may not yet; then skip).
READ EVERY ASSIGNED PAGE IN FULL, every paragraph. Do not skim. Do not skip a page because it looks short.

## Output rules
1. Write the chapter to the path you were given (Markdown).
2. LOSSLESS ON FACTS: every number, default, constant, enum value, flag bit, field name, type, size, offset, file name,
   directory name, config/system property name, environment variable, counter name/id, port, timeout, state name,
   transition, message name, template id, algorithm step, caveat, "gotcha" and worked example in the source must be in your chapter.
   Re-express prose compactly if you like, but never drop a fact. Preserve all tables (as markdown tables) and code blocks.
3. STRUCTURE: organise by TOPIC for lookup, not by page order. Use clear H2/H3 headings, put a one-paragraph "what this is"
   at the top of each H2, then details. Use tables for field layouts (offset | size | name | meaning). When the source gives
   a layout in a diagram, rebuild it as a table with offsets if you can derive them (state clearly if derived, i.e. sum of
   sizes, rather than quoted).
4. Where a fact comes from a particular source page, add a short tag like `[src: aeron-transport/log-buffers]`
   so the reader can trace it. Also tag GitHub references.
5. Mark inference or anything you are unsure of with `(UNVERIFIED)` or `(DERIVED)`. NEVER invent facts, NEVER fill gaps from
   your general memory of Aeron without labelling it `(OUTSIDE-SOURCE: ...)`. If your own background knowledge of Aeron
   contradicts the page, quote the page and add a note.
6. End the chapter with `## Expert FAQ` : at least 30 realistic questions an engineer might ask about this material, each with
   a precise, self-contained answer (include exact numbers). Mix: "what is the default of X", "what is at offset Y",
   "why does Z happen", "what happens when ...", "how do I debug ...", comparisons between concepts.
7. Also end with `## Quick reference` : a compact cheat-sheet of the most-asked constants/defaults/layouts in your chapter.
8. Length: be generous. 40-120 KB of dense, well-organised markdown is perfectly fine. Do not summarise away detail to be short.
   Do not pad either: no filler.
9. Do not modify any file other than your chapter output. Your final reply should be only: output path, byte size, and a 5-line
   list of the most important/most surprising facts in it plus anything you could not resolve.
