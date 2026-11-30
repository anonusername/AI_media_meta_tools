# Java Port: Plan & Status

Live checklist — mark boxes as each item completes. The port's success criterion is **parity**:
the Java implementation extracts the identical file set as the Python one on the same
`testdata/` corpus (the "identical 21,508 extractions" property from the Python rework).

Decisions (agreed 2026-11-29):

- Layout: `java/` + `python/` sibling peers; shared `testdata/` oracle; root `Makefile` parity gate
- Build: **Maven**, Java **21 LTS**, package **`io.github.anonusername.igmd`**
- Sample gallery: **committed** to `testdata/samples/` (CI-runnable oracle)
- Orphaned `scan_for_metadata/filter text/nsfwfilter.txt`: **deleted**
- Libs: benchmark alternatives behind the `MetadataReader` seam before locking (below)

## Phase 0 — Restructure

- [x] `git mv` Python code → `python/` (CLI, `scan_for_metadata/`, `requirements.txt`)
- [x] Move data dirs → `testdata/` (`cbz/`, `tagged_images/` — git-ignored bulk sets)
- [x] Rename `utilities_image_and_CBZ_management/` → `tools/`
- [x] Pull the sample gallery into `testdata/samples/` (stable names, smallest file per bucket) — 15 real + 2 synthetic, 10.9 MB
- [x] `testdata/external_paths.json` (G: drive set — no more hardcoded paths)
- [x] Synthesize missing samples if absent from corpus (WebP, InvokeAI) and flag `synthetic` — WebP = JPEG EXIF repacked, InvokeAI = 64×64 PNG with parameters chunk; neither existed in the corpus
- [x] Rewrite `.gitignore` (Python + Java + testdata, ~30 lines)
- [x] `testdata/README.md` (committed vs ignored)
- [x] Update path references: CLAUDE.md (incl. new Reference-Docs section), docs/01–03
- [x] Update path references: README.md

## Phase 1 — Oracle

- [x] `testdata/expected/samples.json` manifest (format, must_detect, seed/steps/cfg/sampler, prompt prefix, provenance) — 15 entries
- [x] New Python `test_samples.py` driven by the manifest (replaces `test_example_files.py` + `test_new_formats.py`, both deleted) — 15/15 PASS + direct parser checks
- [x] Central test-path helper `_test_paths.py` (repo-relative + external_paths.json)
- [x] All Python suites green: samples 15/15, tagged-images 91/92 (known-stale miss, now a gallery negative)

## Robustness: mojibake repair vs special characters (user request, 2026-11-29)

- [x] Stress test: genuine prompts with tildes / ASCII specials / Latin-1 (é ß ø €) / general punctuation (— … ‘ ‘) / en-spaces / emoji / CJK — 9/9 UNCHANGED
- [x] Same prompts byte-swap-corrupted — 9/9 fully repaired (after adding `surrogatepass` to the encode: lone surrogates like U+DF00 from `ß` or U+D83D from emoji otherwise abort the whole repair — no crash, but no fix)
- [x] Corpus sweep: re-fix every parsed prompt/negative in the 14,923-image corpus — 21,222 fields, 0 changed (zero false positives)
- [x] Results recorded in `docs/reference-utf16-mojibake-repair.md`; library fix committed in `TextNormalizer.fix_utf16_mojibake`

## Phase 2 — Java scaffold & port

- [x] `java/pom.xml` (Maven, Java 21, picocli, junrar, unrar5j, JUnit 5, shade plugin)
- [x] 1:1 class port: FileParameters, MetaFormat, FileType, TextNormalizer, MetadataFormatDetector, A1111Parser, ComfyUIParser, NovelAIParser, SwarmUIParser, ImageGenerationMetadata, MetadataScanner, ModelScanner, HashFunctions (+ `io/` readers, `archive/` readers, `cli/Main`) — 26 source files
- [x] Reader seam: `io/ReaderConfig` (swappable PNG / EXIF backends via `-Digmd.png` / `-Digmd.exif`) + `archive/ArchiveReader` (swappable RAR backend)
- [x] CLI `Main` (picocli) mirroring `find_extract_IGMD.py` flags
- [x] JUnit suite reading `testdata/expected/samples.json` — all 15 samples pass + 4 direct parser checks (`mvn test`: 5/5 green)
- [x] Live check: local CBZ/CBR corpus — Python 3,417 files = Java 3,417 files, **byte-identical** (incl. RAR5 CBR); sample gallery 13 IGMD + 2 negatives, sets equal

Notes from the first full compile + live run:

- **RAR5 is the trap**: the corpus CBR is RAR5 (`Rar!\x1A\x07\x01`). junrar 7.5.5 (com.github.junrar) is
  RAR4-only (`UnsupportedRarV5Exception`), and — despite widespread belief — **Commons Compress ships
  no RAR decompressor at all** (its `archivers/` packages are ar/arj/cpio/dump/jar/sevenz/tar/zip;
  verified against the sha1-matching 1.26.2 jar and master source). RAR5 goes through
  **unrar5j** `io.github.realburst:unrar5j:v2.0.4` (pure Java, RAR4+RAR5, Apache-2.0, zero deps);
  RAR4 stays on junrar. `RarArchive` dispatches on the magic bytes.
- Jackson `readTree` tolerates trailing garbage out of the box (equivalent to Python `raw_decode`),
  so `ComfyUIParser.tryJson` needs only the strict attempt + the truncation-salvage loop.
- All integral `FileParameters` fields are `Long` (Python `int` is unbounded; 64-bit seeds).

## Phase 3 — Library A/B (lock deps on evidence)

- [ ] PNG: manual chunk walker vs TwelveMonkeys
- [ ] EXIF: manual APP1/IFD walk vs metadata-extractor (vs Commons Imaging if quick)
- [ ] RAR: junrar (RAR4) vs unrar5j for RAR4 (RAR5 has no choice — only unrar5j works); timing on the real CBR
- [ ] 30-CBZ benchmark (warm cache, extraction-count parity) — record numbers below
- [ ] Lock the winners; losers stay behind the seam

## Phase 4 — Parity gate

- [ ] Root `Makefile`: `build`, `test`, `parity` (run both implementations, diff extraction sets)
- [ ] GitHub Actions workflow (samples-based parity, CI-runnable on the committed gallery)
- [ ] A/B results + final parity numbers recorded below

## Results

### Library A/B (fill in Phase 3)

| Component | Candidate | Result |
|---|---|---|
| PNG | manual / TwelveMonkeys | |
| EXIF | manual / metadata-extractor | |
| RAR | junrar (RAR4) / unrar5j (RAR4+RAR5) | |

### Parity (live check, Phase 2)

| Corpus | Python | Java | Match |
|---|---|---|---|
| samples gallery (committed, 17 files) | 13 IGMD + 2 negatives | 13 IGMD + 2 negatives | equal sets |
| cbz/cbr bulk (local, 5 archives + loose) | 3,417 files | 3,417 files | **byte-identical** |
