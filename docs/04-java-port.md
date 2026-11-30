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

## Phase 3 — Library A/B (lock deps on evidence) — DONE 2026-11-30

Protocol: same 30-CBZ hardlink set (25.4 GB, 21,508 expected extractions), warm OS cache via a
discarded warmup run, fresh process per run. All four Java combos and the Python baseline hit
21,508 on every run (14/14 runs).

- [x] PNG: manual chunk walker vs JDK `ImageIO` (TwelveMonkeys ships **no** PNG plugin — it
      delegates PNG to the JDK; verified on the Maven Central directory listing, so the library
      candidate is the JDK reader behind `-Digmd.png=imageio`)
- [x] EXIF: manual APP1/IFD walk vs metadata-extractor 2.22.0 (`-Digmd.exif=metadata-extractor`)
- [x] RAR: junrar vs unrar5j on RAR4 — 7-Zip 25.01 dropped RAR creation and the G: corpus has no
      RAR4 CBR, so a synthetic 40-entry **stored** RAR4 (21 MB) was hand-built (`make_rar4.py`);
      RAR5 has no choice (only unrar5j works)
- [x] 30-CBZ benchmark (warm cache, extraction-count parity) — numbers in Results below
- [x] Lock the winners; losers stay behind the seam

**The A/B caught a real bug.** First bench run: manual reader 21,504, ImageIO 21,508. Four
NovelAI-via-iTXt PNGs in the bulk corpus use iTXt with an **empty language tag**; the manual
walker started its language-tag search at `nul+4` instead of `nul+3` (flag + method are two
bytes), mis-parsed the terminator and dropped the whole chunk. The committed sample gallery only
exercises tEXt, so the oracle never saw it. Fixed + synthetic-PNG regression test
(`ParserUnitTest.itxtEmptyLanguageTag`).

**ImageIO backend gotchas** (both fixed in `ImageIoPngTextReader`): the text entries appear in
the PNG-specific `javax_imageio_png_1.0` tree (`tEXt`/`zTXt`/`iTXt` containers with
keyword/value entry nodes) and that tree loses its text entries if the reader input is set
forward-only (`setInput(iis, true, true)`); plain `setInput(iis)` is required.

**RAR4 facts learned** (needed to hand-build the micro-bench archive, verified against junrar
7.5.5 source + its own DOS-authored fixtures):

- FIL header field order: `PackedSize UnpSize HostOS FileCRC DOS-time UnpVer UnpMethod
  NameSize FileAttr [HighPackSize HighUnpSize iff flag 0x0100] FileName`; header CRC = low 16
  bits of CRC32 over `type..end`; `HeaderSize` includes the leading CRC field.
- END header: fixed magic CRC **0x3DC4** (not computed) and flags **0x4000** — junrar
  `EndArcHeader.isValid()` checks both.
- A **stored** RAR4 entry is `UnpVer=20, UnpMethod=0x30` (not 15/0 — junrar's own
  `rar20-password-stored.rar`, authored with the original DOS RAR 2.06 binary, proves it; this
  is the case `Unpack.doUnpack`'s `0x30` check exists for). With 15/0, junrar feeds raw bytes
  to the LZ decoder and dies with AIOOBE.
- unrar5j on RAR4: `Rar5Reader.read()` returns `false` → 0 entries, a **silent miss**. Safe only
  because `RarArchive` dispatches on magic bytes.

## Phase 4 — Parity gate — DONE 2026-11-30

- [x] Root `Makefile`: `build` / `test` / `parity` (committed gallery, CI-runnable) + `parity-bulk`
      (local 100-CBZ set, `PARITY_SET` overridable)
- [x] `tools/parity_check.py` — the gate driver both entry points call: fresh process per
      implementation, clean dests, file-name set diff **and** per-file SHA-256, exit code for CI
- [x] GitHub Actions `.github/workflows/parity.yml` — build + oracle + `mvn test` + parity on the
      committed gallery, on push/PR
- [x] A/B results + final parity numbers recorded below

**The 100-CBZ parity set** (replaces the 30-set as the local bulk gate). The 30-set was 30
hardlinked copies of 7 unique archives; the 100-set is a real, spread sample: even-stride
selection (index `i*1910//100`) over all 1,910 CBZs (310 GB) in the corpus copy on the NVMe
drive, hardlinked (zero copy) to `G:\TachiModTestData\__test_data_from_user\parity_set_100`
(100 archives, 16.83 GB, 25,214 members). Selection manifest:
`G:\TachiModTestData\__test_data_from_user\parity100_manifest.json`.

It is deliberately a different workload profile from the 30-set: IGMD density 7.6%
(1,912/25,214) vs 59% (21,508/36,433) — a scan-heavy, mostly-negative corpus that stresses
archive walking and negative-detection rather than extraction writes.

Results (4 runs: 1 warmup + 3 measured, warm OS cache, fresh process per implementation):

| | warmup | min | median | max | files |
|---|---|---|---|---|---|
| Python | 5.62 s | 3.84 s | 3.91 s | 3.91 s | 1,912 |
| Java (default config) | 4.32 s | 3.54 s | 3.65 s | 3.86 s | 1,912 |

4/4 runs: sets equal, all files byte-identical. Note the inversion vs the 30-set (where Python
5.18 s < Java 6.97 s): on this scan-heavy set Java is ~0.26 s **faster** than Python. The
30-set is write-bound (21,508 extractions); this one is parse-bound with few hits.

**CI live-check (2026-11-30):** the first push failed in 31 s — the Python CLI hard-requires
`exiftool` on PATH (`check_requirements()` exits 1 without it, even though the parity run never
uses `--log_non_igmd`), and ubuntu-latest doesn't ship it. Fix: the workflow installs
`libimage-exiftool-perl`. Second run green in 44 s: build → oracle 15/15 → `mvn test` →
parity 13 = 13 files, byte-identical.

## Results

### Library A/B (Phase 3, 2026-11-30)

| Component | Candidate | Result |
|---|---|---|
| PNG | manual chunk walker | **LOCKED (default)** — correct, fastest; but the A/B caught its empty-language-iTXt bug (21,504 vs 21,508), now fixed + regression-tested |
| PNG | JDK `ImageIO` (`-Digmd.png=imageio`; TwelveMonkeys has no PNG plugin) | correct, but ~4× slower (median 25.9 s vs 6.97 s on the 30-CBZ set); stays behind the seam |
| EXIF | manual APP1/IFD walk | **LOCKED (default)** — correct; on par with metadata-extractor (median 6.97 vs 6.76 s, within noise) with zero added deps |
| EXIF | metadata-extractor 2.22.0 (`-Digmd.exif=metadata-extractor`) | correct (raw-byte `getObject(0x9286)` = manual reader); stays behind the seam |
| RAR (RAR5) | unrar5j v2.0.4 | **LOCKED — only option** (junrar throws `UnsupportedRarV5Exception`) |
| RAR (RAR4) | junrar 7.5.5 | **LOCKED** — synthetic 21 MB stored RAR4: 40/40 files byte-identical vs Python oracle, 0.55 s |
| RAR (RAR4) | unrar5j v2.0.4 | `read()` → `false`, 0 entries (**silent miss**); safe only under magic-byte dispatch, which is the default |

`mvn test` is green in all four backend combos (6/6 incl. the new iTXt regression test); the
sample gallery yields the identical 13-file set in all four combos (live check).

### 30-CBZ benchmark (warm OS cache, fresh process per run, 2026-11-30)

All runs extract **21,508** files (parity count). Set: 30 CBZs, 25,416 MB hardlinked, 24-core
machine, JDK 22.0.2 / Python 3.12.10.

| Implementation | min | median | max |
|---|---|---|---|
| Python (reference, 2 runs) | 5.14 s | 5.18 s | 5.22 s |
| Java, manual/manual (default) | 6.38 s | 6.97 s | 7.12 s |
| Java, manual/metadata-extractor | 6.37 s | 6.76 s | 7.44 s |
| Java, imageio/manual | 25.27 s | 25.89 s | 27.47 s |
| Java, imageio/metadata-extractor | 26.12 s | 27.09 s | 28.24 s |

Read: Java's default config is ~1.35× the Python reference on this corpus — the gap is process
startup + per-file overhead, not the readers (swapping either reader moves the total <0.2 s;
the ImageIO PNG backend costs ~19 s on its own). Python's 21,508-file run is dominated by
archive-member parsing, where Java's `ProcessPool`-equivalent (worker threads) is close behind.

### Parity (live check)

| Corpus | Python | Java | Match |
|---|---|---|---|
| samples gallery (committed, 17 files) | 13 IGMD + 2 negatives | 13 IGMD + 2 negatives (all 4 backend combos) | equal sets |
| cbz/cbr bulk (local, 5 archives + loose) | 3,417 files | 3,417 files | **byte-identical** |
| 30-CBZ bench set | 21,508 files | 21,508 files (all 4 backend combos, every run) | **equal counts** |
| synthetic RAR4 (40 stored IGMD images) | 40 files | 40 files (junrar / auto) | **byte-identical** |
| 100-CBZ parity set (Phase 4, 16.8 GB, 25,214 members) | 1,912 files | 1,912 files (4/4 runs) | **byte-identical** |
