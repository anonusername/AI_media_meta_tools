# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This repo scans AI-generated images, CBZ comic archives, and CBR archives for **Image Generation Metadata (IGMD)** — prompts, negative prompts, LoRAs, seed, CFG scale, model hashes, and related generation parameters embedded in PNG chunks, JPEG EXIF, and WebP metadata.

It contains **two implementations of the same tool** that must stay in parity:

- `python/` — the reference implementation (CLI + library + tests)
- `java/` — the Java port under construction (Maven, Java 21, package `io.github.anonusername.igmd`; status in `docs/04-java-port.md`)

Both are tested against the **same oracle**: the committed sample gallery + manifest in `testdata/` (see `testdata/README.md`). Parity gate: the root `Makefile` (`make parity`, `make parity-bulk`) and the GitHub Actions workflow (`tools/parity_check.py`) run both implementations over the same data and diff the extraction sets — file names **and** per-file SHA-256. CI runs the committed gallery (13 IGMD files); the local bulk gate runs the 100-CBZ parity set (1,912 files; set + manifest on the NVMe drive, see `docs/04-java-port.md`). The earlier 30-CBZ benchmark set yielded the identical **21,508** files in both implementations.

## Reference Docs (read these before working on the matching area)

The file names say what's inside; they exist so context survives between sessions:

| Doc | What's inside |
|---|---|
| `docs/reference-utf16-mojibake-repair.md` | The mojibake repair algorithm (encode UTF-16LE/cp1200 → decode UTF-16BE/cp1201, two gates), plus the special-character stress-test results (tildes, emoji, ß/Ø surrogate edge case, 21k-field corpus sweep) |
| `docs/reference-metadata-format-quirks.md` | Non-obvious behavior of every format: NovelAI `uc` negative, trailing-NUL generation_data, legacy link resolution, truncated resource-stack tail, double-encoded `extraMetadata`, 64-bit seeds, detector order, EXIF markers |
| `docs/reference-python-concurrency-benchmarks.md` | The 30-CBZ async/sync/process-pool benchmark numbers and what they mean for the Java design |
| `docs/reference-pillow-gotchas.md` | PIL traps actually hit (str-vs-bytes `im.info` values, `format` is a str not enum, raw EXIF bytes, the emoji filename) |
| `docs/04-java-port.md` | **The live plan/checklist for the Java port** — mark boxes off as work completes |
| `docs/session-reminders.md` | **Dated log of machine/environment facts + hard-won lessons** (32-core CPU, file-cache behavior, venv process quirk, G: corpus state) — read at session start |
| `testdata/README.md` | What's committed vs ignored in the shared test corpus |

The **shared MCP memory graph** (supermcp-offline `memory_*` tools) holds the same knowledge as entities (`AI_media_meta_tools`, `UTF-16 mojibake repair trick`, `IGMD metadata format quirks`, `IGMD Python concurrency benchmarks`, `Pillow gotchas for IGMD`, `IGMD Java port plan`). Search it at session start for this repo; keep it updated when a new non-obvious fact is discovered.

## Session Reminders — read at session start

`docs/session-reminders.md` is a **dated log of machine/environment facts and lessons
that are not derivable from the code**. Read it at the start of every session. The
current highlights:

- **The machine is an i9-14900K: 32 logical processors, 96 GB RAM.** Heavy corpus work
  must use `ProcessPoolExecutor` (one worker process per archive, as the reference CLI
  does) — a sequential full-corpus scan wastes 31 of 32 cores. Ad-hoc scan/verify
  scripts should copy that pattern (`reinspect_cbzs_parallel.py` in
  `C:\Users\lucan\AppData\Local\Temp\wf_test\` is the template).
- **The 25 GB G: corpus fits in the file cache** after a few passes — scans can run
  with zero physical disk activity on G:. No drive I/O ≠ process dead; check
  `Get-Process` CPU instead.
- **The venv `python.exe` is a launcher stub** that re-execs the real Python 3.12
  interpreter — every run shows two `python*` processes; CPU time is on the child.
- **G: corpus state:** `MessUp` is scrubbed + verified (word_filter, 2026-12-01);
  pristine oracles are `TestCBZFilter` (CBZs) and `__test_data_from_user` (AI images
  + Luscious BestQ sources). Full state table in the reminders file.

When a new non-obvious fact is discovered, **append it to that file with a date**.

## Key Entry Points

- **`python/find_extract_IGMD.py`** — Main CLI. Scans directories for `.jpg/.jpeg/.png/.webp` images and `.cbz/.cbr` archives, extracts IGMD-containing files to a destination directory, optionally logs non-IGMD metadata via exiftool.
  - Usage: `python python/find_extract_IGMD.py --scan_dir <dir> --dest_dir <dir> [--log_non-igmd <file>]`
  - Loose images: async I/O (`aiofiles`, `asyncio`) for concurrent copying.
  - Archives: one worker **process** per CBZ/CBR via `ProcessPoolExecutor` (PIL parsing is CPU-bound and GIL-serialized across threads; processes give true parallelism). Members are parsed in memory (`read_metadata_bytes`) — no temp file per image, archives open from their path (no whole-archive BytesIO). Benchmarked ~40x faster than the old single-threaded pipeline on 30 CBZs / 36k images (see `docs/reference-python-concurrency-benchmarks.md`).
  - **CBZ/CBR handling**: an archive with IGMD becomes a subdirectory named after the archive (no extension); if the name contains "merged" or "chapter", a numbered suffix is appended (e.g., `_Merged Chapter-1`). IGMD images are extracted into it, prefixed with the subdirectory name. Archives with *no* IGMD still get their (empty) subdirectory.
  - `--scan_dir` should point at a folder like `testdata/cbz/local` where `.cbz/.cbr` files (or loose images) reside; it walks recursively. `--dest_dir` mirrors the input structure.

- **`python/scan_for_metadata/diffusion_scanner.py`** — Core library (imported by the CLI via `sys.path`). Each class is intentionally small and stateless (static methods only) so it maps 1:1 to a Java class in the port:
  - `ImageGenerationMetadata` — entry point: `read_metadata(path) -> FileParameters`, `read_metadata_bytes(data) -> FileParameters` (in-memory variant used by the archive workers), `contains_image_generation_metadata(path) -> bool`
  - `FileParameters` — POJO for extracted metadata fields (… and a `has_metadata` property — the CLI's detection predicate)
  - `A1111Parser` / `ComfyUIParser` / `NovelAIParser` / `SwarmUIParser` — one parser per format family (quirks in `docs/reference-metadata-format-quirks.md`)
  - `MetadataFormatDetector` — picks the parser from chunk contents
  - `TextNormalizer` — EXIF UserComment charset decoding + UTF-16 byte-swap mojibake repair (`docs/reference-utf16-mojibake-repair.md`)
  - `MetadataScanner` / `ModelScanner` / `HashFunctions` — discovery + hashing (MD5 of 64KB at 1MB offset, first 8 hex chars)
  - `MetaFormat` / `FileType` enums; `VERBOSE_OUTPUT` / `set_verbose_output()`

- **`python/scan_for_metadata/test_samples.py`** — **The oracle test**: every sample in `testdata/samples/` verified against `testdata/expected/samples.json` (formats, exact fields, prompt prefixes, negatives must NOT detect, no-mojibake sweep, direct parser unit checks). The Java JUnit suite reads the same manifest.
- **`python/scan_for_metadata/test_scan_tagged_images.py`** — Ground truth: every image in `testdata/tagged_images/` must have IGMD detected (known-stale miss: `Disney - Merged Chapter - 41.jpg` has no EXIF at all — it is the committed negative sample).
- **`python/scan_for_metadata/test_diffusion_single_file.py` / `test_diffusion_scan_directory.py`** — ad-hoc single-image / directory scanners with exiftool fallback (paths via argv).
- **`python/scan_for_metadata/test_cbz_performance.py`** — benchmarks parallelization strategies for CBZ scanning with exiftool subprocesses.
- **`python/scan_for_metadata/_test_paths.py`** — central test-data locations (repo-relative + `testdata/external_paths.json` for the G: drive set); no absolute paths in test code.
- **`tools/gather_loose_images_to_cbz.sh`** — Bash utility for bundling loose images into CBZ archives.

## Dependencies

- Python 3.10+ with the repo-root venv (`.venv/`)
- Key packages: `Pillow`, `aiofiles`, `tqdm`, `rarfile` (plus exiftool on PATH)
- Java 21 LTS + Maven (port under construction)
- No formal test runner — tests are ad-hoc scripts invoked directly

## Running Tests

```powershell
python python/scan_for_metadata/test_samples.py              # THE oracle (samples manifest)
python python/scan_for_metadata/test_scan_tagged_images.py   # ground truth (92-image set)
python python/scan_for_metadata/test_diffusion_single_file.py <image_path>
python python/scan_for_metadata/test_diffusion_scan_directory.py <directory_path>
python python/scan_for_metadata/test_cbz_performance.py <cbz_files...>
```

Notes: the pwsh console is cp1252 — run Python with `-X utf8` (or reconfigure stdout). The venv lives at the repo root (`.venv/Scripts/python.exe`), not inside `python/`.

## Architecture Notes

- `python/find_extract_IGMD.py` is the Python CLI; it imports `python/scan_for_metadata/diffusion_scanner.py` via a `sys.path` append. Treat `diffusion_scanner.py` as the library layer.
- Process pool for archives + `asyncio` for loose-image I/O (rationale and numbers: `docs/reference-python-concurrency-benchmarks.md`).
- Metadata parsing: PNG text chunks + JPEG/WebP EXIF UserComment (IFD order Exif→IFD1→IFD0, tag 0x9286). Other formats return `FileType.Other`.
- Detection is permissive by design: `has_metadata` = any populated field.

## Directory Structure

```
.
├── python/                           # Python reference implementation
│   ├── find_extract_IGMD.py          # CLI entry point
│   ├── requirements.txt              # Pinned dependencies
│   └── scan_for_metadata/
│       ├── diffusion_scanner.py      # Core library (1:1 Java-portable classes)
│       ├── _test_paths.py            # Central test-data locations
│       └── test_*.py                 # Oracle + ground-truth + ad-hoc tests
├── java/                             # Java port (Maven, under construction — docs/04-java-port.md)
├── testdata/                         # SHARED ORACLE (see testdata/README.md)
│   ├── samples/                      # 15 real + 2 synthetic samples — COMMITTED
│   ├── expected/samples.json         # The manifest both implementations test against — COMMITTED
│   ├── external_paths.json           # G: drive corpus path — COMMITTED
│   ├── cbz/                          # Bulk CBZ/CBR corpus (git-ignored)
│   └── tagged_images/                # 92-image ground truth + SexyTagsExif.txt (git-ignored)
├── docs/                             # How-to, architecture, reference-*.md, 04-java-port.md, session-reminders.md
├── tools/gather_loose_images_to_cbz.sh
├── .github/skills/                   # Repo tooling skills
├── .venv/                            # Python virtual environment (root, git-ignored)
├── output_directory/                 # CLI scratch output (git-ignored)
├── CLAUDE.md                         # This file
├── README.md
└── LICENSE
```
