# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This repo contains Python utilities for scanning AI-generated images, CBZ comic archives, and CBR archives for Image Generation Metadata (IGMD) — prompts, negative prompts, LoRAs, seed, CFG scale, model hashes, and related generation parameters embedded in PNG chunks, JPEG EXIF, and WebP metadata.

## Key Entry Points

- **`find_extract_IGMD.py`** — Main CLI entry point. Scans directories for `.jpg/.jpeg/.png/.webp` images and `.cbz/.cbr` archives, extracts files containing IGMD to a destination directory, and optionally logs non-IGMD metadata via exiftool.
  - Usage: `python find_extract_IGMD.py --scan_dir <dir> --dest_dir <dir> [--log_non-igmd <file>]`
  - Loose images: async I/O (`aiofiles`, `asyncio`) for concurrent copying.
  - Archives: one worker **process** per CBZ/CBR via `ProcessPoolExecutor` (PIL parsing is CPU-bound and GIL-serialized across threads; processes give true parallelism). Members are parsed in memory (`read_metadata_bytes`) — no temp file per image, archives open from their path (no whole-archive BytesIO). Benchmarked ~40x faster than the old single-threaded pipeline on 30 CBZs / 36k images.
  - **CBZ/CBR handling**: When a CBZ/CBR archive contains images with IGMD, the script creates a subdirectory named after the archive file (without extension). If the archive name contains "merged" or "chapter", numbered suffixes are appended (e.g., `_Merged Chapter-1`). IGMD-containing images are extracted into that subdirectory, prefixed with the subdirectory name. If a CBZ/CBR has no images with IGMD, no files are extracted but the subdirectory is still created (empty).
  - **Input folder structure**: The `--scan_dir` should point to a folder like `Test_CBZs\local` where individual `.cbz`/`.cbr` files (or loose images) reside. The script recursively walks subdirectories.
  - **Output folder structure**: The `--dest_dir` mirrors the input structure — each CBZ/CBR with IGMD becomes a subdirectory in the destination, with extracted images inside. CBZ/CBR names map directly to directory names.

- **`scan_for_metadata/diffusion_scanner.py`** — Core library module (imported by `find_extract_IGMD.py` via `sys.path`). Each class is intentionally small and stateless (static methods only) so it maps 1:1 to a Java class in the planned port:
  - `ImageGenerationMetadata` — entry point: `read_metadata(path) -> FileParameters`, `contains_image_generation_metadata(path) -> bool`; reads PNG text chunks and JPEG/WebP EXIF UserComment
  - `FileParameters` — POJO for extracted metadata fields (`prompt`, `negative_prompt`, `steps`, `sampler`, `cfg_scale`, `seed`, `width`, `height`, `model`, `model_hash`, `loras`, `created_date`, `civitai_resources`, raw `parameters`, and a `has_metadata` property)
  - `A1111Parser` — A1111/Civitai "Key: Value" parameter strings (prompt, negative prompt, steps, sampler, CFG, seed, size, model, Civitai resources)
  - `ComfyUIParser` — NovelAI ComfyUI `generation_data` chunk; ComfyUI API-format workflow graphs (incl. the "resource-stack" graphs exported by Assists in Research, which live in JPEG EXIF UserComment and carry a truncated JSON tail + double-encoded `extraMetadata`); ComfyUI legacy lightgraph workflows (positive/negative resolved via the KSampler's input links)
  - `NovelAIParser` — NovelAI API-style JSON in the PNG `comment` chunk (negative prompt is stored in `uc`)
  - `SwarmUIParser` — SwarmUI `sui_image_params` JSON in the PNG `parameters` chunk
  - `MetadataFormatDetector` — decides which parser to run from the chunk contents
  - `TextNormalizer` — EXIF UserComment charset decoding (UNICODE/ASCII markers, BOMs) and UTF-16 byte-swap mojibake repair (encode as UTF-16LE/cp1200, decode as UTF-16BE/cp1201, kept only if clearly more Latin)
  - `MetadataScanner` — file listing and batch scanning utilities (`get_files`, `scan`)
  - `ModelScanner` — scans directories for `.ckpt/.safetensors` model files and computes MD5 hashes (truncated to first 8 hex chars)
  - `HashFunctions` — MD5 (truncated, 100KB offset) and full SHA256
  - `MetaFormat` enum — detected formats: A1111, NovelAI, InvokeAI, EasyDiffusion, Fooocus, ComfyUI, SwarmUI, Stable Diffusion, Unknown
  - `FileType` enum — PNG, JPEG, WebP, Other
  - `VERBOSE_OUTPUT` / `set_verbose_output()` — global verbose logging toggle

- **`scan_for_metadata/test_example_files.py`** — Regression test for the three canonical images in `Example Files/` (expected fields per file, incl. a no-mojibake check).
- **`scan_for_metadata/test_new_formats.py`** — One sample per non-A1111 format (resource-stack EXIF JSON, ComfyUI PNG workflow, NovelAI bare PNG, SwarmUI, legacy lightgraph parser). Missing files are skipped, not failed.
- **`scan_for_metadata/test_scan_tagged_images.py`** — Ground-truth test: every image named in `Test_Tagged_Images/SexyTagsExif.txt` must have IGMD detected (known-stale miss: `Disney - Merged Chapter - 41.jpg` has no EXIF at all).
- **`scan_for_metadata/test_diffusion_single_file.py`** — Test a single image for IGMD, falls back to exiftool if none found.
- **`scan_for_metadata/test_diffusion_scan_directory.py`** — Test all images in a directory for IGMD, falls back to exiftool.
- **`scan_for_metadata/test_cbz_performance.py`** — Benchmarks four parallelization strategies (thread pool, process pool, async I/O, manual chunking + async) for CBZ scanning using exiftool subprocess calls. Run: `python scan_for_metadata/test_cbz_performance.py <cbz1> [cbz2 ...]`
- **`utilities_image_and_CBZ_management/gather_loose_images_to_cbz.sh`** — Bash utility for bundling loose images into CBZ archives.

## Dependencies

- Python 3.10+ with venv (`.venv/`)
- Key packages: `Pillow`, `aiofiles`, `tqdm`, `rarfile` (plus exiftool on PATH)
- No formal test runner — tests are ad-hoc scripts invoked directly

## Running Tests

```powershell
python scan_for_metadata/test_example_files.py          # canonical Example Files/ regression
python scan_for_metadata/test_new_formats.py            # one sample per non-A1111 format
python scan_for_metadata/test_scan_tagged_images.py     # ground truth vs Test_Tagged_Images/SexyTagsExif.txt
python scan_for_metadata/test_diffusion_single_file.py <image_path>
python scan_for_metadata/test_diffusion_scan_directory.py <directory_path>
python scan_for_metadata/test_cbz_performance.py <cbz_files...>
```

## Architecture Notes

- `find_extract_IGMD.py` is the only CLI; it imports from `scan_for_metadata/diffusion_scanner.py` via a `sys.path` append. Treat `diffusion_scanner.py` as the library layer.
- The tool uses a `ProcessPoolExecutor` (one worker process per archive) for CBZ/CBR scanning — PIL parsing is CPU-bound and GIL-serialized across threads, so processes give true parallelism — and `asyncio` for loose-image I/O. `test_cbz_performance.py` benchmarks alternative strategies (thread/process pools, async I/O) for exiftool subprocess calls.
- Metadata parsing is PNG-focused (reads text chunks from PNG info). JPEG support reads EXIF UserComment fields. Other formats return `FileType.Other` (no metadata extraction).
- Model scanning computes a truncated MD5 hash starting at offset 0x100000 (1MB in), reading 64KB — likely matching against a model database.

## Directory Structure

```
.
├── find_extract_IGMD.py          # Main CLI entry point
├── requirements.txt              # Pinned dependencies
├── CLAUDE.md                     # This file
├── docs/                         # How-to scan, format reference, architecture
├── scan_for_metadata/            # Library + test scripts
│   ├── diffusion_scanner.py      # Core library module (1:1 Java-portable classes)
│   ├── test_*.py                 # Regression + ad-hoc test scripts
│   └── output_directory/         # Temp output from tests
├── utilities_image_and_CBZ_management/
│   └── gather_loose_images_to_cbz.sh
├── Example Files/                # Canonical test images (git-ignored)
├── Test_CBZs/                    # Test CBZ archives (git-ignored)
├── Test_Tagged_Images/           # Test tagged images (git-ignored)
├── output_directory/             # Output from find_extract_IGMD (git-ignored)
├── .venv/                        # Python virtual environment
└── LICENSE
```
