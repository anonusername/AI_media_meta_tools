# Architecture & Scanning Pipeline

This document explains the architecture of the IGMD scanning tool and how the scanning pipeline processes images and comic archives.

## System Overview

```
python/find_extract_IGMD.py (CLI)
    │
    ├── python/scan_for_metadata/diffusion_scanner.py (Library Layer)
    │       ├── ImageGenerationMetadata — entry point (read_metadata / contains_image_generation_metadata)
    │       ├── MetadataFormatDetector — picks the parser from chunk contents
    │       ├── A1111Parser / ComfyUIParser / NovelAIParser / SwarmUIParser
    │       ├── TextNormalizer — EXIF charset decoding + UTF-16 mojibake repair
    │       ├── FileParameters — result POJO
    │       ├── MetadataScanner — File discovery utilities
    │       └── ModelScanner / HashFunctions — Model file scanner + hashing
    │
    ├── PNG → PIL — Read PNG text chunks
    ├── JPEG/WebP → PIL ExifTags — Read EXIF UserComment
    ├── ZIP (CBZ) → zipfile — Worker-process archive pipeline
    └── RAR (CBR) → rarfile — Worker-process archive pipeline
```

## Layered Architecture

### Layer 1: CLI (`python/find_extract_IGMD.py`)

The command-line interface orchestrates the entire scanning workflow. It is responsible for:

- Argument parsing (`--scan_dir`, `--dest_dir`, `--log_non-igmd`)
- File system traversal (recursive walk of `--scan_dir`)
- Dispatching to appropriate handlers based on file type
- Concurrency: a `ProcessPoolExecutor` over archives (one worker process per CBZ/CBR) and `asyncio.gather()` for loose images
- Progress reporting via `tqdm`

### Layer 2: Library (`python/scan_for_metadata/diffusion_scanner.py`)

The core library layer is intentionally a set of small **stateless classes (static methods only)** so each maps 1:1 to a Java class in the planned port:

- **`ImageGenerationMetadata`** — entry point: `read_metadata(path) -> FileParameters`, `read_metadata_bytes(data) -> FileParameters` (in-memory variant used by the archive workers), `contains_image_generation_metadata(path) -> bool`
- **`MetadataFormatDetector`** — detects the format from normalized chunk text
- **`A1111Parser`** — A1111/Civitai "Key: Value" parameter strings
- **`ComfyUIParser`** — NovelAI `generation_data`, ComfyUI API workflows (incl. AIR resource-stack), legacy lightgraph workflows
- **`NovelAIParser`** — NovelAI API-style JSON (negative prompt in `uc`)
- **`SwarmUIParser`** — SwarmUI `sui_image_params`
- **`TextNormalizer`** — EXIF UserComment charset decoding + UTF-16 byte-swap mojibake repair
- **`FileParameters`** — result POJO (with a `has_metadata` property)
- **`MetadataScanner`** — file listing and batch scanning utilities
- **`ModelScanner` / `HashFunctions`** — model file (.ckpt/.safetensors) scanning and hashing
- **`MetaFormat` / `FileType`** — enums

### Layer 3: External Libraries

- **Pillow (PIL)** — Image opening, PNG info chunk access, EXIF data extraction
- **zipfile** — CBZ archive reading
- **rarfile** — CBR archive reading
- **aiofiles** — Async file I/O for non-blocking operations
- **exiftool** — External binary for non-IGMD metadata logging

## Scanning Pipeline

### Phase 1: File Discovery

```
os.walk(scan_dir)
    │
    ├── Directories → recurse into subdirectories
    └── Files → categorize by extension
```

The scanner recursively walks the `--scan_dir` directory tree, classifying each file by extension:

| Extension | Handler | Action |
|-----------|---------|--------|
| `.png`, `.jpg`, `.jpeg`, `.webp` | `process_image()` (asyncio) | Check for IGMD directly |
| `.cbz`, `.cbr` | `process_archives()` (process pool) | Per-archive worker: scan, conditionally extract |

### Phase 2: Image Processing (Non-Archive)

For individual image files:

```
process_image(file_path, dest_dir, scan_dir, scanner)
    │
    ├── ImageGenerationMetadata.read_metadata(file_path)   ← single parse
    │       │
    │       ├── get_file_type() — Magic byte detection
    │       │       ├── PNG: `\x89PNG` header
    │       │       ├── JPEG: `\xFF\xD8\xFF` header
    │       │       └── WebP: `RIFF....WEBP` header
    │       │
    │       └── _read_png_metadata() or _read_exif_metadata()
    │               ├── PNG: Read PNG `info` dict for parameters/prompt/workflow/
    │               │        generation_data/description/comment/software/title/author,
    │               │        normalize each (BOM/NUL/mojibake), detect format, run parser
    │               └── JPEG/WebP: Read EXIF UserComment (any IFD), decode charset,
    │                       normalize, then JSON (ComfyUI/SwarmUI) or A1111 parse
    │
    ├── file_params.has_metadata
    │       └── True when any of: prompt, negative_prompt, sampler, seed, cfg_scale,
    │           model, model_hash, steps, width, height, parameters, loras
    │
    └── If IGMD found:
            └── Copy file to dest_dir mirroring the source path
```

### Phase 3: Archive Processing (CBZ/CBR)

Archives are fanned out over worker **processes** (`process_archives`):

```
process_files()
    └── process_archives(archive_paths, dest_dir, scan_dir)
            └── ProcessPoolExecutor(max_workers = max(4, min(16, cpu_count)))
                    └── per archive: process_archive_worker() in its own process
                            │
                            ├── Open archive from its PATH (zipfile/rarfile —
                            │       no whole-archive BytesIO, a 5 GB CBZ needs
                            │       no 5 GB of RAM)
                            ├── Create output subdirectory
                            │       └── `-N` suffix if name contains "merged" or "chapter"
                            │
                            ├── For each image member (sequential within the
                            │       process — single reader, no locking):
                            │       ├── archive.read(name)
                            │       ├── read_metadata_bytes(content).has_metadata
                            │       │       (in-memory parse — no temp file)
                            │       └── If IGMD: copy to "{subdir_name}-{original_name}"
                            │
                            └── tqdm progress bar per archive
```

A single archive runs in-process (skips the process-spawn cost).

### Phase 4: Non-IGMD Logging (Optional)

When `--log_non-igmd` is specified:

```
log_non_igmd_files(file_path, scanner, log_file, dest_dir, scan_dir)
    │
    ├── contains_image_generation_metadata() → False
    │
    ├── Spawn exiftool subprocess
    │       exiftool -FileName -Parameters -Prompt -UserComment
    │                -Model -Lora -cfg scale -seed
    │                -NegativePrompt -ModelHash <file>
    │
    └── Append exiftool output to log file
```

## Concurrency Model

### Process Pool for Archives (Primary)

Archives dominate scan time (a 3,201-page CBZ is most of a typical run), and the
PIL parse is CPU-bound — serialized by the GIL across threads. So each archive
runs end-to-end in its own **worker process**:

```python
workers = max(4, min(16, os.cpu_count() or 4))
with ProcessPoolExecutor(max_workers=workers) as pool:
    list(pool.map(process_archive_worker, [(p, dest_dir, scan_dir) for p in archive_paths]))
```

A single archive runs in-process (the spawn cost is not worth it for one).

### Async I/O for Loose Images

Loose images keep the `asyncio` + `aiofiles` pipeline: all image tasks are
gathered, and blocking work (PIL open, file copy) runs on the default thread
pool via `asyncio.to_thread()`:

```python
await asyncio.gather(*image_tasks)
```

### Measured throughput (24-core box, 30 CBZs / 36,433 images, warm cache)

| Pipeline | Wall time | Throughput |
|----------|-----------|------------|
| Single-threaded (sequential) | 208–244 s | 149–175 img/s |
| Async, in-process (old archive path) | 168–181 s | 202–217 img/s |
| **Process pool + in-memory parse (current)** | **5.3–5.4 s** | **6,700–6,900 img/s** |

All four pipeline variants extracted the identical 21,508 IGMD files. The two
biggest levers were (1) worker *processes* for the CPU-bound parse (GIL-free)
and (2) `read_metadata_bytes` — parsing the member bytes directly instead of
writing each image to a temp file, reading it back, and deleting it.

### Test Benchmarks (`test_cbz_performance.py`)

Four parallelization strategies are benchmarked:

| Strategy | Description | Best For |
|----------|-------------|----------|
| ThreadPoolExecutor | Thread pool with blocking calls | I/O-bound (subprocess calls) |
| ProcessPoolExecutor | Process pool for CPU-bound work | Heavy computation |
| Async I/O | Native asyncio with aiofiles | File I/O operations |
| Manual Chunking + Async | Split files into chunks, process asynchronously | Large batches |

## Metadata Detection Flow

### PNG Detection

```
PIL.Image.open(file_path)
    └── image.info.items()  (keys lowercased)
            ├── "parameters"      → A1111 string / SwarmUI JSON
            ├── "prompt"          → A1111 string / ComfyUI API workflow JSON
            ├── "workflow"        → ComfyUI legacy workflow JSON
            ├── "generation_data" → NovelAI ComfyUI plugin JSON
            ├── "description"     → NovelAI bare PNG prompt
            ├── "comment"         → NovelAI API JSON
            └── "software"/"title"/"author" → detection context
                    │
                    ├── TextNormalizer.normalize() on every value
                    ├── MetadataFormatDetector.detect() → MetaFormat
                    └── dispatch to the matching parser (A1111Parser / ComfyUIParser /
                        NovelAIParser / SwarmUIParser); last resort keeps raw text
```

### JPEG/WebP Detection

```
PIL.Image.open(file_path)
    └── getexif().get_ifd(Exif/IFD1/0)[0x9286]   → raw UserComment bytes
            └── TextNormalizer.decode_user_comment()  (UNICODE/ASCII markers, BOMs)
                    └── TextNormalizer.normalize()   (NULs, leaked marker word, mojibake)
                            ├── starts with "{" → ComfyUI API workflow / SwarmUI JSON?
                            ├── ≥2 A1111 markers → A1111Parser
                            └── otherwise → plain text kept as prompt
```

### IGMD Validation

```python
has_metadata = any([
    prompt, negative_prompt, sampler, seed, cfg_scale,
    model, model_hash, steps, width, height, parameters, loras,
])
```

## File Naming Convention

### Direct Images

Original filename preserved:
```
input: my_image.png
output: my_image.png
```

### Archive Images

Prefixed with subdirectory name:
```
input: archive.cbz/page_001.png
output: archive/page_001.png  (if IGMD)
output: archive/archive-page_001.png  (prefixed)
```

### Merged/Chapter Archives

Numbered suffixes prevent collisions:
```
input: _Merged Chapter.cbz
output: output_dir/_Merged Chapter-1/

input: Chapter.cbz  (already exists as Chapter-1)
output: output_dir/Chapter-2/
```

## Directory Structure

```
.
├── python/                           # Python reference implementation
│   ├── find_extract_IGMD.py          # CLI entry point
│   ├── requirements.txt              # Pinned dependencies
│   └── scan_for_metadata/
│       ├── diffusion_scanner.py      # Core library (1:1 Java-portable classes)
│       ├── _test_paths.py            # Central test-data locations
│       ├── test_samples.py           # THE oracle: samples vs expected/samples.json
│       ├── test_scan_tagged_images.py # Ground truth vs SexyTagsExif.txt
│       ├── test_diffusion_single_file.py # Single file test
│       ├── test_diffusion_scan_directory.py # Directory test
│       └── test_cbz_performance.py   # Performance benchmark
├── java/                             # Java port (Maven — docs/04-java-port.md)
├── testdata/                         # SHARED ORACLE (see testdata/README.md)
│   ├── samples/                      # 15 real + 2 synthetic samples (COMMITTED)
│   ├── expected/samples.json         # Manifest both implementations test against (COMMITTED)
│   ├── external_paths.json           # G: drive corpus path (COMMITTED)
│   ├── cbz/                          # Bulk CBZ/CBR corpus (git-ignored)
│   └── tagged_images/                # 92-image ground truth + SexyTagsExif.txt (git-ignored)
├── tools/gather_loose_images_to_cbz.sh
├── docs/                             # Documentation + reference-*.md
└── CLAUDE.md                         # Agent guidance
```

## Error Handling

| Error | Handler |
|-------|---------|
| Missing Python module | `check_requirements()` → `sys.exit(1)` |
| Missing exiftool | `check_requirements()` → `sys.exit(1)` |
| Scan/dest same path | `validate_directories()` → `sys.exit(1)` |
| Log file inside scan/dest | `validate_directories()` → `sys.exit(1)` |
| Archive member read error | Caught in `process_archive_worker()` → `debug()` (one bad member doesn't abort the archive) |
| PNG parsing error | Caught in `_parse_png_info()` → `print()` |
| EXIF parsing error | Caught in `_parse_exif_info()` → `print()` |

## Key Design Decisions

1. **Process pool for archives**: one worker process per CBZ/CBR — PIL parsing is CPU-bound and GIL-serialized across threads, so processes give true parallelism (measured ~40x the old single-threaded pipeline)
2. **In-memory member parse**: `read_metadata_bytes()` parses the member bytes directly — no temp file per image (saves a write, a read and a delete per member)
3. **Path-based archive opens**: the worker opens the CBZ/CBR from its file path — a 5 GB archive does not need 5 GB of RAM (no whole-archive `BytesIO`)
4. **Single parse per image**: `read_metadata()` runs once; the result's `has_metadata` property is the detection predicate (no second pass)
5. **Stateless parser classes**: one small class per metadata family with static methods — clean 1:1 mapping to the planned Java port
6. **Empty subdirectories for no-IGMD archives**: Preserves mapping between input archives and output directories
7. **Numbered suffixes for merged/chapter**: Prevents directory collisions in output
8. **Magic byte detection**: Reliable file type detection regardless of extension
9. **`any()` validation**: IGMD detection is permissive — any non-None metadata field triggers detection
