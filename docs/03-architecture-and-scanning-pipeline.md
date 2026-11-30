# Architecture & Scanning Pipeline

This document explains the architecture of the IGMD scanning tool and how the scanning pipeline processes images and comic archives.

## System Overview

```
find_extract_IGMD.py (CLI)
    │
    ├── scan_for_metadata/diffusion_scanner.py (Library Layer)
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
    ├── ZIP (CBZ) → zipfile — Archive extraction (in memory, locked reads)
    └── RAR (CBR) → rarfile — Archive extraction (in memory, locked reads)
```

## Layered Architecture

### Layer 1: CLI (`find_extract_IGMD.py`)

The command-line interface orchestrates the entire scanning workflow. It is responsible for:

- Argument parsing (`--scan_dir`, `--dest_dir`, `--log_non-igmd`)
- File system traversal (recursive walk of `--scan_dir`)
- Dispatching to appropriate handlers based on file type
- Async concurrency management via `asyncio.gather()`
- Progress reporting via `tqdm`

### Layer 2: Library (`scan_for_metadata/diffusion_scanner.py`)

The core library layer is intentionally a set of small **stateless classes (static methods only)** so each maps 1:1 to a Java class in the planned port:

- **`ImageGenerationMetadata`** — entry point: `read_metadata(path) -> FileParameters`, `contains_image_generation_metadata(path) -> bool`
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
| `.png`, `.jpg`, `.jpeg`, `.webp` | `process_image()` | Check for IGMD directly |
| `.cbz`, `.cbr` | `process_archive()` | Extract, scan, conditionally extract |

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

For comic archives:

```
process_archive(file_path, dest_dir, scanner)
    │
    ├── Read archive into memory (aiofiles + BytesIO)
    │
    ├── Create output subdirectory
    │       ├── Name based on archive filename (without extension)
    │       └── Append `-N` suffix if name contains "merged" or "chapter"
    │
    ├── Enumerate images: archive.namelist() filtered to .png/.jpg/.jpeg/.webp
    │
    ├── For each image: process_image_in_archive() [parallel]
    │       │
    │       ├── extract_image_from_archive() — read member (serialized with an
    │       │       asyncio.Lock: the shared ZipFile/RarFile over BytesIO is not
    │       │       thread-safe for concurrent seeks/reads)
    │       │
    │       ├── Write to a UNIQUE temp file (uuid name in the system temp dir)
    │       │
    │       ├── read_metadata(temp).has_metadata — Check for IGMD (single parse)
    │       │
    │       ├── If IGMD found:
    │       │       └── Copy to "{subdir_name}-{original_name}" in the subdirectory
    │       │
    │       └── Delete temp file (finally)
    │
    ├── If no IGMD found: create empty subdirectory
    └── Progress bar via tqdm
```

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

### Async I/O (Primary)

The pipeline uses Python's `asyncio` for concurrent I/O operations:

```python
# All file processing tasks gathered for concurrent execution
tasks = [process_image(...), process_archive(...), ...]
await asyncio.gather(*tasks)
```

### Async to Sync Bridge

For blocking operations (zipfile/rarfile read, PIL image open), the tool uses `asyncio.to_thread()`:

```python
async def extract_image_from_archive(archive, name, read_lock):
    async with read_lock:                      # shared archive object: one reader at a time
        return await asyncio.to_thread(archive.read, name)
```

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
├── find_extract_IGMD.py              # CLI entry point
├── requirements.txt                  # Pinned dependencies
├── CLAUDE.md                         # Agent guidance
├── scan_for_metadata/
│   ├── diffusion_scanner.py          # Core library (1:1 Java-portable classes)
│   ├── test_example_files.py         # Canonical Example Files regression
│   ├── test_new_formats.py           # One sample per non-A1111 format
│   ├── test_scan_tagged_images.py    # Ground truth vs SexyTagsExif.txt
│   ├── test_diffusion_single_file.py # Single file test
│   ├── test_diffusion_scan_directory.py # Directory test
│   └── test_cbz_performance.py       # Performance benchmark
├── Example Files/                    # Canonical test images (git-ignored)
├── Test_CBZs/                        # Test CBZ/CBR files (git-ignored)
│   └── local/                        # Local test copies
├── Test_Tagged_Images/               # Tagged test images (git-ignored)
│   └── SexyTagsExif.txt              # Reference metadata
├── utilities_image_and_CBZ_management/
│   └── gather_loose_images_to_cbz.sh # CBZ creation utility
└── docs/                             # Documentation
    ├── 01-how-to-scan-cbz-cbr.md
    ├── 02-metadata-formats-reference.md
    └── 03-architecture-and-scanning-pipeline.md
```

## Error Handling

| Error | Handler |
|-------|---------|
| Missing Python module | `check_requirements()` → `sys.exit(1)` |
| Missing exiftool | `check_requirements()` → `sys.exit(1)` |
| Scan/dest same path | `validate_directories()` → `sys.exit(1)` |
| Log file inside scan/dest | `validate_directories()` → `sys.exit(1)` |
| Archive read error | Caught in `process_image_in_archive()` → `debug()` |
| PNG parsing error | Caught in `_read_png_metadata()` → `print()` |
| EXIF parsing error | Caught in `_read_jpeg_metadata()` → `print()` |

## Key Design Decisions

1. **Async-first for I/O**: `asyncio` + `aiofiles` for concurrent file scanning
2. **Extract-to-temp for archives**: each CBZ/CBR image is written to a **unique** temp file (uuid, system temp dir), scanned, then deleted — the temp path is unique per task so parallel images never clobber each other
3. **Locked archive reads**: the ZipFile/RarFile object over `BytesIO` is shared by all member tasks; member reads are serialized with an `asyncio.Lock` (concurrent seeks on one file object corrupt reads — observed as `BadRarFile` on CBRs) while the slow metadata scan stays parallel
4. **Single parse per image**: `read_metadata()` runs once; the result's `has_metadata` property is the detection predicate (no second pass)
5. **Stateless parser classes**: one small class per metadata family with static methods — clean 1:1 mapping to the planned Java port
6. **Empty subdirectories for no-IGMD archives**: Preserves mapping between input archives and output directories
7. **Numbered suffixes for merged/chapter**: Prevents directory collisions in output
8. **Magic byte detection**: Reliable file type detection regardless of extension
9. **`any()` validation**: IGMD detection is permissive — any non-None metadata field triggers detection
