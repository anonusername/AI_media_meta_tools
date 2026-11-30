# Architecture & Scanning Pipeline

This document explains the architecture of the IGMD scanning tool and how the scanning pipeline processes images and comic archives.

## System Overview

```
find_extract_IGMD.py (CLI)
    │
    ├── scan_for_metadata/diffusion_scanner.py (Library Layer)
    │       ├── ImageGenerationMetadata — Core scanner
    │       ├── MetadataScanner — File discovery utilities
    │       └── ModelScanner — Model file scanner
    │
    ├── PNG → PIL/PngImagePlugin — Read PNG text chunks
    ├── JPEG → PIL/ExifTags — Read EXIF UserComment
    ├── ZIP (CBZ) → zipfile — Archive extraction
    └── RAR (CBR) → rarfile — Archive extraction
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

The core library layer provides:

- **`ImageGenerationMetadata`** — Static methods for file type detection and metadata extraction
- **`MetadataScanner`** — File listing and batch scanning utilities
- **`ModelScanner`** — Model file (.ckpt/.safetensors) scanning with hash computation
- **`FileParameters`** — Data container for extracted metadata fields
- **`HashFunctions`** — MD5 (partial) and SHA256 hashing utilities
- **`MetaFormat`** — Enum of supported IGMD formats
- **`FileType`** — Enum of supported file types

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
process_image(file_path, dest_dir, scanner)
    │
    ├── ImageGenerationMetadata.read_metadata(file_path)
    │       │
    │       ├── get_file_type() — Magic byte detection
    │       │       ├── PNG: `\x89PNG` header
    │       │       ├── JPEG: `\xFF\xD8\xFF` header
    │       │       └── WebP: `RIFF....WEBP` header
    │       │
    │       └── _read_png_metadata() or _read_jpeg_metadata()
    │               ├── PNG: Read PNG `info` dict for `parameters`/`prompt`/`workflow`
    │               └── JPEG: Read EXIF `UserComment` field
    │
    ├── ImageGenerationMetadata.contains_image_generation_metadata(file_path)
    │       │
    │       └── Check any of: prompt, negative_prompt, sampler, seed, cfg_scale,
    │               model, model_hash, width, height, parameters
    │
    └── If IGMD found:
            └── Copy file to dest_dir (preserving original filename)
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
    │       ├── extract_image_from_archive() — Extract to BytesIO
    │       │
    │       ├── Write to temp file (temp_image in output dir)
    │       │
    │       ├── contains_image_generation_metadata() — Check for IGMD
    │       │
    │       ├── If IGMD found:
    │       │       └── Rename to "{subdir_name}-{original_name}"
    │       │
    │       └── Delete temp file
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
async def extract_image_from_archive(archive, name):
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
    └── isinstance(image, PngImageFile)
            └── image.info.items()
                    ├── "parameters" → Full A1111 parameter string
                    ├── "prompt" → Prompt text (NovelAI, Fooocus)
                    └── "workflow" → ComfyUI JSON workflow
```

### JPEG Detection

```
PIL.Image.open(file_path)._getexif()
    └── exif_data[tag] where tag == "UserComment"
            └── Decode bytes → string
                    └── Stored in FileParameters.prompt
```

### IGMD Validation

```python
has_metadata = any([
    prompt,
    negative_prompt,
    sampler,
    seed,
    cfg_scale,
    model,
    model_hash,
    width,
    height,
    parameters  # ComfyUI workflow JSON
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
├── scan_for_metadata/
│   ├── diffusion_scanner.py          # Core library
│   ├── test_diffusion_single_file.py # Single file test
│   ├── test_diffusion_scan_directory.py # Directory test
│   └── test_cbz_performance.py       # Performance benchmark
├── Test_CBZs/                        # Test CBZ/CBR files
│   └── local/                        # Local test copies
├── Test_Tagged_Images/               # Tagged test images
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
2. **Extract-to-temp for archives**: CBZ/CBR images written to temp file, scanned, then deleted — avoids holding entire archive in memory
3. **Empty subdirectories for no-IGMD archives**: Preserves mapping between input archives and output directories
4. **Numbered suffixes for merged/chapter**: Prevents directory collisions in output
5. **Magic byte detection**: Reliable file type detection regardless of extension
6. **`any()` validation**: IGMD detection is permissive — any non-None field triggers detection
