# How-to: Scan CBZ and CBR Archives for Image Generation Metadata

## Overview

This guide walks you through scanning CBZ and CBR comic archives for **Image Generation Metadata (IGMD)** — the embedded prompts, negative prompts, LoRAs, seed, CFG scale, model hashes, and other generation parameters from AI image generators like Stable Diffusion (A1111), NovelAI, InvokeAI, Fooocus, and others.

## Prerequisites

- Python 3.10+ with the virtual environment activated (`.venv\Scripts\activate`)
- Required packages installed (`Pillow`, `aiofiles`, `tqdm`, `rarfile`)
- [exiftool](https://exiftool.org/) installed and accessible on your system PATH
- CBZ and CBR files to scan (CBZ = ZIP of images, CBR = RAR of images)

## Step 1: Prepare Your Scan Directory

The scan directory should contain your CBZ/CBR files. The expected structure looks like this:

```
YourScanDir\
├── BestQ-3\
│   └── _Merged Chapter.cbz
├── BrainRot\
│   ├── Merged Chapter.cbz
│   └── xyMerged Chapter.cbr
├── Disney\
│   └── Merged Chapter.cbz
└── The Prey [Norasuko]\
    ├── 1 . The Prey - Chapter 1 [Norasuko].cbz
    ├── 2 . The Prey - Chapter 2 [Norasuko].cbz
    └── 3 . The Prey - Chapter 3 [Norasuko].cbz
```

The script **recursively walks** all subdirectories within the scan directory.

## Step 2: Run the Scanner

```powershell
python python/find_extract_IGMD.py --scan_dir <scan_directory> --dest_dir <destination_directory>
```

### Arguments

| Argument | Description | Required |
|----------|-------------|----------|
| `--scan_dir` | Directory to scan for `.jpg/.jpeg/.png/.webp` images and `.cbz/.cbr` archives | Yes |
| `--dest_dir` | Directory where extracted IGMD files will be saved | Yes |
| `--log_non-igmd` | (Optional) Log file path to store metadata from files that lack IGMD (via exiftool) | No |
| `--help` | Display usage information | No |

### Example

```powershell
python python/find_extract_IGMD.py --scan_dir testdata\cbz\local --dest_dir output_directory
```

## Step 3: Understand the Output Structure

The `--dest_dir` mirrors the input structure. Here is how the output is organized:

### For CBZ/CBR Files with IGMD

When a CBZ/CBR archive contains **at least one image** with IGMD:
1. A subdirectory is created in the destination named after the archive file (without extension)
2. IGMD-containing images are extracted into that subdirectory, **prefixed with the subdirectory name**

### For CBZ/CBR Files without IGMD

When a CBZ/CBR archive contains **no images** with IGMD:
1. An **empty subdirectory** is still created in the destination (named after the archive)
2. No files are extracted

### Special Naming for "merged" and "chapter" Archives

If the archive filename contains "merged" or "chapter", a numbered suffix is appended:

| Archive Name | Output Subdirectory |
|-------------|---------------------|
| `_Merged Chapter.cbz` | `_Merged Chapter-1` |
| `Chapter.cbz` | `Chapter-1` |
| `1 . The Prey - Chapter 1 [Norasuko].cbz` | `1 . The Prey - Chapter 1 [Norasuko]-1` |

If a numbered subdirectory already exists, the script increments the suffix (e.g., `-2`, `-3`, ...).

### Extracted Image Naming

IGMD-containing images inside an archive are extracted with a prefix derived from the subdirectory name:

```
_dest_dir/
└── _Merged Chapter-1/
    ├── _Merged Chapter-1-2706.jpg
    ├── _Merged Chapter-1-2707.jpg
    └── ...
```

Only images that actually contain IGMD are extracted — a 3,201-page archive typically yields only the AI-generated subset.

## Step 4: Log Non-IGMD Metadata (Optional)

To also capture metadata from images that **do not** contain IGMD (but may have standard EXIF data):

```powershell
python python/find_extract_IGMD.py --scan_dir testdata\cbz\local --dest_dir output_directory --log_non-igmd non_igmd_log.txt
```

This writes exiftool output for each non-IGMD file to the specified log file, capturing fields such as `Prompt`, `NegativePrompt`, `seed`, `Steps`, `CFG scale`, `Model`, `Lora`, and `ModelHash`. Archives are skipped (exiftool on a container only logs archive-level tags).

## Step 5: Verify Your Results

Check the destination directory:

```powershell
Get-ChildItem -Recurse output_directory
```

Each subdirectory corresponds to a CBZ/CBR file that contained at least one IGMD image. The extracted PNG files inside each subdirectory have embedded generation metadata.

## Supported File Types

| Format | IGMD Extraction | Notes |
|--------|-----------------|-------|
| PNG | ✅ Full | Reads text chunks from PNG info |
| JPEG | ✅ Full | Reads EXIF UserComment (A1111 strings and JSON workflows) |
| WebP | ✅ | Reads EXIF UserComment (same path as JPEG) |
| CBZ | ✅ Full | Extracts PNG/JPEG, checks each for IGMD |
| CBR | ✅ Full | Extracts PNG/JPEG, checks each for IGMD |

## Troubleshooting

### "ExifTool is not installed or not found in system PATH"
Install exiftool from https://exiftool.org/ and ensure the executable is on your PATH, or add it to your environment variables.

### "Missing required Python module"
Ensure your virtual environment is activated and all dependencies are installed:
```powershell
.venv\Scripts\activate
pip install Pillow aiofiles tqdm rarfile
```

### "Destination directory cannot be inside the scan directory"
The `--dest_dir` must be a different directory tree than `--scan_dir`.

### CBZ/CBR archives show empty subdirectories
The archive may contain no images with IGMD, or all images may be in a format that lacks generation metadata (e.g., non-AI-generated photos).

## Tips for Large Scans

- Archives are scanned by a pool of worker **processes** (one per CBZ/CBR), so large sets of archives scan efficiently — benchmarked at ~5 s for 30 CBZs / 36,000 images on a 24-core box
- Progress bars are displayed for CBZ/CBR processing via `tqdm`
- For very large directories, consider scanning subdirectories individually to reduce memory pressure
