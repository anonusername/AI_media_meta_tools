# AI_media_meta_tools

AI-generated images often carry **Image Generation Metadata (IGMD)**: the prompt, negative prompt, checkpoint/model used, LoRAs (with strengths), seed, steps, CFG scale, sampler, image size and more. These tools scan images — loose files or inside `.cbz`/`.cbr` archives — for that metadata, extract the files that contain it, and keep the information for later use in your own generation.

The repo holds two implementations of the same tool that must stay in parity: the Python reference (`python/`) and the Java port under construction (`java/`, status in [docs/04-java-port.md](docs/04-java-port.md)). Both test against the same committed oracle in `testdata/` (15 sample images + expected-values manifest — see `testdata/README.md`).

## Installation

```powershell
py -3.10 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r python/requirements.txt
```

`exiftool` must be on your PATH (required for the optional non-IGMD logging; the check runs either way).

## Usage

```powershell
python python/find_extract_IGMD.py --scan_dir <directory> --dest_dir <output_directory> [--log_non-igmd <log_file>]
```

- `--scan_dir` — directory to scan (walked recursively). Loose `.jpg/.jpeg/.png/.webp` images and `.cbz`/`.cbr` archives are processed.
- `--dest_dir` — where IGMD-containing files are written (created if missing). **Must not be inside the scan directory.**
- `--log_non-igmd` — optional. Runs exiftool on files that contain *no* IGMD and appends their other metadata to this log.

### Output layout

The destination mirrors the source directory structure:

- Loose images with IGMD are copied to `dest_dir\<same relative path>`.
- Each CBZ/CBR with IGMD becomes a subdirectory named after the archive (without extension). If the archive name contains "merged" or "chapter", a numbered suffix is appended (`_Merged Chapter-1`, `_Merged Chapter-2`, …). Extracted images are prefixed with the subdirectory name (`_Merged Chapter-1-2706.jpg`).
- Archives with *no* IGMD still get their (empty) subdirectory.

## Supported formats

| Format | Where the metadata lives | What is extracted |
|---|---|---|
| **A1111 / Civitai** | PNG `parameters`/`prompt` chunks; JPEG/WebP EXIF UserComment | prompt, negative prompt, steps, sampler, CFG, seed, size, model + hash, clip skip, batch, created date, Civitai resources |
| **NovelAI (ComfyUI plugin)** | PNG `generation_data` chunk | prompt, negative prompt, steps, CFG, seed, size, sampler, base model + hash, LoRAs |
| **NovelAI (bare PNG)** | prompt in `description`, JSON in `comment`, `software=NovelAI` | prompt, negative prompt (`uc`), steps, scale, seed, sampler, size, strength |
| **ComfyUI (API workflow)** | PNG `prompt` chunk — and in JPEG EXIF UserComment for the "resource-stack" graphs exported by *Assists in Research* | positive/negative prompt (via node titles/links or `extraMetadata`), KSampler seed/steps/CFG/sampler, checkpoint, LoRAs |
| **ComfyUI (legacy workflow)** | PNG `workflow` chunk | same, with positive/negative resolved through the KSampler's input links |
| **SwarmUI** | PNG `parameters` chunk (`sui_image_params`) | prompt, negative prompt, model, seed, steps, CFG, sampler, size, clip stop, date, LoRAs + weights |
| **InvokeAI** | PNG chunk (version + prompt JSON) | detected; raw JSON kept |

Encoding quirks are handled: EXIF UserComment charset markers (`UNICODE`/`ASCII`), BOMs, trailing NUL bytes in `generation_data`, truncated JSON tails in resource-stack comments, and UTF-16 byte-swap mojibake (text is re-encoded as UTF-16LE and decoded as UTF-16BE when that clearly restores Latin text — genuine CJK prompts are left alone).

## Library

`python/scan_for_metadata/diffusion_scanner.py` is the library layer (the CLI imports it via `sys.path`). Every class is small and stateless so each maps 1:1 to a class in the Java port:

- `ImageGenerationMetadata.read_metadata(path) -> FileParameters` — the main entry point.
- `FileParameters` — the result POJO (`prompt`, `negative_prompt`, `steps`, `sampler`, `cfg_scale`, `seed`, `width`, `height`, `model`, `model_hash`, `loras`, `created_date`, `civitai_resources`, raw `parameters`, `format`, and a `has_metadata` property).
- `A1111Parser`, `ComfyUIParser`, `NovelAIParser`, `SwarmUIParser`, `MetadataFormatDetector` — one parser per metadata family.
- `TextNormalizer` — EXIF charset decoding + UTF-16 mojibake repair.
- `MetadataScanner` / `ModelScanner` / `HashFunctions` — discovery and hashing utilities.

## Tests

No formal test runner — scripts are invoked directly. The oracle test needs nothing beyond the committed `testdata/samples/`; the ground-truth test needs the git-ignored `testdata/tagged_images/` set (missing data is skipped, not failed):

```powershell
python python/scan_for_metadata/test_samples.py              # THE oracle: samples vs expected/samples.json
python python/scan_for_metadata/test_scan_tagged_images.py   # ground truth (92-image set)
python python/scan_for_metadata/test_diffusion_single_file.py <image_path>
python python/scan_for_metadata/test_diffusion_scan_directory.py <directory_path>
python python/scan_for_metadata/test_cbz_performance.py <cbz_files...>
```

Known-stale ground-truth miss: `Disney - Merged Chapter - 41.jpg` is listed in `SexyTagsExif.txt` but has no EXIF (and no prompt bytes in any encoding) in the file itself.

## Documentation

- [How to scan CBZ/CBR archives](docs/01-how-to-scan-cbz-cbr.md)
- [Metadata formats reference](docs/02-metadata-formats-reference.md)
- [Architecture and scanning pipeline](docs/03-architecture-and-scanning-pipeline.md)
- [Java port: plan & status](docs/04-java-port.md)
- Reference notes (self-describing names): [UTF-16 mojibake repair](docs/reference-utf16-mojibake-repair.md) · [metadata format quirks](docs/reference-metadata-format-quirks.md) · [Python concurrency benchmarks](docs/reference-python-concurrency-benchmarks.md) · [Pillow gotchas](docs/reference-pillow-gotchas.md)
