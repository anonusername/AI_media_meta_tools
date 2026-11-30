# Metadata Formats Reference

This document describes the image metadata formats supported by this tool for Image Generation Metadata (IGMD) extraction.

## Supported Formats

| Format | Code | Detection | Extraction Method |
|--------|------|-----------|-------------------|
| A1111 (Stable Diffusion WebUI) | `A1111` | PNG info chunks | Parses `parameters`, `prompt`, or `workflow` text chunks |
| NovelAI | `NovelAI` | PNG info chunks | Parses structured metadata in PNG text chunks |
| InvokeAI | `InvokeAI` | PNG info chunks | Parses InvokeAI-specific PNG text chunks |
| EasyDiffusion | `EasyDiffusion` | PNG info chunks | Parses EasyDiffusion PNG metadata |
| Fooocus | `Fooocus` | PNG info chunks | Parses Fooocus-specific PNG text chunks |
| Stable Diffusion | `Stable Diffusion` | PNG info chunks | Parses SD-native metadata |
| Civitai (JPEG) | Derived from JPEG | EXIF UserComment | Parses Civitai-formatted EXIF UserComment block |
| ComfyUI | `parameters` field | PNG/JSON workflow | Parses JSON workflow nodes |

## A1111 Format (Stable Diffusion WebUI)

Used by the AUTOMATIC1111 Stable Diffusion WebUI and forks.

### Storage Location
- **PNG files**: Written to PNG `tEXt` or `iTXt` chunks under keys `parameters`, `prompt`, or `workflow`
- **JPEG files**: Written to EXIF `UserComment` field

### PNG Metadata Structure (parameters field)
The `parameters` field contains a multi-line text string:

```
<positive prompt>, <negative prompt>, Steps: 25, Sampler: euler, CFG scale: 7, Seed: 123456789, Size: 512x512, Model hash: abc12345, Model: model.safetensors[abc123], Clip skip: 2
```

### Key Fields Extracted
| Field | Example | Description |
|-------|---------|-------------|
| prompt | `"masterpiece, best quality, 1girl, ..."` | Positive generation prompt |
| negative_prompt | `"lowres, bad anatomy, ..."` | Negative generation prompt |
| steps | `25` | Number of diffusion steps |
| sampler | `euler`, `euler a`, `dpm++ 2m karras` | Sampler algorithm |
| cfg_scale | `7.0` | Classifier-Free Guidance scale |
| seed | `877397948` | Random seed for generation |
| width | `512` | Generated image width in pixels |
| height | `512` | Generated image height in pixels |
| model_hash | `abc12345` | Truncated MD5 hash (8 chars) of the model file |
| model | `model.safetensors[abc123]` | Model filename with hash suffix |
| clip_skip | `2` | Number of CLIP layers to skip |

### LoRA Embedding Syntax
```
<lora:lora_name:weight>
<embed:embedding_name>
```

Example: `<lora:MyLoRA:0.8>` or `<embed:my_embed>`

## NovelAI Format

Used by NovelAI's image generation service.

### Storage Location
PNG `parameters` or `prompt` text chunks.

### Structure
NovelAI uses a structured JSON-like format embedded in the PNG metadata:

```json
{"10100": {"class_type": "ECHOCheckpointLoaderSimple", "inputs": {"ckpt_name": "model.safetensors"}}, "10800": {"class_type": "KSampler", "inputs": {"seed": 877397948, "steps": 25, "cfg": 7.0, ...}}}
```

### Key Fields
| Field | Example | Description |
|-------|---------|-------------|
| prompt | JSON workflow dict | ComfyUI-style workflow JSON |
| seed | `877397948` | Generation seed |
| steps | `25` | Diffusion steps |
| cfg | `7.0` | CFG scale |
| sampler_name | `euler` | Sampler type |
| scheduler | `normal` | Scheduler type |

## InvokeAI Format

Used by InvokeAI's image generation interface.

### Storage Location
PNG metadata chunks specific to InvokeAI's naming convention.

### Structure
InvokeAI stores metadata in a format similar to A1111 but with InvokeAI-specific field names:

```
Prompt: <positive prompt> | Negative prompt: <negative prompt> | Steps: 20 | CFG: 7.0
```

### Key Differences
- Uses `|` as field separator instead of comma
- Field names: `Prompt`, `Negative prompt`, `Steps`, `CFG` (no space)
- May include InvokeAI-specific fields like `VAE`, `Refiner`

## EasyDiffusion Format

Used by the EasyDiffusion GUI for Stable Diffusion.

### Storage Location
PNG metadata with EasyDiffusion-specific structure.

### Structure
```
<positive prompt> / <negative prompt> | Steps: 20, CFG Scale: 7, Sampler: Euler a
```

### Key Differences
- Uses `/` between prompt and negative prompt
- Uses `|` as field separator
- Field names: `Steps`, `CFG Scale`, `Sampler`

## Fooocus Format

Used by Fooocus (an extension of SD WebUI by lllyasviel).

### Storage Location
PNG metadata chunks.

### Structure
Fooocus stores additional parameters including VAE, LCM, and style information:

```
fooocus_v1 | <positive prompt> | negative prompt | 10 | euler | 7.0 | 512 | 512 | -1 | False | False | 0.8 | 0.8
```

### Key Fields
| Field | Example | Description |
|-------|---------|-------------|
| version | `fooocus_v1` | Fooocus version identifier |
| negative prompt | text | Negative prompt |
| guidance | `3.5` | Guidance scale (Fooocus uses different default) |
| reverse_prompt_strength | `0.8` | Reverse prompt strength |

## Stable Diffusion (Native)

Native Stable Diffusion diffusion model output.

### Storage Location
PNG metadata with SD-native keys.

### Structure
Uses standard SD WebUI/A1111 format but may include SD-specific fields like `Model` pointing to checkpoint files.

## Civitai (JPEG EXIF UserComment)

Used by images uploaded to [Civitai.com](https://civitai.com/).

### Storage Location
JPEG EXIF `UserComment` field.

### Structure
Civitai writes a structured block to the EXIF UserComment:

```
<tags>, <lora:name:weight>, BREAK.<description>.<lora:name:weight>.BREAK<description>.Negative prompt: <neg prompt>.Steps: 30, Sampler: Euler a, CFG scale: 5, Seed: 1029715497, Size: 832x1216, Clip skip: 2, Civitai resources: [{"type":"checkpoint","modelVersionId":290640},{"type":"lora","weight":1,"modelVersionId":128461}]
```

### Key Differences
- Tags come BEFORE the prompt
- Uses `BREAK.` as separator between sections
- `Civitai resources` JSON at the end with model/Lora/Embed version IDs
- May include Civitai-specific tags like `source_anime`, `rating_explicit`

### Parsing Rules
1. Tags: Comma-separated tags before the first `<lora:>` or `BREAK.`
2. LoRAs: `<lora:lora_name:weight>` or `<lyco:lyco_name:weight>`
3. Negative prompt: Between `Negative prompt:` and `.Steps:`
4. Steps: Number after `Steps:`
5. Sampler: After `Sampler:`
6. CFG: After `CFG scale:`
7. Seed: After `Seed:`
8. Size: After `Size:` (WxH format)
9. Clip skip: After `Clip skip:`
10. Civitai resources: JSON array with `type`, `modelVersionId`, `weight`

## ComfyUI (JSON Workflow)

Used by ComfyUI's workflow system.

### Storage Location
PNG `workflow` or `parameters` chunk containing JSON.

### Structure
ComfyUI stores the entire workflow graph as JSON:

```json
{
  "10100": {"class_type": "CheckpointLoaderSimple", "inputs": {"ckpt_name": "model.safetensors"}},
  "10200": {"class_type": "CLIPTextEncode", "inputs": {"text": "prompt text"}},
  "10800": {"class_type": "KSampler", "inputs": {"seed": 12345, "steps": 20, "cfg": 7.0}}
}
```

### Key Differences
- Stores entire workflow graph, not just parameters
- Node IDs are auto-assigned integers
- `class_type` identifies each node type
- `inputs` contains all node parameters

## Supported File Types

| Type | Extension | IGMD Method | Notes |
|------|-----------|-------------|-------|
| PNG | `.png` | PNG info chunks | Full support — reads `parameters`, `prompt`, `workflow` |
| JPEG | `.jpg`, `.jpeg` | EXIF UserComment | Partial support — reads Civitai-formatted UserComment |
| WebP | `.webp` | WebP text metadata | Limited support — format varies by encoder |
| CBZ | `.cbz` | Archive extraction + PNG/JPEG scan | Extracts to temp, scans each image |
| CBR | `.cbr` | Archive extraction + PNG/JPEG scan | Extracts to temp, scans each image |

## Hash Functions

| Function | Method | Usage |
|----------|--------|-------|
| Truncated MD5 | MD5 of 64KB at offset 0x100000 (1MB), first 8 hex chars | Model hash matching against Civitai/database |
| Full SHA256 | Standard SHA256 of entire file | File integrity verification |

## FileParameters Class

The `FileParameters` class holds extracted metadata fields:

| Field | Type | Description |
|-------|------|-------------|
| `path` | `str` | Source file path |
| `prompt` | `str \| None` | Positive generation prompt |
| `negative_prompt` | `str \| None` | Negative generation prompt |
| `steps` | `int \| None` | Number of diffusion steps |
| `sampler` | `str \| None` | Sampler algorithm name |
| `cfg_scale` | `float \| None` | CFG guidance scale |
| `seed` | `int \| None` | Random seed |
| `width` | `int \| None` | Image width in pixels |
| `height` | `int \| None` | Image height in pixels |
| `model_hash` | `str \| None` | Truncated MD5 model hash |
| `model` | `str \| None` | Model filename |
| `batch_size` | `int \| None` | Batch size used |
| `batch_pos` | `int \| None` | Batch position |
| `aesthetic_score` | `float \| None` | Aesthetic scoring value |
| `hyper_network` | `str \| None` | Hypernetwork name |
| `hyper_network_strength` | `float \| None` | Hypernetwork strength |
| `clip_skip` | `int \| None` | CLIP skip layers |
| `ensd` | `int \| None` | Entropy seed (for reproducibility) |
| `prompt_strength` | `float \| None` | Prompt strength |
| `parameters` | `str \| None` | Raw parameters string (ComfyUI workflow JSON) |
| `file_size` | `int \| None` | File size in bytes |
| `no_metadata` | `bool` | True if file has no metadata |
