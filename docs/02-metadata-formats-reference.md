# Metadata Formats Reference

This document describes the image metadata formats supported by this tool for Image Generation Metadata (IGMD) extraction.

## Supported Formats

| Format | Detected as | Where it is stored | Extraction Method |
|--------|------|-----------|-------------------|
| A1111 / Civitai (SD WebUI) | `A1111` | PNG `parameters`/`prompt` chunks; JPEG/WebP EXIF UserComment | `A1111Parser` on the "Key: Value" parameter string (≥2 markers) |
| NovelAI (ComfyUI plugin) | `NovelAI` | PNG `generation_data` chunk | `ComfyUIParser.parse_novelai_generation_data` (JSON, trailing-NUL tolerant) |
| NovelAI (bare PNG) | `NovelAI` | prompt in `description`, JSON in `comment`, `software=NovelAI` | `NovelAIParser.parse_api_json` (negative prompt in `uc`) |
| ComfyUI (API workflow) | `ComfyUI` | PNG `prompt` chunk — or JPEG EXIF UserComment for AIR "resource-stack" exports | `ComfyUIParser.parse_api_workflow` (node graph walk; `extraMetadata` fallback) |
| ComfyUI (legacy workflow) | `ComfyUI` | PNG `workflow` chunk (`{nodes, links, ...}` lightgraph) | `ComfyUIParser.parse_legacy_workflow` (positive/negative via KSampler input links) |
| SwarmUI | `SwarmUI` | PNG `parameters` chunk (`sui_image_params`) — also seen in EXIF UserComment | `SwarmUIParser.parse` |
| InvokeAI | `InvokeAI` | PNG chunk (JSON with `version` + `prompt`) | Detected; raw JSON kept in `parameters` |
| Fooocus | `A1111` (fallback) | PNG `parameters` chunk (A1111-style string with Fooocus extras) | Parsed by `A1111Parser` |

Detection order (`MetadataFormatDetector.detect`): NovelAI `generation_data` JSON → SwarmUI JSON → NovelAI API JSON (`uc` + `scale`) → ComfyUI API workflow (values with `class_type`) → ComfyUI legacy workflow (`nodes` list + `last_node_id`) → A1111 markers (≥2) → InvokeAI JSON → NovelAI bare PNG (`software=NovelAI` or `title="AI generated image"`).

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

NovelAI images appear in two storage variants, both detected as `NovelAI`.

### Variant 1: ComfyUI plugin `generation_data` chunk

Written by NovelAI's ComfyUI plugin. The PNG `generation_data` chunk is a JSON document (usually with **one trailing NUL byte** — the parser tolerates trailing garbage) whose numeric fields may be JSON strings.

```json
{"prompt": "masterpiece, best quality, ...", "negativePrompt": "EasyNegative, ...",
 "steps": "20", "cfgScale": "2.0", "seed": "842349505", "width": "768", "height": "1152",
 "samplerName": "Euler a", "baseModel": {"modelFileName": "NoP_SDXL", "hash": "ED78806D97BA"},
 "models": [{"type": "LORA", "label": "...", "modelFileName": "...", "weight": 0.8}]}
```

Extracted: prompt, negative prompt, steps, CFG, seed, size, sampler, base model + hash, LoRAs (with label/weight/hash).

### Variant 2: bare NovelAI PNG

Prompt in the `description` chunk, generation JSON in the `comment` chunk, `software=NovelAI`, `title="AI generated image"`. Two JSON shapes are seen:

```json
// PromptGenerateRequest (full)
{"prompt": "...", "uc": "nsfw, worst quality, ...", "scale": 6.2, "uncond_scale": 2.0,
 "seed": 2918910449, "steps": 28, "sampler": "k_euler_ancestral", "width": 1216, "height": 832}

// compact
{"steps": 26, "sampler": "k_euler_ancestral", "seed": 2032882139, "scale": 11.0, ...}
```

The **negative prompt is stored in `uc`** (unconditional). When the JSON lacks a `prompt` field, the `description` chunk is used. `strength` maps to `prompt_strength`.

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

## ComfyUI Formats

ComfyUI-based metadata appears in three shapes, all detected as `ComfyUI`.

### 1. API-format workflow (PNG `prompt` chunk)

The node-id → node dict:

```json
{
  "10100": {"class_type": "CheckpointLoaderSimple", "inputs": {"ckpt_name": "model.safetensors"}},
  "10200": {"class_type": "CLIPTextEncode", "inputs": {"text": "prompt text"},
            "_meta": {"title": "Positive"}},
  "10800": {"class_type": "KSampler", "inputs": {"seed": 12345, "steps": 20, "cfg": 7.0, "sampler_name": "dpmpp_2m"}}
}
```

Node walk: `CLIPTextEncode` (any subclass, e.g. `smZ CLIPTextEncode`) → positive/negative via `_meta.title` when present, otherwise first text node = positive, second = negative; `KSampler`/`KSampler_A1111` → seed/steps/cfg/sampler; `CheckpointLoaderSimple`/`ECHOCheckpointLoaderSimple` → model; `LoraLoader`/`LoraLoaderModelOnly` → LoRAs; `LoraTagLoader` → `<lora:name:weight>` tags.

### 2. Legacy lightgraph workflow (PNG `workflow` chunk)

`{"last_node_id", "last_link_id", "nodes": [{"id", "type", "widgets_values", "inputs", "outputs"}], "links": [[link_id, from_node, from_slot, to_node, to_slot, type], ...]}`.

Prompt assignment **cannot** rely on node array order: the parser resolves the KSampler's `positive`/`negative` input slots through the `links` array to their source `CLIPTextEncode` node, then reads `widgets_values[0]`. KSampler widgets: `[seed, control_after_generate, steps, cfg, sampler, scheduler, denoise]`; KSamplerAdvanced: `[seed, control_after_generate, steps, add_noise, cfg, sampler, scheduler, ...]`.

### 3. AIR "resource-stack" (JPEG EXIF UserComment)

Exported by *Assists in Research* (AIR). A full API-format graph in the EXIF UserComment, including `resource-stack` checkpoint/LoRA nodes, an upscale pipeline, KSampler, and `smZ CLIPTextEncode` nodes with `_meta.title` "Positive"/"Negative". The prompt and parameters are **also** duplicated in a double-encoded `extraMetadata` JSON string (used as fallback for any field the node graph does not provide).

Observed quirks, both handled:
- The UserComment payload is often **truncated**: the final `}` is lost and a stray replacement character remains. `_try_json` retries with up to 32 trailing characters stripped and an appended closer.
- `extraMetadata` is a JSON *string* containing the inner document — decoded once by the outer parse, parsed again for `prompt`/`negativePrompt`/`steps`/`cfgScale`/`sampler`/`seed`.

## SwarmUI Format

SwarmUI writes the PNG `parameters` chunk (and has been observed in EXIF UserComment) as:

```json
{"sui_image_params": {
  "prompt": "...", "negativeprompt": "...", "model": "OfficialStableDiffusion/ponyRealism_v21MainVAE",
  "seed": 2123747270, "steps": 45, "cfgscale": 5.0, "sampler": "dpmpp_3m_sde",
  "width": 832, "height": 1216, "clipstopatlayer": 2, "date": "2024-09-12",
  "loras": ["LoRA One", "LoRA Two"], "loraweights": [0.5, 1.0]}}
```

Extracted: prompt, negative prompt, model, seed, steps, CFG, sampler, size, clip stop (`clip_skip`), created date, LoRAs with per-LoRA weights. A bare `sui_image_params` dict (without the wrapper key) is also accepted.

## Supported File Types

| Type | Extension | IGMD Method | Notes |
|------|-----------|-------------|-------|
| PNG | `.png` | PNG text chunks | Full — `parameters`, `prompt`, `workflow`, `generation_data`, `description`, `comment`, plus `software`/`title`/`author` as detection context |
| JPEG | `.jpg`, `.jpeg` | EXIF UserComment | Full — A1111 strings, ComfyUI API/legacy JSON, SwarmUI JSON, plain text |
| WebP | `.webp` | EXIF UserComment | Same path as JPEG (PIL EXIF on WebP) |
| CBZ | `.cbz` | Worker process + in-memory parse | One process per archive; members parsed via `read_metadata_bytes` (no temp file) |
| CBR | `.cbr` | Worker process + in-memory parse | Same as CBZ via `rarfile` |

EXIF UserComment decoding honours the charset markers (`UNICODE\x00\x00` / `UNICODE\x00` → UTF-16LE, `ASCII\x00` → ASCII, UTF-16 BOMs) with UTF-8/UTF-16LE fallback.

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
| `format` | `str \| None` | Detected format (MetaFormat value, e.g. `A1111`, `NovelAI`, `ComfyUI`, `SwarmUI`) |
| `prompt` | `str \| None` | Positive generation prompt |
| `negative_prompt` | `str \| None` | Negative generation prompt |
| `steps` | `int \| None` | Number of diffusion steps |
| `sampler` | `str \| None` | Sampler algorithm name |
| `cfg_scale` | `float \| None` | CFG guidance scale |
| `seed` | `int \| None` | Random seed |
| `width` / `height` | `int \| None` | Image dimensions in pixels |
| `model_hash` | `str \| None` | Model hash (A1111 `Model hash:` / NovelAI base model hash) |
| `model` | `str \| None` | Model/checkpoint name |
| `batch_size` / `batch_pos` | `int \| None` | Batch size / position |
| `aesthetic_score` | `float \| None` | Aesthetic scoring value |
| `hyper_network` / `hyper_network_strength` | `str` / `float \| None` | Hypernetwork name and strength |
| `clip_skip` | `int \| None` | CLIP skip layers (also SwarmUI `clipstopatlayer`) |
| `ensd` | `int \| None` | Ensd |
| `prompt_strength` | `float \| None` | Prompt strength (NovelAI `strength`) |
| `created_date` | `str \| None` | Created date (A1111 `Created Date:`, SwarmUI `date`) |
| `loras` | `list[dict] \| None` | `{"label", "name", "weight", "base_model", "hash"}` entries |
| `civitai_resources` | `list \| None` | Raw `Civitai resources:` JSON array |
| `parameters` | `str \| None` | Raw metadata text (A1111 string or JSON) |
| `file_size` | `int \| None` | File size in bytes |
| `no_metadata` | `bool` | Reserved flag (default `False`) |
| `has_metadata` | `bool` (property) | True when any metadata field above is populated — the CLI's detection predicate |
