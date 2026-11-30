# Reference: IGMD Metadata Format Quirks

The non-obvious behaviors of each metadata format, discovered from the 14,923-image corpus (C: + G: drives).
If a parser "shouldn't" do something but does — check here first; most quirks are faithful to what the real files contain.
Source of truth for the live samples: `testdata/samples/` + `testdata/expected/samples.json`.

## Detection order (`MetadataFormatDetector.detect`)

Per-chunk JSON first, in this priority:

1. NovelAI `generation_data` keys (`negativePrompt`/`samplerName` + `steps`/`seed`)
2. SwarmUI (`sui_image_params` key)
3. NovelAI API JSON (`uc` + `scale`/`uncond_scale`)
4. ComfyUI API workflow (any top-level value is a dict with `class_type`)
5. ComfyUI legacy workflow (`nodes` list + `last_node_id`/`last_link_id`)

Then: A1111 markers (≥2 distinct) on `parameters`/`prompt`/`workflow`/`description` → InvokeAI JSON (`version` + `prompt`) → NovelAI bare PNG (`software`=`NovelAI` or `title`=`AI generated image`) → Unknown.

**A1111 detection = ≥2 DISTINCT marker names** (not occurrences) among: `Negative prompt`, `Steps:`, `Sampler:`, `CFG scale:`, `Seed:`, `Size: WxH`, `Model hash:`, `Clip skip:`.

## NovelAI — two storage variants

| | ComfyUI plugin | bare PNG |
|---|---|---|
| Where | PNG `generation_data` chunk | prompt in `description`, JSON in `comment` |
| Marker | — | `software=NovelAI`, `title=AI generated image` |
| **Negative prompt** | `negativePrompt` | **in the `uc` field** (unconditional) |
| JSON quirks | **one trailing NUL byte** (parser tolerates trailing garbage); numeric fields may be **JSON strings** (`"steps": "20"`) — `as_int`/`as_float` must accept strings | two shapes: full `PromptGenerateRequest` (has `prompt`) and **compact (no `prompt` → use the `description` chunk)**; `strength` → `prompt_strength` |

LoRAs: `models[]` entries with `type=LORA` carry `label`/`modelFileName`/`weight`/`hash`. Base model: `baseModel.modelFileName` + `hash`.

## ComfyUI — three shapes

### API workflow (PNG `prompt` chunk, or JPEG EXIF UserComment)
- `CLIPTextEncode` subclasses matched **by substring** (`smZ CLIPTextEncode`, `BNK_CLIPTextEncodeAdvanced` all match); skip text `ECHO_EMPTY`.
- Positive/negative: `_meta.title` `"Positive"`/`"Negative"` (case-insensitive) wins; else **first text node = positive, second = negative**.
- `KSampler`/`KSampler_A1111`: `seed`/`steps` must be **integral** (not float); `cfg` accepts int or float; `sampler_name`.
- Checkpoints: `CheckpointLoaderSimple`/`ECHOCheckpointLoaderSimple` → `ckpt_name`.
- LoRAs: `LoraLoader`/`LoraLoaderModelOnly` (`lora_name` + `strength_model`); `LoraTagLoader` via `<lora:name:weight>` regex.

### Legacy lightgraph (PNG `workflow` chunk)
- **Positive/negative CANNOT be taken from node array order — it is backwards in real files.** Resolve: KSampler/KSamplerAdvanced `inputs[]` slots named `positive`/`negative` → `slot.link` → `links[]` entry `[link_id, from_node, from_slot, to_node, to_slot]` → `by_id[from_node]` (must be `CLIPTextEncode`) → text is `widgets_values[0]`.
- Widget indices — KSampler `[0]=seed [2]=steps [3]=cfg [4]=sampler`; KSamplerAdvanced `[0]=seed [2]=steps [4]=cfg [5]=sampler`.
- **Seeds can be 64-bit** (saw `549734235935568`) → `long` in Java, not `int`.
- Corpus reality: every legacy file also carries an API `prompt` chunk, and the API parse runs first — the legacy path is a fallback (unit-tested directly against `comfyui_legacy_png.png`).

### AIR "resource-stack" (JPEG EXIF UserComment, exported by Assists in Research)
Two quirks, both handled:
1. **Truncated tail**: the UserComment often loses its final `}` and keeps a stray U+FFFD. Salvage: strip up to **32 trailing chars** and retry parsing with appended closers `""`, `"}"`, `"]"` (raw-decode style).
2. **Double-encoded `extraMetadata`**: a top-level **string value that is itself JSON**, carrying `prompt`/`negativePrompt`/`steps`/`cfgScale`/`sampler`/`seed`. Used **only for fields the node graph did not provide** (node graph wins).

## A1111 / Civitai parameter strings

- Key order matters: `Model hash:` must match before `Model:` (regex alternation is longest/most-specific first).
- Model hash fallback: `Model: name [hash]` — the bracketed hex is used when no `Model hash:` line exists.
- `haystack = prompt + " " + tail` — when there's no negative prompt this **doubles the text** (prompt + " " + same text). Port as-is; `re.search` first-match semantics make it harmless.
- **`created_date` regex `\S+` swallows the trailing comma** — real values end `...Z,`. The oracle manifest preserves it; don't "fix" it.
- Negative prompt: everything between `Negative prompt:` and the next structured `Key:` pair.

## EXIF UserComment decoding (`TextNormalizer.decode_user_comment`)

Charset markers: `UNICODE\0\0` (9-byte) and `UNICODE\0` (8-byte) → UTF-16LE; `ASCII\0` (8-byte) → ASCII; BOM `FF FE` → UTF-16LE, `FE FF` → UTF-16BE; fallback UTF-8 then UTF-16LE (replace).
IFD search order: **Exif sub-IFD → IFD1 → IFD0**, tag `0x9286`. The value may come back as bytes *or* str (PIL) — handle both.

## Others

- **InvokeAI**: detection-only — JSON dict with `version` AND `prompt` in a chunk. No dedicated parser; raw JSON kept in `parameters`, `format=InvokeAI`. (No InvokeAI files in the corpus — sample is synthetic.)
- **SwarmUI**: `sui_image_params` wrapper (or bare dict) — `prompt`/`negativeprompt`/`model`/`seed`/`steps`/`cfgscale`/`sampler`/`width`/`height`/`clipstopatlayer`/`date`/`loras[]` + `loraweights[]`.
- **Model hash convention** (`HashFunctions`): MD5 of **64 KB read at offset 0x100000 (1 MB in)**, first 8 hex chars. SHA256 = full file.
- **Detection predicate** `has_metadata` is permissive: any of prompt, negative_prompt, sampler, seed, cfg_scale, model, model_hash, steps, width, height, parameters, loras.
- **PNG text chunk keys are lowercased by PIL** in `im.info`; the Java port must lowercase tEXt/iTXt chunk keys too. tEXt/zTXt decode as **ISO-8859-1** (Latin-1, byte-preserving, per PNG spec); iTXt as UTF-8.
- Plain-text Unknown: non-A1111 UserComment text is kept as `prompt` with `format=Unknown` (37 corpus files — e.g. `Postprocess upscale by: 3, ...`).
