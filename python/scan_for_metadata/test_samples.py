"""
Oracle test: verify every sample in testdata/samples/ against the manifest
testdata/expected/samples.json.

This manifest is the single source of truth — the Java JUnit suite reads the
same file, so Python and Java are tested against identical expectations.

Covers:
  * must_detect / has_metadata for every sample (including the negatives)
  * format match
  * exact field values (seed, steps, cfg, sampler, model, sizes, ...)
  * prompt / negative prompt prefixes
  * loras counts
  * no leftover UTF-16 byte-swap mojibake in any extracted text
  * direct parser checks the pipeline hides (legacy link resolution,
    truncated-tail salvage, NovelAI bare-JSON fallback, mojibake round-trip)

Supersedes test_example_files.py and test_new_formats.py.

Run: python python/scan_for_metadata/test_samples.py
"""
import json
import os
import re
import sys

sys.path.append(os.path.join(os.path.dirname(__file__)))
import _test_paths  # noqa: E402
from diffusion_scanner import (  # noqa: E402
    ImageGenerationMetadata,
    ComfyUIParser,
    NovelAIParser,
    TextNormalizer,
)

# Leftover UTF-16 byte-swap artifacts (same ranges as TextNormalizer).
MOJIBAKE_RE = re.compile(
    r'[\u2000-\u206f\u3000-\u303f\u3100-\u31ff\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af\u0e00-\u0e7f]')

MANIFEST = json.load(open(_test_paths.EXPECTED, encoding="utf-8"))["samples"]


def check_sample(entry):
    """Returns a list of error strings (empty = pass)."""
    errors = []
    name = entry["file"]
    path = os.path.join(_test_paths.SAMPLES, name)
    if not os.path.exists(path):
        return [f"{name}: file missing from testdata/samples/"]

    fp = ImageGenerationMetadata.read_metadata(path)

    if fp.has_metadata != entry["must_detect"]:
        errors.append(f"{name}: has_metadata={fp.has_metadata}, manifest says {entry['must_detect']}")
    if entry.get("format") and fp.format != entry["format"]:
        errors.append(f"{name}: format={fp.format!r}, manifest says {entry['format']!r}")

    expect = entry.get("expect", {})
    for field in ("seed", "steps", "model", "model_hash", "sampler", "width",
                  "height", "clip_skip", "created_date"):
        if field in expect and getattr(fp, field) != expect[field]:
            errors.append(f"{name}: {field}={getattr(fp, field)!r}, manifest says {expect[field]!r}")
    for field in ("cfg_scale", "prompt_strength"):
        if field in expect:
            actual = getattr(fp, field)
            if actual is None or round(actual, 6) != round(expect[field], 6):
                errors.append(f"{name}: {field}={actual!r}, manifest says {expect[field]!r}")
    if "prompt_prefix" in expect and not (fp.prompt and fp.prompt.startswith(expect["prompt_prefix"])):
        errors.append(f"{name}: prompt {str(fp.prompt)[:60]!r} does not start with {expect['prompt_prefix'][:40]!r}")
    if "negative_prompt_prefix" in expect and not (
            fp.negative_prompt and fp.negative_prompt.startswith(expect["negative_prompt_prefix"])):
        errors.append(f"{name}: negative_prompt {str(fp.negative_prompt)[:60]!r} does not start with {expect['negative_prompt_prefix'][:40]!r}")
    if "loras" in expect:
        got = len(fp.loras) if fp.loras else 0
        if got != expect["loras"]:
            errors.append(f"{name}: loras count={got}, manifest says {expect['loras']}")

    for field in ("prompt", "negative_prompt"):
        value = getattr(fp, field)
        if value and MOJIBAKE_RE.search(value):
            errors.append(f"{name}: {field} contains mojibake: {value[:80]!r}")
    return errors


def check_direct_parsers():
    """Unit checks for parser behaviors the pipeline parse hides."""
    errors = []
    from PIL import Image

    def png_chunks(name):
        with Image.open(os.path.join(_test_paths.SAMPLES, name)) as im:
            return {k.lower(): v for k, v in im.info.items()}

    # 1) Legacy lightgraph: positive/negative resolved via KSampler input LINKS.
    chunks = png_chunks("comfyui_legacy_png.png")
    legacy = ComfyUIParser.parse_legacy_workflow(chunks.get("workflow", ""))
    if legacy is None:
        errors.append("legacy: parse_legacy_workflow returned None on comfyui_legacy_png.png")
    else:
        pipeline = ImageGenerationMetadata.read_metadata(os.path.join(_test_paths.SAMPLES, "comfyui_legacy_png.png"))
        if not legacy.prompt or not legacy.negative_prompt:
            errors.append(f"legacy: prompt/negative not resolved via links: {str(legacy.prompt)[:50]!r} / {str(legacy.negative_prompt)[:50]!r}")
        if legacy.prompt != pipeline.prompt:
            errors.append(f"legacy: prompt differs from pipeline parse (link resolution picked the wrong node?)")

    # 2) AIR resource-stack: EXIF UserComment with a TRUNCATED JSON tail.
    from PIL.ExifTags import IFD
    with Image.open(os.path.join(_test_paths.SAMPLES, "comfyui_resourcestack_jpeg.jpg")) as im:
        raw = None
        for ifd in (IFD.Exif, IFD.IFD1, 0):
            try:
                v = im.getexif().get_ifd(ifd).get(0x9286)
            except Exception:
                continue
            if isinstance(v, bytes):
                raw = v
                break
            if isinstance(v, str):
                raw = v.encode("utf-8")
                break
    if raw is None:
        errors.append("resourcestack: no EXIF UserComment found in sample")
    else:
        text = TextNormalizer.normalize(TextNormalizer.decode_user_comment(raw))
        salvaged = ComfyUIParser.parse_api_workflow(text)
        if salvaged is None or salvaged.seed != 658134502:
            errors.append(f"resourcestack: truncated-tail salvage failed (seed={getattr(salvaged, 'seed', None)})")

    # 3) NovelAI bare compact: comment JSON has no 'prompt' -> description fallback.
    chunks = png_chunks("novelai_bare_compact.png")
    bare = NovelAIParser.parse_api_json(chunks.get("comment", ""), prompt_fallback=chunks.get("description"))
    if bare is None or bare.prompt != chunks.get("description"):
        errors.append("novelai bare compact: description fallback not used")

    # 4) Mojibake round-trip: byte-swap corrupt, fix must restore exactly.
    original = "The 17-year-old schoolgirl ~ cute (tag:1.2) \u00e9\u00f1 \u597d"
    corrupted = original.encode("utf-16-le").decode("utf-16-be", "surrogatepass")
    if corrupted == original:
        errors.append("mojibake: test corruption was a no-op")
    elif TextNormalizer.fix_utf16_mojibake(corrupted) != original:
        errors.append("mojibake: fix_utf16_mojibake did not restore the corrupted text")
    return errors


def main():
    print("=" * 70)
    print(f"ORACLE TEST: {len(MANIFEST)} samples vs testdata/expected/samples.json")
    print("=" * 70)
    all_errors = []
    for entry in MANIFEST:
        errs = check_sample(entry)
        if errs:
            all_errors.extend(errs)
            for e in errs:
                print(f"  [FAIL] {e}")
        else:
            print(f"  [PASS] {entry['file']}  (format={entry.get('format')}, detect={entry['must_detect']})")

    print("-" * 70)
    print("Direct parser checks:")
    direct = check_direct_parsers()
    if direct:
        all_errors.extend(direct)
        for e in direct:
            print(f"  [FAIL] {e}")
    else:
        print("  [PASS] legacy links / truncated tail / bare-JSON fallback / mojibake round-trip")

    print("=" * 70)
    if all_errors:
        print(f"FAILED: {len(all_errors)} problem(s)")
        return 1
    print(f"PASSED: {len(MANIFEST)} samples + direct parser checks")
    return 0


if __name__ == "__main__":
    sys.exit(main())
