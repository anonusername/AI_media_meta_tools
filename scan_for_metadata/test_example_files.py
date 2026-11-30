"""
Regression test: verify the canonical example images in ../"Example Files" are
detected and their metadata parses into structured fields with no mojibake.

Covers the three supported storage formats:
  * A1111/Civitai parameter string in JPEG EXIF UserComment (UTF-16LE)
  * NovelAI ComfyUI "generation_data" chunk (PNG)
  * NovelAI ComfyUI "generation_data" + workflow (PNG)

Run: python scan_for_metadata/test_example_files.py
"""
import os
import re
import sys

sys.path.append(os.path.join(os.path.dirname(__file__)))
from diffusion_scanner import ImageGenerationMetadata

EXAMPLES_DIR = os.path.join(os.path.dirname(__file__), '..', 'Example Files')

# Characters that indicate leftover UTF-16 byte-swap mojibake.
MOJIBAKE_RE = re.compile(r'[\u2000-\u206f\u3000-\u303f\u3100-\u31ff\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af\u0e00-\u0e7f]')

EXPECTED = {
    "normal_prompt_jpg_(AI) OnlyFurs 3 - Merged Chapter - 928.jpg": {
        "format": "A1111",
        "prompt_fragment": "Fluttershy (mlp)",
        "negative_fragment": "fcNeg-neg",
        "steps": 46,
        "sampler": "DPM++ 2M Karras",
        "cfg_scale": 10,
        "seed": 498560115,
        "width": 832,
        "height": 1216,
    },
    "normal_prompt_png_3d hot girls - Merged Chapter - 61.png": {
        "format": "NovelAI",
        "prompt_fragment": "17-year-old schoolgirl",
        "negative_fragment": "EasyNegative",
        "steps": 20,
        "sampler": "Euler a",
        "seed": 842349505,
        "model": "NoP_SDXL",
        "loras": 3,
    },
    "comfyui_(AI) BestQ, Anonymous 26 - Merged Chapter - 730.png": {
        "format": "NovelAI",
        "prompt_fragment": "Assisted doggystyle",
        "negative_fragment": "fcNeg",
        "steps": 25,
        "cfg_scale": 4,
        "seed": 2710696894,
        "loras": 3,
    },
}


def check(name, params, expected):
    errors = []

    def expect_field(label, actual, wanted):
        if actual != wanted:
            errors.append(f"{label}: expected {wanted!r}, got {actual!r}")

    expect_field("detected", ImageGenerationMetadata.contains_image_generation_metadata(os.path.join(EXAMPLES_DIR, name)), True)
    expect_field("format", params.format, expected["format"])
    if expected.get("prompt_fragment"):
        if not (params.prompt and expected["prompt_fragment"] in params.prompt):
            errors.append(f"prompt missing {expected['prompt_fragment']!r}: {str(params.prompt)[:80]!r}")
    if expected.get("negative_fragment"):
        if not (params.negative_prompt and expected["negative_fragment"] in params.negative_prompt):
            errors.append(f"negative_prompt missing {expected['negative_fragment']!r}: {str(params.negative_prompt)[:80]!r}")
    for field in ("steps", "sampler", "cfg_scale", "seed", "width", "height", "model"):
        if field in expected:
            expect_field(field, getattr(params, field), expected[field])
    if "loras" in expected:
        got = len(params.loras) if params.loras else 0
        expect_field("loras count", got, expected["loras"])

    # Mojibake check: no byte-swap CJK artifacts in the extracted text.
    for field in ("prompt", "negative_prompt"):
        value = getattr(params, field)
        if value and MOJIBAKE_RE.search(value):
            errors.append(f"{field} contains mojibake: {value[:80]!r}")

    return errors


def test_examples():
    print("=" * 70)
    print("EXAMPLE FILES REGRESSION TEST")
    print("=" * 70)

    if not os.path.exists(EXAMPLES_DIR):
        print(f"ERROR: directory not found: {EXAMPLES_DIR}")
        return False

    all_errors = {}
    for name, expected in EXPECTED.items():
        path = os.path.join(EXAMPLES_DIR, name)
        print(f"\n--- {name} ---")
        if not os.path.exists(path):
            print("  MISSING FILE")
            all_errors[name] = ["file missing"]
            continue
        params = ImageGenerationMetadata.read_metadata(path)
        print(f"  format={params.format} prompt={str(params.prompt)[:60]!r}...")
        print(f"  negative={str(params.negative_prompt)[:60]!r}...")
        print(f"  steps={params.steps} sampler={params.sampler} cfg={params.cfg_scale} "
              f"seed={params.seed} size={params.width}x{params.height} "
              f"model={params.model} hash={str(params.model_hash)[:12] if params.model_hash else None}")
        if params.loras:
            print(f"  loras={[l.get('name') for l in params.loras]}")
        errors = check(name, params, expected)
        if errors:
            all_errors[name] = errors
            for e in errors:
                print(f"  [FAIL] {e}")
        else:
            print("  [PASS] all expected fields")

    print("\n" + "=" * 70)
    if all_errors:
        print(f"FAILED: {len(all_errors)} file(s) with unexpected metadata")
        return False
    print(f"PASSED: {len(EXPECTED)} files, all formats detected, no mojibake")
    return True


if __name__ == '__main__':
    sys.exit(0 if test_examples() else 1)
