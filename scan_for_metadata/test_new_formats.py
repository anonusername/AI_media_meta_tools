"""
Regression test: one sample of every non-A1111 metadata format must be
detected with the correct fields.

Formats covered:
  * ComfyUI API workflow in JPEG EXIF UserComment ("resource-stack" exported
    by Assists in Research — truncated JSON tail, prompt in node graph +
    double-encoded extraMetadata)
  * ComfyUI API workflow in the PNG "prompt" chunk
  * NovelAI "generation_data" PNG chunk (UTF-16 mojibake repair)
  * NovelAI bare PNG (prompt in "description", JSON in "comment")
  * SwarmUI "sui_image_params" PNG chunk
  * ComfyUI legacy (lightgraph) workflow parser, exercised directly

Files that are missing (e.g. the G-drive collection on another machine) are
skipped, not failed. Run:
    python scan_for_metadata/test_new_formats.py
"""
import os
import sys

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "scan_for_metadata"))
from diffusion_scanner import ImageGenerationMetadata, ComfyUIParser

G_DRIVE = r"G:\TachiModTestData\__test_data_from_user\AI-related"

CASES = [
    # (path, expected checks)
    (os.path.join(REPO, r"Test_CBZs\download\(AI) OnlyFurs 1\(AI) OnlyFurs 1 - Merged Chapter - 443.jpg"),
     {"format": "ComfyUI", "prompt_fragment": "wolf girl", "negative_fragment": "bad anatomy",
      "model_fragment": "urn:air:sdxl:checkpoint",
      "seed": 658134502, "steps": 38, "cfg_scale": 4.5, "sampler": "euler_ancestral"}),
    (os.path.join(REPO, "Test_Tagged_Images", "Ai Generated ComfyUI \U0001F44D - Merged Chapter - 73.png"),
     {"format": "ComfyUI", "seed": 1099153052618494, "steps": 20, "cfg_scale": 8.0,
      "sampler": "dpmpp_2m"}),
    (os.path.join(REPO, r"Test_CBZs\download\Ai gen furries Version 3\Ai gen furries Version 3 - Merged Chapter - 31.png"),
     {"format": "NovelAI", "prompt_fragment": "masterpiece, best quality", "seed": 2032882139,
      "steps": 26, "cfg_scale": 11.0, "sampler": "k_euler_ancestral",
      "negative_fragment": "nsfw"}),
    (os.path.join(G_DRIVE, r"_AIRef-FurryBits\My Little Pony AI - Merged Chapter - 11.png"),
     {"format": "NovelAI", "prompt_fragment": "my little pony, sex", "seed": 2918910449,
      "steps": 28, "cfg_scale": 6.2, "width": 1216, "height": 832,
      "negative_fragment": "worst quality"}),
    (os.path.join(G_DRIVE, r"_AIRef-Best-Render\hentai 3d AI art - Merged Chapter - 27.png"),
     {"format": "SwarmUI", "model": "OfficialStableDiffusion/ponyRealism_v21MainVAE",
      "seed": 2123747270, "steps": 45, "cfg_scale": 5.0, "created_date": "2024-09-12",
      "loras": 6, "negative_fragment": "worst quality"}),
    (os.path.join(G_DRIVE, r"_AIRef-Best-Render\JJK _ Jujutsu Kaisen (Ongoing) - Merged Chapter - 1.png"),
     {"format": "NovelAI", "seed": 1658167119, "steps": 25, "cfg_scale": 6.0,
      "sampler": "Euler a", "negative_fragment": "monochrome"}),
]

fails = 0
skipped = 0
for path, expected in CASES:
    print("=" * 90)
    print(os.path.basename(path))
    if not os.path.exists(path):
        print("  [SKIP] file not found")
        skipped += 1
        continue
    p = ImageGenerationMetadata.read_metadata(path)
    print(f"  format={p.format}")
    print(f"  prompt={str(p.prompt)[:80]!r}")
    print(f"  negative={str(p.negative_prompt)[:60]!r}")
    print(f"  seed={p.seed} steps={p.steps} cfg={p.cfg_scale} sampler={p.sampler} "
          f"size={p.width}x{p.height} model={str(p.model)[:60]}")
    if p.loras:
        print(f"  loras={[(l.get('name'), l.get('weight')) for l in p.loras]}")
    ok = True
    def expect(label, actual, wanted):
        global ok
        if actual != wanted:
            ok = False
            print(f"  [FAIL] {label}: expected {wanted!r}, got {actual!r}")
    expect("format", p.format, expected["format"])
    if "prompt_fragment" in expected:
        if not (p.prompt and expected["prompt_fragment"] in p.prompt):
            ok = False
            print(f"  [FAIL] prompt missing {expected['prompt_fragment']!r}")
    if "negative_fragment" in expected:
        if not (p.negative_prompt and expected["negative_fragment"] in p.negative_prompt):
            ok = False
            print(f"  [FAIL] negative missing {expected['negative_fragment']!r}")
    if "model_fragment" in expected:
        if not (p.model and expected["model_fragment"] in p.model):
            ok = False
            print(f"  [FAIL] model missing {expected['model_fragment']!r}")
    for f in ("seed", "steps", "cfg_scale", "sampler", "width", "height", "created_date"):
        if f in expected:
            expect(f, getattr(p, f), expected[f])
    if "loras" in expected:
        expect("loras count", len(p.loras) if p.loras else 0, expected["loras"])
    if not ImageGenerationMetadata.contains_image_generation_metadata(path):
        ok = False
        print("  [FAIL] contains_image_generation_metadata returned False")
    if ok:
        print("  [PASS]")
    else:
        fails += 1

# Legacy lightgraph workflow: unit-test the fallback parser directly, since
# every corpus file that stores it also stores an API "prompt" chunk.
print("=" * 90)
print("legacy workflow parser (direct call)")
legacy_src = os.path.join(G_DRIVE, r"_AIRef-Tagged-Images\Ai Generated - Merged Chapter - 135.png")
if not os.path.exists(legacy_src):
    legacy_src = os.path.join(REPO, "Test_Tagged_Images", "Ai Generated ComfyUI \U0001F44D - Merged Chapter - 73.png")
if not os.path.exists(legacy_src):
    print("  [SKIP] no legacy workflow sample available")
    skipped += 1
else:
    import json
    from PIL import Image
    img = Image.open(legacy_src)
    wf_raw = {k.lower(): v for k, v in (img.info or {}).items()}["workflow"]
    if isinstance(wf_raw, bytes):
        wf_raw = wf_raw.decode("utf-8", errors="replace")
    lp = ComfyUIParser.parse_legacy_workflow(wf_raw)
    print(f"  prompt={str(lp.prompt)[:80]!r}" if lp else "  None")
    print(f"  negative={str(lp.negative_prompt)[:60]!r}" if lp else "")
    print(f"  seed={lp.seed} steps={lp.steps} cfg={lp.cfg_scale} sampler={lp.sampler} model={lp.model}" if lp else "")
    ok = (lp is not None
          and lp.prompt and lp.negative_prompt
          and lp.seed is not None and lp.steps is not None)
    # Positive/negative must come from the KSampler link resolution, which
    # holds for both samples (their texts differ).
    if ok and lp.prompt == lp.negative_prompt:
        ok = False
    if not ok:
        fails += 1
        print("  [FAIL] legacy workflow parse")
    else:
        print("  [PASS]")

print("=" * 90)
if fails:
    print(f"FAILED: {fails} failed, {skipped} skipped")
    sys.exit(1)
print(f"ALL PASS ({skipped} skipped)")
