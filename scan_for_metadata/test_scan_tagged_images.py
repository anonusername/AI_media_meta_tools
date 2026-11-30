"""
Test script: Scan Test_Tagged_Images and verify all images with prompts are found.

This reads SexyTagsExif.txt to know which images SHOULD have metadata,
then runs the scanner and checks that every tagged image is detected.
"""

import os
import re
import sys

sys.path.append(os.path.join(os.path.dirname(__file__)))
from diffusion_scanner import ImageGenerationMetadata

TAGGED_DIR = os.path.join(os.path.dirname(__file__), '..', 'Test_Tagged_Images')
EXIF_TXT = os.path.join(TAGGED_DIR, 'SexyTagsExif.txt')


def parse_sexy_tags_exif(path):
    """
    Parse SexyTagsExif.txt to extract the known metadata for each image.
    The file has lines like:
        Prompt                          : {...}
        User Comment                    : <tags>Steps: 30, Sampler: Euler, CFG scale: 5, Seed: 1029715497...
    """
    with open(path, 'r', encoding='utf-8') as f:
        content = f.read()

    # Split on blank lines to get blocks per image
    blocks = re.split(r'\n\s*\n', content)
    results = {}
    for block in blocks:
        if not block.strip():
            continue
        prompt_match = re.search(r'^Prompt\s+:\s*(.+)', block, re.MULTILINE)
        comment_match = re.search(r'^User Comment\s+:\s*(.+)', block, re.MULTILINE)
        if prompt_match or comment_match:
            results[block.strip()[:50]] = {
                'prompt': prompt_match.group(1).strip() if prompt_match else None,
                'comment': comment_match.group(1).strip() if comment_match else None,
            }
    return results


def test_scan():
    print("=" * 70)
    print("SCANNING Test_Tagged_Images for IGMD")
    print("=" * 70)

    if not os.path.exists(TAGGED_DIR):
        print(f"ERROR: Directory not found: {TAGGED_DIR}")
        return False

    files = []
    for f in os.listdir(TAGGED_DIR):
        fp = os.path.join(TAGGED_DIR, f)
        if os.path.isfile(fp) and f.lower().endswith(('.png', '.jpg', '.jpeg', '.webp')):
            files.append(fp)

    if not files:
        print("No image files found in Test_Tagged_Images")
        return False

    print(f"\nFound {len(files)} image files to scan\n")

    found_metadata = []
    missing_metadata = []

    for fp in sorted(files):
        has_meta = ImageGenerationMetadata.contains_image_generation_metadata(fp)
        if has_meta:
            found_metadata.append(fp)
            try:
                print(f"  [FOUND] {os.path.basename(fp)}")
            except (UnicodeEncodeError, UnicodeDecodeError):
                print(f"  [FOUND] {os.path.basename(fp).encode('utf-8')}")
        else:
            missing_metadata.append(fp)
            try:
                print(f"  [MISS]  {os.path.basename(fp)}")
            except (UnicodeEncodeError, UnicodeDecodeError):
                print(f"  [MISS]  {os.path.basename(fp).encode('utf-8')}")

    print(f"\n{'=' * 70}")
    print(f"RESULTS: {len(found_metadata)} found with metadata, {len(missing_metadata)} missing")
    print(f"{'=' * 70}")

    if missing_metadata:
        print(f"\n{len(missing_metadata)} images did NOT have IGMD detected:")
        for fp in missing_metadata:
            print(f"  - {os.path.basename(fp)}")
    else:
        print("\nALL images have IGMD!")

    return len(missing_metadata) == 0


if __name__ == '__main__':
    success = test_scan()
    sys.exit(0 if success else 1)
