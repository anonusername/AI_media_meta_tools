# testdata/

Shared test corpus for the Python and Java implementations. Both test suites
read the **same** oracle, so the two implementations cannot drift apart.

## Committed (the CI-runnable oracle)

| Path | What |
|---|---|
| `samples/` | 15 real + 2 synthetic image samples: one per metadata format/variant, plus two must-NOT-detect negatives. Smallest file per variant picked from the corpus (10.9 MB total). |
| `expected/samples.json` | **Single source of truth**: per sample — format, `must_detect`, exact field values (seed/steps/cfg/sampler/model/...), prompt prefixes, provenance (`source`), `synthetic` flag. Python: `test_samples.py`. Java: JUnit suite. |
| `external_paths.json` | Paths to the external corpus sets (G: drive) — no hardcoded paths in test code. |

## Git-ignored (bulk regression + benchmark)

| Path | What |
|---|---|
| `cbz/` | The CBZ/CBR corpus (`download/` 7 archives; `local/` the live-check set incl. the CBR). The 30-CBZ benchmark set is hardlinked from here. |
| `tagged_images/` | The 92-image ground-truth set + `SexyTagsExif.txt` (known-stale miss: `Disney - Merged Chapter - 41.jpg` has no EXIF — also the committed negative sample). |

## Sample gallery layout

`a1111_jpeg.jpg` · `a1111_png.png` · `a1111_webp.webp`* · `novelai_generation_data.png` ·
`novelai_bare_full.png` · `novelai_bare_compact.png` · `comfyui_api_png.png` ·
`comfyui_legacy_png.png` (has **both** `workflow` and `prompt` chunks, like every
legacy file in the corpus) · `comfyui_resourcestack_jpeg.jpg` (truncated JSON tail +
double-encoded `extraMetadata`) · `swarmui_png.png` · `invokeai_png.png`* ·
`plaintext_jpeg.jpg` · `mojibake_utf16_png.png` (UTF-16 byte-swap repair) ·
`negative_no_exif.jpg` · `negative_plain_photo.jpg`

\* synthetic — see the `synthetic` flag in `expected/samples.json`.
