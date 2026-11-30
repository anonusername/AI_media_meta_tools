# Reference: Pillow Gotchas (IGMD-specific)

Bites actually hit while building the IGMD scanner — and the traps that will catch the Java port the same way.

## `im.info` text-chunk values are str OR bytes, case by case

Depends on the chunk kind (tEXt vs iTXt vs zTXt and Pillow version). Code that touches a chunk value must
handle both. Real crash example: `comment.replace(b"\x00", b"")` on a value that turned out to be `str`
(FavAI8 `2897.png`, 1,950-char NovelAI `comment` chunk). Rule: decode bytes first, or branch on type.

## `FileParameters.format` is a plain `str`, not a `MetaFormat` enum

`fp.format` holds `"A1111"` / `"NovelAI"` / ... / `None`. `fp.format.value` raises `AttributeError` and —
worse in a loop with `except: pass` — swallows the whole file silently. Cost one full corpus re-scan to find.

## `im.info["exif"]` holds the raw EXIF bytes of a JPEG

`im.save("out.webp", exif=im.info["exif"])` repacks the same EXIF (UserComment included) into a WebP.
That's how the synthetic `testdata/samples/a1111_webp.webp` oracle sample was made, and it parses as A1111
identically to the source JPEG.

## The emoji in a real filename

`testdata/tagged_images/Ai Generated ComfyUI 👍 - Merged Chapter - 23.png` — the 👍 is U+1F44D.
Earlier "file not found" bug: it was escaped as a literal in a raw string. Use the actual character or
`"\U0001F44D"`. Same applies to any tooling that globs the corpus.

## EXIF access pattern

`image.getexif().get_ifd(IFD.Exif)` → `get_ifd(IFD.IFD1)` → `get_ifd(0)`, tag `0x9286` (UserComment),
**in that order** (the resource-stack JPEGs carry it in the Exif sub-IFD; some writers put it in IFD1).
The value may be `bytes` or `str` (PIL) — `TextNormalizer.decode_user_comment` expects bytes, so encode
strs with `utf-8` first (that's what the Python code does).

## PNG chunk keys are lowercased

PIL stores tEXt/iTXt keys lowercased in `im.info` (`parameters`, `generation_data`, `software`, ...).
The Java port must lowercase chunk keys the same way before matching `PNG_METADATA_KEYS`.
Decoding: tEXt/zTXt → **ISO-8859-1** (Latin-1; byte-preserving and per PNG spec); iTXt → UTF-8.

## Two entry points, one parse core

`read_metadata(path)` and `read_metadata_bytes(data)` share `_parse_png_info(image, path)` /
`_parse_exif_info(image, path)`. Don't fork the logic — the Java port keeps the same split
(`readMetadata(Path)` / `readMetadata(byte[])` over one parser).

## Misc

- `PIL.Image.open(BytesIO(data))` for in-memory parsing — always inside a `with` (context manager closes the underlying buffer).
- `im.info` also carries non-metadata keys (`exif`, `dpi`, `icc_profile`) — filter to `PNG_METADATA_KEYS`, don't iterate blindly.
- The `has_metadata` property is the CLI's detection predicate — permissive by design (any populated field counts).
