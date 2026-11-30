# Reference: UTF-16 Mojibake Repair

The algorithm, why it's shaped the way it is, and the special-character stress-test results
(2026-11-29, incl. a 21,222-field corpus sweep).

## The corruption

A UTF-16LE payload decoded with the **wrong byte order** (or an EXIF charset marker read
mis-offset) turns Latin text into CJK/Hangul/Thai. Concretely, ASCII `A` = bytes `41 00` read
as UTF-16BE becomes U+4100 (唀, a CJK ideograph). This is what happened to the canonical
`testdata/samples/mojibake_utf16_png.png` prompt.

## The repair (`TextNormalizer.fix_utf16_mojibake`)

```
candidate = text.encode("utf-16-le", "surrogatepass").decode("utf-16-be")
```

i.e. **encode as UTF-16LE (cp1200), decode as UTF-16BE (cp1201)** — swaps the two bytes of
every codepoint, which inverts the corruption. The reverse direction
(encode BE → decode LE) is also tried.

### The gates (why genuine text is never touched)

1. **Pre-gate**: require **≥3 suspicious characters** in the input. Suspicious = matches
   `[\u2000-\u206f\u3000-\u303f\u3100-\u31ff\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af\u0e00-\u0e7f]`
   (CJK, Hangul, Thai, CJK punctuation, and the general-punctuation block where swapped ASCII
   byte pairs land). A Western prompt with a few special characters has 0 suspicious chars → untouched.
2. **Accept the candidate only if BOTH**:
   - `latin_score(candidate) > latin_score(original)` where
     `latin_score = count of chars with 32≤ord≤126 or 160≤ord≤255`
   - `suspicious_count(candidate) < suspicious_count(original)`

Genuine CJK prompts pass untouched: swapping CJK U+4E00–U+9FFF yields U+004E–U+FF9F codepoints
whose Latin-1-range members can't raise the Latin score enough to clear the strict `>`.

### `surrogatepass` (the edge case found in the stress test)

A wrong-endian decode leaves **lone surrogates** in the text when a character's swapped
byte-pair falls in U+D800–U+DFFF — e.g. `ß` U+00DF → U+DF00, `Ø` U+00D8 → U+D800,
emoji 👍 → U+D83D U+DE4D. Python's strict `utf-16-le` codec **refuses to encode** lone
surrogates, so without `surrogatepass` the *whole repair aborts* for any prompt containing
such a character (caught by the except, so no crash — but no repair either). With
`surrogatepass` their swapped bytes decode to the correct original character.
**Java port note**: `String.getBytes(UTF_16LE)` tolerates lone surrogates natively, so the
Java side gets this for free; keep the try/catch around decode for the double-surrogate case.

### Surrounding normalization (`TextNormalizer.normalize`)

`strip` → drop BOMs (`\ufeff`, `\ufffe`) → if NULs present: delete `\x00` (recovers ASCII
from a UTF-16 payload decoded as a single-byte codec) and strip a leaked `UNICODE`/`ASCII`
marker-word prefix → `fix_utf16_mojibake`.

## Stress-test results (2026-11-29)

Script: `C:\Users\lucan\AppData\Local\Temp\opencode\mojibake_stress.py` (re-runnable).

**A) Genuine prompts with special chars must come out UNCHANGED — 9/9 PASS**

| Case | Content | Result |
|---|---|---|
| plain | ordinary prompt | unchanged |
| ascii_specials | `~ ! @ # $ % ^ & * ( ) [ ] { } \| \ = - _ < > ; : ' " , . / ?` | unchanged |
| latin1_specials | `é ï ü ß ñ ø € © ™ ®` | unchanged |
| general_punctuation | `— … ' ' " " –` (U+2014/2026/2018/201C/201D/2013) | unchanged |
| en_spaces_only | five U+2000 en-spaces | unchanged |
| emoji | 👍 🌈 + `~` | unchanged |
| cjk_genuine | genuine CJK + Latin mix | unchanged |
| mixed_corrupt_prone | specials + punctuation + emoji + CJK together | unchanged |
| surrogate_inducing | `ß Ø` ×3 + specials | unchanged |

→ **The tilde/special-character worry is empirically cleared**: no genuine prompt is modified.

**B) The same prompts byte-swap-corrupted must be fully REPAIRED — 9/9 PASS**
(after the `surrogatepass` fix; before it, the two surrogate-inducing cases failed safely).

**C) Edge cases** — no crash on lone surrogates; fix is idempotent (fix(fix(x)) == fix(x)).

**D) Corpus sweep** — re-ran the fix on **every** parsed prompt/negative in the 14,923-image
corpus (21,222 fields): **0 changed** → zero false positives on real data.

## Canonical example

`testdata/samples/mojibake_utf16_png.png` (ex `normal_prompt_png_3d hot girls - Merged Chapter - 61.png`):
NovelAI `generation_data`, seed 842349505, repaired prompt starts
`The 17-year-old schoolgirl pictured has a sophisticated and `. Covered by the oracle manifest
and by a direct round-trip check in `test_samples.py`.
