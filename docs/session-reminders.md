# Session Reminders

**Read this file at the start of every session on this repo.** It is a dated log of
machine/environment facts and hard-won lessons that are not derivable from the code.
When you discover a new non-obvious fact, **append it here with a date** (and mirror
non-obvious ones into the shared MCP memory graph, per CLAUDE.md).

---

## 2026-12-01 — Machine & environment (Lucan's Windows box)

- **CPU: Intel i9-14900K — 24 cores / 32 logical processors. RAM: 95.8 GB** (≈71 GB
  free on the day measured). This is a fast, many-core machine.
  - **Lesson:** heavy corpus work must be parallelized with `ProcessPoolExecutor`
    (one worker process per archive — PIL/regex work is CPU-bound and GIL-serialized
    across threads; processes give true parallelism, exactly as the reference CLI
    `python/find_extract_IGMD.py` already does). A naive single-threaded full-corpus
    re-check burned ~15+ min on 1 of 32 cores where ~2 min was achievable.
    When writing ad-hoc scan/verification scripts, **copy the CLI's process-pool
    pattern instead of writing a plain sequential loop**.
  - **2026-12-01 measured:** the parallel full-corpus re-check (625 archives,
    48,363 members, 32 workers) took **605 s** vs ~15+ min for the sequential
    version — but that's ~4x, not ~32x, because the floor is the **largest
    single archive**: the 4 AI `Merged Chapter.cbz` (~3 GB / ~3.2k members each)
    are one task each, ≈10 min per core. Per-archive parallelism can't beat the
    size of the biggest archive; to go faster, chunk a huge archive's members
    across several workers.
  - Windows quirk: `Win32_ComputerSystem.NumberOfProcessors` reports **1** on this
    machine. Use `Win32_Processor.NumberOfLogicalProcessors` or
    `[Environment]::ProcessorCount` (→ 32).
- **File cache effect:** with ~96 GB RAM, the 25 GB G: corpus fits entirely in the
  Windows file cache after a few full passes. Subsequent scans then show **zero
  physical disk activity on G:** even while reading everything.
  - **Lesson:** "no disk activity on the drive" ≠ "the process is stuck/dead".
    Verify liveness with `Get-Process` CPU time / `Get-Counter '\PhysicalDisk(*)\Disk Bytes/sec'`
    instead of watching the drive LED.
- **venv Python process quirk:** `.venv\Scripts\python.exe` is a **launcher stub** that
  re-exec's the real interpreter
  (`C:\Users\lucan\AppData\Local\Microsoft\WindowsApps\PythonSoftwareFoundation.Python.3.12_...\python.exe`).
  Every Python run therefore shows up as **two** `python*` processes (launcher + child).
  All CPU time appears on the **child**. When checking "is it still running?", check
  the child PID.
- pwsh console is cp1252 → run Python with `-X utf8`. (Also in CLAUDE.md.)
- Beware self-kill: a `pwsh -Command` script whose text contains the match pattern
  used to find another process (e.g. `CommandLine -match 'watch_reinspect'`) will
  match **its own host shell**. Kill by PID, or exclude `$$`/`$PID`.

## 2026-12-01 — G: drive corpus state (word_filter scrub)

Corpus locations (also in `testdata/external_paths.json` for the IGMD sets):

| Path | What it is |
|---|---|
| `G:\TachiModTestData\MessUp` | The scrubbed corpus — **final verified state, 2026-12-01**: 24.9 GB, 2,594 files, 625 archives, 48,363 members, 1,969 loose files (1,594 .jpg / 373 .png / 1 .webp / 1 .txt). Zero true residual terms; all CRCs clean. |
| `G:\TachiModTestData\TestCBZFilter` | **Pristine oracle** — untouched copy of the 621-CBZ site corpus (pre-scrub). |
| `G:\TachiModTestData\__test_data_from_user` | **Pristine oracle** for the AI images — untouched `AI-related` tree (1,969 loose files). Also `downloads\Luscious (ALL)\(AI) BestQ, *` = pristine source of the 4 `Merged Chapter.cbz` archives that live in `MessUp\AI-related`. |

MessUp final tally (both passes, verified): 40 renames, 184 archives rewritten
(180 CBZ trees + 4 AI), 1,244 members rewritten (186 + 1,058), 83 loose images
rewritten. The 50 animated-GIF "matches" from pass 1 were LZW-compression false
positives; those 3 archives ended byte-identical to their originals.

Reusable verification/repair scripts (regenerable, but convenient):
`C:\Users\lucan\AppData\Local\Temp\wf_test\` — `run_test.py` (61-check end-to-end
suite for the word_filter tool), `test_gif_scrub.py`, `verify_messup.py`,
`pass3_corrected.py`, `gif_pixel_diff.py`, `repair_messup_gifs.py`,
`check_ai_prompts.py`, `verify_ai_write.py`, `verify_bestq.py`,
`reinspect_cbzs_parallel.py` (parallel full-corpus residual re-check — the template
for future "rescan everything" jobs: process pool, one worker per archive, progress
lines every 25 archives).

## 2026-12-01 — word_filter tool

- `word_filter\filter_CBZs.py` — self-contained scrub (repo-root, untracked by design):
  replaces every occurrence of the term list with `"yo"` at **all levels** — dir
  names, archive names, zip entry names, image metadata (PNG / JPEG-EXIF / WebP /
  GIF-extension-blocks), comicinfo.xml, any other member, and loose non-archive files.
  CBR/RAR excluded by design. `--dry-run` reports without touching disk.
  Term list includes `("shoujo", "shoujo|少女")` (kanji 少女 added 2026-12-01).
  Bytes scrubbed in UTF-8 + UTF-16LE + UTF-16BE; GIF LZW image data deliberately
  untouched (surgical extension-block scrub only). Idempotent: second run = no-op.
