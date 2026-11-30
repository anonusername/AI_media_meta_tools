# Reference: Python Concurrency Benchmarks (30-CBZ study, 2026-11-29)

Why this exists: the Java port's concurrency design (thread pool over archives) was validated against
measured numbers, not assumptions. The parity number from this study is also the Java port's acceptance criterion.

## The numbers

24-core / 96 GB box, 30 CBZs / **36,433 images / 24.8 GB**, warm page cache (4.2 s warmup read first).
Every method extracted the **identical 21,508 IGMD files** — that count is the parity check.

| Pipeline | Wall time | Throughput | vs sync |
|---|---|---|---|
| Sync (single-threaded) | 208–244 s | 149–175 img/s | 1.0× |
| Async: asyncio + aiofiles + 32 threads (original CLI) | 168–181 s | 202–217 img/s | ~1.3× |
| ProcessPoolExecutor, 16 workers, **still** writing temp files | 28–29 s | 1,236–1,291 img/s | ~8× |
| **Process pool, 16 workers + `read_metadata_bytes` (shipped)** | **5.3–5.4 s** | **6,700–6,900 img/s** | **~40×** |

Live CLI end-to-end on `Test_CBZs/local` (7 archives incl. the 3,201-page one): **2.3 s**, 3,417 files,
file list byte-identical to the old pipeline's output.

## The lessons

1. **Async-in-Python is capped by the GIL** on this workload. PIL decompress + EXIF walk is CPU work; 32
   threads overlap only the I/O waits → ~1.3×. This is a Python implementation limit, not an async limit.
2. **The per-image temp file was the dominant cost** — worth 5× by itself (28 s → 5.3 s), more than the GIL.
   The old pipeline wrote each archive member to a temp file, read it back for parsing, deleted it:
   36,433 × (write + read + delete) of NTFS churn. `read_metadata_bytes(data)` parses in memory.
3. **Open archives from their path**, not a whole-archive `BytesIO` — a 5 GB CBZ stopped needing 5 GB of RAM.
4. **Process pool shape** (one worker process per archive, sequential members inside,
   `max(4, min(16, cpu_count))` workers; a lone archive runs in-process to skip spawn cost) is what
   `process_archives` in `python/find_extract_IGMD.py` ships.
5. **For Java**: no GIL → a plain `ExecutorService` thread pool over archives should reproduce the ~8×
   parse parallelism directly, and the bytes API becomes the `InputStream`/`byte[]` overload.

## The harness (in `C:\Users\lucan\AppData\Local\Temp\opencode\`, not in the repo)

- `igmd_bench.py` — `warmup | async | sync` modes; async mode calls the real `find_extract_IGMD` pipeline
- `igmd_bench_proc.py` — 16-process pool, temp-file variant
- `igmd_bench_newcli.py` — the production `process_archives` pipeline
- 30-CBZ set: `igmd_bench\src\bench_01..30.cbz` — hardlinks (zero copy) of 7 unique archives
  (4× each + 2 small extras), including the 5 GB FavAI8 archive ×4
- Fairness controls: warm page cache first, fresh process per mode, `TQDM_DISABLE=1` so 30 progress
  bars don't skew I/O timing, extraction-count equality as the correctness cross-check
