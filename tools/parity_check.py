"""Parity gate: run the Python and Java IGMD implementations over the same
scan directory and require identical extraction sets (and byte-identical
files).

Driven by the root Makefile (`make parity` / `make parity-bulk`) and by the
GitHub Actions workflow. Exit code 0 = parity, 1 = mismatch or failure.

Usage:
    python -X utf8 tools/parity_check.py --scan-dir testdata/samples
    python -X utf8 tools/parity_check.py --scan-dir G:/.../parity_set_100

Protocol: fresh process per implementation, clean destination dirs, per-file
SHA-256 comparison of every extracted file.
"""

import argparse
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def list_files(root: Path) -> dict:
    """Relative path (posix) -> absolute path, for every file under root."""
    out = {}
    if not root.exists():
        return out
    for p in sorted(root.rglob("*")):
        if p.is_file():
            out[p.relative_to(root).as_posix()] = p
    return out


def run_impl(cmd, label, log):
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, cwd=REPO_ROOT, env={**os.environ, "TQDM_DISABLE": "1"})
    dt = time.perf_counter() - t0
    status = "ok" if proc.returncode == 0 else f"exit {proc.returncode}"
    print(f"[{label}] {dt:7.2f}s  {status}  ({' '.join(str(c) for c in cmd[:3])} ...)", file=log)
    return dt, proc.returncode


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scan-dir", required=True, help="directory to scan with both implementations")
    ap.add_argument("--work", default=None, help="scratch dir (default: system temp)")
    ap.add_argument("--py-cli", default=str(REPO_ROOT / "python" / "find_extract_IGMD.py"))
    ap.add_argument("--jar", default=str(REPO_ROOT / "java" / "target" / "igmd-0.1.0.jar"))
    ap.add_argument("--skip-bytes", action="store_true", help="compare file-name sets only (no SHA-256)")
    args = ap.parse_args()

    scan_dir = Path(args.scan_dir).resolve()
    if not scan_dir.is_dir():
        print(f"FAIL: scan dir not found: {scan_dir}")
        return 1
    jar = Path(args.jar)
    if not jar.exists():
        print(f"FAIL: Java jar not found: {jar} (run `make build` first)")
        return 1

    work = Path(args.work) if args.work else Path(tempfile.mkdtemp(prefix="igmd_parity_", dir=str(Path(tempfile.gettempdir()) / "opencode") if (Path(tempfile.gettempdir()) / "opencode").exists() else tempfile.gettempdir()))
    py_dest = work / "py"
    java_dest = work / "java"
    for d in (py_dest, java_dest):
        shutil.rmtree(d, ignore_errors=True)
        d.parent.mkdir(parents=True, exist_ok=True)

    py_cli = str(Path(args.py_cli).resolve())
    print(f"scan dir : {scan_dir}")
    print(f"work dir : {work}")

    t_py, rc_py = run_impl(
        [sys.executable, "-X", "utf8", py_cli, "--scan_dir", str(scan_dir), "--dest_dir", str(py_dest)],
        "python", sys.stdout,
    )
    t_java, rc_java = run_impl(
        ["java", "-jar", str(jar), "--scan_dir", str(scan_dir), "--dest_dir", str(java_dest)],
        "java  ", sys.stdout,
    )
    if rc_py != 0 or rc_java != 0:
        print("FAIL: an implementation exited non-zero")
        return 1

    py_files = list_files(py_dest)
    java_files = list_files(java_dest)

    missing = sorted(set(py_files) - set(java_files))   # python extracted, java did not
    extra = sorted(set(java_files) - set(py_files))     # java extracted, python did not
    common = sorted(set(py_files) & set(java_files))

    print(f"python : {len(py_files):6d} files in {t_py:7.2f}s")
    print(f"java   : {len(java_files):6d} files in {t_java:7.2f}s")
    print(f"common : {len(common):6d}   missing(java): {len(missing)}   extra(java): {len(extra)}")

    bad = 0
    if not args.skip_bytes and common:
        checked = 0
        for name in common:
            h_py = sha256(py_files[name])
            h_java = sha256(java_files[name])
            checked += 1
            if h_py != h_java:
                bad += 1
                if bad <= 5:
                    print(f"  BYTE DIFF: {name}")
        print(f"bytes  : {checked - bad}/{checked} identical")

    for name in missing[:5]:
        print(f"  missing in java: {name}")
    for name in extra[:5]:
        print(f"  extra in java  : {name}")

    if missing or extra or bad:
        print(f"FAIL: parity broken ({len(missing)} missing, {len(extra)} extra, {bad} byte diffs)")
        return 1
    print("PASS: extraction sets identical" + ("" if not args.skip_bytes else " (names only)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
