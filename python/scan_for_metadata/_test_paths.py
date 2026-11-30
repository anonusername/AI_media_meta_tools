"""Central test-data locations for the Python test suite.

Repo-relative paths plus the external corpus sets (G: drive) declared in
testdata/external_paths.json — no absolute paths in test code.
"""
import json
import os

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
TESTDATA = os.path.join(REPO_ROOT, "testdata")
SAMPLES = os.path.join(TESTDATA, "samples")
EXPECTED = os.path.join(TESTDATA, "expected", "samples.json")
CBZ = os.path.join(TESTDATA, "cbz")
TAGGED = os.path.join(TESTDATA, "tagged_images")


def external(name):
    """Path of an external corpus set (e.g. 'ai_related'), or None."""
    with open(os.path.join(TESTDATA, "external_paths.json"), encoding="utf-8") as f:
        return json.load(f).get(name)
