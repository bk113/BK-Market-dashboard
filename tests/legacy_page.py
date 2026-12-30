"""Where the legacy page is (Task #13). Single definition, used by every test that reads the legacy page.

Before the first CI run of #13 the legacy page is docs/index.html; after it, docs/legacy/index.html is the
legacy page and docs/index.html is the new site's Overview. legacy_page_path() returns
docs/legacy/index.html when it exists, else docs/index.html only when that file is still the legacy page
(its <title> is LEGACY_MARKER), else None (callers skip with LEGACY_SKIP).
"""
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LEGACY_MARKER = "<title>BK Market Dashboard</title>"
LEGACY_SKIP = ("no legacy page: docs/legacy/index.html absent and docs/index.html is not the legacy page "
               "(title 'BK Market Dashboard')")


def legacy_page_path(root=ROOT):
    """Absolute path of the legacy page under root/docs, or None."""
    legacy = os.path.join(root, "docs", "legacy", "index.html")
    if os.path.isfile(legacy):
        return legacy
    index = os.path.join(root, "docs", "index.html")
    try:
        with open(index, encoding="utf-8") as fh:
            if LEGACY_MARKER in fh.read():
                return index
    except OSError:
        pass
    return None
