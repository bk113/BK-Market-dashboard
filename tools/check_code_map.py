"""check_code_map.py - validate (and with --write regenerate) CODE_MAP.md line references.

Usage:
    python tools/check_code_map.py            # report; exit 1 if any reference is stale/unresolved
    python tools/check_code_map.py --write    # rewrite stale line numbers in CODE_MAP.md in place

What is checked (everything outside §12, the update log, and outside fenced code blocks):
  * "**Defined at:** line N" in a §3.x entry -> the def of the function named in the header
    (a nested function is looked up inside the function its header says it is nested in).
  * An anchor followed by "line N" / "lines N, M" / "lines N-M" / "(line N" / "at line N" /
    "- line N".  The anchor is the backtick span (or bare `name()`) closest before the number:
      - `name()` or `name(args)` or `Class.method()`  -> def of name; inside a "**Called from:**"
        bullet -> the call of the entry's own function inside name.  Arguments shaped like a
        signature (`name(a, b=None, *args)`: names, optional "=default", no calls) also resolve to
        the def, even when that text occurs verbatim in the source (SIG_ARGS_RE, #11d); other
        arguments (`f(60, min_periods=20)`) are code text.
      - an identifier (`NAME`, `CA_*`)              -> its assignment (or def/class).
      - any other code (`import os`, `x.ffill()`)    -> the line that contains that text.
  * The "**Source file length:**" header -> wc -l of bk_market_dashboard.py.

The file a reference points into comes from an explicit "<file>.py" next to it, else the section
(§9.x, §13 = scripts/fetch_ai_pulse.py, §14 = market_freshness.py, otherwise
bk_market_dashboard.py), else any module that defines the name.  A reference is stale when the
cited line is more than TOLERANCE (40) lines from the real one; a "Defined at" line, and an inline
`name()` / identifier reference that resolves to a def or assignment (outside "Called from"
bullets, call-site references and §11), is stale when off by even one line (DEF_TOLERANCE = 0).
check(def_refs=[]) collects the def-type inline references (CODE_MAP line, anchor, file, cited, kind).  Bare numbers with no anchor are not
checked (counted with --verbose).
"""
from __future__ import annotations

import ast
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CODE_MAP = os.path.join(ROOT, "CODE_MAP.md")
TOLERANCE = 40          # call sites, code snippets, "Called from" bullets, §11
DEF_TOLERANCE = 0       # "Defined at" lines and inline def/assignment references are exact
MAIN = "bk_market_dashboard.py"

MODULES = [
    MAIN, "layer1_data.py", "fragility_v23.py", "market_freshness.py",
    "scripts/fetch_ai_pulse.py", "tools/fetch_deep_history.py", "tools/refresh_fred_manual.py",
    "tools/fragility_migration/build_canonical_panel.py",
    "tools/fragility_migration/ticker_mapping.py", "tools/check_code_map.py",
]
SECTION_FILE = {
    "9.1": "layer1_data.py",
    "9.2": "tools/fragility_migration/build_canonical_panel.py",
    "9.3": "tools/fragility_migration/ticker_mapping.py",
    "9.4": "tools/fetch_deep_history.py",
    "9.5": "tools/refresh_fred_manual.py",
    "9.8": "fragility_v23.py",
    "9.9": "tools/check_code_map.py",
    "13": "scripts/fetch_ai_pulse.py",
    "14": "market_freshness.py",
}

# anchor, then a short gap without backticks, then "line(s) N[, N...][-M]"
REF_RE = re.compile(
    r"(?P<anchor>`[^`\n]+`|\b[\w.]+\([^()\n]{0,40}\))"
    r"(?P<gap>[^`\n]{0,28}?)"
    r"\b(?P<kw>lines?) (?P<nums>~?\d{2,5}(?:\s*[–-]\s*\d{2,5})?(?:,\s*~?\d{2,5})*)"
)
DEFINED_RE = re.compile(r"\*\*Defined at:\*\*\s*(?:(?P<file>[\w/]+\.py)\s+)?~?\s*lines? ~?(?P<num>\d+)(?P<more>(?:,\s*\d+)*)")
H4_LINE_RE = re.compile(r"^Line (?P<num>\d+)\b")
LENGTH_RE = re.compile(r"(\*\*Source file length:\*\*\s*)(\d+)( lines)")
FILE_ANCHOR_RE = re.compile(r"[\w./-]*/[\w./-]*|[\w.-]+\.(?:py|json|csv|html|md|yml|txt)")
FILE_HINT_RE = re.compile(r"([\w/]+\.py)`?\s*(?:\(|,)?\s*$")
# a signature-like argument list: name[=default], ... with optional * / ** (defaults without brackets or calls)
_SIG_ARG = r"\s*\*{0,2}[A-Za-z_]\w*(?:\s*=\s*[^,()\[\]{}]+?)?\s*"
SIG_ARGS_RE = re.compile(rf"{_SIG_ARG}(?:,{_SIG_ARG})*")


class Module:
    def __init__(self, rel):
        self.rel = rel
        path = os.path.join(ROOT, rel)
        self.ok = os.path.exists(path)
        self.lines, self.defs, self.assigns, self.calls, self.spans = [], {}, {}, {}, []
        if not self.ok:
            return
        with open(path, encoding="utf-8") as f:
            src = f.read()
        self.lines = src.splitlines()
        self._walk(ast.parse(src), [])

    def _walk(self, node, stack):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                self.defs.setdefault(child.name, []).append((child.lineno, list(stack)))
                self.spans.append((child.lineno, child.end_lineno, child.name))
                self._walk(child, stack + [child.name])
                continue
            if isinstance(child, (ast.Assign, ast.AnnAssign)):
                targets = child.targets if isinstance(child, ast.Assign) else [child.target]
                for t in targets:
                    for n in ([t] if isinstance(t, ast.Name) else getattr(t, "elts", [])):
                        if isinstance(n, ast.Name):
                            self.assigns.setdefault(n.id, []).append((child.lineno, list(stack)))
            if isinstance(child, ast.Call):
                fn = child.func
                name = fn.id if isinstance(fn, ast.Name) else fn.attr if isinstance(fn, ast.Attribute) else None
                if name:
                    self.calls.setdefault(name, []).append((child.lineno, list(stack)))
            self._walk(child, stack)

    def stack_at(self, n):
        return [name for a, b, name in self.spans if a <= n <= b]

    def literal(self, text):
        return [(i, self.stack_at(i)) for i, l in enumerate(self.lines, 1) if text in l]


def _pick(cands, cited, context):
    """Prefer candidates whose enclosing functions are named in the context, then the nearest."""
    if not cands:
        return None
    pref = [c for c in cands if any(s in context for s in c[1])]
    pool = pref or cands
    return min(pool, key=lambda c: abs(c[0] - cited))[0]


def _sections(md_lines):
    """Yield (index, section number, header text, inside a fenced block) for every line."""
    sec, hdr, fence = "", "", False
    for i, l in enumerate(md_lines):
        m = re.match(r"#{2,3} (\d+(?:\.\w+)?)\.? (.*)", l)
        if m and not fence:
            sec, hdr = m.group(1), m.group(2)
        if l.lstrip().startswith("```"):
            fence = not fence
            yield i, sec, hdr, True
            continue
        yield i, sec, hdr, fence


def _file_for(sec, mods):
    for key in (sec, sec.split(".")[0]):
        if key in SECTION_FILE:
            return mods[SECTION_FILE[key]]
    return mods[MAIN]


def _resolve(anchor, called_from_fn, mods, home, cited, context, explicit, call_mode=False, aliases=()):
    """Return (module, real line, kind) or (None, None, None); kind is def, assign, call or literal."""
    a = anchor.strip("`").strip()
    order = [explicit] if explicit else []
    order += [home] + [m for m in mods.values() if m is not home and m is not explicit]
    if a == "__main__":
        a = 'if __name__ == "__main__"'
    if re.fullmatch(r"[A-Za-z_]\w*\*?", a):
        order = [m for m in ([explicit] if explicit else [home])]
    m_call = re.fullmatch(r"(?:[\w.]+\.)?(\w+)\((.*)\)", a, re.S)
    m_ident = re.fullmatch(r"[A-Za-z_]\w*\*?", a)
    for mod in order:
        if not mod or not mod.ok:
            continue
        if m_call:
            name = m_call.group(1)
            args = m_call.group(2).strip()
            signature = name in mod.defs and bool(SIG_ARGS_RE.fullmatch(args))
            if args and not signature and not re.fullmatch(r"[\w\s,*]*|\.\.\.", args):
                hits = mod.literal(a)
                if hits:
                    return mod, _pick(hits, cited, context), "literal"
            if call_mode and mod.calls.get(name):
                return mod, _pick(mod.calls[name], cited, context), "call"
            if called_from_fn and called_from_fn != name:
                calls = [c for fn in (called_from_fn,) + tuple(aliases)
                         for c in mod.calls.get(fn, []) if name in c[1]]
                if calls:
                    return mod, _pick(calls, cited, context), "call"
            if name in mod.defs:
                return mod, _pick(mod.defs[name], cited, context), "def"
            if called_from_fn:
                continue
            hits = mod.literal(a)
            if hits:
                return mod, _pick(hits, cited, context), "literal"
        elif m_ident:
            if a.endswith("*"):
                pre = a[:-1]
                cands = sorted(c for k, v in mod.assigns.items() if k.startswith(pre) for c in v)
                if cands:
                    return mod, cands[0][0], "assign"
                continue
            cands = mod.assigns.get(a, []) + mod.defs.get(a, [])
            if cands:
                return mod, _pick(cands, cited, context), "assign"
            cands = mod.literal(f'"{a}"') + mod.literal(f"'{a}'")
            if cands:
                return mod, _pick(cands, cited, context), "literal"
        else:
            hits = mod.literal(a)
            if hits:
                return mod, _pick(hits, cited, context), "literal"
    return None, None, None


def check(write=False, verbose=False, path=None, def_refs=None):
    path = path or CODE_MAP
    mods = {rel: Module(rel) for rel in MODULES}
    with open(path, encoding="utf-8") as f:
        md = f.read().split("\n")
    findings, warnings, unchecked, checked = [], [], 0, 0
    entry_fn, entry_parent = None, None
    out = list(md)
    for i, sec, hdr, fence in _sections(md):
        line = md[i]
        h4 = re.match(r"#### `(\w+)\(", line)
        if h4:
            entry_fn, entry_parent = h4.group(1), None
        elif re.match(r"### 3\.", line):
            names = re.findall(r"(\w+)\(\)", hdr)
            entry_fn = names[0] if names else None
            pm = re.search(r"nested inside (\w+)", hdr)
            entry_parent = pm.group(1) if pm else None
        elif line.startswith("## ") or (line.startswith("### ") and not line.startswith("### 3.")):
            entry_fn = entry_parent = None
        if fence or sec.startswith("12"):
            continue
        pieces = []
        lm = LENGTH_RE.search(line)
        if lm:
            n = len(mods[MAIN].lines)
            checked += 1
            if int(lm.group(2)) != n:
                findings.append(f"CODE_MAP:{i+1} STALE  source file length {lm.group(2)} -> {n}")
                pieces.append((lm.start(2), lm.end(2), str(n)))
        home = _file_for(sec, mods)
        context = hdr + " " + line
        dm = DEFINED_RE.search(line)
        if dm and entry_fn:
            mod = mods.get(dm.group("file")) if dm.group("file") else home
            if mod is None or entry_fn not in mod.defs:
                mod = next((m for m in mods.values() if entry_fn in m.defs), None)
            cited = int(dm.group("num"))
            checked += 1
            if mod is None:
                findings.append(f"CODE_MAP:{i+1} UNRESOLVED  Defined at: {entry_fn}() not found")
            else:
                cands = mod.defs[entry_fn]
                if entry_parent:
                    inner = [c for c in cands if entry_parent in c[1]]
                    cands = inner or cands
                real = _pick(cands, cited, context)
                if abs(real - cited) > DEF_TOLERANCE:
                    findings.append(f"CODE_MAP:{i+1} STALE  {entry_fn}() defined at {cited} -> {real} ({mod.rel})")
                    pieces.append((dm.start("num"), dm.end("num"), str(real)))
                more = [int(x) for x in re.findall(r"\d+", dm.group("more") or "")]
                others = re.findall(r"(\w+)\(\)", hdr)[1:]
                if more and len(more) == len(others):
                    reals = []
                    for nm, c in zip(others, more):
                        checked += 1
                        r = _pick(mod.defs.get(nm, []), c, context)
                        if r is None:
                            findings.append(f"CODE_MAP:{i+1} UNRESOLVED  {nm}() not found")
                            r = c
                        elif abs(r - c) > DEF_TOLERANCE:
                            findings.append(f"CODE_MAP:{i+1} STALE  {nm}() defined at {c} -> {r} ({mod.rel})")
                        reals.append(r)
                    if reals != more:
                        pieces.append((dm.start("more"), dm.end("more"), "".join(f", {r}" for r in reals)))
        hm = H4_LINE_RE.match(line)
        if hm and entry_fn and sec.startswith("13"):
            cited = int(hm.group("num"))
            checked += 1
            if entry_fn in home.defs:
                real = _pick(home.defs[entry_fn], cited, context)
                if abs(real - cited) > TOLERANCE:
                    findings.append(f"CODE_MAP:{i+1} STALE  {entry_fn}() Line {cited} -> {real} ({home.rel})")
                    pieces.append((hm.start("num"), hm.end("num"), str(real)))
            else:
                findings.append(f"CODE_MAP:{i+1} UNRESOLVED  {entry_fn}() not defined in {home.rel}")
        called_from = "**Called from:**" in line
        for m in REF_RE.finditer(line):
            if dm and m.start() <= dm.end() and m.end() >= dm.start():
                continue
            if re.search(r"\blines?\b", m.group("gap")):
                continue
            anchor = m.group("anchor")
            inner = re.findall(r"\b[\w.]+\([^()\n]{0,40}\)", m.group("gap"))
            if inner:
                anchor = inner[-1]
            if FILE_ANCHOR_RE.fullmatch(anchor.strip("`")):
                continue
            before = line[max(0, m.start() - 40):m.start()]
            fh = FILE_HINT_RE.search(before)
            explicit = mods.get(fh.group(1)) if fh else None
            hint = re.search(r"([\w/]+\.py)", m.group("gap"))
            if hint and hint.group(1) in mods:
                explicit = mods[hint.group(1)]
            nums_txt = m.group("nums")
            first = int(re.match(r"~?(\d+)", nums_txt).group(1))
            ca = re.fullmatch(r"`?(?:[\w.]+\.)?(\w+)\(.*\)`?", anchor)
            cf_fn = entry_fn if (called_from and ca and entry_fn) else None
            if not cf_fn and ca and entry_fn and re.search(r"[Cc]alled from\s*$", line[max(0, m.start() - 16):m.start()]):
                cf_fn = entry_fn
            if cf_fn and ca and cf_fn == ca.group(1):
                cf_fn = None
            call_mode = bool(ca) and bool(re.match(r"\s*call\b", m.group("gap")))
            if call_mode:
                cf_fn = None
            aliases = tuple(x for x in re.findall(r"`(\w+)`", hdr) if x != cf_fn)
            mod, real, kind = _resolve(anchor, cf_fn, mods, home, first, context, explicit, call_mode, aliases)
            checked += 1
            if mod is None:
                warnings.append(f"CODE_MAP:{i+1} not checked (anchor not found)  {anchor} line {first}")
                continue
            # a list or range: check each listed number against the same anchor kind
            nums = [int(x) for x in re.findall(r"\d{2,5}", nums_txt)]
            is_range = bool(re.search(r"\d\s*[–-]\s*\d", nums_txt))
            if len(nums) > 1 and not is_range:
                a = anchor.strip("`")
                cm2 = re.fullmatch(r"(?:[\w.]+\.)?(\w+)\(.*\)", a)
                if cm2:
                    occ = sorted(c[0] for c in mod.calls.get(cm2.group(1), []))
                elif re.fullmatch(r"[A-Za-z_]\w*", a):
                    occ = sorted(c[0] for c in mod.assigns.get(a, []))
                else:
                    occ = sorted(c[0] for c in mod.literal(a))
                bad = [n for n in nums if not occ or min(abs(n - o) for o in occ) > TOLERANCE]
                if bad:
                    repl = ", ".join(str(x) for x in occ) if len(occ) == len(nums) else None
                    findings.append(f"CODE_MAP:{i+1} STALE  {anchor} lines {nums_txt} -> "
                                    f"{repl or 'occurrences ' + str(occ[:8])} ({mod.rel})")
                    if repl:
                        pieces.append((m.start("nums"), m.end("nums"), repl))
                continue
            # def-type: an inline reference to a def or assignment (not a call site, not a
            # "Called from" bullet, not the historical §11 text) must be exact
            def_type = (kind in ("def", "assign") and anchor.startswith("`") and not cf_fn
                        and not call_mode and not sec.startswith("11"))
            tol = DEF_TOLERANCE if def_type else TOLERANCE
            if def_type and def_refs is not None:
                def_refs.append((i + 1, anchor.strip("`"), mod.rel, first, kind))
            if abs(real - first) > tol:
                if is_range:
                    last = nums[-1]
                    sep = re.search(r"\s*[–-]\s*", nums_txt).group(0)
                    repl = f"{real}{sep}{real + (last - first)}"
                else:
                    repl = str(real)
                findings.append(f"CODE_MAP:{i+1} STALE  {anchor} line {first} -> {real} ({mod.rel})")
                pieces.append((m.start("nums"), m.end("nums"), repl))
        new = line
        if pieces:
            buf, last_end = [], 0
            for s, e, r in sorted(pieces):
                buf.append(line[last_end:s]); buf.append(r); last_end = e
            buf.append(line[last_end:])
            new = "".join(buf)
        if verbose:
            unchecked += len(re.findall(r"\blines? ~?\d{2,5}", line)) - len(list(REF_RE.finditer(line))) - (1 if dm else 0)
        out[i] = new
    if write and out != md:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(out))
        os.replace(tmp, path)
    return findings, checked, unchecked, warnings


def main(argv):
    write = "--write" in argv
    verbose = "--verbose" in argv
    findings, checked, unchecked, warnings = check(write=write, verbose=verbose)
    for f in findings:
        print(f)
    if verbose:
        for w in warnings:
            print(w)
    print(f"check_code_map: {checked} references checked, {len(findings)} stale/unresolved, {len(warnings)} anchors not found"
          + (f", {unchecked} bare numbers not checked" if verbose else "")
          + (" -> CODE_MAP.md rewritten" if write and findings else ""))
    return 1 if findings and not write else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
