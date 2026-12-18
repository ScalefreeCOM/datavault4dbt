#!/usr/bin/env python3
"""Static checks for the datavault4dbt package source.

Catches the issues that reviews keep finding: a change applied to one adapter
but not its siblings, signatures that drifted from the macro .yml, dispatch
gaps, yml types that dbt Fusion rejects, unescaped Jinja in docs blocks, and
adapter-keyed global variables with missing keys.

Usage (from anywhere inside the repository):
    python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py
    python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py --base upstream/main
    python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py --all

Default mode checks only what changed compared to the merge base with
origin/main (committed, staged, unstaged and untracked files). --all scans the
whole package and reports the existing backlog as INFO.

Exit code: 1 if any ERROR was reported, 0 otherwise, 2 on usage problems.
Requires Python 3.8+ and PyYAML (installed together with dbt-core).
"""

import argparse
import os
import re
import subprocess
import sys
from collections import defaultdict

try:
    import yaml
except ImportError:  # pragma: no cover
    sys.stderr.write("PyYAML is required (it ships with dbt-core): pip install pyyaml\n")
    sys.exit(2)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #

MACRO_RE = re.compile(r"\{%-?\s*macro\s+([A-Za-z_][A-Za-z0-9_]*)\s*\((.*?)\)\s*-?%\}", re.S)
ENDMACRO_RE = re.compile(r"\{%-?\s*endmacro\s*-?%\}")
COMMENT_RE = re.compile(r"\{#.*?#\}", re.S)
DISPATCH_RE = re.compile(r"adapter\.dispatch\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*,\s*['\"]datavault4dbt['\"]\s*\)")
PREMIUM_RE = re.compile(r"datavault4dbt_premium_package\.(insert_metadata_[A-Za-z0-9_]+)\s*\(")
DOCS_BLOCK_RE = re.compile(r"\{%-?\s*docs\s+([A-Za-z0-9_]+)\s*-?%\}")
DOC_REF_RE = re.compile(r"doc\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")
JINJA_TOKEN_RE = re.compile(r"\{\{|\{%-?\s*([a-z]+)?|\{#")
MD_LINK_RE = re.compile(r"\]\(([^)\s]+)\)")

# Types accepted by dbt's macro argument validation (dbt Core and Fusion).
SCALAR_TYPES = {"string", "str", "integer", "int", "float", "bool", "any", "relation", "column"}
# Builtins that share a name with a package macro; calling them unprefixed is fine.
PREFIX_EXEMPT = {"current_timestamp", "type_timestamp", "hash", "alias", "prefix", "concat_ws", "limit_rows"}


def run(cmd, cwd, check=True):
    res = subprocess.run(cmd, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    if check and res.returncode != 0:
        raise RuntimeError("{} failed: {}".format(" ".join(cmd), res.stderr.strip()))
    return res.stdout


def strip_comments(text):
    """Blank out {# #} comments but keep line numbers stable."""
    return COMMENT_RE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def split_params(raw):
    """Split a macro signature into parameter names, respecting brackets and quotes."""
    params, depth, quote, cur = [], 0, None, ""
    for ch in raw:
        if quote:
            cur += ch
            if ch == quote:
                quote = None
            continue
        if ch in "'\"":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and depth == 0:
            params.append(cur)
            cur = ""
            continue
        cur += ch
    if cur.strip():
        params.append(cur)
    return [p.split("=")[0].strip() for p in params if p.split("=")[0].strip()]


def call_kwargs(text, open_paren_idx):
    """Return the keyword names passed in the call whose '(' is at open_paren_idx."""
    depth, quote, i = 0, None, open_paren_idx
    while i < len(text):
        ch = text[i]
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                break
        i += 1
    inner = text[open_paren_idx + 1:i]
    return {m.group(1) for m in re.finditer(r"(?:^|,)\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(?!=)", inner)}


def line_of(text, idx):
    return text.count("\n", 0, idx) + 1


def fusion_type_ok(t):
    t = str(t).strip()
    if t in SCALAR_TYPES:
        return True
    m = re.match(r"^(list|optional)\[(.*)\]$", t)
    if m:
        return fusion_type_ok(m.group(2))
    m = re.match(r"^dict\[(.*)\]$", t)
    if m:
        depth, parts, cur = 0, [], ""
        for ch in m.group(1):
            if ch == "[":
                depth += 1
            elif ch == "]":
                depth -= 1
            if ch == "," and depth == 0:
                parts.append(cur)
                cur = ""
            else:
                cur += ch
        parts.append(cur)
        return len(parts) == 2 and all(fusion_type_ok(p) for p in parts)
    return t == "dict"  # bare dict is accepted


# --------------------------------------------------------------------------- #
# Repository model
# --------------------------------------------------------------------------- #

class Macro(object):
    def __init__(self, name, params, path, start, end, body):
        self.name, self.params, self.path = name, params, path
        self.start, self.end, self.body = start, end, body

    @property
    def base_name(self):
        return self.name.split("__", 1)[1] if "__" in self.name else self.name

    @property
    def variant(self):
        return self.name.split("__", 1)[0] if "__" in self.name else None


class Repo(object):
    def __init__(self, root):
        self.root = root
        self.adapters = sorted(
            d for d in os.listdir(os.path.join(root, "macros", "tables"))
            if os.path.isdir(os.path.join(root, "macros", "tables", d))
        )
        self.macros = []
        self.by_name = defaultdict(list)
        self.dispatches = []  # (dispatched_name, kwargs, path, line, enclosing_macro)
        self.premium_calls = []  # (premium_macro, kwargs, path, line, enclosing_macro)
        self._load_sql()
        self.yml_entries = {}  # name -> (entry, path)
        self.yml_duplicates = []
        self._load_yml()
        self.docs_blocks = self._load_docs_blocks()

    def rel(self, path):
        return os.path.relpath(path, self.root).replace(os.sep, "/")

    def files(self, top, ext):
        out = []
        for dirpath, _, names in os.walk(os.path.join(self.root, top)):
            for n in names:
                if n.endswith(ext):
                    out.append(os.path.join(dirpath, n))
        return sorted(out)

    def _load_sql(self):
        for path in self.files("macros", ".sql"):
            with open(path, encoding="utf-8") as fh:
                text = strip_comments(fh.read())
            rel = self.rel(path)
            ends = [m.start() for m in ENDMACRO_RE.finditer(text)]
            for m in MACRO_RE.finditer(text):
                end_idx = next((e for e in ends if e > m.end()), len(text))
                macro = Macro(m.group(1), split_params(m.group(2)), rel,
                              line_of(text, m.start()), line_of(text, end_idx), text[m.end():end_idx])
                self.macros.append(macro)
                self.by_name[macro.name].append(macro)
                for d in DISPATCH_RE.finditer(macro.body):
                    open_idx = m.end() + d.end()
                    while open_idx < len(text) and text[open_idx] != "(":
                        open_idx += 1
                    self.dispatches.append((d.group(1), call_kwargs(text, open_idx), rel,
                                            line_of(text, m.end() + d.start()), macro))
                for p in PREMIUM_RE.finditer(macro.body):
                    open_idx = m.end() + p.end() - 1
                    self.premium_calls.append((p.group(1), call_kwargs(text, open_idx), rel,
                                               line_of(text, m.end() + p.start()), macro))

    def _load_yml(self):
        for path in self.files("macros", ".yml"):
            with open(path, encoding="utf-8") as fh:
                data = yaml.safe_load(fh) or {}
            for entry in data.get("macros", []) or []:
                name = entry.get("name")
                if name in self.yml_entries:
                    self.yml_duplicates.append((name, self.rel(path)))
                self.yml_entries[name] = (entry, self.rel(path))

    def _load_docs_blocks(self):
        blocks = {}
        for path in self.files("macros", ".md"):
            with open(path, encoding="utf-8") as fh:
                for m in DOCS_BLOCK_RE.finditer(fh.read()):
                    blocks[m.group(1)] = self.rel(path)
        return blocks

    def implementations(self, name):
        return {m.variant: m for m in self.macros if m.base_name == name and m.variant}

    def macro_at(self, path, line):
        for m in self.macros:
            if m.path == path and m.start <= line <= m.end:
                return m
        return None


class Changes(object):
    """Files and line numbers changed against a base revision."""

    def __init__(self, root, base):
        self.root, self.base = root, base
        self.lines = defaultdict(set)  # path -> touched line numbers (new numbering)
        self.new_files = set()
        out = run(["git", "diff", "--name-status", base], root)
        for row in out.splitlines():
            parts = row.split("\t")
            status, path = parts[0], parts[-1]
            if status.startswith("D"):
                continue
            if status.startswith("A"):
                self.new_files.add(path)
            self.lines[path]  # register
            diff = run(["git", "diff", "-U0", base, "--", path], root)
            for h in re.finditer(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@", diff, re.M):
                start, count = int(h.group(1)), int(h.group(2) if h.group(2) is not None else 1)
                self.lines[path].update(range(start, start + count) if count else [start])
        for path in run(["git", "ls-files", "--others", "--exclude-standard"], root).splitlines():
            self.new_files.add(path)
            full = os.path.join(root, path)
            if os.path.isfile(full):
                with open(full, encoding="utf-8", errors="replace") as fh:
                    self.lines[path] = set(range(1, fh.read().count("\n") + 2))
        names = run(["git", "grep", "-h", "-o", "-E", r"macro +[A-Za-z0-9_]+ *\(", base, "--", "macros/"], root, check=False)
        self.base_macro_names = {re.sub(r"macro +([A-Za-z0-9_]+).*", r"\1", n.split(":")[-1]) for n in names.splitlines()}

    @property
    def files(self):
        return set(self.lines)

    def touches(self, macro):
        return any(macro.start <= ln <= macro.end for ln in self.lines.get(macro.path, ()))


# --------------------------------------------------------------------------- #
# Checks
# --------------------------------------------------------------------------- #

class Report(object):
    def __init__(self):
        self.items = []

    def add(self, level, check, where, msg):
        self.items.append((level, check, where, msg))

    def print_and_exit(self, scope):
        order = {"ERROR": 0, "WARN": 1, "INFO": 2}
        for level, check, where, msg in sorted(self.items, key=lambda i: (order[i[0]], i[1], i[2])):
            print("{:<5} [{}] {}: {}".format(level, check, where, msg))
        counts = defaultdict(int)
        for i in self.items:
            counts[i[0]] += 1
        print("\n{} ERROR, {} WARN, {} INFO ({})".format(counts["ERROR"], counts["WARN"], counts["INFO"], scope))
        sys.exit(1 if counts["ERROR"] else 0)


def check_dispatch_coverage(repo, rep, in_scope):
    seen = set()
    for name, _, path, line, _ in repo.dispatches:
        if name in seen:
            continue
        seen.add(name)
        impls = repo.implementations(name)
        if "default" in impls:
            continue
        missing = [a for a in repo.adapters if a not in impls]
        if missing:
            level = "ERROR" if in_scope(path) or any(in_scope(m.path) for m in impls.values()) else "INFO"
            rep.add(level, "dispatch", "{}:{}".format(path, line),
                    "'{}' has no default__ and no implementation for: {}".format(name, ", ".join(missing)))


def check_signatures(repo, rep, in_scope, changes):
    """Top-level parameters vs dispatch kwargs vs adapter implementations vs premium call."""
    for name, kwargs, path, line, caller in repo.dispatches:
        if "yaml_metadata" not in caller.params or caller.base_name != name:
            continue  # only public top-level macros
        expected = set(caller.params) - {"yaml_metadata"}
        scope_hit = in_scope(path)
        if kwargs != expected:
            rep.add("ERROR" if scope_hit else "INFO", "signature", "{}:{}".format(path, line),
                    "dispatch call for '{}' passes {} but the signature defines {} (missing: {}, extra: {})".format(
                        name, len(kwargs), len(expected),
                        ", ".join(sorted(expected - kwargs)) or "-", ", ".join(sorted(kwargs - expected)) or "-"))
        for variant, impl in sorted(repo.implementations(name).items()):
            got = set(impl.params)
            if got != expected:
                level = "ERROR" if (scope_hit or in_scope(impl.path)) else "INFO"
                rep.add(level, "signature", "{}:{}".format(impl.path, impl.start),
                        "{} parameters differ from {} (missing: {}, extra: {})".format(
                            impl.name, name, ", ".join(sorted(expected - got)) or "-",
                            ", ".join(sorted(got - expected)) or "-"))
    for premium, kwargs, path, line, caller in repo.premium_calls:
        expected = set(caller.params) - {"yaml_metadata"}
        if kwargs != expected:
            rep.add("WARN" if in_scope(path) else "INFO", "premium", "{}:{}".format(path, line),
                    "{} call differs from the {} signature (missing: {}, extra: {}). "
                    "Pass new parameters to the premium package call too and tell a maintainer.".format(
                        premium, caller.name, ", ".join(sorted(expected - kwargs)) or "-",
                        ", ".join(sorted(kwargs - expected)) or "-"))


def check_yml(repo, rep, in_scope, changes):
    for name, path in repo.yml_duplicates:
        rep.add("ERROR", "yml", path, "macro '{}' is documented in more than one .yml file".format(name))
    for name, (entry, path) in sorted(repo.yml_entries.items()):
        if name not in repo.by_name:
            rep.add("ERROR", "yml", path, "entry '{}' does not match any macro".format(name))
            continue
        macro = repo.by_name[name][0]
        scope_hit = in_scope(path) or in_scope(macro.path)
        for arg in entry.get("arguments", []) or []:
            if "type" in arg and not fusion_type_ok(arg["type"]):
                rep.add("ERROR" if scope_hit else "INFO", "yml-type", path,
                        "{}.{}: type '{}' is not accepted by dbt macro argument validation; use string, bool, "
                        "integer, any, relation, column, list[...] or dict[...]".format(name, arg.get("name"), arg["type"]))
        if "arguments" in entry:
            documented = [a.get("name") for a in entry.get("arguments") or []]
            if set(documented) != set(macro.params):
                rep.add("ERROR" if scope_hit else "INFO", "yml-args", path,
                        "'{}' arguments differ from the signature in {} (undocumented: {}, unknown: {})".format(
                            name, macro.path, ", ".join(sorted(set(macro.params) - set(documented))) or "-",
                            ", ".join(sorted(set(documented) - set(macro.params))) or "-"))
        for ref in DOC_REF_RE.findall(str(entry.get("description", ""))):
            if ref not in repo.docs_blocks:
                rep.add("ERROR", "docs-block", path, "'{}' references doc('{}') but no docs block exists".format(name, ref))
    # Coverage: new macros need an entry; the existing backlog is INFO.
    for macro in repo.macros:
        if macro.name in repo.yml_entries:
            continue
        is_new = changes is not None and macro.name not in changes.base_macro_names
        if is_new:
            rep.add("ERROR", "yml-coverage", "{}:{}".format(macro.path, macro.start),
                    "new macro '{}' has no entry in a .yml file next to it".format(macro.name))
        elif changes is None:
            rep.add("INFO", "yml-coverage", "{}:{}".format(macro.path, macro.start),
                    "'{}' has no .yml entry (backlog)".format(macro.name))


def check_naming(repo, rep, in_scope, changes):
    pattern = re.compile(r"^macros/(tables|staging)/([^/]+)/([^/]+)\.sql$")
    by_path = defaultdict(list)
    for m in repo.macros:
        by_path[m.path].append(m)
    for path, macros in sorted(by_path.items()):
        mt = pattern.match(path)
        if not mt or mt.group(2) not in repo.adapters:
            continue
        adapter, stem = mt.group(2), mt.group(3)
        allowed = {"{}__{}".format(adapter, stem)} | ({"default__" + stem} if adapter == "bigquery" else set())
        names = [m.name for m in macros]
        if len(names) != 1 or names[0] not in allowed:
            rep.add("ERROR" if in_scope(path) else "INFO", "naming", path,
                    "adapter files hold exactly one macro named {} (found: {})".format(
                        " or ".join(sorted(allowed)), ", ".join(names)))
    if changes is None:
        return
    for m in repo.macros:
        if m.name in changes.base_macro_names or not in_scope(m.path):
            continue
        stem = os.path.splitext(os.path.basename(m.path))[0]
        if m.base_name != stem and not pattern.match(m.path):
            rep.add("WARN", "naming", "{}:{}".format(m.path, m.start),
                    "new macro '{}' lives in '{}.sql'; give it its own file named after the macro "
                    "(reviewers ask for this)".format(m.name, stem))


def check_parity(repo, rep, changes):
    if changes is None:
        return
    adapter_file = re.compile(r"^(macros/.+?/)([^/]+)/([^/]+\.sql)$")
    reported = set()
    for path in sorted(changes.files):
        m = adapter_file.match(path)
        if not m or m.group(2) not in repo.adapters:
            continue
        prefix, adapter, fname = m.groups()
        siblings = [a for a in repo.adapters if a != adapter and os.path.isfile(os.path.join(repo.root, prefix, a, fname))]
        untouched = [a for a in siblings if "{}{}/{}".format(prefix, a, fname) not in changes.files]
        key = prefix + fname
        if untouched and key not in reported:
            reported.add(key)
            rep.add("WARN", "parity", path,
                    "{} of {} other adapters were not changed: {}. Apply the same change there or state in the PR "
                    "why they are unaffected.".format(len(untouched), len(siblings), ", ".join(untouched)))
    # Variants that live side by side in one file (supporting, hashing, hooks, rehashing helpers)
    touched_variants = defaultdict(set)
    for macro in repo.macros:
        if macro.variant and not adapter_file.match(macro.path) and changes.touches(macro):
            touched_variants[macro.base_name].add(macro.variant)
    for base, variants in sorted(touched_variants.items()):
        all_variants = set(repo.implementations(base))
        rest = sorted(all_variants - variants)
        if rest and len(all_variants) > 1:
            rep.add("WARN", "parity", base,
                    "changed {}__{} but not: {}. Check whether the same change applies.".format(
                        "/".join(sorted(variants)), base, ", ".join("{}__{}".format(v, base) for v in rest)))


def check_md_docs(repo, rep, in_scope):
    for full in repo.files("macros", ".md"):
        path = repo.rel(full)
        with open(full, encoding="utf-8") as fh:
            text = strip_comments(fh.read())  # {# #} comments are valid Jinja
        in_raw = False
        for tok in JINJA_TOKEN_RE.finditer(text):
            kw = tok.group(1)
            if kw == "raw":
                in_raw = True
            elif kw == "endraw":
                in_raw = False
            elif kw in ("docs", "enddocs"):
                continue
            elif not in_raw:
                rep.add("ERROR" if in_scope(path) else "INFO", "docs-block", "{}:{}".format(path, line_of(text, tok.start())),
                        "Jinja outside {% raw %} breaks dbt parse; wrap examples in {% raw %}...{% endraw %}")
                break


def check_vars(repo, rep, in_scope):
    with open(os.path.join(repo.root, "dbt_project.yml"), encoding="utf-8") as fh:
        project = yaml.safe_load(fh)
    scope_hit = in_scope("dbt_project.yml")
    adapters = set(repo.adapters)
    for name, value in sorted((project.get("vars") or {}).items()):
        if not isinstance(value, dict):
            continue
        keys = {str(k).lower() for k in value}
        if len(keys & adapters) < 3:
            continue
        missing = sorted(adapters - keys)
        unknown = sorted(keys - adapters)
        if missing:
            rep.add("WARN" if scope_hit else "INFO", "vars", "dbt_project.yml",
                    "{} has no key for: {} (the reader macro falls back to its hard-coded default)".format(name, ", ".join(missing)))
        if unknown:
            rep.add("WARN", "vars", "dbt_project.yml", "{} has keys that are not adapters: {}".format(name, ", ".join(unknown)))


def check_prefix(repo, rep, changes):
    if changes is None:
        return
    package = {m.name for m in repo.macros if not m.variant} - PREFIX_EXEMPT
    call = re.compile(r"(?<![\w.])(" + "|".join(sorted(map(re.escape, package), key=len, reverse=True)) + r")\s*\(")
    jinja = re.compile(r"\{\{.*?\}\}|\{%.*?%\}")
    for path, lines in sorted(changes.lines.items()):
        if not (path.startswith("macros/") and path.endswith(".sql")):
            continue
        full = os.path.join(repo.root, path)
        if not os.path.isfile(full):
            continue
        with open(full, encoding="utf-8") as fh:
            content = strip_comments(fh.read()).splitlines()
        for ln in sorted(lines):
            if ln > len(content):
                continue
            for seg in jinja.findall(content[ln - 1]):
                if re.search(r"\bmacro\s", seg):
                    continue
                for c in call.finditer(seg):
                    rep.add("WARN", "prefix", "{}:{}".format(path, ln),
                            "call package macros as datavault4dbt.{}(...)".format(c.group(1)))


def check_docs_folder(repo, rep, in_scope, all_mode):
    for full in repo.files("docs", ".md"):
        path = repo.rel(full)
        if not (all_mode or in_scope(path)):
            continue
        level = "WARN" if in_scope(path) else "INFO"
        with open(full, encoding="utf-8") as fh:
            text = fh.read()
        num = re.match(r"^(\d+)_", os.path.basename(path))
        pos = re.search(r"^sidebar_position:\s*(\d+)", text, re.M)
        if num and pos and int(num.group(1)) != int(pos.group(1)):
            rep.add(level, "docs", path, "sidebar_position {} does not match the file prefix {}".format(pos.group(1), num.group(1)))
        for link in MD_LINK_RE.findall(text):
            if re.match(r"^(https?:|mailto:|#)", link):
                continue
            target = link.split("#")[0]
            if target and not os.path.exists(os.path.normpath(os.path.join(os.path.dirname(full), target))):
                rep.add(level, "docs", path, "relative link does not resolve: {}".format(link))


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def find_root():
    try:
        root = run(["git", "rev-parse", "--show-toplevel"], os.getcwd()).strip()
    except RuntimeError:
        root = os.getcwd()
    project = os.path.join(root, "dbt_project.yml")
    if not os.path.isfile(project) or not re.search(r"^name:\s*['\"]?datavault4dbt", open(project).read(), re.M):
        sys.stderr.write("Run this inside the datavault4dbt source repository.\n")
        sys.exit(2)
    return root


def resolve_base(root, base):
    candidates = [base] if base else ["origin/main", "upstream/main", "main"]
    for cand in candidates:
        if subprocess.run(["git", "rev-parse", "--verify", "-q", cand], cwd=root,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
            return run(["git", "merge-base", "HEAD", cand], root).strip(), cand
    sys.stderr.write("Could not resolve a base revision; pass --base.\n")
    sys.exit(2)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--base", help="revision to compare against (default: merge base with origin/main)")
    ap.add_argument("--all", action="store_true", help="scan the whole package, report the backlog as INFO")
    args = ap.parse_args()

    root = find_root()
    repo = Repo(root)
    rep = Report()

    if args.all:
        changes = None
        def in_scope(_path):
            return False
        scope = "full scan, backlog shown as INFO"
    else:
        base_sha, base_name = resolve_base(root, args.base)
        changes = Changes(root, base_sha)
        if not changes.files:
            print("No changes against {} ({}).".format(base_name, base_sha[:8]))
            sys.exit(0)
        def in_scope(path):
            return path in changes.files
        scope = "{} changed files against {} ({})".format(len(changes.files), base_name, base_sha[:8])

    check_dispatch_coverage(repo, rep, in_scope)
    check_signatures(repo, rep, in_scope, changes)
    check_yml(repo, rep, in_scope, changes)
    check_naming(repo, rep, in_scope, changes)
    check_parity(repo, rep, changes)
    check_md_docs(repo, rep, in_scope)
    check_vars(repo, rep, in_scope)
    check_prefix(repo, rep, changes)
    check_docs_folder(repo, rep, in_scope, args.all)

    if not args.all:
        rep.items = [i for i in rep.items if i[0] != "INFO"]
    rep.print_and_exit(scope)


if __name__ == "__main__":
    main()
