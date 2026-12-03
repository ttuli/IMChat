#!/usr/bin/env python3
"""Compute affected Nexus Docker services from changed file paths via Go import graph."""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections import defaultdict, deque
from pathlib import Path

GLOBAL_FULL_BUILD_FILES = {
    "go.mod",
    "go.sum",
    "Dockerfile",
    "docker-bake.hcl",
    ".dockerignore",
}

NON_TARGET_GOOS = {
    "aix",
    "android",
    "darwin",
    "dragonfly",
    "freebsd",
    "illumos",
    "ios",
    "js",
    "netbsd",
    "openbsd",
    "plan9",
    "solaris",
    "wasip1",
    "windows",
}

NON_TARGET_GOARCH = {
    "386",
    "arm",
    "arm64",
    "loong64",
    "mips",
    "mips64",
    "mips64le",
    "mipsle",
    "ppc64",
    "ppc64le",
    "riscv64",
    "s390x",
    "wasm",
}

ALL_KNOWN_GOOS = NON_TARGET_GOOS | {"linux"}
ALL_KNOWN_GOARCH = NON_TARGET_GOARCH | {"amd64"}


def parse_go_module(repo_root: Path) -> str:
    go_mod = repo_root / "go.mod"
    for line in go_mod.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^\s*module\s+(\S+)", line)
        if m:
            return m.group(1)
    raise RuntimeError("failed to parse module name from go.mod")


def parse_dockerfile_services(repo_root: Path) -> dict[str, str]:
    content = (repo_root / "Dockerfile").read_text(encoding="utf-8")
    pattern = re.compile(r"-o\s+/out/([a-zA-Z0-9_-]+)\s+\./([a-zA-Z0-9_/-]+)")
    services: dict[str, str] = {}
    for name, cmd_dir in pattern.findall(content):
        services[name] = cmd_dir.strip("/")
    return services


def parse_bake_services(repo_root: Path) -> dict[str, str]:
    content = (repo_root / "docker-bake.hcl").read_text(encoding="utf-8")
    pattern = re.compile(r'\{\s*name\s*=\s*"([^"]+)"\s*,\s*etc\s*=\s*"([^"]+)"\s*\}')
    services: dict[str, str] = {}
    for name, etc_dir in pattern.findall(content):
        services[name] = etc_dir.strip("/")
    return services


def is_target_go_filename(filename: str) -> bool:
    if not filename.endswith(".go") or filename.endswith("_test.go"):
        return False
    stem = filename[:-3]
    parts = stem.split("_")
    if len(parts) >= 3 and parts[-2] in ALL_KNOWN_GOOS and parts[-1] in ALL_KNOWN_GOARCH:
        return parts[-2] == "linux" and parts[-1] == "amd64"
    if len(parts) >= 2:
        last = parts[-1]
        if last in NON_TARGET_GOOS or last in NON_TARGET_GOARCH:
            return False
    return True


def has_ignored_build_tag(src: str) -> bool:
    for line in src.splitlines():
        stripped = line.strip()
        if stripped.startswith("package "):
            break
        if stripped.startswith("//go:build "):
            expr = stripped[len("//go:build "):].strip()
            if expr == "ignore" or expr == "!linux":
                return True
        elif stripped.startswith("// +build "):
            tags = stripped[len("// +build "):].split()
            if "ignore" in tags or "!linux" in tags:
                return True
    return False


def strip_go_comments(src: str) -> str:
    out: list[str] = []
    i = 0
    n = len(src)
    while i < n:
        ch = src[i]
        nxt = src[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
            continue
        if ch == "/" and nxt == "*":
            i += 2
            while i + 1 < n and not (src[i] == "*" and src[i + 1] == "/"):
                if src[i] == "\n":
                    out.append("\n")
                i += 1
            i += 2
            continue
        if ch == '"':
            out.append(ch)
            i += 1
            while i < n:
                c = src[i]
                out.append(c)
                i += 1
                if c == "\\" and i < n:
                    out.append(src[i])
                    i += 1
                elif c == '"':
                    break
            continue
        if ch == "'":
            out.append(ch)
            i += 1
            while i < n:
                c = src[i]
                out.append(c)
                i += 1
                if c == "\\" and i < n:
                    out.append(src[i])
                    i += 1
                elif c == "'":
                    break
            continue
        if ch == "`":
            out.append(ch)
            i += 1
            while i < n:
                c = src[i]
                out.append(c)
                i += 1
                if c == "`":
                    break
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def extract_imports(src: str) -> list[str]:
    clean = strip_go_comments(src)
    imports: list[str] = []

    # Grouped imports: import ( ... )
    group_re = re.compile(r"\bimport\s*\((.*?)\)", re.DOTALL)
    for group in group_re.findall(clean):
        for spec in re.findall(r'["`]([^"`]+)["`]', group):
            imports.append(spec)

    # Remove grouped imports before matching single-line imports
    no_groups = group_re.sub("", clean)
    single_re = re.compile(r'\bimport\s+(?:[A-Za-z_][A-Za-z0-9_]*|\.|_)?\s*["`]([^"`]+)["`]')
    for spec in single_re.findall(no_groups):
        imports.append(spec)

    return imports


def scan_internal_imports(repo_root: Path, module_path: str) -> dict[str, set[str]]:
    pkg_imports: dict[str, set[str]] = defaultdict(set)
    prefix = module_path + "/"

    for dirpath, dirnames, filenames in os.walk(repo_root):
        dirnames[:] = [d for d in dirnames if d not in {".git", "node_modules", "vendor"}]
        rel_dir = os.path.relpath(dirpath, repo_root).replace(os.sep, "/")
        for fname in filenames:
            if not is_target_go_filename(fname):
                continue
            fpath = Path(dirpath) / fname
            try:
                src = fpath.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            if has_ignored_build_tag(src):
                continue
            for imp in extract_imports(src):
                if imp == module_path:
                    pkg_imports[rel_dir].add(".")
                elif imp.startswith(prefix):
                    pkg_imports[rel_dir].add(imp[len(prefix):].strip("/"))
    return pkg_imports


def compute_service_deps(
    service_cmd: dict[str, str], pkg_imports: dict[str, set[str]]
) -> dict[str, set[str]]:
    service_deps: dict[str, set[str]] = {}
    for svc, entry_pkg in service_cmd.items():
        visited: set[str] = {entry_pkg}
        queue: deque[str] = deque([entry_pkg])
        while queue:
            cur = queue.popleft()
            for dep in pkg_imports.get(cur, ()):
                if dep not in visited:
                    visited.add(dep)
                    queue.append(dep)
        service_deps[svc] = visited
    return service_deps


def main() -> int:
    parser = argparse.ArgumentParser(description="Find Nexus services affected by changed files.")
    parser.add_argument("--dump-deps", action="store_true", help="Print transitive IM2/... deps per service.")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    module_path = parse_go_module(repo_root)
    service_cmd = parse_dockerfile_services(repo_root)
    service_etc = parse_bake_services(repo_root)

    if not service_cmd or set(service_cmd.keys()) != set(service_etc.keys()):
        print(
            f"service mismatch between Dockerfile ({sorted(service_cmd)}) and docker-bake.hcl ({sorted(service_etc)})",
            file=sys.stderr,
        )
        return 1

    pkg_imports = scan_internal_imports(repo_root, module_path)
    service_deps = compute_service_deps(service_cmd, pkg_imports)

    if args.dump_deps:
        for svc in sorted(service_deps):
            deps = sorted(
                module_path if d == "." else f"{module_path}/{d}"
                for d in service_deps[svc]
            )
            print(f"{svc}: {','.join(deps)}")
        return 0

    changed_lines = [line.strip() for line in sys.stdin if line.strip()]
    affected: set[str] = set()

    for raw in changed_lines:
        path = raw.replace("\\", "/").lstrip("./")
        if not path:
            continue
        if path in GLOBAL_FULL_BUILD_FILES:
            print("__ALL__")
            return 0

        for svc, etc_dir in service_etc.items():
            if path == etc_dir or path.startswith(etc_dir + "/"):
                affected.add(svc)

        if path.endswith(".go") and not path.endswith("_test.go"):
            pkg_dir = os.path.dirname(path) or "."
            for svc, deps in service_deps.items():
                if pkg_dir in deps:
                    affected.add(svc)

    for svc in sorted(affected):
        print(svc)
    return 0


if __name__ == "__main__":
    sys.exit(main())
