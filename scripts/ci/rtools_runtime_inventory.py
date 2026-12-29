#!/usr/bin/env python3
"""Inventory how an Rtools installation selects its pthread runtime on Windows CI.

The goal is to establish which pthread runtime the selected Rtools GCC driver
picks and whether its own matching import/static libraries and runtime DLLs are
present. This records facts only, it never concludes that an arbitrary MSYS2 DLL
is ABI-compatible, and it never compiles or links anything (driver calls use
-### dry runs and the macro query runs the preprocessor only).
"""

import json
import os
from pathlib import Path
import subprocess
import sys

# Default to Rtools42, CI selects each installation through RTOOLS_TARGET_ROOT.
DEFAULT_ROOT = "C:/rtools42/x86_64-w64-mingw32.static.posix"
LIBGCC_RUNTIME_DLL = "libgcc_s_seh-1.dll"  # typos:ignore

# Driver -print-file-name= queries. A bare filename echoed back means the driver
# could not resolve the name, anything with a separator is a real resolution.
FILE_NAME_QUERIES = [
    "libwinpthread.a",
    "libpthread.a",
    "libwinpthread.dll.a",
    "libpthread.dll.a",
    "libwinpthread-1.dll",
    "libstdc++.a",
    "libstdc++.dll.a",
    LIBGCC_RUNTIME_DLL,
    "specs",
]

# Runtime DLLs and pthread files to enumerate under the target root only.
RUNTIME_DLL_NAMES = {"libwinpthread-1.dll", "libstdc++-6.dll", LIBGCC_RUNTIME_DLL, "libgcc_s_dw2-1.dll"}

# WINPTHREAD-related macros worth surfacing from the preprocessor dump.
PTHREAD_MACRO_NAMES = {
    "_REENTRANT",
    "__MINGW32__",
    "__MINGW64__",
    "__GTHREADS",
    "_GLIBCXX_HAS_GTHREADS",
    "_GLIBCXX_USE_PTHREAD_RWLOCK_T",
}


def run(command, log, timeout=120):
    """Run command, tee stdout+stderr to log, return (exit_code, output)."""
    print(subprocess.list2cmdline([str(c) for c in command]), flush=True)
    with log.open("w", encoding="utf8") as handle:
        with subprocess.Popen(
            [str(c) for c in command], stdin=subprocess.DEVNULL, stdout=handle, stderr=subprocess.STDOUT
        ) as process:
            try:
                code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                if os.name == "nt":
                    subprocess.run(
                        ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                        stdout=handle,
                        stderr=subprocess.STDOUT,
                        check=False,
                    )
                process.kill()
                process.wait()
                code = 124
                handle.write("\nInventory command timed out\n")
    output = log.read_text(encoding="utf8", errors="replace")
    print(f"Exit code: {code}, log: {log}", flush=True)
    return code, output


def resolve_file_name(gxx, name, log):
    """Record a -print-file-name= resolution as raw text, normalized path and existence."""
    code, output = run([gxx, f"-print-file-name={name}"], log, timeout=30)
    if code != 0:
        raise RuntimeError(f"File-name query for {name} failed with exit {code}")
    raw = output.strip().splitlines()[0].strip() if output.strip() else ""
    # The driver echoes the bare name when it cannot resolve the file.
    resolved = raw not in ("", name)
    normalized = os.path.normpath(raw) if resolved else None
    exists = bool(normalized) and Path(normalized).is_file()
    return {"query_exit": code, "raw": raw, "resolved": resolved, "normalized": normalized, "exists": exists}


def main():
    root = Path(os.environ.get("RTOOLS_TARGET_ROOT", DEFAULT_ROOT))
    out = Path.cwd() / "runtime-inventory"
    out.mkdir(exist_ok=True)
    gxx = root / "bin" / "g++.exe"
    ar = root / "bin" / "ar.exe"

    summary = {"root": str(root), "compiler": str(gxx), "ar": str(ar)}
    try:
        if not gxx.is_file():
            raise FileNotFoundError(f"Rtools compiler not found at {gxx}")
        summary["compiler_present"] = True

        version_file = root / ".version"
        if version_file.is_file():
            summary["root_version_file"] = version_file.read_text(encoding="utf8", errors="replace").strip()
            print(f".version: {summary['root_version_file']}", flush=True)

        # Identify the driver. A failed required query is a hard error.
        summary["queries"] = {}
        required = {
            "version": ["--version"],
            "verbose": ["-v"],
            "dumpmachine": ["-dumpmachine"],
            "dumpfullversion": ["-dumpfullversion"],
            "search_dirs": ["-print-search-dirs"],
            "dumpspecs": ["-dumpspecs"],
        }
        for key, flags in required.items():
            code, output = run([gxx, *flags], out / f"query-{key}.log", timeout=60)
            summary["queries"][key] = code
            if code != 0:
                raise RuntimeError(f"Required query '{gxx} {' '.join(flags)}' failed with exit {code}")
            if key in ("dumpmachine", "dumpfullversion"):
                summary[key] = output.strip()
                print(f"{key}: {summary[key]}", flush=True)
            if key == "verbose":
                for line in output.splitlines():
                    if line.startswith("Thread model:"):
                        summary["thread_model"] = line.split(":", 1)[1].strip()
                        print(line, flush=True)
        summary["version_first_line"] = (
            (out / "query-version.log").read_text(encoding="utf8", errors="replace").splitlines()[0].strip()
        )

        # Resolve each candidate library/spec via the driver's own search logic.
        summary["file_names"] = {}
        for name in FILE_NAME_QUERIES:
            safe = name.replace(".", "_").replace("+", "x")
            info = resolve_file_name(gxx, name, out / f"file-name-{safe}.log")
            summary["file_names"][name] = info
            marker = info["normalized"] if info["resolved"] else "(unresolved)"
            print(f"print-file-name {name}: exists={info['exists']} {marker}", flush=True)

        # Enumerate pthread files and known runtime DLLs under the target root only.
        inventory = []
        for path in sorted(root.rglob("*")):
            name = path.name.lower()
            if ("pthread" in name or name in RUNTIME_DLL_NAMES) and path.is_file():
                inventory.append({"path": str(path), "size": path.stat().st_size})
        summary["root_inventory"] = inventory
        print(f"Enumerated {len(inventory)} pthread/runtime files under {root}", flush=True)

        # List members of resolved static-archive candidates. A .a may be an
        # import library, so inspect rather than assume it is a static archive.
        summary["archive_members"] = {}
        if ar.is_file():
            for name in FILE_NAME_QUERIES:
                if not name.endswith(".a"):
                    continue
                info = summary["file_names"].get(name, {})
                if info.get("exists"):
                    safe = name.replace(".", "_").replace("+", "x")
                    code, output = run([ar, "t", info["normalized"]], out / f"ar-t-{safe}.log", timeout=60)
                    members = [line.strip() for line in output.splitlines() if line.strip()]
                    summary["archive_members"][name] = {
                        "ar_exit": code,
                        "member_count": len(members) if code == 0 else None,
                    }
                    print(f"ar t {name}: {len(members)} members (exit {code})", flush=True)
        else:
            print(f"ar not found at {ar}, skipping archive member listing", flush=True)

        # Driver dry runs: -### prints the sub-command line without running it,
        # revealing the automatic flags and library order the driver selects.
        source = out / "driver_probe.cpp"
        source.write_text("int main() { return 0; }\n", encoding="utf8")
        summary["driver"] = {}
        dry_runs = {
            "exe": ["-###", str(source), "-o", str(out / "driver.exe")],
            "exe_pthread": ["-###", "-pthread", str(source), "-o", str(out / "driver.exe")],
            "shared": ["-###", "-shared", str(source), "-o", str(out / "driver.dll")],
        }
        for key, flags in dry_runs.items():
            code, output = run([gxx, *flags], out / f"driver-{key}.log", timeout=60)
            summary["driver"][key] = {
                "exit_code": code,
                "link_commands": [line.strip() for line in output.splitlines() if "collect2" in line],
            }
            if code != 0:
                raise RuntimeError(f"Driver dry run {key} failed with exit {code}")

        # Preprocessor-only macro inventory: no object or binary is produced.
        code, output = run(
            [gxx, "-std=c++17", "-dM", "-E", "-x", "c++", "-include", "pthread.h", "-include", "shared_mutex", "-"],
            out / "macros.log",
            timeout=60,
        )
        summary["macros_exit"] = code
        if code == 0:
            selected = {}
            for line in output.splitlines():
                if line.startswith("#define "):
                    parts = line[len("#define ") :].split(" ", 1)
                    if "WINPTHREAD" in parts[0] or parts[0] in PTHREAD_MACRO_NAMES:
                        selected[parts[0]] = parts[1] if len(parts) > 1 else ""
            summary["pthread_macros"] = selected
            for macro, value in sorted(selected.items()):
                print(f"macro {macro} = {value}", flush=True)

        summary["ok"] = True
        return 0
    except Exception as error:
        summary["ok"] = False
        summary["error"] = str(error)
        print(f"Inventory failed: {error}", file=sys.stderr, flush=True)
        return 1
    finally:
        (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf8")
        print("RTOOLS_INVENTORY " + json.dumps(summary), flush=True)


if __name__ == "__main__":
    sys.exit(main())
