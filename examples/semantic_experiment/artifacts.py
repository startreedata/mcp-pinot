"""Read and verify the same benchmark inputs at preparation and plan replay."""

import hashlib
from pathlib import Path
from typing import Any

from mcp_pinot.semantic.evaluation import CasesError, _parse, _read

BENCHMARK_FORMAT = "pinot.semantic.benchmark/v1"
# The source rows and the models, pinned apart from the cases, which may grow.
INPUT_PINS = {
    "data/": "benchmark_data_sha256",
    "models/": "benchmark_models_sha256",
}


def folder_sha(folder: Path) -> str:
    """One SHA-256 over the relative path and content of every file of a folder."""
    lines = "".join(
        f"{path.relative_to(folder).as_posix()}\0"
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}\n"
        for path in sorted(folder.rglob("*"), key=lambda p: p.as_posix())
        if path.is_file()
    )
    return hashlib.sha256(lines.encode()).hexdigest()


def benchmark_inputs(root: Path) -> tuple[dict[str, Any], dict[str, str]]:
    """Return the checked manifest and the digests pinned by prepare."""
    data = _read(root / "manifest.json", 20_000_000)
    stated = _parse(data)
    if not isinstance(stated, dict) or stated.get("format") != BENCHMARK_FORMAT:
        raise CasesError([f"{root}/manifest.json isn't {BENCHMARK_FORMAT}"])
    if problems := _check_files(root, stated):
        raise CasesError(problems)
    from examples.semantic_benchmark.build import corpus_sha

    pins = {
        "benchmark_manifest_sha256": hashlib.sha256(data).hexdigest(),
        "benchmark_corpus_sha256": stated["corpus_sha256"],
    }
    for prefix, key in INPUT_PINS.items():
        files = stated["files"]
        if part := {n: sha for n, sha in files.items() if n.startswith(prefix)}:
            pins[key] = corpus_sha(part)
    return stated, pins


def _check_files(root: Path, stated: dict[str, Any]) -> list[str]:
    # Reuse the benchmark's own digest, rather than a second copy of it.
    from examples.semantic_benchmark.build import corpus_sha

    files = stated.get("files")
    if not isinstance(files, dict) or not files:
        return ["the benchmark manifest lists no files"]
    found = []
    base = root.resolve()
    for name, sha in sorted(files.items()):
        target = (root / name).resolve()
        if not target.is_relative_to(base):
            found.append(f"{name} is outside the benchmark folder")
        elif not target.is_file():
            found.append(f"{name} is missing")
        elif hashlib.sha256(target.read_bytes()).hexdigest() != sha:
            found.append(f"{name} doesn't match its hash in the benchmark manifest")
    if stated.get("corpus_sha256") != corpus_sha(files):
        found.append("corpus_sha256 doesn't match the file hashes")
    if "cases.json" not in files or stated.get("cases_sha256") != files["cases.json"]:
        found.append("cases_sha256 isn't the hash of cases.json")
    return found
