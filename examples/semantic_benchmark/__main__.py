"""The command line of the benchmark: ``build``, ``check``, ``summary``, ``load`` and
``seal``.

Run it from the checkout as ``python -m examples.semantic_benchmark``.
"""

import argparse
from collections import Counter
from collections.abc import Sequence
import json
from pathlib import Path
import sys

from . import build
from .load import load
from .study import seal


def main(argv: Sequence[str]) -> int:
    """Run a command. Returns 0, or 2 for a corpus or folder that can't be used."""
    parser = argparse.ArgumentParser(prog="python -m examples.semantic_benchmark")
    commands = parser.add_subparsers(dest="command", required=True)
    made = commands.add_parser("build", help="write cases, models, data and manifest")
    made.add_argument("--output", type=Path, required=True)
    made.add_argument(
        "--force", action="store_true", help="write into a folder that has other files"
    )
    checked = commands.add_parser("check", help="verify a written build")
    checked.add_argument("output", type=Path)
    commands.add_parser("summary", help="print counts and hashes, write nothing")
    loaded = commands.add_parser("load", help="add the tables to a local Pinot")
    loaded.add_argument("output", type=Path)
    loaded.add_argument("--controller", default="http://localhost:9000")
    sealed = commands.add_parser("seal", help="freeze a folder of reviewed questions")
    sealed.add_argument("folder", type=Path, help="has study.json, models/ and data/")
    args = parser.parse_args(argv)
    try:
        if args.command == "build":
            written = build.write(args.output, force=args.force)
            stated = json.loads(written["manifest.json"])
            print(f"Wrote {len(written)} files to {args.output}.")
            print(f"cases_sha256 {stated['cases_sha256']}")
            print(f"corpus_sha256 {stated['corpus_sha256']}")
            return 0
        if args.command == "seal":
            stated = seal(args.folder)
            print(f"Sealed {len(stated['cases'])} cases, {stated['counts']}.")
            print(f"cases_sha256 {stated['cases_sha256']}")
            print(f"corpus_sha256 {stated['corpus_sha256']}")
            return 0
        if args.command == "load":
            print("\n".join(load(args.output, args.controller)))
            return 0
        if args.command == "check":
            found = build.check(args.output)
            for line in found:
                print(line, file=sys.stderr)
            if not found:
                print(f"{args.output} matches its manifest and this checkout.")
            return 2 if found else 0
        found = build.problems()
        for line in found:
            print(line, file=sys.stderr)
        counts = Counter(entry.category for entry in build.CASES)
        print(json.dumps({"cases": len(build.CASES), "counts": counts}, indent=2))
        return 2 if found else 0
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
