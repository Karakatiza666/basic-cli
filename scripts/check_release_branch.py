#!/usr/bin/env python3
"""Publish threaded-cli from its own branch; `main` tracks upstream basic-cli and is never published."""
import argparse
import re

RELEASE_BRANCH = "threaded-cli"


def check_release_branch(version: str, ref_type: str, ref_name: str) -> None:
    if ref_type != "branch":
        raise ValueError("Releases must be dispatched from a branch")
    if ref_name == "main":
        raise ValueError(f"main tracks upstream basic-cli: publish from {RELEASE_BRANCH}")
    if ref_name != RELEASE_BRANCH and not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+-rc[1-9][0-9]*", version):
        raise ValueError(f"Only X.Y.Z-rcN may be published from a branch other than {RELEASE_BRANCH}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("version", "ref-type", "ref-name"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    try:
        check_release_branch(args.version, args.ref_type, args.ref_name)
    except ValueError as error:
        parser.exit(1, str(error) + "\n")


if __name__ == "__main__":
    main()
