#!/usr/bin/env python3
"""Prints the licenses of the crates that attnx for a target is built from.

    scripts/licenses.py TARGET

The text of a crate that comes without one is in scripts/licenses, from the repository of the crate.
"""

import json
import pathlib
import subprocess
import sys

NAMES = ("licen", "copying", "copyright", "notice", "unlicense")
KEPT = pathlib.Path(__file__).parent / "licenses"

metadata = json.loads(
    subprocess.check_output(
        ["cargo", "metadata", "--format-version=1", "--locked", "--filter-platform", sys.argv[1]]
    )
)
packages = {package["id"]: package for package in metadata["packages"]}
needs = {
    node["id"]: [
        dep["pkg"] for dep in node["deps"] if any(kind["kind"] is None for kind in dep["dep_kinds"])
    ]
    for node in metadata["resolve"]["nodes"]
}

inside, left = set(), [id for id, package in packages.items() if package["name"] == "attnx"]
while left:
    id = left.pop()
    if id not in inside:
        inside.add(id)
        left += needs[id]

crates_by_text = {}
for id in inside:
    package = packages[id]
    if package["source"] is None:
        continue
    crate = f"{package['name']} {package['version']} ({package['license']}) {package['repository'] or ''}"
    folder = pathlib.Path(package["manifest_path"]).parent
    files = [file for file in sorted(folder.iterdir()) if file.name.lower().startswith(NAMES) and file.is_file()]
    files = files or list(KEPT.glob(f"{package['name'].split('_')[0]}.txt"))
    if not files:
        sys.exit(f"{crate} comes without the text of its license. Put it in scripts/licenses.")
    for file in files:
        text = file.read_text(errors="replace").strip()
        crates_by_text.setdefault(text, []).append(crate.strip())

for text, crates in sorted(crates_by_text.items(), key=lambda entry: min(entry[1])):
    print("=" * 80, *sorted(crates), sep="\n")
    print("", text, "", sep="\n")
