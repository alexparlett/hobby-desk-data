#!/usr/bin/env python3
"""
Manifest Generator for Hobby Desk Paint Data

Scans all paint JSON files, computes hashes, and generates manifest.json
Run with: python scripts/generate_manifest.py
Check only (exit 1 if manifest.json is out of date, nothing written):
    python scripts/generate_manifest.py --check
"""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).parent.parent
MANIFEST_PATH = ROOT_DIR / "manifest.json"

# Directories to skip
SKIP_DIRS = {".git", "node_modules", "scripts", ".github", "__pycache__"}

# Files to skip (cache files, etc.)
SKIP_FILES = {".ak_set_skus_cache.json"}

# Brand name mappings
BRAND_MAP = {
    "ak-interactive": "AK Interactive",
    "army-painter": "The Army Painter",
    "colour-forge": "Colour Forge",
    "games-workshop": "Games Workshop",
    "monument-hobbies": "Monument Hobbies",
    "two-thin-coats": "Two Thin Coats",
    "vallejo": "Vallejo",
}


def get_commit_hash() -> str:
    """Get the current git commit hash."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=ROOT_DIR,
            capture_output=True,
            text=True,
            check=True,
        )
        return result.stdout.strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return "unknown"


def compute_file_hash(file_path: Path) -> str:
    """Compute SHA256 hash of file contents."""
    with open(file_path, "rb") as f:
        hash_value = hashlib.sha256(f.read()).hexdigest()
    return f"sha256:{hash_value}"


def format_brand_name(dir_name: str) -> str:
    """Convert directory name to display brand name."""
    if dir_name in BRAND_MAP:
        return BRAND_MAP[dir_name]
    return " ".join(word.capitalize() for word in dir_name.split("-"))


def extract_range_name(paints: list) -> str:
    """Extract range name from first paint in list."""
    if paints and isinstance(paints[0], dict) and "range" in paints[0]:
        return paints[0]["range"]
    return "Unknown"


def find_paint_files() -> list[dict]:
    """Find all paint JSON files in the repository."""
    files = []

    for root, dirs, filenames in os.walk(ROOT_DIR):
        # Filter out directories we want to skip
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS]

        for filename in filenames:
            if filename.endswith(".json") and filename != "manifest.json" and filename not in SKIP_FILES:
                full_path = Path(root) / filename
                relative_path = full_path.relative_to(ROOT_DIR)
                brand_dir = relative_path.parts[0] if relative_path.parts else ""

                files.append(
                    {
                        "full_path": full_path,
                        "relative_path": str(relative_path),
                        "brand_dir": brand_dir,
                    }
                )

    return files


def build_manifest() -> dict:
    """Build the manifest from the paint files on disk, without writing it."""
    print("Scanning for paint files...")
    paint_files = find_paint_files()
    print(f"Found {len(paint_files)} paint files")

    manifest_files = []
    total_paints = 0

    for file_info in paint_files:
        print(f"Processing: {file_info['relative_path']}")

        try:
            with open(file_info["full_path"], "r", encoding="utf-8") as f:
                paints = json.load(f)

            if not isinstance(paints, list):
                print("  Skipping: not an array of paints")
                continue

            brand = format_brand_name(file_info["brand_dir"])
            range_name = extract_range_name(paints)
            file_hash = compute_file_hash(file_info["full_path"])
            paint_count = len(paints)

            manifest_files.append(
                {
                    "brand": brand,
                    "range": range_name,
                    "path": file_info["relative_path"],
                    "hash": file_hash,
                    "paintCount": paint_count,
                }
            )

            total_paints += paint_count
            print(f"  Brand: {brand}, Range: {range_name}, Paints: {paint_count}")

        except json.JSONDecodeError as e:
            print(f"  Error parsing JSON: {e}")
        except Exception as e:
            print(f"  Error processing: {e}")

    # Sort files by brand, then range
    manifest_files.sort(key=lambda x: (x["brand"], x["range"]))

    manifest = {
        "version": 1,
        "commitHash": get_commit_hash(),
        "generatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "totalPaints": total_paints,
        "files": manifest_files,
    }
    return manifest


def generate_manifest() -> dict:
    """Generate and write the manifest file."""
    manifest = build_manifest()

    with open(MANIFEST_PATH, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
        f.write("\n")

    print(f"\nManifest generated: {MANIFEST_PATH}")
    print(f"Total paints: {manifest['totalPaints']}")
    print(f"Total files: {len(manifest['files'])}")

    return manifest


def check_manifest() -> bool:
    """Return True if manifest.json matches the paint files on disk.

    commitHash and generatedAt are ignored: they change on every run.
    """
    expected = build_manifest()
    try:
        with open(MANIFEST_PATH, "r", encoding="utf-8") as f:
            current = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError) as e:
        print(f"\nmanifest.json is missing or invalid: {e}")
        return False

    keys = ("version", "totalPaints", "files")
    stale = [k for k in keys if current.get(k) != expected[k]]
    if not stale:
        print("\nmanifest.json is up to date.")
        return True

    print(f"\nmanifest.json is out of date ({', '.join(stale)} differ).")
    current_files = {f["path"]: f for f in current.get("files", [])}
    expected_files = {f["path"]: f for f in expected["files"]}
    for path in sorted(current_files.keys() | expected_files.keys()):
        if path not in current_files:
            print(f"  missing: {path}")
        elif path not in expected_files:
            print(f"  no longer exists: {path}")
        elif current_files[path] != expected_files[path]:
            print(f"  stale entry: {path}")
    print("Run `python scripts/generate_manifest.py` and commit manifest.json.")
    return False


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate manifest.json for the paint data.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Exit 1 if manifest.json is out of date, without writing it.",
    )
    args = parser.parse_args()
    if args.check:
        sys.exit(0 if check_manifest() else 1)
    generate_manifest()
