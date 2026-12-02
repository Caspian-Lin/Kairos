"""Sync QFace and local NapCat/QQNT reaction definitions to the Kairos catalog."""

import argparse
import json
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile

import httpx

from kairos.config import load_bot_profile, load_global_config
from kairos.harness.emoji_catalog import EmojiIndex, EmojiKey, load_emoji_index, parse_emoji_index
from kairos.models import EmojiCatalogEntry

_QFACE_INDEX = (
    "https://raw.githubusercontent.com/koishijs/QFace/master/public/assets/qq_emoji/_index.v2.json"
)
_LOCAL_FILENAMES = ("face_config.json", "default_config.json")


def _local_entries(paths: list[Path]) -> list[EmojiCatalogEntry]:
    entries = []
    for path in paths:
        files = (
            sorted(file for name in _LOCAL_FILENAMES for file in path.rglob(name))
            if path.is_dir()
            else [path]
        )
        if not files:
            raise ValueError(f"No emoji definition files in {path}")
        for file in files:
            entries.extend(load_emoji_index(file, source="napcat").entries)
    return entries


def _write_index(output: Path, entries: list[EmojiCatalogEntry], removed: set[EmojiKey]) -> None:
    rows = [
        entry.model_dump(include={"emoji_id", "emoji_type", "name", "mood", "source"})
        for entry in entries
    ]
    blocked = [
        {"emoji_id": emoji_id, "emoji_type": emoji_type} for emoji_id, emoji_type in sorted(removed)
    ]
    output.parent.mkdir(parents=True, exist_ok=True)
    temp_path = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=output.parent, delete=False
        ) as temporary:
            temp_path = Path(temporary.name)
            json.dump(
                {"emojis": rows, "removed_emoji_keys": blocked},
                temporary,
                ensure_ascii=False,
                indent=2,
            )
            temporary.write("\n")
        temp_path.replace(output)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        help="Override the active preset's catalog path in config/global.yaml",
    )
    qface = parser.add_mutually_exclusive_group()
    qface.add_argument("--qface-index", type=Path, help="Read a local copy of the QFace index")
    qface.add_argument("--offline", action="store_true", help="Use only existing and local data")
    parser.add_argument(
        "--napcat",
        type=Path,
        action="append",
        default=[],
        help="Read a face_config.json, default_config.json, or directory containing them",
    )
    args = parser.parse_args()

    try:
        output = args.output
        if output is None:
            profile = load_bot_profile(load_global_config("config/global.yaml"))
            output = Path(profile.emoji_catalog.qface_index_path)
        previous = load_emoji_index(output) if output.is_file() else EmojiIndex([], set())
        local = _local_entries(args.napcat)
        upstream = None
        if args.qface_index is not None:
            upstream = load_emoji_index(args.qface_index)
        elif not args.offline:
            try:
                response = httpx.get(_QFACE_INDEX, timeout=15, follow_redirects=True)
                response.raise_for_status()
                upstream = parse_emoji_index(response.json())
            except (httpx.HTTPError, ValueError, RecursionError) as error:
                if not previous.entries and not local:
                    raise ValueError(f"QFace sync failed ({type(error).__name__})") from None
                print(
                    f"QFace unavailable ({type(error).__name__}); using local data.",
                    file=sys.stderr,
                )

        merged = {
            (entry.emoji_id, entry.emoji_type): entry
            for entry in previous.entries
            if upstream is None or entry.source == "napcat"
        }
        removed = upstream.removed if upstream is not None else previous.removed
        for entry in [*local, *(upstream.entries if upstream is not None else [])]:
            merged[(entry.emoji_id, entry.emoji_type)] = entry
        if not merged and not removed:
            raise ValueError("No emoji definitions found")
        ordered = sorted(
            (entry for key, entry in merged.items() if key not in removed),
            key=lambda entry: (entry.emoji_type, int(entry.emoji_id)),
        )
        _write_index(output, ordered, removed)
    except (OSError, ValueError, RecursionError) as error:
        print(f"Could not sync emoji catalog: {error}", file=sys.stderr)
        return 1
    print(f"Synced {len(ordered)} emoji definitions to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
