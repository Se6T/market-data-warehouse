"""Remove explicitly reviewed, unused DuckDB bundles; default to a dry run."""
from __future__ import annotations

import argparse
import os
import re
import stat
from pathlib import Path

from scripts.refresh_all_and_rebuild import (
    RefreshFailure,
    _recovery_marker,
    _reject_symlink_components,
    _warehouse_refresh_lock,
    resolve_current_bundle,
)


_GENERATION = re.compile(r"[0-9a-f]{32}")
_MEMBERS = {"market.duckdb", "manifest.json"}


def _live_generations(root: Path) -> set[str]:
    """Protect open descriptors, mappings, and cwd of visible Linux processes."""
    prefix = f"{root}/"
    used: set[str] = set()

    def protect(value: str) -> None:
        if prefix in value:
            match = _GENERATION.match(value.split(prefix, 1)[1])
            if match:
                used.add(match.group())

    for process in Path("/proc").iterdir():
        if not process.name.isdecimal():
            continue
        for name in ("cwd", "root", "exe"):
            try:
                protect(os.readlink(process / name))
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                continue
        try:
            for fd in (process / "fd").iterdir():
                try:
                    protect(os.readlink(fd))
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    continue
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
        try:
            with (process / "maps").open(errors="replace") as mappings:
                for line in mappings:
                    protect(line)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
    return used


def _safe_snapshot(bundle: Path, device: int) -> bool:
    info = bundle.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_dev != device
            or info.st_uid != os.geteuid() or info.st_mode & 0o022):
        return False
    if {entry.name for entry in bundle.iterdir()} != _MEMBERS:
        return False
    for name in _MEMBERS:
        info = (bundle / name).lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_dev != device
                or info.st_uid != os.geteuid() or info.st_nlink != 1):
            return False
    return True


def _mountpoints() -> set[Path]:
    return {
        Path(re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), line.split()[4]))
        for line in Path("/proc/self/mountinfo").read_text().splitlines()
    }


def prune(warehouse: Path, approved: set[str], *, apply: bool = False) -> list[str]:
    """Prune only exact IDs already checked for durable references by the operator.

    Run in a maintenance window: unrelated processes may start after the scan,
    and process inspection cannot identify every out-of-process saved reference.
    """
    if any(_GENERATION.fullmatch(name) is None for name in approved):
        raise RefreshFailure("the reviewed list contains an invalid generation ID")
    warehouse = warehouse.absolute()
    publication = warehouse / "duckdb"
    root = publication / "bundles"
    pointer = publication / "current"
    _reject_symlink_components(root, "bundle pruning root")
    with _warehouse_refresh_lock(warehouse):
        if os.path.lexists(_recovery_marker(pointer)):
            raise RefreshFailure("bundle recovery is pending; refusing to prune")
        current = resolve_current_bundle(pointer / "market.duckdb", pointer / "manifest.json")
        protected = {current.root.name} | _live_generations(root)
        # Preserve rollback aliases or other publication pointers, not just current.
        for entry in publication.iterdir():
            if entry.is_symlink():
                resolved = entry.resolve()
                if resolved.is_relative_to(root) and resolved != root:
                    protected.add(resolved.relative_to(root).parts[0])
        mounts = _mountpoints()
        approved_paths = {root / name for name in approved - protected}
        if any(m in approved_paths or not approved_paths.isdisjoint(m.parents) for m in mounts):
            raise RefreshFailure("nested mount in reviewed snapshot set")
        device = root.stat().st_dev
        unused = [p for p in sorted(approved_paths) if os.path.lexists(p) and _safe_snapshot(p, device)]
        if apply:
            if (pointer.resolve(strict=True) != current.root
                    or os.path.lexists(_recovery_marker(pointer))):
                raise RefreshFailure("publication changed during review; refusing to prune")
            live = _live_generations(root)
            unused = [p for p in unused if p.name not in live]
            for bundle in unused:
                if not _safe_snapshot(bundle, device):
                    raise RefreshFailure("snapshot changed during pruning")
                for name in sorted(_MEMBERS):
                    (bundle / name).unlink()
                bundle.rmdir()
        return [p.name for p in unused]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--warehouse", type=Path, default=Path.home() / "market-warehouse")
    parser.add_argument("--reviewed-unused", type=Path, required=True,
                        help="text file of exact generation IDs verified unused, one per line")
    parser.add_argument("--apply", action="store_true", help="delete instead of listing candidates")
    args = parser.parse_args()
    approved = set(args.reviewed_unused.read_text(encoding="utf-8").split())
    try:
        changed = prune(args.warehouse, approved, apply=args.apply)
    except (OSError, RefreshFailure) as error:
        parser.exit(1, f"Snapshot pruning stopped: {error}\n")
    for name in changed:
        print(name)
    print(f"{'Removed' if args.apply else 'Eligible'}: {len(changed)} of {len(approved)} reviewed IDs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
