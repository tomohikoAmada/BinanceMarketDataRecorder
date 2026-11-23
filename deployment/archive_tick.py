"""One bounded pass through the existing archive transaction engine per market."""

import contextlib
import io
import json
import os
import resource
import sqlite3
import sys
from pathlib import Path
from time import time

RELEASE = Path(__file__).resolve().parent.parent
PROTOTYPE = RELEASE / "prototype"
PYTHON_SRC = RELEASE / "python/src"
for _p in (str(PROTOTYPE), str(PYTHON_SRC)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from partition_roots import (  # noqa: E402
    partition_metadata,
    partition_roots,
    reader_lock,
)

BLOCKED_EXIT_REASONS = {
    "TARGET_ABSENT",
    "TARGET_NOT_READY",
    "TARGET_LOW_SPACE",
}

_HEARTBEAT_PATH = Path("/var/log/sbmdr/.archive-heartbeat")
_HEARTBEAT_INTERVAL_SECONDS = 3600.0


def classify(exit_code, parsed):
    exit_reason = parsed.get("exit_reason")
    backlog = parsed.get("backlog_files_after")
    blocked = exit_reason in BLOCKED_EXIT_REASONS
    # A target outage is only a failure when verified data is waiting.
    stalled = blocked and bool(backlog)
    return {
        "exit_reason": exit_reason,
        "target_state": parsed.get("target_state"),
        "backlog_files_after": backlog,
        "blocked": blocked,
        "stalled": stalled,
        "failed_transactions": parsed.get("failed_transactions"),
        "failed": exit_code != 0 or stalled,
    }


def _partition_needs_archive(root: Path) -> bool:
    """Fast scandir + read-only SQLite check to skip idle partitions without heavy imports."""
    sealed_dir = root / "data/sealed"
    if sealed_dir.is_dir():
        with os.scandir(sealed_dir) as entries:
            for entry in entries:
                if not entry.name.startswith("."):
                    return True
    catalog = root / "state/catalog.sqlite"
    if not catalog.is_file():
        return False
    try:
        with contextlib.closing(
            sqlite3.connect(f"file:{catalog}?mode=ro", uri=True, timeout=5)
        ) as db:
            tables = {
                row[0]
                for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if "chunks" in tables:
                row = db.execute(
                    "SELECT 1 FROM chunks WHERE state IN "
                    "('SEALED','ARCHIVE_COPYING','ARCHIVE_VERIFYING','ARCHIVED_VERIFIED','LOCAL_DELETE_PENDING') "
                    "LIMIT 1"
                ).fetchone()
                if row is not None:
                    return True
            if "archive_transactions" in tables:
                row = db.execute(
                    "SELECT 1 FROM archive_transactions WHERE state != 'LOCAL_DELETED' LIMIT 1"
                ).fetchone()
                if row is not None:
                    return True
    except sqlite3.Error:
        return True
    return False


def _has_closed_hot_partition(container: Path) -> bool:
    for partition in partition_roots(container):
        try:
            meta = partition_metadata(partition)
        except ValueError:
            continue
        if meta.get("state") == "closed":
            return True
    return False


def _invoke_operations_in_process(argv: list[str]) -> tuple[int, str, str]:
    import operations

    old_argv = sys.argv
    out_buf = io.StringIO()
    err_buf = io.StringIO()
    exit_code = 0
    try:
        sys.argv = ["operations.py", *argv]
        with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
            operations.main()
    except SystemExit as exc:
        code = exc.code
        exit_code = int(code) if isinstance(code, int) else (1 if code else 0)
    except Exception as exc:
        exit_code = 1
        err_buf.write(f"{exc}\n")
    finally:
        sys.argv = old_argv
    return exit_code, out_buf.getvalue(), err_buf.getvalue()


def run_archive(root: Path, env: dict) -> dict:
    exit_code, stdout, stderr = _invoke_operations_in_process(["archive", str(root)])
    parsed = {}
    if stdout.strip():
        try:
            parsed = json.loads(stdout)
        except json.JSONDecodeError:
            parsed = {}
    return {
        "exit": exit_code,
        "stdout": stdout,
        "stderr": stderr,
        **classify(exit_code, parsed),
    }


def _has_archive_target(root: Path) -> bool:
    catalog = root / "state/catalog.sqlite"
    if not catalog.is_file():
        return False
    with contextlib.closing(
        sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
    ) as db:
        table = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='storage_targets'"
        ).fetchone()
        if table is None:
            return False
        row = db.execute("SELECT count(*) FROM storage_targets").fetchone()
        return bool(row and int(row[0]) > 0)


def ensure_archive_target(root: Path, target: Path | None, env: dict) -> dict:
    if _has_archive_target(root):
        return {"status": "registered"}
    if target is None:
        return {"status": "missing-target-mapping"}
    if not target.is_dir():
        return {"status": "target-unavailable"}
    exit_code, _stdout, stderr = _invoke_operations_in_process(
        ["register", str(root), "--target", str(target)]
    )
    if exit_code != 0 or not _has_archive_target(root):
        return {
            "status": "failed",
            "exit": exit_code,
            "stderr": stderr,
        }
    return {"status": "registered-now"}


def archive_partitions(root: Path, market: str, target: Path | None,
                       env: dict) -> tuple[list[dict], bool]:
    partitions: list[dict] = []
    failed = False
    with reader_lock(root, exclusive=True, blocking=False) as acquired:
        if not acquired:
            return [{"status": "busy-reader"}], False
        for partition in partition_roots(root):
            metadata = partition_metadata(partition)
            state = metadata.get("state")
            if state not in {"open", "closed"}:
                continue
            registration = ensure_archive_target(partition, target, env)
            if not _partition_needs_archive(partition) and registration["status"] in {"registered", "registered-now"}:
                partitions.append(
                    {
                        "partition_id": metadata["partition_id"],
                        "state": state,
                        "target_registration": registration,
                        "exit": 0,
                        "exit_reason": "IDLE_EMPTY",
                        "failed": False,
                    }
                )
                continue
            archived = run_archive(partition, env)
            failed |= archived["failed"] or registration["status"] == "failed"
            partitions.append(
                {
                    "partition_id": metadata["partition_id"],
                    "state": state,
                    "target_registration": registration,
                    **archived,
                }
            )
    return partitions, failed


def _should_write_idle_heartbeat(now_sec: float) -> bool:
    try:
        if _HEARTBEAT_PATH.is_file():
            last = float(_HEARTBEAT_PATH.read_text(encoding="utf-8").strip() or "0")
            if (now_sec - last) < _HEARTBEAT_INTERVAL_SECONDS:
                return False
        _HEARTBEAT_PATH.parent.mkdir(parents=True, exist_ok=True)
        _HEARTBEAT_PATH.write_text(f"{now_sec:.3f}\n", encoding="utf-8")
        return True
    except OSError:
        return False


def main():
    roots = json.loads(Path("/etc/sbmdr/roots.json").read_text())
    metadata_roots = {}
    metadata_path = Path("/etc/sbmdr/metadata-roots.json")
    if metadata_path.is_file():
        metadata_roots = json.loads(metadata_path.read_text())
    archive_targets = {}
    archive_targets_path = Path("/etc/sbmdr/archive-targets.json")
    if archive_targets_path.is_file():
        archive_targets = json.loads(archive_targets_path.read_text())
    started = time()
    failed = False
    had_activity = False
    reports = {}
    env = {**os.environ, "PYTHONPATH": str(RELEASE / "python/src")}
    for market, value in roots.items():
        root = Path(value)
        if (root / "partitions").is_dir():
            target = (
                Path(archive_targets[market])
                if archive_targets.get(market)
                else None
            )
            partitions, partition_failed = archive_partitions(
                root, market, target, env
            )
            failed |= partition_failed
            for p_rep in partitions:
                if p_rep.get("exit_reason") != "IDLE_EMPTY" or p_rep.get("failed"):
                    had_activity = True
            migration_exit = None
            migration_stdout = None
            migration_stderr = None
            if metadata_roots.get(market) and _has_closed_hot_partition(root):
                import migrate_metadata

                had_activity = True
                try:
                    rep = migrate_metadata.migrate(root, Path(metadata_roots[market]))
                    migration_exit = 0 if rep["status"] in {"OK", "BUSY"} else 1
                    migration_stdout = json.dumps(rep)
                    migration_stderr = ""
                except Exception as exc:
                    migration_exit = 1
                    migration_stdout = ""
                    migration_stderr = str(exc)
                failed |= migration_exit != 0
            reports[market] = {
                "mode": "partitioned",
                "partitions": partitions,
                "migration_exit": migration_exit,
                "migration_stdout": migration_stdout,
                "migration_stderr": migration_stderr,
            }
            continue
        if _partition_needs_archive(root):
            had_activity = True
            reports[market] = {"mode": "legacy", **run_archive(root, env)}
            failed |= reports[market]["failed"]
        else:
            reports[market] = {"mode": "legacy", "exit": 0, "exit_reason": "IDLE_EMPTY", "failed": False}
    now_sec = time()
    if had_activity or failed or _should_write_idle_heartbeat(now_sec):
        child = resource.getrusage(resource.RUSAGE_CHILDREN)
        own = resource.getrusage(resource.RUSAGE_SELF)
        row = {
            "start_utc_seconds": started,
            "finish_utc_seconds": now_sec,
            "cpu_seconds": child.ru_utime + child.ru_stime + own.ru_utime + own.ru_stime,
            "peak_rss_upper_bound_bytes": (child.ru_maxrss + own.ru_maxrss) * 1024,
            "failed": failed,
            "markets": reports,
        }
        with Path("/var/log/sbmdr/archive.jsonl").open("a") as out:
            out.write(json.dumps(row) + "\n")
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
