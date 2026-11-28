"""Resumable, fault-tolerant bulk ingestion CLI for Second Brain.

Ingests a folder of local files (PDFs, Markdown/text, images, audio) and/or a
manifest file (JSONL or TXT of URLs, YouTube links, GitHub repos, local paths)
with atomic checkpointing, per-item error isolation, dry-run planning, and
throughput reporting.

Usage (from repo root):
    python scripts/batch_ingest.py --dir ./corpus --state batch_state.json
    python scripts/batch_ingest.py --manifest urls.txt --state batch_state.json --concurrency 4
    python scripts/batch_ingest.py --dir ./corpus --manifest items.jsonl --dry-run

Security:
  - Respects SECONDBRAIN_REQUIRE_EXTERNAL_APPROVAL (via pipeline.embed / extract / extractors).
  - Respects URL SSRF guards (_assert_public_url / _assert_youtube_url / parse_github_url).
  - Checkpoint writes use audit.write_json_atomic (unique tmp + fsync + 0600 + os.replace).
  - Corrupt existing checkpoint files are refused (never silently overwritten).
  - Error messages are sanitized before logging or writing to state (never leak API keys).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable
from urllib.parse import urlsplit

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import audit  # noqa: E402

# Supported local file extensions mapped to pipeline source_type.
TEXT_EXTS = frozenset({".md", ".markdown", ".txt", ".rst"})
PDF_EXTS = frozenset({".pdf"})
IMAGE_EXTS = frozenset({".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp", ".tiff", ".tif"})
AUDIO_EXTS = frozenset({".mp3", ".wav", ".m4a", ".ogg", ".flac", ".webm"})

SUPPORTED_EXTS = TEXT_EXTS | PDF_EXTS | IMAGE_EXTS | AUDIO_EXTS

# Directories skipped during recursive folder discovery.
SKIP_DIR_NAMES = frozenset({
    ".git", ".obsidian", ".trash", "__pycache__", "node_modules", ".venv", "venv",
})

_SECRET_ENV_VARS = (
    "EMBED_API_KEY",
    "EXTRACT_API_KEY",
    "VISION_API_KEY",
    "GITHUB_TOKEN",
    "SECONDBRAIN_WRITE_TOKEN",
)


@dataclass(frozen=True)
class BatchItem:
    """One unit of work in a batch ingestion run."""

    source_type: str  # 'text' | 'pdf' | 'image' | 'audio' | 'url' | 'youtube' | 'github'
    source: str       # absolute path or URL (or inline text when explicit)
    title: str | None = None
    key: str = ""     # stable checkpoint key

    def __post_init__(self) -> None:
        if not self.key:
            object.__setattr__(self, "key", f"{self.source_type}:{self.source}")


def _sanitize_error(message) -> str:
    """Strip any API key, Bearer token, Authorization header, or URL query string."""
    s = str(message)
    s = re.sub(r"(?i)(https?://[^?#\s]+)[?#][^\s]*", r"\1?<redacted>", s)
    s = re.sub(r"(?i)\bbearer\s+[^\s,;\"']+", "bearer <redacted>", s)
    s = re.sub(r"(?i)(authorization\s*[:=]\s*)[^\s,;\"']+", r"\1<redacted>", s)
    for var in _SECRET_ENV_VARS:
        val = os.environ.get(var)
        if val:
            s = s.replace(val, "<redacted-api-key>")
    return s


def _classify_extension(path: Path) -> str | None:
    ext = path.suffix.lower()
    if ext in PDF_EXTS:
        return "pdf"
    if ext in TEXT_EXTS:
        return "text"
    if ext in IMAGE_EXTS:
        return "image"
    if ext in AUDIO_EXTS:
        return "audio"
    return None


def _classify_url(url: str) -> str:
    """Classify an http(s) URL into 'github', 'youtube', or 'url'."""
    parts = urlsplit(url.strip())
    host = (parts.hostname or "").lower()
    segments = [s for s in parts.path.split("/") if s]
    if host == "github.com" and len(segments) >= 2 and (
        len(segments) == 2 or (len(segments) == 4 and segments[2] == "tree")
    ):
        return "github"
    if (
        host == "youtube.com"
        or host.endswith(".youtube.com")
        or host == "youtu.be"
        or host.endswith(".youtu.be")
    ):
        return "youtube"
    return "url"


def _looks_like_url(value: str) -> bool:
    low = value.strip().lower()
    return low.startswith("http://") or low.startswith("https://") or low.startswith("file://") or low.startswith("ftp://")


def infer_item(raw: str | dict, base_dir: Path | None = None) -> BatchItem:
    """Convert a manifest entry (string or dict) into a normalized BatchItem."""
    if isinstance(raw, dict):
        explicit_type = (raw.get("type") or raw.get("source_type") or "").strip().lower() or None
        source = (
            raw.get("source")
            or raw.get("url")
            or raw.get("path")
            or raw.get("file")
            or ""
        )
        if not isinstance(source, str) or not source.strip():
            raise ValueError(f"manifest object missing non-empty source/url/path: {raw!r}")
        source = source.strip()
        title = raw.get("title")
        if title is not None:
            title = str(title).strip() or None
    elif isinstance(raw, str):
        explicit_type = None
        source = raw.strip()
        if not source:
            raise ValueError("empty manifest line")
        title = None
    else:
        raise ValueError(f"unsupported manifest entry type: {type(raw).__name__}")

    if _looks_like_url(source):
        stype = explicit_type or _classify_url(source)
        return BatchItem(source_type=stype, source=source, title=title)

    # Local file path
    p = Path(source)
    if not p.is_absolute() and base_dir is not None:
        p = base_dir / p
    abs_path = os.path.abspath(str(p))
    stype = explicit_type or _classify_extension(Path(abs_path))
    if not stype:
        raise ValueError(f"unsupported file extension for {abs_path!r}")
    return BatchItem(
        source_type=stype,
        source=abs_path,
        title=title or Path(abs_path).name,
    )


def discover_folder(root: Path) -> list[BatchItem]:
    """Recursively discover supported files under `root`, sorted deterministically."""
    if not root.exists():
        raise FileNotFoundError(f"folder not found: {root}")
    if not root.is_dir():
        raise NotADirectoryError(f"not a directory: {root}")

    items: list[BatchItem] = []
    for p in sorted(root.rglob("*")):
        if not p.is_file():
            continue
        rel_parts = p.relative_to(root).parts
        if any(part in SKIP_DIR_NAMES for part in rel_parts[:-1]):
            continue
        stype = _classify_extension(p)
        if stype is None:
            continue
        abs_path = os.path.abspath(str(p))
        items.append(BatchItem(source_type=stype, source=abs_path, title=p.name))
    return items


def load_manifest(path: Path) -> list[BatchItem]:
    """Load items from a .jsonl or .txt manifest file."""
    if not path.is_file():
        raise FileNotFoundError(f"manifest not found: {path}")
    base_dir = path.resolve().parent
    is_jsonl = path.suffix.lower() == ".jsonl"
    items: list[BatchItem] = []

    with open(path, encoding="utf-8") as fh:
        for lineno, raw_line in enumerate(fh, start=1):
            line = raw_line.strip()
            if not line or (not is_jsonl and line.startswith("#")):
                continue
            if is_jsonl or line.startswith("{"):
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(
                        f"invalid JSON on line {lineno} of {path}: {exc}"
                    ) from None
                items.append(infer_item(obj, base_dir=base_dir))
            else:
                items.append(infer_item(line, base_dir=base_dir))
    return items


def _default_state() -> dict:
    return {"version": 1, "completed": {}, "failed": {}}


def load_state(state_path: Path) -> dict:
    """Load checkpoint state via audit.load_json_file (refuses corrupt JSON)."""
    state = audit.load_json_file(state_path, _default_state())
    if not isinstance(state, dict):
        raise RuntimeError(
            f"existing state file {state_path} is not a JSON object — refusing to overwrite"
        )
    state.setdefault("version", 1)
    state.setdefault("completed", {})
    state.setdefault("failed", {})
    return state


def save_state(state_path: Path, state: dict) -> None:
    """Persist checkpoint state atomically via audit.write_json_atomic."""
    audit.write_json_atomic(state_path, state)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _default_ingest(*args, **kwargs):
    from pipeline.ingest import ingest

    return ingest(*args, **kwargs)


def _default_github_import(repo_url: str):
    from pipeline.github_import import import_github_repo

    return import_github_repo(repo_url)


def process_item(
    item: BatchItem,
    *,
    store_raw: bool = False,
    ingest_fn: Callable | None = None,
    github_import_fn: Callable | None = None,
) -> dict:
    """Ingest one BatchItem using the existing Second Brain pipeline.

    Returns a normalized result dict with keys: status, nodes, chunks.
    """
    do_ingest = ingest_fn or _default_ingest

    if item.source_type == "github":
        do_gh = github_import_fn or _default_github_import
        extracted_files = do_gh(item.source)
        total_nodes = 0
        total_chunks = 0
        inserted_any = False
        duplicate_any = False
        for ef in extracted_files:
            res = do_ingest(
                "text",
                ef.text,
                source_uri=ef.source_uri,
                title=item.title or ef.source_uri,
                store_raw=store_raw,
            )
            st = res.get("status", "empty")
            if st == "inserted":
                inserted_any = True
                total_nodes += len(res.get("node_ids") or [])
                total_chunks += int(res.get("chunks") or 0)
            elif st == "duplicate":
                duplicate_any = True
        status = "inserted" if inserted_any else ("duplicate" if duplicate_any else "empty")
        return {"status": status, "nodes": total_nodes, "chunks": total_chunks, "files": len(extracted_files)}

    if item.source_type == "text":
        p = Path(item.source)
        if not p.is_file():
            raise FileNotFoundError(f"text file not found: {item.source!r}")
        text = p.read_text(encoding="utf-8", errors="replace")
        res = do_ingest(
            "text",
            text,
            source_uri=item.source,
            title=item.title or p.name,
            store_raw=store_raw,
        )
    elif item.source_type in ("pdf", "image", "audio"):
        p = Path(item.source)
        if not p.is_file():
            raise FileNotFoundError(f"{item.source_type} file not found: {item.source!r}")
        res = do_ingest(
            item.source_type,
            item.source,
            source_uri=item.source,
            title=item.title or p.name,
            store_raw=store_raw,
        )
    elif item.source_type in ("url", "youtube"):
        res = do_ingest(
            item.source_type,
            item.source,
            source_uri=item.source,
            title=item.title,
            store_raw=store_raw,
        )
    else:
        raise ValueError(f"unsupported item source_type: {item.source_type!r}")

    return {
        "status": res.get("status", "empty"),
        "nodes": len(res.get("node_ids") or []),
        "chunks": int(res.get("chunks") or 0),
    }


def run_batch(
    items: list[BatchItem],
    *,
    state_path: Path | None = None,
    dry_run: bool = False,
    concurrency: int = 1,
    batch_size: int | None = None,
    store_raw: bool = False,
    skip_failed: bool = False,
    ingest_fn: Callable | None = None,
    github_import_fn: Callable | None = None,
    out=None,
    err=None,
) -> dict:
    """Execute a resumable, fault-tolerant batch ingestion over `items`."""
    stdout = out or sys.stdout
    stderr = err or sys.stderr

    # Deduplicate items in input order by key.
    deduped: list[BatchItem] = []
    seen_keys: set[str] = set()
    for it in items:
        if it.key not in seen_keys:
            seen_keys.add(it.key)
            deduped.append(it)

    state = load_state(state_path) if state_path is not None else _default_state()
    completed = state["completed"]
    failed = state["failed"]

    to_process: list[BatchItem] = []
    skipped_checkpoint = 0
    skipped_prev_failed = 0

    for it in deduped:
        if it.key in completed:
            skipped_checkpoint += 1
        elif skip_failed and it.key in failed:
            skipped_prev_failed += 1
        else:
            to_process.append(it)

    if dry_run:
        print(
            f"[dry-run] total={len(deduped)} to_process={len(to_process)} "
            f"skipped_checkpoint={skipped_checkpoint} skipped_failed={skipped_prev_failed}",
            file=stdout,
        )
        for idx, it in enumerate(to_process, start=1):
            print(f"[dry-run {idx}/{len(to_process)}] would-ingest ({it.source_type}) {it.source}", file=stdout)
        return {
            "dry_run": True,
            "total": len(deduped),
            "to_process": len(to_process),
            "skipped_checkpoint": skipped_checkpoint,
            "skipped_failed": skipped_prev_failed,
            "inserted": 0,
            "duplicate": 0,
            "empty": 0,
            "failed": 0,
            "elapsed_s": 0.0,
            "items_per_sec": 0.0,
        }

    prev_batch_env = os.environ.get("SECONDBRAIN_EMBED_BATCH_SIZE")
    if batch_size is not None and batch_size >= 1:
        os.environ["SECONDBRAIN_EMBED_BATCH_SIZE"] = str(batch_size)

    counts = {
        "total": len(deduped),
        "to_process": len(to_process),
        "skipped_checkpoint": skipped_checkpoint,
        "skipped_failed": skipped_prev_failed,
        "inserted": 0,
        "duplicate": 0,
        "empty": 0,
        "failed": 0,
    }
    state_lock = threading.Lock()
    progress_counter = 0
    started = time.monotonic()

    def _run_one(item: BatchItem) -> None:
        nonlocal progress_counter
        try:
            res = process_item(
                item,
                store_raw=store_raw,
                ingest_fn=ingest_fn,
                github_import_fn=github_import_fn,
            )
            status = res.get("status", "empty")
            with state_lock:
                progress_counter += 1
                if status in ("inserted", "duplicate", "empty"):
                    counts[status] += 1
                else:
                    counts["inserted"] += 1
                completed[item.key] = {
                    "source_type": item.source_type,
                    "source": item.source,
                    "status": status,
                    "nodes": res.get("nodes", 0),
                    "chunks": res.get("chunks", 0),
                    "ts": _now_iso(),
                }
                failed.pop(item.key, None)
                if state_path is not None:
                    save_state(state_path, state)
                print(
                    f"[{progress_counter}/{len(to_process)}] {status} "
                    f"({item.source_type}, nodes={res.get('nodes', 0)}) {item.source}",
                    file=stdout,
                )
        except Exception as exc:
            detail = _sanitize_error(f"{type(exc).__name__}: {exc}")
            with state_lock:
                progress_counter += 1
                counts["failed"] += 1
                failed[item.key] = {
                    "source_type": item.source_type,
                    "source": item.source,
                    "error": detail,
                    "ts": _now_iso(),
                }
                if state_path is not None:
                    save_state(state_path, state)
                print(
                    f"[{progress_counter}/{len(to_process)}] error "
                    f"({item.source_type}) {item.source}: {detail}",
                    file=stderr,
                )

    try:
        workers = max(1, int(concurrency))
        if workers == 1 or len(to_process) <= 1:
            for item in to_process:
                _run_one(item)
        else:
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(_run_one, item) for item in to_process]
                for fut in concurrent.futures.as_completed(futures):
                    fut.result()  # _run_one catches item errors; propagate only unexpected bugs
    finally:
        if batch_size is not None and batch_size >= 1:
            if prev_batch_env is None:
                os.environ.pop("SECONDBRAIN_EMBED_BATCH_SIZE", None)
            else:
                os.environ["SECONDBRAIN_EMBED_BATCH_SIZE"] = prev_batch_env

    elapsed = max(time.monotonic() - started, 1e-6)
    processed = counts["inserted"] + counts["duplicate"] + counts["empty"] + counts["failed"]
    rate = processed / elapsed if processed > 0 else 0.0
    counts["dry_run"] = False
    counts["elapsed_s"] = round(elapsed, 3)
    counts["items_per_sec"] = round(rate, 3)

    print(
        f"summary: total={counts['total']} skipped_checkpoint={counts['skipped_checkpoint']} "
        f"inserted={counts['inserted']} duplicate={counts['duplicate']} "
        f"empty={counts['empty']} failed={counts['failed']} "
        f"elapsed={counts['elapsed_s']:.2f}s rate={counts['items_per_sec']:.2f} items/s",
        file=stdout,
    )
    return counts


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Resumable, fault-tolerant bulk ingestion CLI for Second Brain."
    )
    p.add_argument(
        "--dir",
        dest="dirs",
        action="append",
        default=[],
        help="Folder to recursively ingest (PDF, MD/TXT, images, audio). Repeatable.",
    )
    p.add_argument(
        "--manifest",
        dest="manifests",
        action="append",
        default=[],
        help="Manifest file (.jsonl or .txt of URLs, YouTube, GitHub, local paths). Repeatable.",
    )
    p.add_argument(
        "--state",
        type=Path,
        default=None,
        help="Checkpoint state JSON file (atomic writes; resumes cleanly on re-run).",
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="List items that would be ingested without touching the DB or state file.",
    )
    p.add_argument(
        "--concurrency",
        type=int,
        default=1,
        help="Number of concurrent worker threads (default: 1).",
    )
    p.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Override SECONDBRAIN_EMBED_BATCH_SIZE for this run.",
    )
    p.add_argument(
        "--store-raw",
        action="store_true",
        help="Also store raw bytes in the content-addressed raw store.",
    )
    p.add_argument(
        "--skip-failed",
        action="store_true",
        help="Skip items previously recorded as failed in the checkpoint state.",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if not args.dirs and not args.manifests:
        parser.error("at least one of --dir or --manifest is required")

    items: list[BatchItem] = []
    try:
        for d in args.dirs:
            items.extend(discover_folder(Path(d)))
        for m in args.manifests:
            items.extend(load_manifest(Path(m)))
    except Exception as exc:
        print(f"fatal: {_sanitize_error(exc)}", file=sys.stderr)
        return 1

    try:
        summary = run_batch(
            items,
            state_path=args.state,
            dry_run=args.dry_run,
            concurrency=args.concurrency,
            batch_size=args.batch_size,
            store_raw=args.store_raw,
            skip_failed=args.skip_failed,
        )
    except Exception as exc:
        print(f"fatal: {_sanitize_error(exc)}", file=sys.stderr)
        return 1

    return 1 if summary.get("failed", 0) > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
