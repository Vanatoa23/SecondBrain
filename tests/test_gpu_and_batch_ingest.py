"""Unit tests for GPU/remote embedding, GPU reranking, and resumable batch_ingest.

No GPU and no live database are required for the core unit tests.
An optional guarded DB smoke test runs only when TEST_DATABASE_URL is set and
reachable; it refuses (exit 1) BEFORE connecting if the database name does not
match `(^|_)test(_|$)`, and prints SKIP (exit 0) if unset or unreachable.

Run from the project root:
    python tests/test_gpu_and_batch_ingest.py
"""

from __future__ import annotations

import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import types
import unittest.mock as mock
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import numpy as np  # noqa: E402

import audit  # noqa: E402
from pipeline import embed as embed_mod  # noqa: E402
from pipeline.extractors import ExtractionResult  # noqa: E402
from retrieval import rerank as rerank_mod  # noqa: E402
from scripts import batch_ingest  # noqa: E402

TEST_DBNAME_RE = re.compile(r"(?:^|_)test(?:_|$)", re.IGNORECASE)
SKIP_MSG = "SKIP: no test database available (set TEST_DATABASE_URL)"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _fake_torch(cuda_available: bool):
    mod = types.ModuleType("torch")
    mod.float16 = "torch.float16"
    cuda = types.SimpleNamespace(is_available=lambda: cuda_available)
    mod.cuda = cuda
    return mod


class _FakeResponse:
    def __init__(self, status_code=200, json_body=None, text="", headers=None):
        self.status_code = status_code
        self._json = json_body
        self.text = text
        self.headers = dict(headers or {})

    def json(self):
        if isinstance(self._json, Exception):
            raise self._json
        return self._json


# ---------------------------------------------------------------------------
# 1. Device selection, FP16, and batch-size env parsing (embed + rerank)
# ---------------------------------------------------------------------------


def test_device_selection_auto_cpu_cuda():
    # auto -> cuda when torch.cuda.is_available() is True
    with mock.patch.dict(os.environ, {"SECONDBRAIN_DEVICE": "auto"}, clear=False):
        with mock.patch.dict(sys.modules, {"torch": _fake_torch(True)}):
            assert embed_mod.select_device() == "cuda"
        with mock.patch.dict(sys.modules, {"torch": _fake_torch(False)}):
            assert embed_mod.select_device() == "cpu"

    # unset defaults to auto
    env_without_dev = {k: v for k, v in os.environ.items() if k != "SECONDBRAIN_DEVICE"}
    with mock.patch.dict(os.environ, env_without_dev, clear=True):
        with mock.patch.dict(sys.modules, {"torch": _fake_torch(True)}):
            assert embed_mod.select_device() == "cuda"

    # explicit overrides ignore torch.cuda.is_available()
    with mock.patch.dict(os.environ, {"SECONDBRAIN_DEVICE": "cpu"}, clear=False):
        with mock.patch.dict(sys.modules, {"torch": _fake_torch(True)}):
            assert embed_mod.select_device() == "cpu"
    with mock.patch.dict(os.environ, {"SECONDBRAIN_DEVICE": "CUDA"}, clear=False):
        with mock.patch.dict(sys.modules, {"torch": _fake_torch(False)}):
            assert embed_mod.select_device() == "cuda"
    with mock.patch.dict(os.environ, {"SECONDBRAIN_DEVICE": "cuda:0"}, clear=False):
        assert embed_mod.select_device() == "cuda:0"

    # invalid device raises ValueError
    with mock.patch.dict(os.environ, {"SECONDBRAIN_DEVICE": "tpu"}, clear=False):
        try:
            embed_mod.select_device()
        except ValueError:
            pass
        else:
            raise AssertionError("invalid SECONDBRAIN_DEVICE did not raise ValueError")

    print("PASS device selection (auto/cpu/cuda/invalid)")


def test_fp16_and_batch_size_parsing():
    # FP16: default True on CUDA, ignored (False) on CPU
    clean_env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("SECONDBRAIN_FP16", "SECONDBRAIN_EMBED_BATCH_SIZE", "SECONDBRAIN_RERANK_BATCH_SIZE")
    }
    with mock.patch.dict(os.environ, clean_env, clear=True):
        assert embed_mod.use_fp16("cuda") is True
        assert embed_mod.use_fp16("cuda:0") is True
        assert embed_mod.use_fp16("cpu") is False
        assert embed_mod.get_embed_batch_size("cuda") == 32
        assert embed_mod.get_embed_batch_size("cpu") == 8
        assert rerank_mod.get_rerank_batch_size("cuda") == 32
        assert rerank_mod.get_rerank_batch_size("cpu") == 8

    # FP16 explicitly disabled on CUDA; explicitly enabled on CPU still ignored
    with mock.patch.dict(os.environ, {"SECONDBRAIN_FP16": "0"}, clear=False):
        assert embed_mod.use_fp16("cuda") is False
    with mock.patch.dict(os.environ, {"SECONDBRAIN_FP16": "false"}, clear=False):
        assert embed_mod.use_fp16("cuda") is False
    with mock.patch.dict(os.environ, {"SECONDBRAIN_FP16": "1"}, clear=False):
        assert embed_mod.use_fp16("cpu") is False
        assert embed_mod.use_fp16("cuda") is True

    # Batch size env overrides + invalid fallback
    with mock.patch.dict(
        os.environ,
        {"SECONDBRAIN_EMBED_BATCH_SIZE": "64", "SECONDBRAIN_RERANK_BATCH_SIZE": "16"},
        clear=False,
    ):
        assert embed_mod.get_embed_batch_size("cpu") == 64
        assert embed_mod.get_embed_batch_size("cuda") == 64
        assert rerank_mod.get_rerank_batch_size("cpu") == 16
        assert rerank_mod.get_rerank_batch_size("cuda") == 16

    with mock.patch.dict(
        os.environ,
        {"SECONDBRAIN_EMBED_BATCH_SIZE": "not-an-int", "SECONDBRAIN_RERANK_BATCH_SIZE": "0"},
        clear=False,
    ):
        assert embed_mod.get_embed_batch_size("cpu") == 8
        assert embed_mod.get_embed_batch_size("cuda") == 32
        assert rerank_mod.get_rerank_batch_size("cpu") == 8
        assert rerank_mod.get_rerank_batch_size("cuda") == 32

    print("PASS fp16 and batch_size env parsing (embed + rerank)")


def test_local_batched_embed_and_rerank():
    class FakeSentenceTransformer:
        def __init__(self):
            self.calls = []

        def encode(self, texts, batch_size=8, normalize_embeddings=True, convert_to_numpy=True):
            self.calls.append((list(texts), batch_size, normalize_embeddings))
            arr = np.ones((len(texts), 4), dtype=np.float32)
            return arr / np.linalg.norm(arr, axis=1, keepdims=True)

    fake_st = FakeSentenceTransformer()
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("EMBED_API_BASE", "EMBED_API_KEY", "EMBED_MODEL")
    }
    env["SECONDBRAIN_EMBED_BATCH_SIZE"] = "12"
    with mock.patch.dict(os.environ, env, clear=True), \
         mock.patch.object(embed_mod, "_get_model", return_value=fake_st):
        # Empty list returns (0, 1024) without calling model
        empty = embed_mod.embed_texts([])
        assert empty.shape == (0, 1024) and empty.dtype == np.float32
        assert len(fake_st.calls) == 0

        # Batched embed_texts passes configured batch_size
        out = embed_mod.embed_texts(["a", "b", "c"])
        assert out.shape == (3, 4) and out.dtype == np.float32
        assert fake_st.calls[-1] == (["a", "b", "c"], 12, True)

        # Single embed_text preserves 1D shape and behavior
        single = embed_mod.embed_text("hello")
        assert single.shape == (4,) and single.dtype == np.float32

    # Rerank passes batch_size to models that accept it
    class BatchedCrossEncoder:
        def __init__(self):
            self.last_batch_size = None

        def predict(self, pairs, batch_size=8):
            self.last_batch_size = batch_size
            return np.array([1.5, -0.5], dtype=np.float64)

    fake_ce = BatchedCrossEncoder()
    with mock.patch.dict(os.environ, {"SECONDBRAIN_RERANK_BATCH_SIZE": "24"}, clear=False), \
         mock.patch.object(rerank_mod, "_get_model", return_value=fake_ce):
        ranked = rerank_mod.rerank(
            "q",
            [{"id": 1, "content": "one"}, {"id": 2, "content": "two"}],
        )
        assert fake_ce.last_batch_size == 24
        assert [r["id"] for r in ranked] == [1, 2]
        assert 0.0 < ranked[1]["rerank_score"] < ranked[0]["rerank_score"] < 1.0

    print("PASS local batched embed_texts + embed_text + rerank batch_size")


# ---------------------------------------------------------------------------
# 2. Remote embedding endpoint + external-send gate
# ---------------------------------------------------------------------------


def test_remote_embed_external_gate_refusal_and_allow():
    dummy_key = "dummy-embed-secret-token-999"

    # (a) Non-allowlisted host MUST be refused BEFORE any HTTP request, key redacted
    env_refuse = {
        "EMBED_API_BASE": "https://unapproved.example.com/v1",
        "EMBED_API_KEY": dummy_key,
        "EMBED_MODEL": "BAAI/bge-m3",
        "SECONDBRAIN_REQUIRE_EXTERNAL_APPROVAL": "1",
        "SECONDBRAIN_EXTERNAL_ALLOWLIST": "api.studio.nebius.ai",
    }
    with mock.patch.dict(os.environ, env_refuse, clear=False), \
         mock.patch("requests.post") as mock_post:
        try:
            embed_mod.embed_texts(["secret note"])
        except RuntimeError as exc:
            msg = str(exc)
            assert "refused" in msg.lower(), msg
            assert "unapproved.example.com" in msg, msg
            assert dummy_key not in msg, "API key leaked in refusal error!"
            assert "/v1/embeddings" not in msg, "full URL path leaked in refusal error!"
        else:
            raise AssertionError("non-allowlisted remote embed host was not refused")
        assert mock_post.call_count == 0, "requests.post must not be called when gate refuses"

    # (b) Allowlisted host succeeds with mocked HTTP, batches properly, sorts by index, L2-normalizes
    with tempfile.TemporaryDirectory() as tmpdir:
        audit_log = Path(tmpdir) / "audit_log.jsonl"
        env_allow = {
            "EMBED_API_BASE": "https://api.studio.nebius.ai/v1",
            "EMBED_API_KEY": dummy_key,
            "EMBED_MODEL": "BAAI/bge-m3",
            "SECONDBRAIN_REQUIRE_EXTERNAL_APPROVAL": "1",
            "SECONDBRAIN_EXTERNAL_ALLOWLIST": "api.studio.nebius.ai",
            "SECONDBRAIN_EMBED_BATCH_SIZE": "2",
        }
        # 3 texts with batch_size=2 -> 2 HTTP POST calls; return out-of-order indices in batch 1
        resp1 = _FakeResponse(
            200,
            json_body={
                "data": [
                    {"index": 1, "embedding": [0.0, 4.0, 0.0]},
                    {"index": 0, "embedding": [3.0, 0.0, 0.0]},
                ]
            },
        )
        resp2 = _FakeResponse(
            200,
            json_body={
                "data": [
                    {"index": 0, "embedding": [0.0, 0.0, 5.0]},
                ]
            },
        )
        orig_audit_log = audit.AUDIT_LOG
        audit.AUDIT_LOG = str(audit_log)
        try:
            with mock.patch.dict(os.environ, env_allow, clear=False), \
                 mock.patch("requests.post", side_effect=[resp1, resp2]) as mock_post:
                vecs = embed_mod.embed_texts(["first", "second", "third"])
        finally:
            audit.AUDIT_LOG = orig_audit_log

        assert mock_post.call_count == 2
        assert mock_post.call_args_list[0].args[0] == "https://api.studio.nebius.ai/v1/embeddings"
        assert mock_post.call_args_list[0].kwargs["allow_redirects"] is False
        assert mock_post.call_args_list[0].kwargs["json"] == {
            "model": "BAAI/bge-m3",
            "input": ["first", "second"],
        }
        assert mock_post.call_args_list[1].kwargs["json"] == {
            "model": "BAAI/bge-m3",
            "input": ["third"],
        }
        assert vecs.shape == (3, 3) and vecs.dtype == np.float32
        # Sorted by index and L2-normalized -> identity matrix
        assert np.allclose(vecs, np.eye(3, dtype=np.float32), atol=1e-6), vecs
        # Audit log recorded 2 external_send events without leaking key
        log_text = audit_log.read_text(encoding="utf-8")
        assert dummy_key not in log_text
        events = [json.loads(line) for line in log_text.strip().splitlines()]
        assert len(events) == 2
        assert all(ev["event"] == "external_send" and ev["endpoint"] == "api.studio.nebius.ai" for ev in events)

    # (c) Redirect to a non-allowlisted host is refused before dialing target
    env_redir = {
        "EMBED_API_BASE": "https://api.studio.nebius.ai/v1",
        "EMBED_API_KEY": dummy_key,
        "EMBED_MODEL": "BAAI/bge-m3",
        "SECONDBRAIN_REQUIRE_EXTERNAL_APPROVAL": "1",
        "SECONDBRAIN_EXTERNAL_ALLOWLIST": "api.studio.nebius.ai",
    }
    redir_resp = _FakeResponse(302, headers={"Location": "https://evil.example.com/v1/embeddings"})
    with mock.patch.dict(os.environ, env_redir, clear=False), \
         mock.patch("requests.post", return_value=redir_resp) as mock_post:
        try:
            embed_mod.embed_texts(["hi"])
        except PermissionError:
            pass
        else:
            raise AssertionError("redirect to non-allowlisted host was not refused")
        assert mock_post.call_count == 1, "redirect target must never be dialed"

    print("PASS remote embed external-send gate (refusal, allowlisted batching, redirect re-gate)")


# ---------------------------------------------------------------------------
# 3. batch_ingest.py: discovery, manifest, dry-run, checkpoint resume, isolation
# ---------------------------------------------------------------------------


def test_batch_ingest_dry_run_resume_and_isolation():
    with tempfile.TemporaryDirectory() as tmpdir:
        root = Path(tmpdir)
        corpus = root / "corpus"
        corpus.mkdir()
        (corpus / "note1.md").write_text("# Note 1\nHello world.", encoding="utf-8")
        (corpus / "note2.txt").write_text("Plain text note.", encoding="utf-8")
        (corpus / "doc.pdf").write_bytes(b"%PDF-1.4 dummy")
        (corpus / "pic.png").write_bytes(b"\x89PNG\r\n\x1a\n")
        (corpus / "clip.mp3").write_bytes(b"ID3")
        # Hidden/VCS dirs must be skipped
        git_dir = corpus / ".git"
        git_dir.mkdir()
        (git_dir / "ignored.md").write_text("should not be discovered", encoding="utf-8")

        discovered = batch_ingest.discover_folder(corpus)
        types_found = sorted(it.source_type for it in discovered)
        assert types_found == ["audio", "image", "pdf", "text", "text"], types_found
        assert all(".git" not in it.source for it in discovered)

        # Manifest (.jsonl + .txt)
        manifest_txt = root / "urls.txt"
        manifest_txt.write_text(
            "# comment line\n\n"
            "https://example.com/article\n"
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ\n"
            "https://github.com/octocat/hello-world\n"
            "corpus/note1.md\n",
            encoding="utf-8",
        )
        m_items = batch_ingest.load_manifest(manifest_txt)
        assert [it.source_type for it in m_items] == ["url", "youtube", "github", "text"]

        manifest_jsonl = root / "items.jsonl"
        manifest_jsonl.write_text(
            json.dumps({"url": "https://example.com/a", "title": "Article A"}) + "\n"
            + json.dumps({"path": "corpus/note2.txt", "title": "Note Two"}) + "\n",
            encoding="utf-8",
        )
        j_items = batch_ingest.load_manifest(manifest_jsonl)
        assert len(j_items) == 2
        assert j_items[0].source_type == "url" and j_items[0].title == "Article A"
        assert j_items[1].source_type == "text" and j_items[1].title == "Note Two"

        # (a) --dry-run does NOT call ingest and does NOT create state file
        state_path = root / "state.json"
        calls = []

        def fake_ingest(source_type, payload, source_uri=None, title=None, store_raw=False):
            calls.append((source_type, source_uri))
            return {"status": "inserted", "node_ids": ["n1"], "chunks": 1}

        buf = io.StringIO()
        dry_summary = batch_ingest.run_batch(
            discovered,
            state_path=state_path,
            dry_run=True,
            ingest_fn=fake_ingest,
            out=buf,
        )
        assert dry_summary["dry_run"] is True
        assert dry_summary["to_process"] == 5
        assert len(calls) == 0, "dry-run must not call ingest"
        assert not state_path.exists(), "dry-run must not write state file"

        # (b) Per-item failure isolation + atomic checkpointing
        fail_target = os.path.abspath(str(corpus / "doc.pdf"))
        dummy_secret = "dummy-batch-key-xyz"
        attempt_counts: dict[str, int] = {}

        def flaky_ingest(source_type, payload, source_uri=None, title=None, store_raw=False):
            key = source_uri or str(payload)
            attempt_counts[key] = attempt_counts.get(key, 0) + 1
            if key == fail_target and attempt_counts[key] == 1:
                raise RuntimeError(f"transient boom with Bearer {dummy_secret}")
            return {"status": "inserted", "node_ids": ["n1"], "chunks": 1}

        out1, err1 = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {"EMBED_API_KEY": dummy_secret}, clear=False):
            summary1 = batch_ingest.run_batch(
                discovered,
                state_path=state_path,
                dry_run=False,
                concurrency=2,
                ingest_fn=flaky_ingest,
                out=out1,
                err=err1,
            )

        assert summary1["inserted"] == 4, summary1
        assert summary1["failed"] == 1, summary1
        assert state_path.exists()
        state_data = json.loads(state_path.read_text(encoding="utf-8"))
        assert len(state_data["completed"]) == 4
        assert len(state_data["failed"]) == 1
        # Secret must be sanitized in both stderr and checkpoint file
        assert dummy_secret not in err1.getvalue()
        assert dummy_secret not in state_path.read_text(encoding="utf-8")

        # (c) Resume: skips the 4 completed items, retries ONLY the 1 failed item
        out2, err2 = io.StringIO(), io.StringIO()
        summary2 = batch_ingest.run_batch(
            discovered,
            state_path=state_path,
            dry_run=False,
            concurrency=1,
            ingest_fn=flaky_ingest,
            out=out2,
            err=err2,
        )
        assert summary2["skipped_checkpoint"] == 4, summary2
        assert summary2["to_process"] == 1, summary2
        assert summary2["inserted"] == 1, summary2
        assert summary2["failed"] == 0, summary2
        # Verify the 4 completed items were NOT re-ingested (called only once total)
        for uri, count in attempt_counts.items():
            if uri == fail_target:
                assert count == 2, f"failed item should have been tried twice, got {count}"
            else:
                assert count == 1, f"completed item {uri} was re-ingested ({count} times)"

        state_data2 = json.loads(state_path.read_text(encoding="utf-8"))
        assert len(state_data2["completed"]) == 5
        assert len(state_data2["failed"]) == 0

        # (d) SSRF guard isolation on a loopback URL item (no network, real pipeline.extractors)
        ssrf_item = batch_ingest.BatchItem(source_type="url", source="http://127.0.0.1:5433/secret")
        out3, err3 = io.StringIO(), io.StringIO()
        ssrf_summary = batch_ingest.run_batch(
            [ssrf_item],
            state_path=root / "ssrf_state.json",
            dry_run=False,
            out=out3,
            err=err3,
        )
        assert ssrf_summary["failed"] == 1
        assert "ValueError" in err3.getvalue()

        # (e) GitHub item dispatches through github_import_fn -> ingest_fn
        gh_item = batch_ingest.BatchItem(source_type="github", source="https://github.com/octocat/hello-world")
        gh_calls = []

        def fake_gh(repo_url):
            return [
                ExtractionResult(text="README content", mime_type="text/markdown", source_uri=f"{repo_url}/blob/main/README.md"),
            ]

        def fake_gh_ingest(source_type, payload, source_uri=None, title=None, store_raw=False):
            gh_calls.append((source_type, payload, source_uri))
            return {"status": "inserted", "node_ids": ["gh1"], "chunks": 1}

        gh_summary = batch_ingest.run_batch(
            [gh_item],
            state_path=root / "gh_state.json",
            ingest_fn=fake_gh_ingest,
            github_import_fn=fake_gh,
            out=io.StringIO(),
            err=io.StringIO(),
        )
        assert gh_summary["inserted"] == 1
        assert len(gh_calls) == 1 and gh_calls[0][0] == "text"

    print("PASS batch_ingest (discovery, manifest, dry-run, resume, failure isolation, SSRF, github)")


# ---------------------------------------------------------------------------
# 4. Optional guarded TEST_DATABASE_URL smoke test
# ---------------------------------------------------------------------------


def _db_name(url: str) -> str:
    try:
        from psycopg import conninfo

        return conninfo.conninfo_to_dict(url).get("dbname", "") or ""
    except Exception:
        m = re.search(r"/([^/?]+)", url)
        return m.group(1) if m else ""


def _db_reachable(url: str) -> bool:
    try:
        import psycopg

        conn = psycopg.connect(url, connect_timeout=5)
        conn.close()
        return True
    except Exception:
        return False


def _apply_schema(url: str) -> None:
    import psycopg

    schema_path = REPO_ROOT / "db" / "schema.sql"
    with psycopg.connect(url) as conn:
        conn.execute("DROP TABLE IF EXISTS relationships CASCADE")
        conn.execute("DROP TABLE IF EXISTS knowledge_items CASCADE")
    psql = shutil.which("psql")
    if psql:
        subprocess.run(
            [psql, url, "-v", "ON_ERROR_STOP=1", "-f", str(schema_path)],
            check=True,
            capture_output=True,
            text=True,
        )
    else:
        with psycopg.connect(url) as conn:
            conn.execute(schema_path.read_text(encoding="utf-8"))


def test_optional_db_batch_ingest_smoke(url: str) -> None:
    """Guarded DB test: ingest 2 markdown files with mocked embeddings and resume."""
    import psycopg
    from pipeline import dedup as dedup_mod
    from pipeline import ingest as ingest_mod

    _apply_schema(url)
    vec = np.zeros(1024, dtype=np.float32)
    vec[0] = 1.0

    with tempfile.TemporaryDirectory() as tmpdir:
        root = Path(tmpdir)
        (root / "a.md").write_text("Alpha batch note for GPU readiness.", encoding="utf-8")
        (root / "b.md").write_text("Beta batch note for checkpoint resume.", encoding="utf-8")
        state_path = root / "db_state.json"
        items = batch_ingest.discover_folder(root)

        with mock.patch.dict(os.environ, {"DATABASE_URL": url}, clear=False), \
             mock.patch.object(ingest_mod, "embed_texts", lambda texts: np.stack([vec for _ in texts])), \
             mock.patch.object(ingest_mod, "embed_text", lambda text: vec), \
             mock.patch.object(dedup_mod, "embed_text", lambda text: vec):
            s1 = batch_ingest.run_batch(items, state_path=state_path, out=io.StringIO(), err=io.StringIO())
            assert s1["inserted"] == 2 and s1["failed"] == 0, s1

            s2 = batch_ingest.run_batch(items, state_path=state_path, out=io.StringIO(), err=io.StringIO())
            assert s2["skipped_checkpoint"] == 2 and s2["inserted"] == 0, s2

    with psycopg.connect(url) as conn:
        row = conn.execute("SELECT COUNT(*) FROM knowledge_items").fetchone()
        assert row[0] == 2, f"expected 2 rows in test DB, got {row[0]}"

    print("PASS optional guarded TEST_DATABASE_URL batch_ingest smoke test")


def main() -> int:
    # Core unit tests (no GPU, no DB required)
    test_device_selection_auto_cpu_cuda()
    test_fp16_and_batch_size_parsing()
    test_local_batched_embed_and_rerank()
    test_remote_embed_external_gate_refusal_and_allow()
    test_batch_ingest_dry_run_resume_and_isolation()

    # Optional guarded DB test: TEST_DATABASE_URL ONLY
    test_url = os.environ.get("TEST_DATABASE_URL")
    if not test_url:
        print(SKIP_MSG)
        return 0
    name = _db_name(test_url)
    if not TEST_DBNAME_RE.search(name):
        print(
            f"REFUSING to run DB test against non-test database {name!r} "
            "(dbname must match (^|_)test(_|$))",
            file=sys.stderr,
        )
        return 1
    if not _db_reachable(test_url):
        print(SKIP_MSG)
        return 0

    test_optional_db_batch_ingest_smoke(test_url)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
