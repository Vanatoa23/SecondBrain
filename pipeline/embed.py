"""Embedding via bge-m3 (1024 dimensions, cosine-normalized) or remote OpenAI-compatible API.

Local mode (default):
  - Device selection via SECONDBRAIN_DEVICE:
      auto (default) -> "cuda" if torch.cuda.is_available() else "cpu"
      cpu | cuda | cuda:<idx> -> explicit device
  - Optional FP16 on CUDA via SECONDBRAIN_FP16 (default "1" on CUDA; ignored on CPU).
  - Configurable batch size via SECONDBRAIN_EMBED_BATCH_SIZE (default 32 on CUDA, 8 on CPU).

Remote mode (optional, activated when EMBED_API_BASE is set):
  - EMBED_API_BASE  — base URL of an OpenAI-compatible endpoint; POST {EMBED_API_BASE}/embeddings.
  - EMBED_MODEL     — required model name passed through verbatim.
  - EMBED_API_KEY   — optional Bearer token; env-only, never logged, stripped by _sanitize.
  - Gated by audit.check_external_send (fail-closed, exact same external-approval
    invariant as pipeline/extract.py, including manual re-gated redirects up to 3 hops).
"""

from __future__ import annotations

import inspect
import json
import os
import re
import time
from urllib.parse import urljoin, urlsplit

import numpy as np

_MODEL_NAME = "BAAI/bge-m3"
_EMBED_DIM = 1024

DEFAULT_CUDA_BATCH_SIZE = 32
DEFAULT_CPU_BATCH_SIZE = 8
DEFAULT_REMOTE_TIMEOUT_S = 60
DEFAULT_REMOTE_RETRIES = 2
DEFAULT_REMOTE_BACKOFF_S = 1.0

_REDIRECT_STATUSES = (301, 302, 303, 307, 308)
_MAX_API_REDIRECTS = 3

_FALSE_VALUES = ("0", "false", "no", "off")
_DEVICE_RE = re.compile(r"^(?:auto|cpu|cuda(?::\d+)?)$")

_model = None
_model_device: str | None = None


# ---------------------------------------------------------------------------
# Device, FP16, and batch-size configuration
# ---------------------------------------------------------------------------


def select_device(device: str | None = None) -> str:
    """Resolve compute device from `device` or SECONDBRAIN_DEVICE.

    - "auto" (default / empty): "cuda" if torch.cuda.is_available(), else "cpu".
    - Explicit "cpu", "cuda", or "cuda:<idx>": returned normalized.
    - Any other value raises ValueError.
    """
    raw = (device if device is not None else os.environ.get("SECONDBRAIN_DEVICE", "auto")).strip().lower()
    if not raw:
        raw = "auto"
    if not _DEVICE_RE.match(raw):
        raise ValueError(
            f"Unsupported SECONDBRAIN_DEVICE={raw!r} (expected 'auto', 'cpu', or 'cuda')"
        )
    if raw == "auto":
        try:
            import torch

            return "cuda" if torch.cuda.is_available() else "cpu"
        except Exception:
            return "cpu"
    return raw


def use_fp16(device: str | None = None) -> bool:
    """Return True when FP16 should be used for `device`.

    Ignored (always False) on CPU. On CUDA, enabled by default (SECONDBRAIN_FP16=1)
    unless explicitly disabled with 0/false/no/off.
    """
    dev = select_device() if device is None else device.strip().lower()
    if not dev.startswith("cuda"):
        return False
    raw = os.environ.get("SECONDBRAIN_FP16")
    if raw is None or not raw.strip():
        return True
    return raw.strip().lower() not in _FALSE_VALUES


def get_embed_batch_size(device: str | None = None) -> int:
    """Return embedding batch size from SECONDBRAIN_EMBED_BATCH_SIZE or device default.

    Defaults: 32 on CUDA, 8 on CPU. Non-positive or unparseable values fall back to default.
    """
    dev = select_device() if device is None else device.strip().lower()
    default = DEFAULT_CUDA_BATCH_SIZE if dev.startswith("cuda") else DEFAULT_CPU_BATCH_SIZE
    raw = os.environ.get("SECONDBRAIN_EMBED_BATCH_SIZE", "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
        return val if val >= 1 else default
    except ValueError:
        return default


def _reset_model() -> None:
    """Clear the cached local model (useful in tests)."""
    global _model, _model_device
    _model = None
    _model_device = None


def _get_model():
    """Lazy-load the sentence-transformers model (heavy import)."""
    global _model, _model_device
    if _model is None:
        from sentence_transformers import SentenceTransformer

        device = select_device()
        fp16 = use_fp16(device)
        if fp16:
            try:
                import torch

                _model = SentenceTransformer(
                    _MODEL_NAME,
                    device=device,
                    model_kwargs={"torch_dtype": torch.float16},
                )
            except TypeError:
                _model = SentenceTransformer(_MODEL_NAME, device=device)
                if hasattr(_model, "half"):
                    _model.half()
        else:
            _model = SentenceTransformer(_MODEL_NAME, device=device)
        _model_device = device
    return _model


# ---------------------------------------------------------------------------
# Remote OpenAI-compatible embedding endpoint + Phase 5 external-send gate
# ---------------------------------------------------------------------------


def _is_remote_configured() -> bool:
    return bool((os.environ.get("EMBED_API_BASE") or "").strip())


def _remote_config() -> tuple[str, str, str | None]:
    """Read remote embedding env config. Raises RuntimeError when incomplete/invalid."""
    api_base = (os.environ.get("EMBED_API_BASE") or "").strip()
    model = (os.environ.get("EMBED_MODEL") or "").strip()
    if not api_base or not model:
        raise RuntimeError(
            "remote embedding not configured (EMBED_API_BASE and EMBED_MODEL are required)"
        )
    scheme = urlsplit(api_base).scheme.lower()
    if scheme not in ("http", "https"):
        raise RuntimeError(
            f"EMBED_API_BASE must use an http(s) scheme, got {scheme!r}"
        )
    api_key = (os.environ.get("EMBED_API_KEY") or "").strip()
    return api_base, model, (api_key or None)


def _sanitize(message) -> str:
    """Strip secrets from an error string before it is logged or raised."""
    s = str(message)
    key = os.environ.get("EMBED_API_KEY")
    if key:
        s = s.replace(key, "<redacted-api-key>")
    s = re.sub(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+", "bearer <redacted>", s)
    s = re.sub(r"(?i)(authorization\s*[:=]\s*)[^\s,;\"']+", r"\1<redacted>", s)
    s = re.sub(r"(?i)(https?://[^?#\s]+)[?#][^\s]*", r"\1?<redacted>", s)
    return s


def _load_audit():
    """Lazily import the repo-root `audit` module; None when unavailable."""
    try:
        import audit
        return audit
    except Exception:
        return None


def _approval_required() -> bool:
    """Mirrors audit._gate_enabled / pipeline.extract._approval_required EXACTLY."""
    v = os.environ.get("SECONDBRAIN_REQUIRE_EXTERNAL_APPROVAL")
    return v is not None and v.strip().lower() not in ("", "0", "false", "no", "off")


def _fail_closed_when_audit_missing(audit) -> None:
    if audit is None and _approval_required():
        raise RuntimeError(
            "external approval required but audit module unavailable — refusing"
        )


def _safe_host(url: str) -> str | None:
    try:
        return urlsplit(url).hostname
    except ValueError:
        return None


def _url_origin(url: str) -> tuple[str, str, int | None]:
    try:
        parts = urlsplit(url)
        scheme = (parts.scheme or "").lower()
        host = (parts.hostname or "").lower()
        port = parts.port
    except ValueError:
        return ("", "", None)
    if port is None:
        port = 443 if scheme == "https" else (80 if scheme == "http" else None)
    return (scheme, host, port)


def _strip_auth_headers(headers: dict) -> dict:
    return {k: v for k, v in headers.items() if k.lower() != "authorization"}


def _audit_gate_external_send(api_url: str, *, purpose: str,
                              model: str | None, payload: dict) -> None:
    """Gate + audit-log an OUTBOUND embedding POST, BEFORE any request is made."""
    audit = _load_audit()
    if audit is None:
        _fail_closed_when_audit_missing(audit)
        return
    try:
        audit.check_external_send(api_url)
    except PermissionError as exc:
        raise RuntimeError(
            _sanitize(
                f"external send to host {_safe_host(api_url)!r} refused "
                f"(external approval required): {exc}"
            )
        ) from exc
    body_bytes = json.dumps(payload).encode("utf-8")
    try:
        audit.log_event(
            "external_send",
            direction="out",
            endpoint=_safe_host(api_url),
            purpose=purpose,
            model=model,
            payload_bytes=len(body_bytes),
        )
    except Exception:
        pass


def _regate_redirect_hop(new_url: str, *, purpose: str,
                         model: str | None, payload: dict) -> None:
    """Re-gate a redirect hop BEFORE re-POSTing (PermissionError propagates)."""
    audit = _load_audit()
    if audit is None:
        _fail_closed_when_audit_missing(audit)
        return
    audit.check_external_send(new_url)
    body_bytes = json.dumps(payload).encode("utf-8")
    try:
        audit.log_event(
            "external_send",
            direction="out",
            endpoint=_safe_host(new_url),
            purpose=purpose,
            model=model,
            payload_bytes=len(body_bytes),
        )
    except Exception:
        pass


def _post_embeddings_with_retries(
    url: str,
    headers: dict,
    payload: dict,
    timeout: float = DEFAULT_REMOTE_TIMEOUT_S,
    retries: int = DEFAULT_REMOTE_RETRIES,
    backoff: float = DEFAULT_REMOTE_BACKOFF_S,
    *,
    model: str | None = None,
) -> list[list[float]]:
    """POST an OpenAI-compatible /embeddings request with retries and manual re-gated redirects."""
    import requests

    current_url = url
    current_headers = dict(headers)
    hops = 0
    expected_count = len(payload.get("input", []))

    while True:
        last_error = "unknown error"
        resp = None
        for attempt in range(max(retries, 0) + 1):
            try:
                resp = requests.post(
                    current_url,
                    headers=current_headers,
                    json=payload,
                    timeout=timeout,
                    allow_redirects=False,
                )
            except requests.RequestException as exc:
                last_error = f"request error: {type(exc).__name__}: {exc}"
                resp = None
                if attempt < retries:
                    time.sleep(backoff * (2 ** attempt))
                    continue
                break
            if resp.status_code in _REDIRECT_STATUSES:
                break
            if resp.status_code == 429 or resp.status_code >= 500:
                last_error = f"HTTP {resp.status_code}: {(resp.text or '')[:300]}"
                if attempt < retries:
                    time.sleep(backoff * (2 ** attempt))
                    continue
                break
            if resp.status_code >= 400:
                raise RuntimeError(
                    _sanitize(
                        f"embedding endpoint returned HTTP {resp.status_code}: "
                        f"{(resp.text or '')[:300]}"
                    )
                )
            try:
                body = resp.json()
            except ValueError:
                raise RuntimeError("embedding endpoint returned a non-JSON body") from None
            items = body.get("data") if isinstance(body, dict) else None
            if not isinstance(items, list) or len(items) != expected_count:
                raise RuntimeError(
                    f"embedding endpoint returned {0 if not isinstance(items, list) else len(items)} "
                    f"vectors for {expected_count} inputs"
                )
            try:
                ordered = sorted(
                    enumerate(items),
                    key=lambda pair: pair[1].get("index", pair[0]) if isinstance(pair[1], dict) else pair[0],
                )
                vectors = [pair[1]["embedding"] for pair in ordered]
            except (KeyError, TypeError):
                raise RuntimeError("embedding endpoint response missing data[].embedding") from None
            return vectors

        if resp is not None and resp.status_code in _REDIRECT_STATUSES:
            location = resp.headers.get("Location")
            if not location:
                raise ValueError(
                    _sanitize(
                        f"embedding endpoint returned redirect status {resp.status_code} "
                        f"without a Location header (from {_sanitize(current_url)[:200]})"
                    )
                )
            if hops >= _MAX_API_REDIRECTS:
                raise ValueError(
                    _sanitize(
                        f"embedding endpoint redirected more than {_MAX_API_REDIRECTS} times"
                    )
                )
            new_url = urljoin(current_url, location)
            hops += 1
            _regate_redirect_hop(new_url, purpose="embedding", model=model, payload=payload)
            if _url_origin(new_url) != _url_origin(current_url):
                current_headers = _strip_auth_headers(current_headers)
            current_url = new_url
            continue

        raise RuntimeError(
            _sanitize(
                f"remote embedding failed after {max(retries, 0) + 1} attempt(s): {last_error}"
            )
        )


def _embed_texts_remote(texts: list[str], batch_size: int | None = None) -> np.ndarray:
    """Embed `texts` via the configured OpenAI-compatible endpoint in batches."""
    api_base, model, api_key = _remote_config()
    url = api_base.rstrip("/") + "/embeddings"
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    bs = batch_size if (batch_size is not None and batch_size > 0) else get_embed_batch_size("cuda")
    all_vectors: list[list[float]] = []

    for start in range(0, len(texts), bs):
        batch = list(texts[start:start + bs])
        payload = {"model": model, "input": batch}
        _audit_gate_external_send(url, purpose="embedding", model=model, payload=payload)
        vectors = _post_embeddings_with_retries(url, headers, payload, model=model)
        all_vectors.extend(vectors)

    arr = np.asarray(all_vectors, dtype=np.float32)
    if arr.ndim != 2 or arr.shape[0] != len(texts):
        raise RuntimeError(f"remote embedding returned unexpected array shape {arr.shape}")
    # L2-normalize to match local bge-m3 normalize_embeddings=True behavior
    norms = np.linalg.norm(arr, axis=1, keepdims=True)
    arr = arr / np.maximum(norms, 1e-12)
    return arr.astype(np.float32)


# ---------------------------------------------------------------------------
# Public entry points
# ---------------------------------------------------------------------------


def _encode_local(model, texts: list[str], batch_size: int):
    """Call model.encode with batch_size when supported by the model/test double."""
    try:
        params = inspect.signature(model.encode).parameters
        accepts_batch = "batch_size" in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    except (TypeError, ValueError):
        accepts_batch = True
    if accepts_batch:
        return model.encode(
            texts,
            batch_size=batch_size,
            normalize_embeddings=True,
            convert_to_numpy=True,
        )
    return model.encode(texts, normalize_embeddings=True, convert_to_numpy=True)


def embed_texts(texts: list[str], batch_size: int | None = None) -> np.ndarray:
    """Embed a batch of texts. Returns float32 array of shape (n, D), L2-normalized.

    Uses the remote OpenAI-compatible endpoint when EMBED_API_BASE is set,
    otherwise uses the local bge-m3 SentenceTransformer model on the selected
    compute device (SECONDBRAIN_DEVICE / SECONDBRAIN_FP16 / SECONDBRAIN_EMBED_BATCH_SIZE).
    """
    text_list = list(texts)
    if not text_list:
        return np.empty((0, _EMBED_DIM), dtype=np.float32)
    if _is_remote_configured():
        return _embed_texts_remote(text_list, batch_size=batch_size)
    model = _get_model()
    bs = (
        batch_size
        if (batch_size is not None and batch_size > 0)
        else get_embed_batch_size(_model_device)
    )
    emb = _encode_local(model, text_list, bs)
    return np.asarray(emb, dtype=np.float32)


def embed_text(text: str) -> np.ndarray:
    """Embed a single text. Returns float32 array of shape (1024,)."""
    return embed_texts([text])[0]
