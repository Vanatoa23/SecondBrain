"""Reranking via bge-reranker-v2-m3 cross-encoder.

Supports GPU auto-selection (SECONDBRAIN_DEVICE), optional FP16 on CUDA
(SECONDBRAIN_FP16=1 default on CUDA, ignored on CPU), and configurable
batch size (SECONDBRAIN_RERANK_BATCH_SIZE: default 32 on CUDA, 8 on CPU),
while preserving SECONDBRAIN_RERANK_MAX_LENGTH, SECONDBRAIN_RERANK_MAX_CHARS,
sigmoid normalization, and the exact rerank() API.
"""

from __future__ import annotations

import inspect
import os

import numpy as np

from pipeline.embed import select_device, use_fp16

_MODEL_NAME = "BAAI/bge-reranker-v2-m3"
DEFAULT_MAX_CHARS = 1500
DEFAULT_MAX_LENGTH = 512
DEFAULT_CUDA_BATCH_SIZE = 32
DEFAULT_CPU_BATCH_SIZE = 8

_model = None
_model_device: str | None = None


def _env_int(name: str, default: int, minimum: int = 64) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        return default


def get_rerank_batch_size(device: str | None = None) -> int:
    """Return rerank batch size from SECONDBRAIN_RERANK_BATCH_SIZE or device default.

    Defaults: 32 on CUDA, 8 on CPU. Non-positive or unparseable values fall back to default.
    """
    dev = select_device() if device is None else device.strip().lower()
    default = DEFAULT_CUDA_BATCH_SIZE if dev.startswith("cuda") else DEFAULT_CPU_BATCH_SIZE
    raw = os.environ.get("SECONDBRAIN_RERANK_BATCH_SIZE", "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
        return val if val >= 1 else default
    except ValueError:
        return default


def _reset_model() -> None:
    """Clear the cached CrossEncoder model (useful in tests)."""
    global _model, _model_device
    _model = None
    _model_device = None


def _get_model():
    global _model, _model_device
    if _model is None:
        from sentence_transformers import CrossEncoder

        device = select_device()
        fp16 = use_fp16(device)
        max_length = _env_int(
            "SECONDBRAIN_RERANK_MAX_LENGTH", DEFAULT_MAX_LENGTH, minimum=128
        )
        if fp16:
            try:
                import torch

                _model = CrossEncoder(
                    _MODEL_NAME,
                    max_length=max_length,
                    device=device,
                    automodel_args={"torch_dtype": torch.float16},
                )
            except TypeError:
                _model = CrossEncoder(
                    _MODEL_NAME,
                    max_length=max_length,
                    device=device,
                )
                inner = getattr(_model, "model", None)
                if inner is not None and hasattr(inner, "half"):
                    inner.half()
        else:
            _model = CrossEncoder(
                _MODEL_NAME,
                max_length=max_length,
                device=device,
            )
        _model_device = device
    return _model


def _sigmoid(x: np.ndarray) -> np.ndarray:
    """Logistic sigmoid, clipped to avoid exp overflow. Monotonic, maps to (0, 1)."""
    return 1.0 / (1.0 + np.exp(-np.clip(x, -500.0, 500.0)))


def _pair_document(c: dict, text_field: str) -> str:
    """Rerank pair document: title + graph edge context + content."""
    via = c.get("via_relationship") or {}
    max_chars = _env_int("SECONDBRAIN_RERANK_MAX_CHARS", DEFAULT_MAX_CHARS, minimum=128)
    return (
        (c.get("title") or "")
        + "\n"
        + (via.get("context") or "")
        + "\n"
        + (c.get(text_field, "") or "")[:max_chars]
    )


def _predict_scores(model, pairs: list[tuple[str, str]], batch_size: int):
    """Call model.predict with batch_size when supported by the model/test double."""
    try:
        params = inspect.signature(model.predict).parameters
        accepts_batch = "batch_size" in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    except (TypeError, ValueError):
        accepts_batch = True
    if accepts_batch:
        return model.predict(pairs, batch_size=batch_size)
    return model.predict(pairs)


def rerank(query: str, candidates: list[dict], text_field: str = "content", top_k: int | None = None) -> list[dict]:
    """Rerank candidate nodes against the query. Returns candidates sorted by reranker score.

    The cross-encoder emits raw logits; they are sigmoid-normalized here so
    ``rerank_score`` is in (0, 1). Sigmoid is monotonic, so the ranking order
    is identical to the raw-logit order.
    """
    if not candidates:
        return []
    model = _get_model()
    batch_size = get_rerank_batch_size(_model_device)
    pairs = [(query, _pair_document(c, text_field)) for c in candidates]
    scores = _sigmoid(np.asarray(_predict_scores(model, pairs, batch_size), dtype=np.float64))
    for c, s in zip(candidates, scores):
        c["rerank_score"] = float(s)
    ranked = sorted(candidates, key=lambda x: x["rerank_score"], reverse=True)
    return ranked[:top_k] if top_k else ranked
