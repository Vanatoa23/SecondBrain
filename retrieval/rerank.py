"""Reranking via bge-reranker-v2-m3 cross-encoder."""

from __future__ import annotations

import os

import numpy as np

_MODEL_NAME = "BAAI/bge-reranker-v2-m3"
DEFAULT_MAX_CHARS = 1500
DEFAULT_MAX_LENGTH = 512
_model = None


def _env_int(name: str, default: int, minimum: int = 64) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        return default


def _get_model():
    global _model
    if _model is None:
        from sentence_transformers import CrossEncoder

        _model = CrossEncoder(
            _MODEL_NAME,
            max_length=_env_int("SECONDBRAIN_RERANK_MAX_LENGTH", DEFAULT_MAX_LENGTH, minimum=128),
        )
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


def rerank(query: str, candidates: list[dict], text_field: str = "content", top_k: int | None = None) -> list[dict]:
    """Rerank candidate nodes against the query. Returns candidates sorted by reranker score.

    The cross-encoder emits raw logits; they are sigmoid-normalized here so
    ``rerank_score`` is in (0, 1). Sigmoid is monotonic, so the ranking order
    is identical to the raw-logit order.
    """
    if not candidates:
        return []
    model = _get_model()
    pairs = [(query, _pair_document(c, text_field)) for c in candidates]
    scores = _sigmoid(np.asarray(model.predict(pairs), dtype=np.float64))
    for c, s in zip(candidates, scores):
        c["rerank_score"] = float(s)
    ranked = sorted(candidates, key=lambda x: x["rerank_score"], reverse=True)
    return ranked[:top_k] if top_k else ranked
