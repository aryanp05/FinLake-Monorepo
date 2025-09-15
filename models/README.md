# Sentiment Models

- `fast_model/` — distilled transformer (fast triage) — placeholder stubs
- `accurate_model/` — FinBERT/RoBERTa (refinement) — placeholder stubs
- `inference/http_endpoints_stub.py` — pretend REST layer for the models

The FastAPI agents call local tool wrappers; you can swap those to call real inference services later.
