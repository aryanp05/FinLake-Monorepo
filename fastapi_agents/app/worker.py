from datetime import datetime
from .tools import databricks_sql, sentiment_fast, sentiment_accurate, risk, exec_broker

# Extremely lightweight LangGraph-style state machine
NODES = ["fetch", "fast", "refine", "plan", "risk", "act", "done"]

def run_once(agent: dict, run_hooks: dict):
    state = {"agent": agent, "events": []}

    def emit(node, payload):
        state["events"].append({"ts": datetime.utcnow().isoformat(), "node": node, "payload": payload})
        if hook := run_hooks.get("on_event"):
            hook(node, payload)

    # fetch features
    feats = databricks_sql.query_gold_view("gold.sentiment_5m", {"window": "latest"})
    emit("fetch", {"rows": len(feats)})

    # fast sentiment (if headlines present; placeholder)
    fast_scores = sentiment_fast.score([f.get("headline","") for f in feats[:20]])
    emit("fast", {"scored": len(fast_scores)})

    # determine extremes (placeholder logic)
    extremes = [s for s in fast_scores if abs(s) >= 0.8]
    if extremes:
        refined = sentiment_accurate.score([f.get("headline","") for f in feats[:5]])
        emit("refine", {"refined": len(refined)})
    else:
        emit("refine", {"refined": 0})

    # plan (simple deterministic rule)
    decision = {"action": "BUY", "symbol": "AAPL", "qty": 5, "price": 100.0}
    emit("plan", decision)

    # risk
    approved, adjusted = risk.check(decision, portfolio={}, rules=agent["spec"]["risk"])
    emit("risk", {"approved": approved, "adjusted": adjusted})

    # act
    if approved:
        receipt = exec_broker.place(adjusted)
        emit("act", receipt)

    emit("done", {})
    return state
