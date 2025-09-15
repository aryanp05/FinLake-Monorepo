# Mock broker execution (paper)
def place(order: dict) -> dict:
    return {"status": "filled", "order_id": "paper_" + order.get("symbol","XXX"), "filled_qty": order.get("qty",0)}
