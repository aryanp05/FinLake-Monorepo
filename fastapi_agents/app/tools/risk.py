def check(order: dict, portfolio: dict, rules: dict) -> tuple[bool, dict]:
    max_notional = rules.get("max_notional", 10000)
    notional = abs(order.get("qty", 0) * order.get("price", 0))
    approved = notional <= max_notional
    if not approved:
        # downsize to fit
        scale = max_notional / max(notional, 1)
        order["qty"] = int(order["qty"] * scale)
        approved = order["qty"] > 0
    return approved, order
