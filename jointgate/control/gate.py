"""开放窗声明的低影响自检门槛：哪些操作须先取得本轮校准资格。"""

from ..values import choice, json_value, object_value, refuse, unique

MODES = frozenset({"single", "reusable"})


def declare(raw, operations):
    policy = object_value(raw, ("operation", "mode", "opens"))
    operation = choice(policy["operation"], operations, "自检操作")
    opens = unique(policy["opens"], lambda one: choice(one, operations, "自检放行操作"))
    if operation in opens:
        refuse("value", "自检操作不能为自身放行")
    return {"operation": operation, "mode": choice(policy["mode"], MODES, "自检资格方式"), "opens": opens}


def policy(row):
    stored = row["selfcheck"]
    return json_value(stored) if stored is not None else None


def gates(policy, operation):
    return policy is not None and operation in policy["opens"]


def selfcheck(policy, operation):
    return policy is not None and operation == policy["operation"]
