"""Independent endpoint arithmetic for the remaining Qlib and Formulaic routes."""

import ast
from fractions import Fraction
from functools import lru_cache
import math
import operator
import re
from statistics import stdev


ARITHMETIC = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
              ast.Div: operator.truediv}


@lru_cache(maxsize=100)
def expression(formula):
    return ast.parse(re.sub(r"\$([a-z]+)", r"\1", formula), mode="eval").body


def finite(values):
    return [v for v in values if v is not None]


def quantile(values, probability):
    ordered = sorted(values)
    position = (len(ordered) - 1) * probability
    left = int(position)
    return ordered[left] + (ordered[math.ceil(position)] - ordered[left]) * (position - left)


def linear(kind, window):
    points = [(i, float(y)) for i, y in enumerate(window) if y is not None]
    if len(points) < 2 or kind == "Resi" and window[-1] is None:
        return None
    xs, ys = zip(*points, strict=True)
    mean_x, mean_y = math.fsum(xs) / len(xs), math.fsum(ys) / len(ys)
    dx, dy = [x - mean_x for x in xs], [y - mean_y for y in ys]
    xx = math.fsum(x * x for x in dx)
    xy = math.fsum(x * y for x, y in zip(dx, dy, strict=True))
    if kind == "Rsquare":
        if stdev(ys) <= 2e-5:
            return None
        yy = math.fsum(y * y for y in dy)
        return min(1.0, (xy / math.sqrt(xx) / math.sqrt(yy)) ** 2)
    slope = xy / xx
    if kind == "Slope":
        return slope
    return float(window[-1]) - (mean_y + slope * (len(window) - 1 - mean_x))


def correlation(left, right):
    measured_left, measured_right = finite(left), finite(right)
    if (len(measured_left) < 2 or len(measured_right) < 2 or
        stdev(measured_left) <= 2e-5 or stdev(measured_right) <= 2e-5):
        return None
    pairs = [(x, y) for x, y in zip(left, right, strict=True) if x is not None and y is not None]
    if len(pairs) < 2:
        return None
    xs, ys = zip(*pairs, strict=True)
    x0, y0 = math.fsum(xs) / len(xs), math.fsum(ys) / len(ys)
    dx, dy = [x - x0 for x in xs], [y - y0 for y in ys]
    denom = math.sqrt(math.fsum(x * x for x in dx)) * math.sqrt(math.fsum(y * y for y in dy))
    if not denom:
        return None
    return math.fsum(x * y for x, y in zip(dx, dy, strict=True)) / denom


def qlib_endpoint(formula, inputs, position):
    @lru_cache(maxsize=None)
    def evaluate(node, i):
        if i < 0:
            return None
        if isinstance(node, ast.Name):
            return inputs[node.id][i]
        if isinstance(node, ast.Constant) and type(node.value) in (int, float):
            return node.value
        if isinstance(node, ast.Compare):
            left, right = evaluate(node.left, i), evaluate(node.comparators[0], i)
            if left is None or right is None:
                return 0
            assert len(node.ops) == 1 and isinstance(node.ops[0], (ast.Gt, ast.Lt))
            return int(left > right) if isinstance(node.ops[0], ast.Gt) else int(left < right)
        if isinstance(node, ast.BinOp):
            left, right = evaluate(node.left, i), evaluate(node.right, i)
            if left is None or right is None or isinstance(node.op, ast.Div) and right == 0:
                return None
            return ARITHMETIC[type(node.op)](left, right)
        assert isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and not node.keywords
        name = node.func.id
        arg = node.args[0]
        if name == "Ref":
            depth = ast.literal_eval(node.args[1])
            return evaluate(arg, i - depth if depth else 0)
        if name in {"Abs", "Log", "Greater", "Less"}:
            left = evaluate(arg, i)
            if left is None:
                return None
            if name == "Abs":
                return abs(left)
            if name == "Log":
                return math.log(left) if left > 0 else None
            right = evaluate(node.args[1], i)
            if right is None:
                return None
            return max(left, right) if name == "Greater" else min(left, right)
        size = ast.literal_eval(node.args[2 if name == "Corr" else 1])
        assert isinstance(size, int) and size > 0
        indices = range(max(0, i - size + 1), i + 1)
        rows = [evaluate(arg, j) for j in indices]
        if name == "Corr":
            return correlation(rows, [evaluate(node.args[1], j) for j in indices])
        if name in {"Slope", "Resi", "Rsquare"}:
            return linear(name, rows)
        values = finite(rows)
        if not values:
            return None
        if name == "Mean":
            return math.fsum(values) / len(values)
        if name == "Std":
            return stdev(values) if len(values) >= 2 else None
        if name == "Rank":
            current = rows[-1]
            if current is None:
                return None
            lower = sum(value < current for value in values)
            ties = sum(value == current for value in values)
            return (lower + (ties + 1) / 2) / len(values)
        if name == "Quantile":
            return quantile(values, ast.literal_eval(node.args[2]))
        return {"Sum": math.fsum, "Max": max, "Min": min}[name](values)

    return evaluate(expression(formula), position)


def formulaic_endpoint(sid, inputs, end):
    closes = inputs["close"]
    if sid == "FORMULAIC101:101":
        values = [inputs[field][end] for field in ("open", "high", "low", "close")]
        if None in values:
            return None
        op, high, low, close = values
        if not low <= min(op, close) <= max(op, close) <= high:
            return None
        return (close - op) / (high - low + 0.001)
    if sid == "FORMULAIC101:012":
        current, previous = inputs["volume"][end], inputs["volume"][end - 1]
        if None in (current, previous, closes[end], closes[end - 1]):
            return None
        sign = int(current > previous) - int(current < previous)
        return sign * (closes[end - 1] - closes[end])
    if sid == "FORMULAIC101:009":
        recent = closes[end - 5:end + 1]
        assert len(recent) == 6
        if None in recent:
            return None
        changes = [b - a for a, b in zip(recent[:-1], recent[1:], strict=True)]
        return changes[-1] if min(changes) > 0 or max(changes) < 0 else -changes[-1]
    assert sid == "FORMULAIC101:024"
    recent = closes[end - 199:end + 1]
    assert len(recent) == 200
    if None in recent:
        return None
    ratio = (math.fsum(recent[100:]) - math.fsum(recent[:100])) / (100 * recent[99])
    return min(recent[100:]) - recent[-1] if ratio <= 0.05 else recent[-4] - recent[-1]


def wvma(inputs, position, size):
    weighted = []
    for i in range(position - size + 1, position + 1):
        previous, current, volume = inputs["close"][i - 1], inputs["close"][i], inputs["volume"][i]
        if None not in (previous, current, volume):
            weighted.append(abs(Fraction(current) / Fraction(previous) - 1) * Fraction(volume))
    if len(weighted) < 2:
        return None
    average = sum(weighted) / len(weighted)
    variance = sum((x - average) ** 2 for x in weighted) / (len(weighted) - 1)
    return math.sqrt(variance) / float(average + Fraction(1e-12))
