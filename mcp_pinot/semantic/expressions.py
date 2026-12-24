"""Arithmetic over measures and metrics, such as ``revenue - refunds``."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from functools import lru_cache
import math
import re

_TOKEN = re.compile(
    r"\s*(?:(?P<number>\d+(?:\.\d+)?)|(?P<name>[a-z][a-z0-9_]*)|(?P<sign>[-+*/()]))"
)
_MAX_LENGTH = 500
_MAX_DEPTH = 20


@dataclass(frozen=True, slots=True)
class Number:
    """A constant."""

    value: float


@dataclass(frozen=True, slots=True)
class Name:
    """The id of a measure or a metric."""

    id: str


@dataclass(frozen=True, slots=True)
class Operation:
    """One of the four operations on two operands."""

    sign: str
    left: "Expression"
    right: "Expression"


type Expression = Number | Name | Operation


@lru_cache(maxsize=10_000)
def parse(text: str) -> Expression:
    """Read an expression of ids, numbers, + - * / and parentheses."""
    if len(text) > _MAX_LENGTH:
        raise ValueError(f"an expression has at most {_MAX_LENGTH} characters")
    tokens: list[Expression | str] = []
    position = 0
    while text[position:].strip():
        match = _TOKEN.match(text, position)
        if match is None:
            raise ValueError(
                f"can't read {text[position:].strip()[:20]!r}; use ids, numbers, "
                "+ - * / and parentheses"
            )
        if match["number"]:
            tokens.append(Number(float(match["number"])))
        elif match["name"]:
            tokens.append(Name(match["name"]))
        else:
            tokens.append(match["sign"])
        position = match.end()
    tree, rest = _sum(tokens, 0)
    if rest:
        raise ValueError(f"something is missing before {_show(rest[0])!r}")
    return tree


def names(tree: Expression) -> Iterator[str]:
    """List the ids in an expression, in the order written."""
    if isinstance(tree, Name):
        yield tree.id
    elif isinstance(tree, Operation):
        yield from names(tree.left)
        yield from names(tree.right)


def evaluate(tree: Expression, value_of: Callable[[str], float | None]) -> float | None:
    """Compute an expression. Without a value for every id there is no result."""
    if isinstance(tree, Number):
        return tree.value
    if isinstance(tree, Name):
        return value_of(tree.id)
    left, right = evaluate(tree.left, value_of), evaluate(tree.right, value_of)
    if left is None or right is None:
        return None
    if tree.sign == "/":
        return divide(left, right)
    if tree.sign == "*":
        return left * right
    return left + right if tree.sign == "+" else left - right


def adds_up(tree: Expression, is_total: Callable[[str], bool]) -> bool:
    """Tell whether the results of several groups can be added up to one for all.

    That holds for counts and sums, for sums and differences of these, and for a
    multiple of one, but not for a ratio or for a number of its own.
    """
    if isinstance(tree, Number):
        return tree.value == 0
    if isinstance(tree, Name):
        return is_total(tree.id)
    left, right = tree.left, tree.right
    if tree.sign == "/" or isinstance(right, Number):
        return (
            tree.sign in "*/" and isinstance(right, Number) and adds_up(left, is_total)
        )
    if tree.sign == "*":
        return isinstance(left, Number) and adds_up(right, is_total)
    return adds_up(left, is_total) and adds_up(right, is_total)


def divide(numerator: float | None, denominator: float | None) -> float | None:
    """Divide, without a result when the denominator is zero or a part is missing."""
    if numerator is None or not denominator:
        return None
    quotient = numerator / denominator
    return quotient if math.isfinite(quotient) else None


type _Tokens = list[Expression | str]


def _sum(tokens: _Tokens, depth: int) -> tuple[Expression, _Tokens]:
    tree, rest = _product(tokens, depth)
    while rest and rest[0] in ("+", "-"):
        sign = str(rest[0])
        right, rest = _product(rest[1:], depth)
        tree = Operation(sign, tree, right)
    return tree, rest


def _product(tokens: _Tokens, depth: int) -> tuple[Expression, _Tokens]:
    tree, rest = _operand(tokens, depth)
    while rest and rest[0] in ("*", "/"):
        sign = str(rest[0])
        right, rest = _operand(rest[1:], depth)
        tree = Operation(sign, tree, right)
    return tree, rest


def _operand(tokens: _Tokens, depth: int) -> tuple[Expression, _Tokens]:
    if not tokens:
        raise ValueError("the expression ends too early")
    if depth > _MAX_DEPTH:
        raise ValueError(f"parentheses are nested more than {_MAX_DEPTH} deep")
    first, rest = tokens[0], tokens[1:]
    if first == "-":
        tree, rest = _operand(rest, depth + 1)
        return Operation("-", Number(0.0), tree), rest
    if first == "(":
        tree, rest = _sum(rest, depth + 1)
        if not rest or rest[0] != ")":
            raise ValueError("a parenthesis isn't closed")
        return tree, rest[1:]
    if isinstance(first, str):
        raise ValueError(f"something is missing before {first!r}")
    return first, rest


def _show(token: Expression | str) -> str:
    if isinstance(token, Name):
        return token.id
    return f"{token.value:g}" if isinstance(token, Number) else str(token)
