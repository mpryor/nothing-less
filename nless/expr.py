"""Row expressions for ``:where`` filters and ``:let`` computed columns.

A small language over the cells of one row::

    latency > 500 && status != 200
    contains(lower(msg), "timeout") or code =~ "^5"
    bytes / 1024
    bucket(time, "5m")

It is strict on purpose.  A cell that cannot take part in an expression (text
where a number is needed, an empty cell, division by zero) makes the result
*unknown* rather than being guessed at: a ``:where`` filter leaves an unknown
row out, a ``:let`` column leaves the cell empty, and row accounting reports
how many rows that happened to.

Arithmetic is decimal, so ``0.1 + 0.2`` is ``0.3``.

Values are numbers (``Decimal``), text (``str``), booleans, or ``None`` for
unknown.  Every node has a static kind, so mistakes such as ``status > "500"``
(a number compared with quoted text) are rejected when the expression is
compiled, not discovered row by row.
"""

from __future__ import annotations

import operator
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Context, Decimal

from .dataprocessing import _looks_numeric, to_decimal
from .timebucket import WindowError, bucket_start, parse_window

Value = Decimal | str | bool | None
Getter = Callable[[str], "str | None"]
Resolver = Callable[[str], "str | None"]

# Static kinds
NUM = "number"
STR = "text"
BOOL = "condition"
CELL = "column"  # a cell: text that is read as a number when it looks like one

_CTX = Context(prec=34)
_TOKEN_RE = re.compile(
    r"""\s*(?:
        (?P<num>(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)
      | (?P<str>"[^"]*"|'[^']*')
      | (?P<quoted>`[^`]+`)
      | (?P<name>[A-Za-z_][A-Za-z0-9_.]*)
      | (?P<op>&&|\|\||==|!=|<=|>=|=~|!~|[-+*/()<>=!,])
    )""",
    re.VERBOSE,
)
_COMPARISONS = {
    "==": operator.eq,
    "=": operator.eq,
    "!=": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
}
_WORD_OPS = {"and": "&&", "or": "||", "not": "!"}


class ExprError(ValueError):
    """An expression that cannot be compiled; the message is for the user."""


@dataclass(frozen=True)
class _Node:
    kind: str
    fn: Callable[[Getter], Value]
    literal: str | None = None  # the text of a quoted literal


@dataclass(frozen=True)
class Expr:
    """A compiled expression.  Immutable; safe to share between buffers."""

    source: str
    kind: str
    columns: tuple[str, ...]
    _fn: Callable[[Getter], Value] = field(repr=False, compare=False)

    def evaluate(self, get: Getter) -> Value:
        """Value for one row; *get* maps a column name to its cell or None."""
        return self._fn(get)

    def matches(self, get: Getter) -> bool:
        """True only when the expression is definitely true for the row."""
        return self._fn(get) is True

    def text(self, get: Getter) -> str:
        """Cell text for one row; an unknown value is an empty cell."""
        return format_value(self._fn(get))

    def __deepcopy__(self, memo: dict) -> Expr:
        return self


def format_value(value: Value) -> str:
    if value is None:
        return ""
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, Decimal):
        if value == 0:
            value = abs(value)  # no "-0"
        return format(value, "f")
    return value


def to_number(value: Value) -> Decimal | None:
    """Read a cell as a number, or None when it is not one.

    Decimal notation counts, with or without thousands separators
    (``1,200``): no units, currency signs or percent signs, and not ``nan``
    or ``inf``.
    """
    if value.__class__ is Decimal:
        return value  # type: ignore[return-value]
    if value.__class__ is not str:
        return None
    text = value.strip()  # type: ignore[union-attr]
    if _looks_numeric(text):
        return to_decimal(text)
    return None


def _tokenize(source: str) -> list[tuple[str, str, int]]:
    tokens = []
    pos = 0
    end = len(source.rstrip())
    while pos < end:
        m = _TOKEN_RE.match(source, pos)
        if m is None:
            rest = source[pos:].lstrip()
            if rest[:1] in "\"'`":
                raise ExprError(f"unclosed {rest[0]} quote")
            raise ExprError(f"unexpected '{rest[:1]}'")
        kind = m.lastgroup
        text = m.group(kind)
        if kind == "name" and text.lower() in _WORD_OPS:
            kind, text = "op", _WORD_OPS[text.lower()]
        tokens.append((kind, text, m.start(kind)))
        pos = m.end()
    return tokens


def _arith(op: str, left: _Node, right: _Node) -> _Node:
    for side in (left, right):
        if side.kind not in (NUM, CELL):
            raise ExprError(f"'{op}' needs numbers, got a {side.kind}")
    lf, rf = left.fn, right.fn
    calc = {
        "+": _CTX.add,
        "-": _CTX.subtract,
        "*": _CTX.multiply,
        "/": _CTX.divide,
    }[op]

    def fn(get: Getter) -> Value:
        a = to_number(lf(get))
        if a is None:
            return None
        b = to_number(rf(get))
        if b is None:
            return None
        try:
            return calc(a, b)
        except ArithmeticError:  # division by zero, overflow
            return None

    return _Node(NUM, fn)


def _negate(operand: _Node) -> _Node:
    if operand.kind not in (NUM, CELL):
        raise ExprError(f"'-' needs a number, got a {operand.kind}")
    f = operand.fn

    def fn(get: Getter) -> Value:
        a = to_number(f(get))
        return None if a is None else -a

    return _Node(NUM, fn)


def _compare(op: str, left: _Node, right: _Node) -> _Node:
    kinds = (left.kind, right.kind)
    if BOOL in kinds:
        raise ExprError(f"'{op}' cannot compare a condition; use && and ||")
    if STR in kinds and NUM in kinds:
        raise ExprError(
            f"'{op}' compares a number with text; "
            "quote both sides or neither (a quoted value is compared as text)"
        )
    lf, rf = left.fn, right.fn
    py = _COMPARISONS[op]
    ordering = op in ("<", "<=", ">", ">=")
    unequal = op == "!="
    if ordering:
        for side in (left, right):
            if side.literal is not None and to_number(side.literal) is not None:
                raise ExprError(
                    f"'{side.literal}' is quoted, so '{op}' would compare it as "
                    f"text (where '1000' sorts before '{side.literal}'); "
                    "remove the quotes to compare it as a number"
                )

    if STR in kinds:
        # Text comparison: exact, case-sensitive.
        def fn(get: Getter) -> Value:
            a, b = lf(get), rf(get)
            if a is None or b is None:
                return None
            return py(a, b)

    elif NUM in kinds:
        # Numeric comparison.  A cell that is not a number is not equal to
        # any number; whether it is less or greater is unknown.
        def fn(get: Getter) -> Value:
            a, b = lf(get), rf(get)
            if a is None or b is None:
                return None
            a, b = to_number(a), to_number(b)
            if a is None or b is None:
                return None if ordering else unequal
            return py(a, b)

    else:
        # Two cells: as numbers when both are, as text when neither is.
        def fn(get: Getter) -> Value:
            a, b = lf(get), rf(get)
            if a is None or b is None:
                return None
            na, nb = to_number(a), to_number(b)
            if na is not None and nb is not None:
                return py(na, nb)
            if not ordering or (na is None and nb is None):
                return py(a, b)
            return None

    return _Node(BOOL, fn)


def _regex(op: str, left: _Node, pattern_text: str) -> _Node:
    if left.kind not in (CELL, STR):
        raise ExprError(f"'{op}' needs text on the left, got a {left.kind}")
    try:
        pattern = re.compile(pattern_text, re.IGNORECASE)
    except re.error as e:
        raise ExprError(f"invalid regex '{pattern_text}': {e}") from e
    f = left.fn
    want = op == "=~"

    def fn(get: Getter) -> Value:
        a = f(get)
        if a is None:
            return None
        return (pattern.search(a) is not None) == want  # type: ignore[arg-type]

    return _Node(BOOL, fn)


def _logic(op: str, left: _Node, right: _Node) -> _Node:
    for side in (left, right):
        if side.kind != BOOL:
            raise ExprError(
                f"'{op}' joins conditions, got a {side.kind}; "
                "compare it with something first"
            )
    lf, rf = left.fn, right.fn

    if op == "&&":

        def fn(get: Getter) -> Value:
            a = lf(get)
            if a is False:
                return False
            b = rf(get)
            if b is False:
                return False
            return None if a is None or b is None else True

    else:

        def fn(get: Getter) -> Value:
            a = lf(get)
            if a is True:
                return True
            b = rf(get)
            if b is True:
                return True
            return None if a is None or b is None else False

    return _Node(BOOL, fn)


def _not(operand: _Node) -> _Node:
    if operand.kind != BOOL:
        raise ExprError(f"'!' needs a condition, got a {operand.kind}")
    f = operand.fn

    def fn(get: Getter) -> Value:
        a = f(get)
        return None if a is None else not a

    return _Node(BOOL, fn)


def _text_fn(result_kind: str, impl: Callable[..., Value]):
    def build(name: str, args: list[_Node]) -> _Node:
        for arg in args:
            if arg.kind not in (CELL, STR):
                raise ExprError(f"{name}() needs text, got a {arg.kind}")
        fns = [a.fn for a in args]

        def fn(get: Getter) -> Value:
            values = [f(get) for f in fns]
            if None in values:
                return None
            return impl(*values)

        return _Node(result_kind, fn)

    return build


def _num_fn(impl: Callable[[Decimal], Value]):
    def build(name: str, args: list[_Node]) -> _Node:
        if args[0].kind not in (NUM, CELL):
            raise ExprError(f"{name}() needs a number, got a {args[0].kind}")
        f = args[0].fn

        def fn(get: Getter) -> Value:
            a = to_number(f(get))
            return None if a is None else impl(a)

        return _Node(NUM, fn)

    return build


def _bucket(name: str, args: list[_Node]) -> _Node:
    """The start of the time window a timestamp falls in, as text."""
    cell, size = args
    if cell.kind not in (CELL, STR):
        raise ExprError(f"{name}() needs a column of timestamps, got a {cell.kind}")
    if size.literal is None:
        raise ExprError(
            f"{name}() needs its bucket size in quotes, like {name}(time, '5m')"
        )
    try:
        window = parse_window(size.literal)
    except WindowError as e:
        raise ExprError(f"{name}(): {e}") from e
    f = cell.fn

    def fn(get: Getter) -> Value:
        text = f(get)
        return None if text is None else bucket_start(text, window)

    return _Node(STR, fn)


# name -> (argument count, builder).  round() is handled by the parser
# because its second argument must be a literal.
_FUNCTIONS: dict[str, tuple[int, Callable[[str, list[_Node]], _Node]]] = {
    "contains": (2, _text_fn(BOOL, lambda a, b: b in a)),
    "startswith": (2, _text_fn(BOOL, lambda a, b: a.startswith(b))),
    "endswith": (2, _text_fn(BOOL, lambda a, b: a.endswith(b))),
    "len": (1, _text_fn(NUM, lambda a: Decimal(len(a)))),
    "upper": (1, _text_fn(STR, lambda a: a.upper())),
    "lower": (1, _text_fn(STR, lambda a: a.lower())),
    "abs": (1, _num_fn(abs)),
    "bucket": (2, _bucket),
}
FUNCTION_NAMES = (*_FUNCTIONS, "round")


class _Parser:
    def __init__(self, source: str, resolve: Resolver | None) -> None:
        self.tokens = _tokenize(source)
        self.i = 0
        self.resolve = resolve
        self.columns: list[str] = []

    def peek(self) -> tuple[str, str] | None:
        if self.i < len(self.tokens):
            kind, text, _ = self.tokens[self.i]
            return kind, text
        return None

    def peek_op(self, *ops: str) -> str | None:
        tok = self.peek()
        if tok and tok[0] == "op" and tok[1] in ops:
            return tok[1]
        return None

    def take_op(self, *ops: str) -> str | None:
        op = self.peek_op(*ops)
        if op:
            self.i += 1
        return op

    def expect(self, op: str) -> None:
        if not self.take_op(op):
            tok = self.peek()
            found = f"'{tok[1]}'" if tok else "the end"
            raise ExprError(f"expected '{op}' but found {found}")

    def parse(self) -> _Node:
        if not self.tokens:
            raise ExprError("empty expression")
        node = self.or_()
        tok = self.peek()
        if tok is not None:
            if tok[1] == "," and self.tokens[self.i - 1][0] == "num":
                raise ExprError(
                    "unexpected ','; write a number without thousands "
                    "separators, such as 1200 for 1,200"
                )
            raise ExprError(f"unexpected '{tok[1]}'")
        return node

    def or_(self) -> _Node:
        node = self.and_()
        while self.take_op("||"):
            node = _logic("||", node, self.and_())
        return node

    def and_(self) -> _Node:
        node = self.not_()
        while self.take_op("&&"):
            node = _logic("&&", node, self.not_())
        return node

    def not_(self) -> _Node:
        if self.take_op("!"):
            return _not(self.not_())
        return self.comparison()

    def comparison(self) -> _Node:
        left = self.sum_()
        op = self.take_op(*_COMPARISONS, "=~", "!~")
        if op is None:
            return left
        if op in ("=~", "!~"):
            tok = self.peek()
            if tok is None or tok[0] != "str":
                raise ExprError(f"'{op}' needs a quoted regex on the right")
            self.i += 1
            node = _regex(op, left, tok[1][1:-1])
        else:
            node = _compare(op, left, self.sum_())
        if self.peek_op(*_COMPARISONS, "=~", "!~"):
            raise ExprError("comparisons cannot be chained; join them with &&")
        return node

    def sum_(self) -> _Node:
        node = self.product()
        while op := self.take_op("+", "-"):
            node = _arith(op, node, self.product())
        return node

    def product(self) -> _Node:
        node = self.unary()
        while op := self.take_op("*", "/"):
            node = _arith(op, node, self.unary())
        return node

    def unary(self) -> _Node:
        if self.take_op("-"):
            return _negate(self.unary())
        return self.primary()

    def primary(self) -> _Node:
        tok = self.peek()
        if tok is None:
            raise ExprError("the expression ends too early")
        kind, text = tok
        self.i += 1
        if kind == "num":
            number = Decimal(text)
            return _Node(NUM, lambda get: number)
        if kind == "str":
            literal = text[1:-1]
            return _Node(STR, lambda get: literal, literal)
        if kind == "quoted":
            return self.column(text[1:-1])
        if kind == "name":
            if self.take_op("("):
                return self.call(text)
            return self.column(text)
        if text == "(":
            node = self.or_()
            self.expect(")")
            return node
        raise ExprError(f"unexpected '{text}'")

    def column(self, name: str) -> _Node:
        if self.resolve is not None:
            resolved = self.resolve(name)
            if resolved is None:
                raise ExprError(f"no column '{name}'")
            name = resolved
        if name not in self.columns:
            self.columns.append(name)

        def fn(get: Getter) -> Value:
            return get(name)

        return _Node(CELL, fn)

    def call(self, name: str) -> _Node:
        fname = name.lower()
        if fname not in FUNCTION_NAMES:
            raise ExprError(
                f"unknown function '{name}' (have: {', '.join(FUNCTION_NAMES)})"
            )
        args: list[_Node] = []
        digits: int | None = None
        if not self.take_op(")"):
            while True:
                if fname == "round" and len(args) == 1:
                    digits = self.round_digits()
                else:
                    args.append(self.or_())
                if self.take_op(")"):
                    break
                self.expect(",")
        if fname == "round":
            if len(args) != 1:
                raise ExprError("round() takes a number and an optional digit count")
            return _round(args[0], digits or 0)
        arity, build = _FUNCTIONS[fname]
        if len(args) != arity:
            raise ExprError(
                f"{fname}() takes {arity} argument{'s' if arity != 1 else ''}"
            )
        return build(fname, args)

    def round_digits(self) -> int:
        negative = bool(self.take_op("-"))
        tok = self.peek()
        if tok is None or tok[0] != "num" or not tok[1].isdigit():
            raise ExprError("round() digits must be a whole number, like round(x, 2)")
        self.i += 1
        return -int(tok[1]) if negative else int(tok[1])


def _round(operand: _Node, digits: int) -> _Node:
    if operand.kind not in (NUM, CELL):
        raise ExprError(f"round() needs a number, got a {operand.kind}")
    f = operand.fn
    quantum = Decimal(1).scaleb(-digits)

    def fn(get: Getter) -> Value:
        a = to_number(f(get))
        if a is None:
            return None
        try:
            # Halves round away from zero, as in a spreadsheet
            return a.quantize(quantum, rounding=ROUND_HALF_UP, context=_CTX)
        except ArithmeticError:
            return None

    return _Node(NUM, fn)


def compile_expr(source: str, resolve: Resolver | None = None) -> Expr:
    """Compile *source*, raising :class:`ExprError` with a readable message.

    *resolve* maps a column name as written to the name the view uses, or
    None when there is no such column.  Without it names are taken as written.
    """
    source = source.strip()
    parser = _Parser(source, resolve)
    node = parser.parse()
    return Expr(source, node.kind, tuple(parser.columns), node.fn)


def compile_condition(source: str, resolve: Resolver | None = None) -> Expr:
    """Compile an expression that must be a yes/no condition (for filters)."""
    expr = compile_expr(source, resolve)
    if expr.kind != BOOL:
        raise ExprError(
            f"a filter needs a condition, but this is a {expr.kind}; "
            "compare it with something, e.g. latency > 500"
        )
    return expr
