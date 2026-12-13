from __future__ import annotations

import operator
import re
from typing import TYPE_CHECKING, Any

from daft.dependencies import pa, pc
from daft.expressions import Expression
from daft.expressions.visitor import ExpressionVisitor

if TYPE_CHECKING:
    from collections.abc import Callable

    import lance

    from daft.daft import PyExpr
    from daft.logical.schema import DataType, Schema


# SQL functions can be evaluated separately by Lance on the driver and each
# worker. Only use function-free predicates unless those values have been bound.
_SQL_FUNCTION_OR_GROUP = re.compile(r"""(\w+|["`])\s*\(""")
_SQL_QUERY_SCOPED_VALUE = re.compile(
    r"\b(?:current_(?:date|time|timestamp|user|schema|catalog|role)|localtime|localtimestamp|session_user)\b",
    re.IGNORECASE,
)


def candidate_fragment_ids(dataset: lance.LanceDataset, predicate: str | None) -> list[int]:
    """Plan a conditional write using the same snapshot its workers open."""
    if predicate is not None and (
        any(marker in predicate for marker in ("--", "/*"))
        or _SQL_QUERY_SCOPED_VALUE.search(predicate)
        or any(
            match[1].lower() not in {"in", "and", "or", "not", "between", "when", "then", "else", "is"}
            for match in _SQL_FUNCTION_OR_GROUP.finditer(predicate)
        )
    ):
        predicate = None
    return list(dataset.fragment_ids(filter=predicate))


_COMPARISONS: dict[str, Callable[[pc.Expression, pc.Expression], pc.Expression]] = {
    "equal": operator.eq,
    "less_than": operator.lt,
    "less_than_or_equal": operator.le,
    "greater_than": operator.gt,
    "greater_than_or_equal": operator.ge,
}


class _PruningPredicateVisitor(ExpressionVisitor[pc.Expression | None]):
    """Translate comparisons whose coercion agrees across Daft and Lance."""

    def __init__(self, schema: Schema, arrow_schema: pa.Schema):
        self.schema = schema
        self.arrow_schema = arrow_schema

    def visit_function(self, name: str, args: list[Expression]) -> pc.Expression | None:
        if name in {"and", "or"}:
            left_filter, right_filter = (self.visit(arg) for arg in args)
            if left_filter is None or right_filter is None:
                return None
            return left_filter & right_filter if name == "and" else left_filter | right_filter

        compare = _COMPARISONS.get(name)
        if compare is None:
            return None
        left, right = args
        column, literal = (left, right) if left.is_column() else (right, left)
        column_name = column.column_name() if column.is_column() else None
        if column_name is None or column_name not in self.arrow_schema.names or not literal.is_literal():
            return None
        column_type = self.arrow_schema.field(column_name).type
        literal_type = literal._to_field(self.schema).dtype.to_arrow_dtype()
        if not (
            (pa.types.is_signed_integer(column_type) and pa.types.is_signed_integer(literal_type))
            or (pa.types.is_unsigned_integer(column_type) and pa.types.is_unsigned_integer(literal_type))
            or (
                (pa.types.is_string(column_type) or pa.types.is_large_string(column_type))
                and pa.types.is_large_string(literal_type)
            )
        ):
            return None
        field = pc.field(column_name)
        # PyArrow accepts a typed Scalar here, which the stubs omit.
        scalar = pc.scalar(pa.scalar(literal.as_py(), type=literal_type))  # type: ignore[arg-type]
        return compare(field, scalar) if left.is_column() else compare(scalar, field)

    def visit_col(self, name: str) -> None:
        return None

    def visit_lit(self, value: Any) -> None:
        return None

    def visit_alias(self, expr: Expression, alias: str) -> pc.Expression | None:
        return self.visit(expr)

    def visit_cast(self, expr: Expression, dtype: DataType) -> None:
        return None

    def visit_coalesce(self, args: list[Expression]) -> None:
        return None


def pruning_filter(predicate: PyExpr, schema: Schema, arrow_schema: pa.Schema) -> pc.Expression | None:
    return _PruningPredicateVisitor(schema, arrow_schema).visit(Expression._from_pyexpr(predicate))
