from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import lance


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
