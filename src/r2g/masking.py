"""Transform-at-load masking helpers (PRD Phase 9b, P9.6).

Masking reuses the existing :class:`~r2g.types.FieldExpression` engine rather
than introducing a parallel mechanism: a masked field is just a field expression
that overwrites the property with a de-identified value. Four deterministic
kinds are provided:

- ``hash``     – ``MD5(TO_STRING(@col))`` (irreversible digest)
- ``tokenize`` – ``SHA512(TO_STRING(@col))`` (stable token, joinable across rows)
- ``redact``   – constant ``"***"`` (value destroyed)
- ``nullify``  – ``null`` (value dropped but property kept)

All four compile in the local expression evaluator, so a masked mapping passes
validation and loads the same way on every path. ``hash``/``tokenize`` digest the
value's text as ArangoDB's ``MD5``/``SHA512`` do (lower-case hex); a blank value stays
blank rather than becoming the digest of empty text.

Masking expressions are tagged with a sentinel in ``FieldExpression.description``
so the entitlement gate can recognise a field as masked (and therefore safe to
load above threshold) without guessing from the expression text.
"""

from __future__ import annotations

from typing import Optional

from r2g.expressions import extract_bind_references
from r2g.types import FieldExpression

MASK_SENTINEL = "r2g:mask:"

# kind -> human description (also the order shown in the UI)
MASK_KINDS: dict[str, str] = {
    "hash": "Irreversible MD5 digest (not joinable)",
    "tokenize": "Stable SHA-512 token (joinable across rows)",
    "redact": 'Replace with a constant "***"',
    "nullify": "Drop the value (set to null)",
}


def make_mask_expression(column: str, kind: str) -> FieldExpression:
    """Build a :class:`FieldExpression` that masks ``column`` in place.

    ``column`` is both the source and the target property (masking overwrites
    the value). Raises :class:`ValueError` for an unknown ``kind``.
    """
    if kind not in MASK_KINDS:
        raise ValueError(
            f"Unknown mask kind '{kind}'. Expected one of: {', '.join(MASK_KINDS)}."
        )
    if kind == "redact":
        expression = '"***"'
    elif kind == "nullify":
        expression = "null"
    elif kind == "hash":
        expression = f"MD5(TO_STRING(@{column}))"
    else:  # tokenize
        expression = f"SHA512(TO_STRING(@{column}))"
    return FieldExpression(
        target=column,
        sources=[column],
        expression=expression,
        engine="aql",
        description=f"{MASK_SENTINEL}{kind}",
    )


def is_masking_expression(fx: FieldExpression) -> bool:
    """True when ``fx`` is a mask :func:`make_mask_expression` would write.

    The sentinel names the kind; the expression itself must be that kind's, over the
    one column it reads. The description is free text anyone editing the mapping can
    set, so a sentinel on any other expression (an identity copy, say) does not make
    the field masked: the gate would otherwise load it in clear. Nor does one whose
    source is not a column name but the text of an expression.
    """
    kind = mask_kind_of(fx)
    if kind not in MASK_KINDS or fx.engine != "aql" or len(fx.sources) != 1:
        return False
    column = fx.sources[0]
    if fx.expression != make_mask_expression(column, kind).expression:
        return False
    return kind in ("redact", "nullify") or extract_bind_references(fx.expression) == [column]


def mask_kind_of(fx: FieldExpression) -> Optional[str]:
    """Return the mask kind for a masking expression, else ``None``."""
    desc = fx.description or ""
    if not desc.startswith(MASK_SENTINEL):
        return None
    return desc[len(MASK_SENTINEL):] or None


__all__ = [
    "MASK_KINDS",
    "MASK_SENTINEL",
    "make_mask_expression",
    "is_masking_expression",
    "mask_kind_of",
]
