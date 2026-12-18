"""Entity definitions: everything the engine needs to know about a CRM entity.

Adding a new entity (Lead, Company, ...) = write one EntityDefinition and
register it. No engine, planner or API code changes.
"""

from dataclasses import dataclass, field
from typing import Annotated, Any

from pydantic import BaseModel, Field, TypeAdapter, ValidationError

_FILTER_OPS = {"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}

MAX_BIGINT = 2**63 - 1
MAX_INT = 2**31 - 1

# What a filter value must look like for each column type. Checked when the
# action is created: a bad value must be a 422, not a failure in the planner.
_Bigint = Annotated[int, Field(strict=True, ge=-MAX_BIGINT - 1, le=MAX_BIGINT)]
_Integer = Annotated[int, Field(strict=True, ge=-MAX_INT - 1, le=MAX_INT)]
_Text = Annotated[str, Field(strict=True, pattern=r"^[^\x00]*$")]  # Postgres text cannot hold NUL
_NonEmpty = Field(min_length=1)

_FILTER_ONE: dict[str, TypeAdapter[Any]] = {
    "bigint": TypeAdapter(_Bigint),
    "integer": TypeAdapter(_Integer),
    "text": TypeAdapter(_Text),
}
_FILTER_MANY: dict[str, TypeAdapter[Any]] = {
    "bigint": TypeAdapter(Annotated[list[_Bigint], _NonEmpty]),
    "integer": TypeAdapter(Annotated[list[_Integer], _NonEmpty]),
    "text": TypeAdapter(Annotated[list[_Text], _NonEmpty]),
}


class InvalidRequestError(ValueError):
    """A client error in a bulk action request (maps to HTTP 422)."""


@dataclass(frozen=True)
class EntityDefinition:
    name: str
    table: str
    # Pydantic model of the updatable fields. All fields optional (partial
    # update); extra="forbid" so unknown fields are rejected, not ignored.
    update_model: type[BaseModel]
    # column name -> postgres type, used to cast JSON values in set-based SQL
    column_types: dict[str, str]
    filterable: frozenset[str] = field(default_factory=frozenset)
    # text fields an action may be de-duplicated by
    dedupe_fields: frozenset[str] = field(default_factory=frozenset)

    @property
    def updatable_fields(self) -> list[str]:
        return list(self.update_model.model_fields)

    def validate_updates(self, data: dict[str, Any]) -> dict[str, Any]:
        """Validate a partial update. Returns only the fields that were set."""
        try:
            model = self.update_model.model_validate(data)
        except ValidationError as e:
            raise InvalidRequestError(_format_validation_error(e)) from None
        updates = model.model_dump(mode="json", exclude_unset=True)
        for name, value in updates.items():
            if isinstance(value, str) and "\x00" in value:
                raise InvalidRequestError(f"{name}: must not contain NUL characters")
        return updates

    def validate_dedupe_by(self, name: str | None) -> str | None:
        if name is not None and name not in self.dedupe_fields:
            raise InvalidRequestError(
                f"dedupeBy: '{name}' is not supported for {self.name}; "
                f"use one of {sorted(self.dedupe_fields)}"
            )
        return name

    def build_filter(self, filt: dict[str, Any], first_param: int) -> tuple[str, list[Any]]:
        """Turn {"status": "active", "age": {"gte": 30}, "id": [1,2]} into SQL.

        Field names are checked against a whitelist; values are always bound
        parameters, never interpolated. Every field must carry a condition: an
        empty one would silently match the whole account.
        """
        if not filt:
            raise InvalidRequestError(
                'filter must not be empty; to target every record use {"all": true} instead'
            )
        clauses: list[str] = []
        params: list[Any] = []

        def bind(value: Any) -> str:
            params.append(value)
            return f"${first_param + len(params) - 1}"

        for fname, cond in filt.items():
            if fname not in self.filterable:
                raise InvalidRequestError(
                    f"cannot filter on '{fname}'; filterable fields: {sorted(self.filterable)}"
                )
            col_type = self.column_types[fname]
            if isinstance(cond, list):
                cond = {"in": cond}
            elif not isinstance(cond, dict):
                cond = {"eq": cond}
            if not cond:
                raise InvalidRequestError(f"filter on '{fname}' has no condition")
            for op, value in cond.items():
                if op != "in" and op not in _FILTER_OPS:
                    raise InvalidRequestError(f"unknown filter operator '{op}' on '{fname}'")
                adapter = (_FILTER_MANY if op == "in" else _FILTER_ONE)[col_type]
                try:
                    value = adapter.validate_python(value)
                except ValidationError as e:
                    raise InvalidRequestError(
                        f"filter on '{fname}' ({op}): {_format_validation_error(e)}"
                    ) from None
                if op == "in":
                    clauses.append(f"{fname} = ANY({bind(value)}::{col_type}[])")
                else:
                    clauses.append(f"{fname} {_FILTER_OPS[op]} {bind(value)}::{col_type}")
        return " AND ".join(clauses), params


def _format_validation_error(e: ValidationError) -> str:
    parts = []
    for err in e.errors():
        loc = ".".join(str(p) for p in err["loc"]) or "value"
        parts.append(f"{loc}: {err['msg']}")
    return "; ".join(parts)
