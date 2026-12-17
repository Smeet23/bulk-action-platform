"""Entity definitions: everything the engine needs to know about a CRM entity.

Adding a new entity (Lead, Company, ...) = write one EntityDefinition and
register it. No engine, planner or API code changes.
"""

from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel, ValidationError

_FILTER_OPS = {"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}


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

    @property
    def updatable_fields(self) -> list[str]:
        return list(self.update_model.model_fields)

    def validate_updates(self, data: dict[str, Any]) -> dict[str, Any]:
        """Validate a partial update. Returns only the fields that were set."""
        try:
            model = self.update_model.model_validate(data)
        except ValidationError as e:
            raise InvalidRequestError(_format_validation_error(e)) from None
        return model.model_dump(mode="json", exclude_unset=True)

    def build_filter(self, filt: dict[str, Any], first_param: int) -> tuple[str, list[Any]]:
        """Turn {"status": "active", "age": {"gte": 30}, "id": [1,2]} into SQL.

        Field names are checked against a whitelist; values are always bound
        parameters, never interpolated.
        """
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
                clauses.append(f"{fname} = ANY({bind(cond)}::{col_type}[])")
            elif isinstance(cond, dict):
                for op, value in cond.items():
                    if op == "in":
                        clauses.append(f"{fname} = ANY({bind(value)}::{col_type}[])")
                    elif op in _FILTER_OPS:
                        clauses.append(f"{fname} {_FILTER_OPS[op]} {bind(value)}::{col_type}")
                    else:
                        raise InvalidRequestError(f"unknown filter operator '{op}' on '{fname}'")
            else:
                clauses.append(f"{fname} = {bind(cond)}::{col_type}")
        return (" AND ".join(clauses) or "TRUE"), params


def _format_validation_error(e: ValidationError) -> str:
    parts = []
    for err in e.errors():
        loc = ".".join(str(p) for p in err["loc"]) or "value"
        parts.append(f"{loc}: {err['msg']}")
    return "; ".join(parts)
