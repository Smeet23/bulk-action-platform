from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field

from app.core.entities.base import EntityDefinition

ContactStatus = Literal["active", "inactive", "lead", "customer", "churned"]


class ContactUpdate(BaseModel):
    """Updatable Contact fields. Defaults are not validated, so an omitted
    field stays unset, while an explicit null for a NOT NULL column fails."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    name: Annotated[str, Field(min_length=1, max_length=200)] = None  # type: ignore[assignment]
    email: EmailStr = None  # type: ignore[assignment]
    age: Annotated[int, Field(ge=0, le=150)] | None = None
    status: ContactStatus = None  # type: ignore[assignment]


CONTACT = EntityDefinition(
    name="contact",
    table="contacts",
    update_model=ContactUpdate,
    column_types={"id": "bigint", "name": "text", "email": "text", "age": "integer", "status": "text"},
    filterable=frozenset({"id", "name", "email", "age", "status"}),
    dedupe_fields=frozenset({"email"}),
)
