"""The contract every bulk action implements.

The engine (planner, batch runner, logging, counters, retries, rate limiting)
is action-agnostic. A new action only decides, for one batch of items, what
happens to each entity and returns one Outcome per item.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Literal

from app.core.entities.base import EntityDefinition
from app.db import DbConn

ItemStatus = Literal["success", "failed", "skipped"]


@dataclass(frozen=True)
class Item:
    seq: int
    entity_id: int | None
    data: dict[str, Any] | None  # per-row values (CSV mode); None = use action payload


@dataclass(frozen=True)
class Outcome:
    seq: int
    status: ItemStatus
    reason: str | None = None


@dataclass(frozen=True)
class BatchContext:
    action_id: str
    account_id: str
    entity: EntityDefinition
    payload: dict[str, Any]


class BulkActionHandler(ABC):
    #: unique action type, e.g. "bulk_update"
    type: str
    #: whether a CSV upload with per-row values makes sense for this action
    supports_csv: bool = False

    @abstractmethod
    def validate_payload(self, entity: EntityDefinition, payload: dict[str, Any]) -> dict[str, Any]:
        """Validate and normalise the action payload at creation time.
        Raise InvalidRequestError on bad input. Runs in the API, before queuing."""

    def validate_csv_columns(self, entity: EntityDefinition, columns: list[str]) -> None:
        """Check a CSV header. Only called when supports_csv is True.
        Default: accept any header; actions that take CSV override this."""
        return None

    @abstractmethod
    async def process_batch(self, conn: DbConn, ctx: BatchContext, items: list[Item]) -> list[Outcome]:
        """Apply the action to one batch, inside the caller's transaction.
        Must return exactly one Outcome per item. Per-entity problems become
        failed/skipped outcomes; raising means the whole batch is retried."""
