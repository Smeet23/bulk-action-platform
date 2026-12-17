"""The two extension points. To add a bulk action or an entity, register it here."""

from app.core.actions.base import BulkActionHandler
from app.core.actions.bulk_update import BulkUpdateHandler
from app.core.entities.base import EntityDefinition, InvalidRequestError
from app.core.entities.contact import CONTACT

ENTITIES: dict[str, EntityDefinition] = {e.name: e for e in [CONTACT]}

ACTIONS: dict[str, BulkActionHandler] = {h.type: h for h in [BulkUpdateHandler()]}


def get_entity(name: str) -> EntityDefinition:
    try:
        return ENTITIES[name]
    except KeyError:
        raise InvalidRequestError(f"unknown entityType '{name}'; known: {sorted(ENTITIES)}") from None


def get_action(type_: str) -> BulkActionHandler:
    try:
        return ACTIONS[type_]
    except KeyError:
        raise InvalidRequestError(f"unknown actionType '{type_}'; known: {sorted(ACTIONS)}") from None
