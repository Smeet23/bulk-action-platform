# Bulk Action Platform

A backend service for running bulk actions (such as bulk updates) over CRM
entities like Contacts: up to millions of records per action, processed in
batches by horizontally scalable workers, with per-entity logs, live progress,
statistics and per-account rate limiting.

The architecture is entity-agnostic and action-agnostic: new actions and new
entities plug in without changes to the engine.

> Setup, architecture and API documentation will be added as the
> implementation lands. See [CONTRIBUTING.md](CONTRIBUTING.md) for how changes
> are made.
