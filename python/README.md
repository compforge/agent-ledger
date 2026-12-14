# Agent Ledger Python SDK

Python implementation of the Agent Ledger event, recorder, and store contracts. The project-wide
architecture and framework adapter model are documented in the repository root README and specs.

## Export execution evidence

Use `agent_ledger.dumps_atif(view)` to export a Ledger Session or an observation SessionView
as consolidated ATIF v2 NDJSON. See [framework export](../docs/observation.md#atif-v2-export)
for the adapter boundary, file example and v1.7 API change.
