# Event Timeline UI

React + TypeScript UI for visualizing the lending platform event stream.

## Purpose

The UI provides:
- `Origination Flow` tab:
  - create application request form
  - underwriting decision polling
  - OpenAPI viewers and developer JSON/cURL panel
- `Event Timeline` tab:
  - historical event timeline from `event-ledger-service`
  - live updates via SSE
  - filtering by topic, event type, and `applicationId`
  - submitting a new application automatically clears `topic`/`eventType` filters and tracks the new `applicationId`
  - one-click replay for the latest submitted application (includes primary + DLT events)
  - advanced replay trigger from a selected timestamp

## API Integration

Expected backend endpoints:
- `GET /events?afterCursor=...&limit=200&topic=...&eventType=...&applicationId=...`
- `GET /events/stream` (optional filter params supported)
- `POST /replay/latest`
- `POST /replay`

Recommended replay behavior:
- republish to `loan.replay.*` topics

## Ordering Model

The UI should render events in ledger cursor order:
1. `occurred_at`
2. `topic`
3. `partition`
4. `offset`

This avoids incorrect ordering caused by client clock differences.

## Local Development

Install and run:
```bash
cd frontend/demo-ui
npm install
npm run dev
```

Build:
```bash
npm run build
npm run preview
```

## Notes

- Keep timeline rendering append-safe for SSE updates.
- Preserve cursor-based pagination and ledger tuple ordering for deterministic backfill + live merge.
