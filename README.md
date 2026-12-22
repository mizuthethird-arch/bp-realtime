# bp-realtime

The live feed of the bar console: `GET /api/v1/console/stream` (WebSocket). Stateless: no database.

- The upgrade needs an allowed Origin, the staff access cookie and `orders.view`, or `display.view` for a TV, which only gets `order.status_changed` without data and `resync`.
- Consumes `venue.status`, `device.revoked`, `menu.availability`, `order.created`, `order.status_changed` and `order.items_sent` from the quorum queue `realtime.events`; event ids are remembered in Valkey for 24 h.
- Each event goes through the Valkey channel `rt:<venue_id>`, so every instance delivers it to its own consoles as `{ type, data, at }`.
- A console is closed with code 4401 when its device is revoked or its access token ends.
- After the broker comes back the consoles get `{ "type": "resync" }` and read their data again.
- A console with more than 1 MB waiting is dropped. Pings every 25 s.

## Run the tests (Docker only)

```bash
sh scripts/docker-test.sh "pnpm test:ci"
```
