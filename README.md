### REDIS implementation in rust


 Async TCP server built with Tokio, bound to `127.0.0.1:6379`
- Each connection handled in its own spawned async task
- Shared in-memory key-value store (`Arc<Mutex<HashMap<String, StoredValue>>>`) across connections
- RESP protocol parsing in `command.rs`:
  - Parses RESP arrays (`*<n>`) and bulk strings (`$<len>`)
  - Validates array length and bulk string length
- Supported commands:
  - `PING` → `+PONG`
  - `ECHO <message>` → bulk string reply
  - `SET <key> <value> [PX <milliseconds>]` → `+OK` (stores value, optional expiry)
  - `GET <key>` → bulk string value, `$-1` if missing/expired
- Expiry support: `PX` option sets a TTL; expired keys are removed lazily on `GET`
- Error replies for unknown commands, invalid RESP, bad arguments, and unsupported options (`-ERR ...`)
