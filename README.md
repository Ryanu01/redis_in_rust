### Redis implementation in Rust

- Async TCP server built with Tokio, bound to `127.0.0.1:6379` by default
- CLI configuration:
  - `--port <port>` changes the listening port
  - `--replicaof <host> <port>` starts the server as a replica and initiates the replication handshake with the configured master
- Each connection handled in its own spawned async task
- Shared thread-safe in-memory store (`Arc<Db>` wrapping `Mutex<HashMap<...>>`) across connections
- Modular layout:
  - `src/server.rs` — listener, connection spawning, and replica handshake startup
  - `src/connection.rs` — per-connection read/write loop
  - `src/resp.rs` — RESP request parsing and response encoding
  - `src/db/mod.rs` — storage types, replication role/metadata, key version tracking, lazy expiry, and key type lookup
  - `src/db/strings.rs` — string operations and `INCR`
  - `src/db/lists.rs` — list operations and blocking list waiters
  - `src/db/streams.rs` — stream operations, ID parsing, and blocking stream waiters
  - `src/command/mod.rs` — command types, transaction state, and request entry point
  - `src/command/parser.rs` — command parsing and argument validation
  - `src/command/execute.rs` — command execution and reply encoding
  - `src/replication.rs` — replica-to-master handshake (`PING`, `REPLCONF`, `PSYNC`)
- RESP parser handles arrays (`*<n>`) and bulk strings (`$<len>`) with length validation
- Supports string, list, and stream values; type mismatches return a `WRONGTYPE` error
- Transactions are connection-scoped and support optimistic locking with `WATCH`/`UNWATCH` and key modification tracking
- Replication:
  - Servers default to the `master` role; `--replicaof` starts a replica with role `slave`
  - Replicas perform the handshake by sending `PING`, `REPLCONF listening-port <port>`, `REPLCONF capa psync2`, and `PSYNC ? -1`
  - Masters reply `+OK` to `REPLCONF` and `+FULLRESYNC <master_replid> <master_repl_offset>` to `PSYNC`
  - The master replication ID is initialized to `8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb` and the offset starts at `0`
- Supported commands:
  - `PING` → `+PONG`
  - `ECHO <message>` → bulk string reply
  - `SET <key> <value> [PX <milliseconds>]` → `+OK` (optional TTL)
  - `GET <key>` → bulk string or `$-1`
  - `INCR <key>` → increments an existing numeric string value, or creates the key with value `1`; returns the new integer
  - `RPUSH <key> <value> [<value> ...]` → integer new length
  - `LPUSH <key> <value> [<value> ...]` → integer new length
  - `LRANGE <key> <start> <stop>` → array of values (supports negative indices)
  - `LLEN <key>` → integer length
  - `LPOP <key> [<count>]` → bulk string or array of popped values
  - `BLPOP <key> <timeout>` → blocks until a list value is available, then returns `[key, value]`; returns a null array on timeout (`timeout` in seconds, `0` blocks indefinitely)
  - `TYPE <key>` → simple-string key type: `string`, `list`, `stream`, or `none`
  - `XADD <key> <id> <field> <value> [...]` → appends a stream entry and returns its ID; supports `*` and `<milliseconds>-*` auto-generated IDs, requires IDs greater than `0-0` and strictly increasing
  - `XRANGE <key> <start> <end>` → returns stream entries in the range as `[id, [field, value, ...]]` arrays; supports `-`, `+`, `<milliseconds>`, and `<milliseconds>-<sequence>` bounds
  - `XREAD [BLOCK <milliseconds>] STREAMS <key> ... <id> ...` → returns entries with IDs greater than the given IDs as `[key, [[id, [field, value, ...]], ...]]`; supports multiple streams. With `BLOCK`, returns immediately if matching entries exist, otherwise waits for new entries and returns a null array (`*-1`) on timeout; `BLOCK 0` waits indefinitely. With blocking reads, `$` resolves to the stream's latest ID at command start and returns only entries added afterward
  - `MULTI` → starts a transaction and returns `+OK`; subsequent commands are queued with `+QUEUED` instead of executing
  - `EXEC` → executes queued commands in order and returns an array of their replies; returns `*0` for an empty transaction, `*-1` when a watched key was modified, and an error without `MULTI`
  - `DISCARD` → aborts the current transaction, discarding queued commands and watched keys, and returns `+OK`; returns an error without `MULTI`
  - `WATCH <key> [<key> ...]` → watches keys for modification by other clients and returns `+OK`; not allowed inside `MULTI`
  - `UNWATCH` → clears all watched keys for the connection and returns `+OK`
  - `INFO [section]` → bulk string with replication fields: `role`, `master_replid`, and `master_repl_offset`
  - `REPLCONF <arguments...>` → `+OK` (master-side replication handshake)
  - `PSYNC <replication-id> <offset>` → `+FULLRESYNC <master_replid> <master_repl_offset>`
- List waiters are notified when `RPUSH` or `LPUSH` adds values; stream waiters are notified when `XADD` appends an entry
- Expiry support: `PX` sets a TTL; expired keys are removed lazily on access
- Error replies (`-ERR ...`) for unknown commands, invalid RESP, bad arguments, and unsupported options
- Unit tests for commands, transactions/optimistic locking, streams, replication handshake, configuration parsing, and RESP parsing/encoding: `cargo test`

### Running

```bash
cargo run -- --port 6379
cargo run -- --port 6380 --replicaof "localhost 6379"
```
