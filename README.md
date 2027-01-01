# Redis in Rust

A lightweight Redis-compatible in-memory server written in Rust with Tokio. It supports RESP, strings, lists, streams, transactions, key expiry, and replication with RDB full sync, live command propagation, and `WAIT`-based durability checks.

## Features

- Async TCP server built on Tokio, listening on `127.0.0.1:6379` by default
- Thread-safe shared in-memory database (`Arc<Db>`) across client connections
- RESP request parsing and response encoding
- Strings with optional `PX` expiry, lists with blocking `BLPOP`, and streams with blocking `XREAD`
- Connection-scoped transactions with optimistic locking via `WATCH` / `UNWATCH`
- Master/replica replication:
  - Replica handshake with `PING`, `REPLCONF`, and `PSYNC`
  - Full resync using the embedded empty RDB payload
  - Live propagation of successful write commands to all connected replicas
  - Replica-side command processing and `REPLCONF GETACK *` offset acknowledgements
  - Master-side `WAIT` with per-replica ACK tracking, timeout handling, and offset synchronization

## Quick Start

### Run a master

```bash
cargo run -- --port 6379
```

### Run a replica

```bash
cargo run -- --port 6380 --replicaof "localhost 6379"
```

The unquoted form is also supported:

```bash
cargo run -- --port 6380 --replicaof localhost 6379
```

### Try it

```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET foo bar
redis-cli -p 6379 GET foo
redis-cli -p 6380 GET foo
redis-cli -p 6379 WAIT 1 500
```

## Configuration

| Flag | Description | Default |
| --- | --- | --- |
| `--port <port>` | TCP port to listen on | `6379` |
| `--replicaof <host> <port>` | Start as a replica and connect to the given master | Disabled (master mode) |

## Supported Commands

### Connection and Server

| Command | Behavior |
| --- | --- |
| `PING` | Returns `+PONG` |
| `ECHO <message>` | Returns the message as a bulk string |
| `INFO [section]` | Returns replication fields: `role`, `master_replid`, and `master_repl_offset` |
| `REPLCONF <arguments...>` | Returns `+OK`; `REPLCONF GETACK *` returns `REPLCONF ACK <offset>` |
| `PSYNC <replication-id> <offset>` | Returns `+FULLRESYNC <master_replid> <master_repl_offset>` followed by the empty RDB payload |
| `WAIT <numreplicas> <timeout>` | Waits until the requested number of replicas acknowledge all previous writes, or `<timeout>` milliseconds expire; returns the number of replicas that acknowledged those writes |

### Keys and Strings

| Command | Behavior |
| --- | --- |
| `SET <key> <value> [PX <milliseconds>]` | Stores a string value, optionally with a TTL |
| `GET <key>` | Returns the string value or a null bulk string |
| `INCR <key>` | Increments a numeric string value or creates it with value `1` |
| `TYPE <key>` | Returns `string`, `list`, `stream`, or `none` |

### Lists

| Command | Behavior |
| --- | --- |
| `RPUSH <key> <value> [<value> ...]` | Appends values and returns the new length |
| `LPUSH <key> <value> [<value> ...]` | Prepends values and returns the new length |
| `LRANGE <key> <start> <stop>` | Returns values in the range, supporting negative indices |
| `LLEN <key>` | Returns the list length |
| `LPOP <key> [<count>]` | Pops one value or up to `count` values |
| `BLPOP <key> <timeout>` | Waits for a value and returns `[key, value]`; returns a null array on timeout (`0` waits indefinitely) |

### Streams

| Command | Behavior |
| --- | --- |
| `XADD <key> <id> <field> <value> [...]` | Appends an entry and returns its ID; supports `*` and `<milliseconds>-*` IDs |
| `XRANGE <key> <start> <end>` | Returns entries in the range as `[id, [field, value, ...]]` arrays |
| `XREAD [BLOCK <milliseconds>] STREAMS <key> ... <id> ...` | Reads entries after the given IDs; supports multiple streams and blocking reads |

### Transactions

| Command | Behavior |
| --- | --- |
| `MULTI` | Starts a transaction; subsequent commands return `+QUEUED` |
| `EXEC` | Executes queued commands in order; returns `*-1` if a watched key changed |
| `DISCARD` | Aborts the transaction and clears queued commands and watched keys |
| `WATCH <key> [<key> ...]` | Watches keys for modification by other clients |
| `UNWATCH` | Clears all watched keys for the connection |

## Replication

Replicas connect to the configured master and perform this handshake:

```text
Replica -> Master: PING
Replica -> Master: REPLCONF listening-port <port>
Replica -> Master: REPLCONF capa psync2
Replica -> Master: PSYNC ? -1

Master  -> Replica: +PONG
Master  -> Replica: +OK
Master  -> Replica: +OK
Master  -> Replica: +FULLRESYNC <master_replid> <master_repl_offset>
                    $88\r\n<88-byte empty RDB payload>
```

After the full resync:

- Successful write commands (`SET`, `INCR`, `RPUSH`, `LPUSH`, `LPOP`, `BLPOP`, and `XADD`) advance `master_repl_offset` and are propagated as raw RESP requests to every connected replica.
- The replica applies propagated commands silently and tracks the number of processed command bytes in `master_repl_offset`.
- `REPLCONF GETACK *` is answered with `REPLCONF ACK <offset>`. The reported offset excludes the `GETACK` request currently being processed, then the request's bytes are added to the offset.
- The master also adds the `GETACK` frame length to its offset so master and replica offsets stay aligned for later writes and `WAIT` calls.
- `WAIT` sends `REPLCONF GETACK *` to connected replicas when there are pending writes since the previous `WAIT`. It completes when at least `<numreplicas>` replicas acknowledge the target offset or `<timeout>` milliseconds expire, and returns the number acknowledged at that point.
- With no pending writes, `WAIT` immediately returns the number of connected replicas that are in sync (for example, `WAIT 9 500` with 7 connected replicas returns `7`).
- The master parses `REPLCONF ACK <offset>` replies from each replica connection, records their acknowledged offsets, and removes replicas from its registry when their connections close.
- A replica can receive multiple commands in one TCP read, or a single command split across multiple reads, and processes each complete RESP frame in order.
- Commands that fail or are not writes are not propagated, and `WAIT` itself is not a write command.

The default master replication ID is `8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb`, and the initial offset is `0`. The empty RDB payload is embedded from `empty.rdb` at compile time.

## Architecture

```text
src/
├── main.rs                  # CLI entry point and configuration parsing
├── server.rs                # Listener, connection tasks, and replica startup
├── connection.rs            # Per-connection loop, replica ACK parsing, and writer task
├── resp.rs                  # RESP parsing, framing, and response encoding
├── rdb.rs                   # Embedded empty RDB payload encoding
├── replication.rs           # Replica handshake, RDB download, and command processing
├── command/
│   ├── mod.rs               # Command definitions, transactions, and request handling
│   ├── parser.rs            # Command parsing, including WAIT argument validation
│   └── execute.rs           # Command execution, responses, and WAIT coordination
├── db/
│   ├── mod.rs               # Shared Db state, replication metadata, expiry, key versions
│   ├── strings.rs           # String and INCR operations
│   ├── lists.rs             # List operations and blocking waiters
│   ├── streams.rs           # Stream operations, IDs, and blocking waiters
│   └── replication.rs       # Replica registry, ACK tracking, propagation, GETACK, and WAIT
└── tests/                   # Unit tests for commands, config, RESP, WAIT, and replication
```

- `Arc<Db>` is shared across all client and replication tasks.
- `WATCH` uses per-key modification versions to detect changes and abort `EXEC`.
- Expired keys are removed lazily on access.
- List and stream waiters are notified when `RPUSH` / `LPUSH` or `XADD` adds data.

## Testing

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```

The test suite (76 tests) covers command behavior, blocking list and stream reads, transactions and optimistic locking, configuration parsing, RESP parsing and frame boundaries, replication handshake and RDB consumption, replica command processing, ACK offset tracking, write propagation to multiple replicas, `WAIT` validation, connected-replica counting, timeout behavior, ACK thresholds, and master-side replica ACK parsing.

## Current Scope

This is an in-memory implementation focused on the supported commands and replication features above. It does not include disk persistence, authentication, clustering, partial resynchronization, or loading existing data from RDB files.
