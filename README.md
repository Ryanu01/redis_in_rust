### REDIS implementation in rust


- TCP server built with Tokio, listening on `127.0.0.1:6379`
- Each incoming connection is handled in its own spawned async task
- Connection loop reads client requests into a 512-byte buffer and writes responses back
- Basic command parsing in `command.rs` (whitespace-tokenized input)
- Implemented commands:
  - `PING` → returns `+PONG`
  - `ECHO <message>` → returns the message as a bulk string (`$<len>`)
- Error responses for unknown commands (`-ERR unknown command`) and missing `ECHO` argument
- Responses use RESP-style prefixes (`+`, `-`, `$`)
