use std::{sync::Arc, time::Duration};

use tokio::sync::mpsc;

use super::{encode_request, process, process_bytes, process_with_state};
use crate::{command::TransactionState, db::Db};

const WRONGTYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

#[tokio::test]
async fn ping_returns_pong() {
    let db = Db::new();
    assert_eq!(process(&db, &["PING"]).await, "+PONG\r\n");
    assert_eq!(process(&db, &["ping"]).await, "+PONG\r\n");
}

#[tokio::test]
async fn echo_returns_message() {
    let db = Db::new();
    assert_eq!(process(&db, &["ECHO", "hello"]).await, "$5\r\nhello\r\n");
    assert_eq!(
        process(&db, &["ECHO", "hello world"]).await,
        "$11\r\nhello world\r\n"
    );
}

#[tokio::test]
async fn echo_missing_argument_returns_error() {
    let db = Db::new();
    assert_eq!(
        process(&db, &["ECHO"]).await,
        "-ERR ECHO requires message\r\n"
    );
}

#[tokio::test]
async fn set_stores_value_that_get_returns() {
    let db = Db::new();
    assert_eq!(process(&db, &["SET", "key", "value"]).await, "+OK\r\n");
    assert_eq!(process(&db, &["GET", "key"]).await, "$5\r\nvalue\r\n");

    assert_eq!(process(&db, &["SET", "key", "new"]).await, "+OK\r\n");
    assert_eq!(process(&db, &["GET", "key"]).await, "$3\r\nnew\r\n");
}

#[tokio::test]
async fn set_with_px_sets_expiry() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["SET", "session", "token", "PX", "60000"]).await,
        "+OK\r\n"
    );
    assert_eq!(process(&db, &["GET", "session"]).await, "$5\r\ntoken\r\n");

    assert_eq!(
        process(&db, &["SET", "expired", "value", "PX", "0"]).await,
        "+OK\r\n"
    );
    assert_eq!(process(&db, &["GET", "expired"]).await, "$-1\r\n");
}

#[tokio::test]
async fn set_rejects_invalid_arguments_and_options() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["SET", "key"]).await,
        "-ERR Invalid set of arguments\r\n"
    );
    assert_eq!(
        process(&db, &["SET", "key", "value", "EX", "10"]).await,
        "-ERR Unsupported SET option\r\n"
    );
    assert_eq!(
        process(&db, &["SET", "key", "value", "PX", "abc"]).await,
        "-ERR Invalid expiry time\r\n"
    );
}

#[tokio::test]
async fn get_returns_null_for_missing_key() {
    let db = Db::new();
    assert_eq!(process(&db, &["GET", "missing"]).await, "$-1\r\n");
    assert_eq!(process(&db, &["get", "missing"]).await, "$-1\r\n");
}

#[tokio::test]
async fn get_returns_wrongtype_for_list() {
    let db = Db::new();
    process(&db, &["RPUSH", "list", "item"]).await;
    assert_eq!(process(&db, &["GET", "list"]).await, WRONGTYPE);
}

#[tokio::test]
async fn rpush_creates_and_extends_list() {
    let db = Db::new();

    assert_eq!(process(&db, &["RPUSH", "list", "a", "b"]).await, ":2\r\n");
    assert_eq!(process(&db, &["RPUSH", "list", "c"]).await, ":3\r\n");
    assert_eq!(
        process(&db, &["LRANGE", "list", "0", "-1"]).await,
        "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
    );
}

#[tokio::test]
async fn rpush_rejects_invalid_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["RPUSH", "list"]).await,
        "-ERR RPUSH requires a key and at least one value\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(process(&db, &["RPUSH", "key", "item"]).await, WRONGTYPE);
}

#[tokio::test]
async fn lrange_returns_requested_ranges() {
    let db = Db::new();
    process(&db, &["RPUSH", "list", "a", "b", "c", "d"]).await;

    assert_eq!(
        process(&db, &["LRANGE", "list", "0", "-1"]).await,
        "*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n"
    );
    assert_eq!(
        process(&db, &["LRANGE", "list", "1", "2"]).await,
        "*2\r\n$1\r\nb\r\n$1\r\nc\r\n"
    );
    assert_eq!(
        process(&db, &["LRANGE", "list", "-2", "-1"]).await,
        "*2\r\n$1\r\nc\r\n$1\r\nd\r\n"
    );
    assert_eq!(
        process(&db, &["LRANGE", "list", "0", "100"]).await,
        "*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n"
    );
    assert_eq!(
        process(&db, &["LRANGE", "list", "10", "20"]).await,
        "*0\r\n"
    );
    assert_eq!(process(&db, &["LRANGE", "list", "2", "1"]).await, "*0\r\n");
}

#[tokio::test]
async fn lrange_returns_empty_array_for_missing_key() {
    let db = Db::new();
    assert_eq!(
        process(&db, &["LRANGE", "missing", "0", "-1"]).await,
        "*0\r\n"
    );
}

#[tokio::test]
async fn lrange_rejects_invalid_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["LRANGE", "list", "0"]).await,
        "-ERR LRANGE requires a key, start and stop\r\n"
    );

    process(&db, &["RPUSH", "list", "a"]).await;

    assert_eq!(
        process(&db, &["LRANGE", "list", "bad", "1"]).await,
        "-ERR Invalid start index\r\n"
    );
    assert_eq!(
        process(&db, &["LRANGE", "list", "0", "bad"]).await,
        "-ERR Invalid start index\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(process(&db, &["LRANGE", "key", "0", "-1"]).await, WRONGTYPE);
}

#[tokio::test]
async fn lpush_prepends_values() {
    let db = Db::new();

    assert_eq!(process(&db, &["LPUSH", "list", "a", "b"]).await, ":2\r\n");
    assert_eq!(
        process(&db, &["LRANGE", "list", "0", "-1"]).await,
        "*2\r\n$1\r\nb\r\n$1\r\na\r\n"
    );

    assert_eq!(process(&db, &["LPUSH", "list", "c"]).await, ":3\r\n");
    assert_eq!(
        process(&db, &["LRANGE", "list", "0", "-1"]).await,
        "*3\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n"
    );
}

#[tokio::test]
async fn lpush_rejects_invalid_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["LPUSH", "list"]).await,
        "-ERR LPUSH requires a key and at least one value\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(process(&db, &["LPUSH", "key", "item"]).await, WRONGTYPE);
}

#[tokio::test]
async fn llen_returns_list_length() {
    let db = Db::new();

    assert_eq!(process(&db, &["LLEN", "missing"]).await, ":0\r\n");

    process(&db, &["RPUSH", "list", "a", "b", "c"]).await;
    assert_eq!(process(&db, &["LLEN", "list"]).await, ":3\r\n");
}

#[tokio::test]
async fn llen_rejects_invalid_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["LLEN"]).await,
        "-ERR LLEN requires a key\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(process(&db, &["LLEN", "key"]).await, WRONGTYPE);
}

#[tokio::test]
async fn lpop_pops_single_value() {
    let db = Db::new();

    assert_eq!(process(&db, &["LPOP", "missing"]).await, "$-1\r\n");

    process(&db, &["RPUSH", "list", "a", "b"]).await;
    assert_eq!(process(&db, &["LPOP", "list"]).await, "$1\r\na\r\n");
    assert_eq!(process(&db, &["LPOP", "list"]).await, "$1\r\nb\r\n");
    assert_eq!(process(&db, &["LPOP", "list"]).await, "$-1\r\n");
    assert_eq!(process(&db, &["LLEN", "list"]).await, ":0\r\n");
}

#[tokio::test]
async fn lpop_pops_multiple_values_when_count_given() {
    let db = Db::new();

    assert_eq!(process(&db, &["LPOP", "missing", "2"]).await, "*0\r\n");

    process(&db, &["RPUSH", "list", "a", "b", "c"]).await;
    assert_eq!(
        process(&db, &["LPOP", "list", "2"]).await,
        "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
    );
    assert_eq!(
        process(&db, &["LPOP", "list", "10"]).await,
        "*1\r\n$1\r\nc\r\n"
    );
    assert_eq!(process(&db, &["LPOP", "list", "0"]).await, "*0\r\n");
}

#[tokio::test]
async fn lpop_rejects_invalid_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["LPOP"]).await,
        "-ERR LPOP requires a key and an optional count\r\n"
    );
    assert_eq!(
        process(&db, &["LPOP", "list", "bad"]).await,
        "-ERR Invalid LPOP count\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(process(&db, &["LPOP", "key"]).await, WRONGTYPE);
}

#[tokio::test]
async fn unknown_command_returns_error() {
    let db = Db::new();
    assert_eq!(
        process(&db, &["BOGUS"]).await,
        "-ERR Unknow command: BOGUS\r\n"
    );
}

#[tokio::test]
async fn empty_command_returns_error() {
    let db = Db::new();
    assert_eq!(process(&db, &[]).await, "-ERR Empty command\r\n");
}

#[tokio::test]
async fn blpop_pops_from_existing_list() {
    let db = Db::new();
    process(&db, &["RPUSH", "list", "a", "b"]).await;

    assert_eq!(
        process(&db, &["BLPOP", "list", "1"]).await,
        "*2\r\n$4\r\nlist\r\n$1\r\na\r\n"
    );
    assert_eq!(process(&db, &["LPOP", "list"]).await, "$1\r\nb\r\n");
}

#[tokio::test]
async fn blpop_returns_null_array_on_timeout() {
    let db = Db::new();
    assert_eq!(process(&db, &["BLPOP", "missing", "0.01"]).await, "*-1\r\n");
}

#[tokio::test]
async fn blpop_waits_until_push() {
    let db = Db::new();

    let (pop, push) = tokio::join!(process(&db, &["BLPOP", "list", "1"]), async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        process(&db, &["RPUSH", "list", "value"]).await
    });

    assert_eq!(push, ":1\r\n");
    assert_eq!(pop, "*2\r\n$4\r\nlist\r\n$5\r\nvalue\r\n");
}

#[tokio::test]
async fn blpop_rejects_invalid_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["BLPOP", "list"]).await,
        "-ERR BLPOP requires a key and timeout\r\n"
    );
    assert_eq!(
        process(&db, &["BLPOP", "list", "bad"]).await,
        "-ERR Invalid BLPOP timeout\r\n"
    );
    assert_eq!(
        process(&db, &["BLPOP", "list", "-1"]).await,
        "-ERR Invalid BLPOP timeout\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(process(&db, &["BLPOP", "key", "1"]).await, WRONGTYPE);
}

#[tokio::test]
async fn type_reports_key_type() {
    let db = Db::new();

    assert_eq!(process(&db, &["TYPE", "missing"]).await, "+none\r\n");

    process(&db, &["SET", "string", "value"]).await;
    assert_eq!(process(&db, &["TYPE", "string"]).await, "+string\r\n");

    process(&db, &["RPUSH", "list", "a"]).await;
    assert_eq!(process(&db, &["TYPE", "list"]).await, "+list\r\n");

    process(&db, &["XADD", "stream", "1-0", "f", "v"]).await;
    assert_eq!(process(&db, &["TYPE", "stream"]).await, "+stream\r\n");

    assert_eq!(
        process(&db, &["TYPE"]).await,
        "-ERR TYPE requires exactly one key\r\n"
    );
}

#[tokio::test]
async fn xadd_creates_and_extends_streams() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["XADD", "stream", "1-0", "name", "alice"]).await,
        "$3\r\n1-0\r\n"
    );
    assert_eq!(
        process(&db, &["XADD", "stream", "2-0", "name", "bob", "age", "30"]).await,
        "$3\r\n2-0\r\n"
    );
    assert_eq!(process(&db, &["TYPE", "stream"]).await, "+stream\r\n");
}

#[tokio::test]
async fn xadd_generates_sequence_ids() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["XADD", "stream", "1-*", "f", "v"]).await,
        "$3\r\n1-0\r\n"
    );
    assert_eq!(
        process(&db, &["XADD", "stream", "1-*", "f", "v2"]).await,
        "$3\r\n1-1\r\n"
    );
}

#[tokio::test]
async fn xadd_rejects_invalid_ids_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["XADD", "stream", "0-0", "f", "v"]).await,
        "-ERR The ID specified in XADD must be greater than 0-0\r\n"
    );
    assert_eq!(
        process(&db, &["XADD", "stream", "1-0", "f", "v"]).await,
        "$3\r\n1-0\r\n"
    );
    assert_eq!(
        process(&db, &["XADD", "stream", "1-0", "f", "v"]).await,
        "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"
    );
    assert_eq!(
        process(&db, &["XADD", "stream", "2-0", "f"]).await,
        "-ERR XADD requires a key, ID and field-value pairs\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(
        process(&db, &["XADD", "key", "1-0", "f", "v"]).await,
        WRONGTYPE
    );
}

#[tokio::test]
async fn xrange_returns_entries_in_range() {
    let db = Db::new();
    process(&db, &["XADD", "stream", "1-0", "name", "alice"]).await;
    process(&db, &["XADD", "stream", "2-0", "name", "bob", "age", "30"]).await;

    assert_eq!(
        process(&db, &["XRANGE", "stream", "-", "+"]).await,
        "*2\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$4\r\nname\r\n$5\r\nalice\r\n*2\r\n$3\r\n2-0\r\n*4\r\n$4\r\nname\r\n$3\r\nbob\r\n$3\r\nage\r\n$2\r\n30\r\n"
    );
    assert_eq!(
        process(&db, &["XRANGE", "stream", "2-0", "+"]).await,
        "*1\r\n*2\r\n$3\r\n2-0\r\n*4\r\n$4\r\nname\r\n$3\r\nbob\r\n$3\r\nage\r\n$2\r\n30\r\n"
    );
    assert_eq!(
        process(&db, &["XRANGE", "stream", "-", "1-0"]).await,
        "*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$4\r\nname\r\n$5\r\nalice\r\n"
    );
}

#[tokio::test]
async fn xrange_handles_missing_invalid_and_wrongtype_keys() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["XRANGE", "missing", "-", "+"]).await,
        "*0\r\n"
    );
    assert_eq!(
        process(&db, &["XRANGE", "missing", "-"]).await,
        "-ERR Err wrong number of arguments for 'xrange' command\r\n"
    );
    assert_eq!(
        process(&db, &["XRANGE", "missing", "bad", "+"]).await,
        "-ERR Invalid stream ID\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(process(&db, &["XRANGE", "key", "-", "+"]).await, WRONGTYPE);
}

#[tokio::test]
async fn xread_returns_entries_after_id() {
    let db = Db::new();
    process(&db, &["XADD", "stream", "1-0", "f", "v"]).await;
    process(&db, &["XADD", "stream", "2-0", "f", "w"]).await;

    assert_eq!(
        process(&db, &["XREAD", "STREAMS", "stream", "0-0"]).await,
        "*1\r\n*2\r\n$6\r\nstream\r\n*2\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nf\r\n$1\r\nw\r\n"
    );
    assert_eq!(
        process(&db, &["XREAD", "STREAMS", "stream", "1-0"]).await,
        "*1\r\n*2\r\n$6\r\nstream\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nf\r\n$1\r\nw\r\n"
    );
    assert_eq!(
        process(&db, &["XREAD", "STREAMS", "missing", "0-0"]).await,
        "*1\r\n*2\r\n$7\r\nmissing\r\n*0\r\n"
    );
}

#[tokio::test]
async fn xread_reads_multiple_streams() {
    let db = Db::new();
    process(&db, &["XADD", "one", "1-0", "f", "a"]).await;
    process(&db, &["XADD", "two", "1-0", "f", "b"]).await;

    assert_eq!(
        process(&db, &["XREAD", "STREAMS", "one", "two", "0-0", "0-0"]).await,
        "*2\r\n*2\r\n$3\r\none\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\na\r\n*2\r\n$3\r\ntwo\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nb\r\n"
    );
}

#[tokio::test]
async fn xread_block_returns_null_array_on_timeout() {
    let db = Db::new();
    assert_eq!(
        process(&db, &["XREAD", "BLOCK", "10", "STREAMS", "missing", "0-0"]).await,
        "*-1\r\n"
    );
}

#[tokio::test]
async fn xread_block_starts_from_dollar_and_receives_new_entries() {
    let db = Db::new();
    process(&db, &["XADD", "stream", "1-0", "k", "v"]).await;

    let (read, write) = tokio::join!(
        process(&db, &["XREAD", "BLOCK", "1000", "STREAMS", "stream", "$"]),
        async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            process(&db, &["XADD", "stream", "2-0", "k", "v2"]).await
        }
    );

    assert_eq!(write, "$3\r\n2-0\r\n");
    assert_eq!(
        read,
        "*1\r\n*2\r\n$6\r\nstream\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nk\r\n$2\r\nv2\r\n"
    );
}

#[tokio::test]
async fn xread_rejects_invalid_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["XREAD", "STREAMS", "stream"]).await,
        "-ERR XREAD requires STREAMS, a key and an ID\r\n"
    );
    assert_eq!(
        process(&db, &["XREAD", "BLOCK", "bad", "STREAMS", "stream", "0-0"]).await,
        "-ERR Invalid BLOCK timeout\r\n"
    );
    assert_eq!(
        process(&db, &["XREAD", "BLOCK", "10", "KEYS", "stream", "0-0"]).await,
        "-ERR XREAD requires the STREAMS keyword\r\n"
    );
    assert_eq!(
        process(&db, &["XREAD", "STREAMS", "one", "two", "0-0"]).await,
        "-ERR XREAD requires an equal number of keys and IDs\r\n"
    );

    process(&db, &["SET", "key", "value"]).await;
    assert_eq!(
        process(&db, &["XREAD", "STREAMS", "key", "0-0"]).await,
        WRONGTYPE
    );
}

#[tokio::test]
async fn incr_increments_existing_and_missing_keys() {
    let db = Db::new();

    assert_eq!(process(&db, &["INCR", "missing"]).await, ":1\r\n");
    assert_eq!(process(&db, &["GET", "missing"]).await, "$1\r\n1\r\n");

    process(&db, &["SET", "foo", "41"]).await;
    assert_eq!(process(&db, &["INCR", "foo"]).await, ":42\r\n");
    assert_eq!(process(&db, &["INCR", "foo"]).await, ":43\r\n");

    process(&db, &["SET", "negative", "-1"]).await;
    assert_eq!(process(&db, &["INCR", "negative"]).await, ":0\r\n");
}

#[tokio::test]
async fn incr_rejects_invalid_values_arguments_and_wrongtype() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["INCR"]).await,
        "-ERR INCR requires a key\r\n"
    );

    process(&db, &["SET", "text", "abc"]).await;
    assert_eq!(
        process(&db, &["INCR", "text"]).await,
        "-ERR value is not an integer or out of range\r\n"
    );

    process(&db, &["SET", "max", "9223372036854775807"]).await;
    assert_eq!(
        process(&db, &["INCR", "max"]).await,
        "-ERR value is not an integer or out of range\r\n"
    );

    process(&db, &["RPUSH", "list", "a"]).await;
    assert_eq!(process(&db, &["INCR", "list"]).await, WRONGTYPE);
}

#[tokio::test]
async fn multi_queues_and_exec_executes_in_order() {
    let db = Db::new();
    let mut transaction = TransactionState::default();

    assert_eq!(
        process_with_state(&db, &mut transaction, &["MULTI"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["SET", "foo", "41"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["INCR", "foo"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["GET", "foo"]).await,
        "+QUEUED\r\n"
    );

    assert_eq!(process(&db, &["GET", "foo"]).await, "$-1\r\n");

    assert_eq!(
        process_with_state(&db, &mut transaction, &["EXEC"]).await,
        "*3\r\n+OK\r\n:42\r\n$2\r\n42\r\n"
    );
    assert_eq!(process(&db, &["GET", "foo"]).await, "$2\r\n42\r\n");
}

#[tokio::test]
async fn exec_without_multi_and_empty_transactions() {
    let db = Db::new();
    let mut transaction = TransactionState::default();

    assert_eq!(
        process_with_state(&db, &mut transaction, &["EXEC"]).await,
        "-ERR EXEC without MULTI\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["MULTI"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["EXEC"]).await,
        "*0\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["EXEC"]).await,
        "-ERR EXEC without MULTI\r\n"
    );
}

#[tokio::test]
async fn multi_control_errors_do_not_break_transaction() {
    let db = Db::new();
    let mut transaction = TransactionState::default();

    assert_eq!(
        process_with_state(&db, &mut transaction, &["MULTI"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["MULTI"]).await,
        "-ERR MULTI calls can not be nested\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["WATCH", "foo"]).await,
        "-ERR WATCH inside MULTI is not allowed\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["SET", "foo", "1"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["EXEC"]).await,
        "*1\r\n+OK\r\n"
    );
    assert_eq!(process(&db, &["GET", "foo"]).await, "$1\r\n1\r\n");
}

#[tokio::test]
async fn discard_clears_queued_commands_and_ends_transaction() {
    let db = Db::new();
    let mut transaction = TransactionState::default();

    assert_eq!(
        process_with_state(&db, &mut transaction, &["DISCARD"]).await,
        "-ERR DISCARD without MULTI\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["MULTI"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["SET", "foo", "41"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["INCR", "foo"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["DISCARD"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["DISCARD"]).await,
        "-ERR DISCARD without MULTI\r\n"
    );
    assert_eq!(process(&db, &["GET", "foo"]).await, "$-1\r\n");

    assert_eq!(
        process_with_state(&db, &mut transaction, &["MULTI"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut transaction, &["EXEC"]).await,
        "*0\r\n"
    );
}

#[tokio::test]
async fn watch_aborts_exec_when_watched_key_is_modified() {
    let db = Db::new();
    let mut client_a = TransactionState::default();
    let mut client_b = TransactionState::default();

    process(&db, &["SET", "foo", "100"]).await;
    process(&db, &["SET", "bar", "200"]).await;

    assert_eq!(
        process_with_state(&db, &mut client_a, &["WATCH", "foo"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut client_b, &["SET", "foo", "200"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut client_a, &["MULTI"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut client_a, &["SET", "bar", "300"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*-1\r\n"
    );
    assert_eq!(process(&db, &["GET", "bar"]).await, "$3\r\n200\r\n");

    assert_eq!(
        process_with_state(&db, &mut client_a, &["MULTI"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut client_a, &["SET", "bar", "300"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*1\r\n+OK\r\n"
    );
    assert_eq!(process(&db, &["GET", "bar"]).await, "$3\r\n300\r\n");
}

#[tokio::test]
async fn watch_allows_exec_when_other_keys_change() {
    let db = Db::new();
    let mut client_a = TransactionState::default();
    let mut client_b = TransactionState::default();

    process(&db, &["SET", "baz", "100"]).await;
    process(&db, &["SET", "caz", "200"]).await;

    process_with_state(&db, &mut client_a, &["WATCH", "baz"]).await;
    process_with_state(&db, &mut client_b, &["SET", "caz", "300"]).await;
    process_with_state(&db, &mut client_a, &["MULTI"]).await;
    assert_eq!(
        process_with_state(&db, &mut client_a, &["SET", "caz", "400"]).await,
        "+QUEUED\r\n"
    );
    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*1\r\n+OK\r\n"
    );
    assert_eq!(process(&db, &["GET", "caz"]).await, "$3\r\n400\r\n");
}

#[tokio::test]
async fn watch_aborts_even_when_value_is_restored() {
    let db = Db::new();
    let mut client_a = TransactionState::default();
    let mut client_b = TransactionState::default();

    process(&db, &["SET", "foo", "100"]).await;

    process_with_state(&db, &mut client_a, &["WATCH", "foo"]).await;
    process_with_state(&db, &mut client_b, &["SET", "foo", "200"]).await;
    process_with_state(&db, &mut client_b, &["SET", "foo", "100"]).await;
    process_with_state(&db, &mut client_a, &["MULTI"]).await;
    process_with_state(&db, &mut client_a, &["SET", "bar", "1"]).await;

    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*-1\r\n"
    );
    assert_eq!(process(&db, &["GET", "bar"]).await, "$-1\r\n");
}

#[tokio::test]
async fn watch_multiple_keys_aborts_if_any_is_modified() {
    let db = Db::new();
    let mut client_a = TransactionState::default();
    let mut client_b = TransactionState::default();

    process(&db, &["SET", "foo", "100"]).await;
    process(&db, &["SET", "bar", "200"]).await;

    assert_eq!(
        process_with_state(&db, &mut client_a, &["WATCH", "foo", "bar"]).await,
        "+OK\r\n"
    );
    process_with_state(&db, &mut client_b, &["SET", "bar", "201"]).await;
    process_with_state(&db, &mut client_a, &["MULTI"]).await;
    process_with_state(&db, &mut client_a, &["SET", "foo", "101"]).await;

    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*-1\r\n"
    );
    assert_eq!(process(&db, &["GET", "foo"]).await, "$3\r\n100\r\n");
}

#[tokio::test]
async fn watch_state_is_cleared_after_successful_exec() {
    let db = Db::new();
    let mut client_a = TransactionState::default();
    let mut client_b = TransactionState::default();

    process(&db, &["SET", "foo", "100"]).await;
    process_with_state(&db, &mut client_a, &["WATCH", "foo"]).await;
    process_with_state(&db, &mut client_a, &["MULTI"]).await;
    process_with_state(&db, &mut client_a, &["SET", "bar", "1"]).await;
    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*1\r\n+OK\r\n"
    );

    process_with_state(&db, &mut client_b, &["SET", "foo", "200"]).await;
    process_with_state(&db, &mut client_a, &["MULTI"]).await;
    process_with_state(&db, &mut client_a, &["SET", "bar", "2"]).await;
    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*1\r\n+OK\r\n"
    );
    assert_eq!(process(&db, &["GET", "bar"]).await, "$1\r\n2\r\n");
}

#[tokio::test]
async fn unwatch_clears_watched_keys() {
    let db = Db::new();
    let mut client_a = TransactionState::default();
    let mut client_b = TransactionState::default();

    process(&db, &["SET", "foo", "100"]).await;
    process(&db, &["SET", "bar", "200"]).await;

    assert_eq!(
        process_with_state(&db, &mut client_a, &["WATCH", "foo", "bar"]).await,
        "+OK\r\n"
    );
    process_with_state(&db, &mut client_b, &["SET", "foo", "200"]).await;
    assert_eq!(
        process_with_state(&db, &mut client_a, &["UNWATCH"]).await,
        "+OK\r\n"
    );
    process_with_state(&db, &mut client_a, &["MULTI"]).await;
    process_with_state(&db, &mut client_a, &["SET", "foo", "400"]).await;
    assert_eq!(
        process_with_state(&db, &mut client_a, &["EXEC"]).await,
        "*1\r\n+OK\r\n"
    );
    assert_eq!(process(&db, &["GET", "foo"]).await, "$3\r\n400\r\n");

    assert_eq!(
        process_with_state(&db, &mut client_a, &["UNWATCH"]).await,
        "+OK\r\n"
    );
}

#[tokio::test]
async fn info_returns_replication_fields_for_master() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["INFO"]).await,
        "$91\r\nrole:master\r\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0\r\n\r\n"
    );
    assert_eq!(
        process(&db, &["INFO", "replication"]).await,
        "$91\r\nrole:master\r\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0\r\n\r\n"
    );
}

#[tokio::test]
async fn info_returns_slave_role_for_replica() {
    let db = Db::with_role(true);

    assert_eq!(
        process(&db, &["INFO", "replication"]).await,
        "$90\r\nrole:slave\r\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0\r\n\r\n"
    );
}

#[tokio::test]
async fn info_rejects_too_many_arguments() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["INFO", "replication", "extra"]).await,
        "-ERR INFO accepts at most one section\r\n"
    );
}

#[tokio::test]
async fn replconf_returns_ok() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["REPLCONF", "listening-port", "6380"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process(&db, &["REPLCONF", "capa", "psync2"]).await,
        "+OK\r\n"
    );
    assert_eq!(
        process(&db, &["REPLCONF", "capa", "eof", "capa", "psync2"]).await,
        "+OK\r\n"
    );
    assert_eq!(process(&db, &["replconf"]).await, "+OK\r\n");
}

#[tokio::test]
async fn replconf_getack_returns_current_replication_offset() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["REPLCONF", "GETACK", "*"]).await,
        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$1\r\n0\r\n"
    );

    db.add_repl_offset(51);

    assert_eq!(
        process(&db, &["replconf", "getack", "*"]).await,
        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$2\r\n51\r\n"
    );
}

#[tokio::test]
async fn psync_returns_fullresync_and_empty_rdb() {
    let db = Db::new();
    let response = process_bytes(&db, &["PSYNC", "?", "-1"]).await;
    let expected_prefix = b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n$88\r\n";

    assert!(response.starts_with(expected_prefix));
    assert_eq!(&response[expected_prefix.len()..], crate::rdb::EMPTY_RDB);

    db.add_repl_offset(12);

    let response = process_bytes(&db, &["psync", "?", "-1"]).await;
    let expected_prefix = b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 12\r\n$88\r\n";

    assert!(response.starts_with(expected_prefix));
    assert_eq!(&response[expected_prefix.len()..], crate::rdb::EMPTY_RDB);
}

#[tokio::test]
async fn psync_requires_replication_id_and_offset() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["PSYNC", "?"]).await,
        "-ERR PSYNC requires replication ID and offset\r\n"
    );
}

#[tokio::test]
async fn write_commands_are_propagated_to_all_replicas_in_order() {
    let db = Db::new();
    let (first_sender, mut first_receiver) = mpsc::unbounded_channel::<Vec<u8>>();
    let (second_sender, mut second_receiver) = mpsc::unbounded_channel::<Vec<u8>>();

    db.add_replica(first_sender).await;
    db.add_replica(second_sender).await;

    process(&db, &["PING"]).await;
    process(&db, &["SET", "foo", "1"]).await;
    process(&db, &["GET", "foo"]).await;
    process(&db, &["RPUSH", "items", "a"]).await;
    process(&db, &["ECHO", "ignored"]).await;
    process(&db, &["INCR", "counter"]).await;

    let expected_commands = vec![
        encode_request(&["SET", "foo", "1"]),
        encode_request(&["RPUSH", "items", "a"]),
        encode_request(&["INCR", "counter"]),
    ];

    for receiver in [&mut first_receiver, &mut second_receiver] {
        for expected in &expected_commands {
            assert_eq!(receiver.try_recv().unwrap(), *expected);
        }

        assert!(receiver.try_recv().is_err());
    }
}

#[tokio::test]
async fn failed_write_commands_are_not_propagated() {
    let db = Db::new();
    let (sender, mut receiver) = mpsc::unbounded_channel::<Vec<u8>>();
    db.add_replica(sender).await;

    assert_eq!(process(&db, &["SET", "key", "value"]).await, "+OK\r\n");
    assert_eq!(
        receiver.try_recv().unwrap(),
        encode_request(&["SET", "key", "value"])
    );

    assert_eq!(process(&db, &["RPUSH", "key", "value"]).await, WRONGTYPE);
    assert!(receiver.try_recv().is_err());

    assert_eq!(
        process(&db, &["XADD", "stream", "0-0", "field", "value"]).await,
        "-ERR The ID specified in XADD must be greater than 0-0\r\n"
    );
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn wait_returns_zero_without_replicas() {
    let db = Db::new();

    assert_eq!(process(&db, &["WAIT", "0", "60000"]).await, ":0\r\n");
    assert_eq!(process(&db, &["wait", "3", "500"]).await, ":0\r\n");
}

#[tokio::test]
async fn wait_rejects_invalid_arguments() {
    let db = Db::new();

    assert_eq!(
        process(&db, &["WAIT"]).await,
        "-ERR WAIT requires numreplicas and timeout\r\n"
    );
    assert_eq!(
        process(&db, &["WAIT", "0"]).await,
        "-ERR WAIT requires numreplicas and timeout\r\n"
    );
    assert_eq!(
        process(&db, &["WAIT", "0", "500", "extra"]).await,
        "-ERR WAIT requires numreplicas and timeout\r\n"
    );
    assert_eq!(
        process(&db, &["WAIT", "abc", "500"]).await,
        "-ERR Invalid WAIT numreplicas\r\n"
    );
    assert_eq!(
        process(&db, &["WAIT", "0", "abc"]).await,
        "-ERR Invalid WAIT timeout\r\n"
    );
    assert_eq!(
        process(&db, &["WAIT", "-1", "500"]).await,
        "-ERR Invalid WAIT numreplicas\r\n"
    );
}

#[tokio::test]
async fn wait_returns_connected_replicas_when_no_writes_are_pending() {
    let db = Db::new();
    let mut receivers = Vec::new();

    for _ in 0..3 {
        let (sender, receiver) = mpsc::unbounded_channel::<Vec<u8>>();
        db.add_replica(sender).await;
        receivers.push(receiver);
    }

    assert_eq!(process(&db, &["WAIT", "1", "500"]).await, ":3\r\n");
    assert_eq!(process(&db, &["WAIT", "3", "500"]).await, ":3\r\n");
    assert_eq!(process(&db, &["WAIT", "9", "500"]).await, ":3\r\n");

    for receiver in &mut receivers {
        assert!(receiver.try_recv().is_err());
    }
}

#[tokio::test]
async fn wait_sends_getack_after_writes_and_tracks_offsets() {
    let db = Db::new();
    let (sender, mut receiver) = mpsc::unbounded_channel::<Vec<u8>>();
    let replica_id = db.add_replica(sender).await;
    let set_foo = encode_request(&["SET", "foo", "1"]);
    let getack = encode_request(&["REPLCONF", "GETACK", "*"]);

    assert_eq!(process(&db, &["SET", "foo", "1"]).await, "+OK\r\n");
    assert_eq!(receiver.try_recv().unwrap(), set_foo);
    assert_eq!(db.master_repl_offset(), set_foo.len() as u64);

    let wait = process(&db, &["WAIT", "1", "500"]);
    let replica = async {
        assert_eq!(receiver.recv().await.unwrap(), getack.clone());
        db.update_replica_ack(replica_id, set_foo.len() as u64)
            .await;
    };
    let (response, _) = tokio::join!(wait, replica);
    assert_eq!(response, ":1\r\n");
    assert_eq!(
        db.master_repl_offset(),
        (set_foo.len() + getack.len()) as u64
    );

    assert_eq!(process(&db, &["WAIT", "1", "500"]).await, ":1\r\n");
    assert!(receiver.try_recv().is_err());

    let set_bar = encode_request(&["SET", "bar", "2"]);
    assert_eq!(process(&db, &["SET", "bar", "2"]).await, "+OK\r\n");
    assert_eq!(receiver.try_recv().unwrap(), set_bar);
    let target = db.master_repl_offset();
    assert_eq!(
        target,
        (set_foo.len() + getack.len() + set_bar.len()) as u64
    );

    let wait = process(&db, &["WAIT", "1", "500"]);
    let replica = async {
        assert_eq!(receiver.recv().await.unwrap(), getack.clone());
        db.update_replica_ack(replica_id, target).await;
    };
    let (response, _) = tokio::join!(wait, replica);
    assert_eq!(response, ":1\r\n");
    assert_eq!(db.master_repl_offset(), target + getack.len() as u64);
}

#[tokio::test]
async fn wait_returns_acknowledged_count_when_timeout_expires() {
    let db = Db::new();
    let (sender, mut receiver) = mpsc::unbounded_channel::<Vec<u8>>();
    db.add_replica(sender).await;
    let set_request = encode_request(&["SET", "foo", "1"]);

    assert_eq!(process(&db, &["SET", "foo", "1"]).await, "+OK\r\n");
    assert_eq!(receiver.try_recv().unwrap(), set_request);

    let wait = process(&db, &["WAIT", "1", "25"]);
    let replica = async { receiver.recv().await.unwrap() };
    let (response, getack) = tokio::join!(wait, replica);

    assert_eq!(response, ":0\r\n");
    assert_eq!(getack, encode_request(&["REPLCONF", "GETACK", "*"]));
}

#[tokio::test]
async fn wait_waits_for_requested_replica_acknowledgements() {
    let db = Arc::new(Db::new());
    let (first_sender, mut first_receiver) = mpsc::unbounded_channel::<Vec<u8>>();
    let (second_sender, mut second_receiver) = mpsc::unbounded_channel::<Vec<u8>>();
    let first_id = db.add_replica(first_sender).await;
    let second_id = db.add_replica(second_sender).await;

    let set_request = encode_request(&["SET", "foo", "1"]);
    assert_eq!(process(db.as_ref(), &["SET", "foo", "1"]).await, "+OK\r\n");
    assert_eq!(first_receiver.recv().await.unwrap(), set_request.clone());
    assert_eq!(second_receiver.recv().await.unwrap(), set_request.clone());

    let wait_db = Arc::clone(&db);
    let wait_task =
        tokio::spawn(async move { process(wait_db.as_ref(), &["WAIT", "2", "500"]).await });

    let getack = encode_request(&["REPLCONF", "GETACK", "*"]);
    assert_eq!(first_receiver.recv().await.unwrap(), getack.clone());
    assert_eq!(second_receiver.recv().await.unwrap(), getack);

    db.update_replica_ack(first_id, set_request.len() as u64)
        .await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!wait_task.is_finished());

    db.update_replica_ack(second_id, set_request.len() as u64)
        .await;
    assert_eq!(wait_task.await.unwrap(), ":2\r\n");
}
