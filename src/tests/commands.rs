use super::process;
use crate::db::Db;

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
    assert_eq!(
        process(&db, &["ECHO", "hello"]).await,
        "$5\r\nhello\r\n"
    );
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
    assert_eq!(
        process(&db, &["GET", "key"]).await,
        "$5\r\nvalue\r\n"
    );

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
    assert_eq!(
        process(&db, &["GET", "session"]).await,
        "$5\r\ntoken\r\n"
    );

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

    assert_eq!(
        process(&db, &["RPUSH", "list", "a", "b"]).await,
        ":2\r\n"
    );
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
    assert_eq!(
        process(&db, &["RPUSH", "key", "item"]).await,
        WRONGTYPE
    );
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
    assert_eq!(
        process(&db, &["LRANGE", "list", "2", "1"]).await,
        "*0\r\n"
    );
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
    assert_eq!(
        process(&db, &["LRANGE", "key", "0", "-1"]).await,
        WRONGTYPE
    );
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
    assert_eq!(
        process(&db, &["LPUSH", "key", "item"]).await,
        WRONGTYPE
    );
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
