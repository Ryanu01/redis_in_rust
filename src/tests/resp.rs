use crate::resp;

#[test]
fn parse_request_extracts_arguments() {
    let data = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";

    assert_eq!(
        resp::parse_request(data),
        Ok(vec![
            "SET".to_string(),
            "key".to_string(),
            "value".to_string()
        ])
    );
}

#[test]
fn parse_request_rejects_malformed_input() {
    assert_eq!(
        resp::parse_request(b"not-resp\r\n"),
        Err("Invalid RESP array".into())
    );
    assert_eq!(
        resp::parse_request(b"*x\r\n"),
        Err("Invalid array length".into())
    );
    assert_eq!(
        resp::parse_request(b"*1\r\nnot-bulk\r\n"),
        Err("Invalid bulk string".into())
    );
    assert_eq!(
        resp::parse_request(b"*1\r\n$x\r\nvalue\r\n"),
        Err("Invalid bulk string length".into())
    );
    assert_eq!(
        resp::parse_request(b"*1\r\n$5\r\nabc\r\n"),
        Err("Bulk string length mismatch".into())
    );
    assert_eq!(
        resp::parse_request(b"*1\r\n$1"),
        Err("Missing argument".into())
    );
    assert_eq!(
        resp::parse_request(b"*1"),
        Err("Missing array length".into())
    );
}

#[test]
fn response_encoders_format_resp() {
    assert_eq!(resp::simple_string("PONG").as_slice(), b"+PONG\r\n");
    assert_eq!(resp::error("boom").as_slice(), b"-ERR boom\r\n");
    assert_eq!(
        resp::wrongtype().as_slice(),
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
    );
    assert_eq!(resp::bulk_string("hello").as_slice(), b"$5\r\nhello\r\n");
    assert_eq!(resp::null_bulk().as_slice(), b"$-1\r\n");
    assert_eq!(resp::integer(3).as_slice(), b":3\r\n");
    assert_eq!(
        resp::bulk_array(&["a".to_string(), "bb".to_string()]).as_slice(),
        b"*2\r\n$1\r\na\r\n$2\r\nbb\r\n"
    );
    assert_eq!(resp::bulk_array(&[]).as_slice(), b"*0\r\n");
}
