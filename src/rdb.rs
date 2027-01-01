pub const EMPTY_RDB: &[u8] = include_bytes!("../empty.rdb");

pub fn encode_empty_rdb() -> Vec<u8> {
    let mut payload = format!("${}\r\n", EMPTY_RDB.len()).into_bytes();
    payload.extend_from_slice(EMPTY_RDB);
    payload
}
