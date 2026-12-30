pub fn parse_request(data: &[u8]) -> Result<Vec<String>, String> {
    let input = String::from_utf8_lossy(data);

    let mut parts = input.split("\r\n");

    let array_len = parts
        .next()
        .ok_or("Missing array length")?
        .strip_prefix('*')
        .ok_or("Invalid RESP array")?
        .parse::<usize>()
        .map_err(|_| "Invalid array length")?;

    let mut args = Vec::new();

    for _ in 0..array_len {
        let len = parts
            .next()
            .ok_or("Missing array length")?
            .strip_prefix("$")
            .ok_or("Invalid bulk string")?
            .parse::<usize>()
            .map_err(|_| "Invalid bulk string length")?;

        let value = parts.next().ok_or("Missing argument")?;

        if value.len() != len {
            return Err("Bulk string length mismatch".into());
        }

        args.push(value.to_string());
    }

    Ok(args)
}
pub fn array(elements: &[Vec<u8>]) -> Vec<u8> {
    let mut response = format!("*{}\r\n", elements.len()).into_bytes();

    for element in elements {
        response.extend_from_slice(element);
    }

    response
}
pub fn null_array() -> Vec<u8> {
    b"*-1\r\n".to_vec()
}

pub fn simple_string(value: &str) -> Vec<u8> {
    format!("+{}\r\n", value).into_bytes()
}

pub fn error(message: &str) -> Vec<u8> {
    format!("-ERR {}\r\n", message).into_bytes()
}

pub fn wrongtype() -> Vec<u8> {
    b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
}

pub fn bulk_string(value: &str) -> Vec<u8> {
    format!("${}\r\n{}\r\n", value.len(), value).into_bytes()
}

pub fn null_bulk() -> Vec<u8> {
    b"$-1\r\n".to_vec()
}

pub fn integer<T: std::fmt::Display>(value: T) -> Vec<u8> {
    format!(":{}\r\n", value).into_bytes()
}

pub fn bulk_array(values: &[String]) -> Vec<u8> {
    let mut response = format!("*{}\r\n", values.len());

    for value in values {
        response.push_str(&format!("${}\r\n{}\r\n", value.len(), value));
    }

    response.into_bytes()
}
