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

fn parse_resp_length(
    data: &[u8],
    start: usize,
    prefix: u8,
) -> Result<Option<(usize, usize)>, String> {
    let Some(relative_end) = data[start..]
        .windows(2)
        .position(|window| window == b"\r\n")
    else {
        return Ok(None);
    };

    let end = start + relative_end;

    if data.get(start) != Some(&prefix) {
        return Err("Invalid RESP prefix".into());
    }

    let value = std::str::from_utf8(&data[start + 1..end])
        .map_err(|_| "Invalid RESP length".to_string())?
        .parse::<usize>()
        .map_err(|_| "Invalid RESP length".to_string())?;

    Ok(Some((value, end + 2)))
}

pub fn parse_request_frame(data: &[u8]) -> Result<Option<usize>, String> {
    let Some((arg_count, mut position)) = parse_resp_length(data, 0, b'*')? else {
        return Ok(None);
    };

    for _ in 0..arg_count {
        let Some((arg_len, next_position)) = parse_resp_length(data, position, b'$')? else {
            return Ok(None);
        };
        position = next_position;

        if data.len() < position + arg_len + 2 {
            return Ok(None);
        }

        if &data[position + arg_len..position + arg_len + 2] != b"\r\n" {
            return Err("Missing bulk string terminator".into());
        }

        position += arg_len + 2;
    }
    Ok(Some(position))
}
