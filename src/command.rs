enum Command {
    Ping,
    Echo(String),
}

pub fn process_request(data: &[u8]) -> Vec<u8> {
    let input = String::from_utf8_lossy(data);

    let parts: Vec<&str> = input.trim().split_whitespace().collect();

    let command = match parts.first() {
        Some(&"PING") => Ok(Command::Ping),

        Some(&"ECHO") => {
            if parts.len() < 2 {
                return b"-ERR ECHO requires a message\r\n".to_vec();
            }

            Ok(Command::Echo(parts[1..].join(" ")))
        }

        _ => Err("unknown command"),
    };

    match command {
        Ok(Command::Ping) => b"+PONG\r\n".to_vec(),

        Ok(Command::Echo(message)) => format!("${}\r\n{}\r\n", message.len(), message).into_bytes(),

        Err(e) => format!("-ERR {}\r\n", e).into_bytes(),
    }
}
