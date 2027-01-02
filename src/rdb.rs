use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::db::Db;

pub const EMPTY_RDB: &[u8] = include_bytes!("../empty.rdb");

pub fn encode_empty_rdb() -> Vec<u8> {
    let mut payload = format!("${}\r\n", EMPTY_RDB.len()).into_bytes();
    payload.extend_from_slice(EMPTY_RDB);
    payload
}

#[derive(Debug, PartialEq, Eq)]
pub struct RdbEntry {
    pub db: usize,
    pub key: String,
    pub value: String,
    pub expires_at_ms: Option<u64>,
}

struct RdbReader<'a> {
    data: &'a [u8],
    position: usize,
}
pub async fn load_file(path: &Path, db: &Db) -> std::io::Result<()> {
    let data = match tokio::fs::read(path).await {
        Ok(data) => data,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };

    let entries = parse_rdb(&data)
        .map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidData, message))?;

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    for entry in entries {
        if entry.db != 0 {
            continue;
        }

        let expiry = match entry.expires_at_ms {
            Some(expires_at_ms) if expires_at_ms <= now_ms => continue,
            Some(expires_at_ms) => Some(expires_at_ms - now_ms),
            None => None,
        };

        db.set(entry.key, entry.value, expiry).await;
    }
    Ok(())
}

pub fn parse_rdb(data: &[u8]) -> Result<Vec<RdbEntry>, String> {
    if data.len() < 9 || &data[..5] != b"REDIS" {
        return Err("Invalid RDB header".into());
    }

    let mut reader = RdbReader { data, position: 9 };
    let mut entries = Vec::new();
    let mut db_index = 0usize;
    let mut expires_at_ms = None;

    loop {
        match reader.read_u8()? {
            0xFA => {
                let _ = reader.read_string()?;
                let _ = reader.read_string()?;
            }

            0xFE => {
                db_index = reader.read_plain_length()?;
            }
            0xFB => {
                let _ = reader.read_plain_length()?;
                let _ = reader.read_plain_length()?;
            }

            0xFC => {
                expires_at_ms = Some(reader.read_u64_le()?);
            }
            0xFD => {
                expires_at_ms = Some(reader.read_u32_le()? as u64 * 1000);
            }
            0x00 => {
                let key = reader.read_string()?;
                let value = reader.read_string()?;
                entries.push(RdbEntry {
                    db: db_index,
                    key,
                    value,
                    expires_at_ms: expires_at_ms.take(),
                });
            }
            0xFF => break,
            other => return Err(format!("Unsupported RDB opcode or value type: {}", other)),
        }
    }

    Ok(entries)
}

enum RdbLength {
    Length(usize),
    Encoded(u8),
}

impl<'a> RdbReader<'a> {
    fn read_u8(&mut self) -> Result<u8, String> {
        let byte = *self
            .data
            .get(self.position)
            .ok_or("Unexpected end of RDB file")?;
        self.position += 1;
        Ok(byte)
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], String> {
        let end = self
            .position
            .checked_add(length)
            .ok_or("RDB length, overflow")?;
        if end > self.data.len() {
            return Err("Unexpected end of RDB file".into());
        }

        let bytes = &self.data[self.position..end];
        self.position = end;
        Ok(bytes)
    }

    fn read_u32_le(&mut self) -> Result<u32, String> {
        let mut bytes = [0u8; 4];
        bytes.copy_from_slice(self.read_exact(4)?);
        Ok(u32::from_le_bytes(bytes))
    }

    fn read_u64_le(&mut self) -> Result<u64, String> {
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(self.read_exact(8)?);
        Ok(u64::from_le_bytes(bytes))
    }

    fn read_length(&mut self) -> Result<RdbLength, String> {
        let first = self.read_u8()?;

        match first >> 6 {
            0b00 => Ok(RdbLength::Length((first & 0x3F) as usize)),
            0b01 => {
                let second = self.read_u8()?;
                let length = (((first & 0x3F) as usize) << 8) | second as usize;
                Ok(RdbLength::Length(length))
            }
            0b10 => {
                let mut bytes = [0u8; 4];
                bytes.copy_from_slice(self.read_exact(4)?);
                Ok(RdbLength::Length(u32::from_be_bytes(bytes) as usize))
            }
            _ => Ok(RdbLength::Encoded(first & 0x3F)),
        }
    }

    fn read_plain_length(&mut self) -> Result<usize, String> {
        match self.read_length()? {
            RdbLength::Length(length) => Ok(length),
            RdbLength::Encoded(_) => Err("Unexpected encoded length in RDB metadata".into()),
        }
    }

    fn read_string(&mut self) -> Result<String, String> {
        match self.read_length()? {
            RdbLength::Length(length) => {
                let bytes = self.read_exact(length)?;
                String::from_utf8(bytes.to_vec())
                    .map_err(|_| "RDB string is not valid UTF-8".to_string())
            }
            RdbLength::Encoded(encoding) => match encoding {
                0 => Ok((self.read_u8()? as i8).to_string()),
                1 => {
                    let mut bytes = [0u8; 2];
                    bytes.copy_from_slice(self.read_exact(2)?);
                    Ok(i16::from_le_bytes(bytes).to_string())
                }
                2 => {
                    let mut bytes = [0u8; 4];
                    bytes.copy_from_slice(self.read_exact(4)?);
                    Ok(i32::from_le_bytes(bytes).to_string())
                }
                3 => Err("LZF-compressed RDB strings are not supported".into()),
                other => Err(format!("Unsupported RDB string encoding: {}", other)),
            },
        }
    }
}
