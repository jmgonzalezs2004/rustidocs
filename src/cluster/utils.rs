use crate::cluster::types::TimeStamp;
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn system_time_to_i64(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_secs() as i64,
        Err(e) => -(e.duration().as_secs() as i64),
    }
}

pub fn read_u64_from_buffer<R: Read>(reader: &mut R) -> Result<u64, &'static str> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf).map_err(|_| "u64 err")?;
    Ok(u64::from_be_bytes(buf))
}

pub fn read_u16_from_buffer<R: Read>(reader: &mut R) -> Result<u16, &'static str> {
    let mut buf = [0u8; 2];
    reader.read_exact(&mut buf).map_err(|_| "u16 err")?;
    Ok(u16::from_be_bytes(buf))
}

pub fn read_u8_from_buffer<R: Read>(reader: &mut R) -> Result<u8, &'static str> {
    let mut flag_buf = [0u8; 1];
    reader.read_exact(&mut flag_buf).map_err(|_| "role")?;
    Ok(u8::from_be_bytes(flag_buf))
}

pub fn read_string_from_buffer<R: Read>(
    reader: &mut R,
    len: usize,
) -> Result<String, &'static str> {
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).map_err(|_| "string bytes")?;
    String::from_utf8(buf).map_err(|_| "string utf8")
}

pub fn read_timestamp_from_buffer<R: Read>(reader: &mut R) -> Result<TimeStamp, &'static str> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf).map_err(|_| "timestamp err")?;
    Ok(i64::from_be_bytes(buf))
}

pub fn read_payload_from_buffer<R: Read>(reader: &mut R, large_data_len: usize) -> Result<Vec<u8>, String> {
    let mut data = vec![0u8; large_data_len];
    reader
        .read_exact(&mut data)
        .map_err(|e| format!("Error while reading data itself {}", e))?;
    Ok(data)
}
