use crc16::*;

pub const MAX_HASH_SLOTS: usize = 16384;

/// Calcula el hash slot de una clave al estilo Redis Cluster.
pub fn get_slot(key: &str) -> usize {
    // Redis usa la parte entre {} si está presente
    let key_to_hash = extract_hashtag(key);
    (State::<XMODEM>::calculate(key_to_hash.as_bytes()) as usize) % MAX_HASH_SLOTS
}

fn extract_hashtag(key: &str) -> &str {
    if let Some(start) = key.find('{') {
        if let Some(end) = key[start + 1..].find('}') {
            let end = start + 1 + end;
            if end > start + 1 {
                return &key[start + 1..end];
            }
        }
    }
    key
}
