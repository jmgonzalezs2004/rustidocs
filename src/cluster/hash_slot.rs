use crc16::*;

pub const MAX_HASH_SLOTS: usize = 16384;

pub type SlotRange = (u16, u16);


fn hash_slot(key: &str) -> u16 {
    let hash_key = extract_hash_key(key);
    State::<XMODEM>::calculate(hash_key.as_bytes()) % MAX_HASH_SLOTS
}

fn extract_hash_key(key: &str) -> &str {
    if let Some(start) = key.find('{') {
        if let Some(end) = key[start + 1..].find('}') {
            return &key[start + 1..start + 1 + end];
        }
    }
    key
}

