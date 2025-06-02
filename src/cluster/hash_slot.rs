pub const MAX_HASH_SLOTS: u16 = 16384;

fn crc16_xmodem(data: &[u8]) -> u16 {
    let mut crc: u16 = 0x0000;
    for &byte in data {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

pub fn hash_slot(key: &str) -> u16 {
    let hash_key = extract_hash_key(key);
    crc16_xmodem(hash_key.as_bytes()) % MAX_HASH_SLOTS
}

pub fn extract_hash_key(key: &str) -> &str {
    if let Some(start) = key.find('{') {
        if let Some(end) = key[start + 1..].find('}') {
            return &key[start + 1..start + 1 + end];
        }
    }
    key
}

