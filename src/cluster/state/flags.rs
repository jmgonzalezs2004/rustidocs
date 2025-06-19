pub const MASTER: u8 = 0b0000_0001; // 1
pub const SLAVE: u8 = 0b0000_0010; // 2
pub const ALIVE: u8 = 0b0000_0000; // 0
pub const PFAIL: u8 = 0b0000_0100; // 4
pub const FAIL: u8 = 0b0000_1000; // 8
pub const HANDSHAKE: u8 = 0b0001_0000;
pub const NOADDR: u8 = 0b0010_0000;
pub const ME: u8 = 0b0100_0000;

/// Flags de los nodos del cluster incluye.
/// MASTER, SLAVE, PFAIL, FAIL, HANDSHAKE, NOADDR y ME.
#[derive(Debug, Clone)]
pub struct NodeFlags(u8, u8);

impl NodeFlags {
    /// Devuelve un nuevo conjunto con todas las get_flags desactivadas.
    pub fn new() -> Self {
        NodeFlags(ME, ALIVE)
    }

    pub fn get_role(&self) -> u8 {
        self.0
    }

    pub fn get_state(&self) -> u8 {
        self.1
    }

    /// Setea una flag comoa activa.
    pub fn set(&mut self, flag: u8) {
        match flag {
            MASTER | SLAVE => {
                self.0 |= flag;
            }
            PFAIL | FAIL => {
                self.1 |= flag;
            }
            _ => {}
        }
    }

    /// Desactiva una flag.
    pub fn unset(&mut self, flag: u8) {
        match flag {
            MASTER | SLAVE => {
                self.0 &= !flag;
            }
            PFAIL | FAIL => {
                self.1 &= !flag;
            }
            _ => {}
        }
    }

    /// Comprueba si una flag está activa.
    pub fn is_set(&self, flag: u8) -> bool {
        match flag {
            MASTER | SLAVE => (self.0 & flag) != 0,
            PFAIL | FAIL => (self.1 & flag) != 0,
            _ => false,
        }
    }

    /// Borra todas las get_flags.
    pub fn clear(&mut self) {
        self.0 = 0;
        self.1 = 0;
    }

    pub fn to_be_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.0.to_be_bytes());
        bytes.extend_from_slice(&self.1.to_be_bytes());
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_set_flags() {
        let mut flags = NodeFlags::new();
        assert!(!flags.is_set(MASTER));

        flags.set(MASTER);
        assert!(flags.is_set(MASTER));
    }

    #[test]
    fn test_unset_flags() {
        let mut flags = NodeFlags::new();

        flags.set(FAIL);
        assert!(flags.is_set(FAIL));

        flags.unset(FAIL);
        assert!(!flags.is_set(FAIL));
    }
}
