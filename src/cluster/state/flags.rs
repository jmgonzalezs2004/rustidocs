pub const MASTER: u16 = 0b0000_0001; // 1
pub const SLAVE: u16 = 0b0000_0010; // 2
pub const PFAIL: u16 = 0b0000_0100; // 4
pub const FAIL: u16 = 0b0000_1000; // 8
pub const HANDSHAKE: u16 = 0b0001_0000;
pub const NOADDR: u16 = 0b0010_0000;
pub const ME: u16 = 0b0100_0000;

/// Flags de los nodos del cluster incluye.
/// MASTER, SLAVE, PFAIL, FAIL, HANDSHAKE, NOADDR y ME.
#[derive(Debug, Clone)]
pub struct NodeFlags(u16);

impl NodeFlags {
    /// Devuelve un nuevo conjunto con todas las flags desactivadas.
    pub fn new() -> Self {
        NodeFlags(0)
    }

    /// Setea una flag comoa activa.
    pub fn set(&mut self, flag: u16) {
        self.0 |= flag;
    }

    /// Desactiva una flag.
    pub fn unset(&mut self, flag: u16) {
        self.0 &= !flag;
    }

    /// Comprueba si una flag está activa.
    pub fn is_set(&self, flag: u16) -> bool {
        (self.0 & flag) != 0
    }

    /// Borra todas las flags.
    pub fn clear(&mut self) {
        self.0 = 0;
    }
    
    pub fn to_be_bytes(&self) -> [u8; 2] {
        self.0.to_be_bytes()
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
