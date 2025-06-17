use crate::cluster::types::NodeId;

#[derive(Debug, Clone)]
pub struct RehashMessage {
    pub node_id: NodeId,
    pub start_slot: u16,
    pub end_slot: u16,
}

impl RehashMessage {
    pub fn new(node_id: NodeId, start_slot: u16, end_slot: u16) -> Self {
        Self {
            node_id,
            start_slot,
            end_slot,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut result = Vec::new();
        
        let id_bytes = self.node_id.as_bytes();
        let id_len = id_bytes.len() as u16;
        result.extend_from_slice(&id_len.to_be_bytes());
        result.extend_from_slice(id_bytes);
        result.extend_from_slice(&self.start_slot.to_be_bytes());
        result.extend_from_slice(&self.end_slot.to_be_bytes());
        result
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self, String> {
        if data.len() < 2 {
            return Err("RehashMessage: data too short for id length".to_string());
        }
        let id_len = u16::from_be_bytes([data[0], data[1]]) as usize;
        if data.len() < 2 + id_len + 4 {
            return Err("RehashMessage: data too short for id and slots".to_string());
        }
        let id_bytes = &data[2..2 + id_len];
        let node_id = String::from_utf8(id_bytes.to_vec()).map_err(|e| e.to_string())?;
        let slots = &data[2 + id_len..2 + id_len + 4];
        let start_slot = u16::from_be_bytes([slots[0], slots[1]]);
        let end_slot = u16::from_be_bytes([slots[2], slots[3]]);
        Ok(Self {
            node_id,
            start_slot,
            end_slot,
        })
    }
}
