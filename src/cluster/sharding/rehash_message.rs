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
        result.extend_from_slice(self.node_id.as_bytes());
        result.push(0);
        result.extend_from_slice(&self.start_slot.to_be_bytes());
        result.extend_from_slice(&self.end_slot.to_be_bytes());
        result
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self, String> {
        let parts: Vec<&[u8]> = data.split(|b| *b == 0).collect();
        if parts.len() != 2 {
            return Err("RehashMessage: expected 2 parts".to_string());
        }

        let node_id = String::from_utf8(parts[0].to_vec()).map_err(|e| e.to_string())?;
        if parts[1].len() != 4 {
            return Err("RehashMessage: expected 4 bytes for slots".to_string());
        }

        let start_slot = u16::from_be_bytes([parts[1][0], parts[1][1]]);
        let end_slot = u16::from_be_bytes([parts[1][2], parts[1][3]]);

        Ok(Self {
            node_id,
            start_slot,
            end_slot,
        })
    }
}
