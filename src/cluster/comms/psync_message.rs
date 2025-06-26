use std::io::Read;
use crate::cluster::utils::{read_string_from_buffer, read_u16_from_buffer};
use crate::storage::DataStore;

pub struct PsyncMessage {
    pub node_id: String,
    pub data_store: DataStore,
}

impl PsyncMessage {
    pub fn new(node_id: String, data_store: DataStore) -> Self {
        PsyncMessage {
            node_id,
            data_store,
        }
    }

    pub fn from_bytes<R: Read>(buffer: &mut R) -> Self {
        let node_id_len = read_u16_from_buffer(buffer).unwrap();
        println!("LONGITUD ES: {}", node_id_len);
        let node_id = read_string_from_buffer(buffer, node_id_len as usize).unwrap(); // PANIQUEAAAAAA

        let data_store = DataStore::from_bytes(buffer).unwrap();

        PsyncMessage {
            node_id,
            data_store,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        let id_bytes = self.node_id.as_bytes();
        bytes.extend_from_slice(&(id_bytes.len() as u16).to_be_bytes());
        bytes.extend_from_slice(id_bytes);
        bytes.extend_from_slice(&self.data_store.serialize());
        bytes
    }
    
}
