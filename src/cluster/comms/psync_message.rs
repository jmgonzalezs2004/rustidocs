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

    pub fn from_bytes(bytes: &[u8]) -> Self {
        let node_id = String::from_utf8(bytes[0..16].to_vec()).unwrap();

        let data_store = DataStore::from_bytes(&bytes[24..]).unwrap();

        PsyncMessage {
            node_id,

            data_store,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(self.node_id.as_bytes());
        bytes.extend_from_slice(&self.data_store.to_bytes());
        bytes
    }
}
