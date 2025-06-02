use super::flags::*;

use super::types::NodeId;
use super::types::SlotRange;

pub struct NodeData{
    node_id:NodeId, // Id del nodo
    current_epoch:u64, // Epoch global del cluster
    config_epoch:u64, // Epoch de la configuración del nodo
    node_flags: NodeFlags, // Bitmap de flags del nodo (ej: replica, master, etc)
    slot_range: SlotRange, // Rango de slots asignados al nodo (ej: 0-16383)
    //Sender Tcp(Puerto para recibir info del cluster)
    cluster_state:bool, // Estado del nodo en el cluster (activo/inactivo)
    master_id:Option<NodeId>, // Id del nodo master, si es que existe
}


impl NodeData {
    pub fn new(node_id: NodeId) -> Self {
        let mut data = NodeData {
            node_id,
            current_epoch: 0,
            config_epoch: 0,
            node_flags: NodeFlags::new(),
            slot_range: (0,0), // Rango vacio
            cluster_state: false,
            master_id: None,
        };

        data.node_flags.set(ME); // Marca este nodo como "ME"

        data
    }

    pub fn set_hash_slot(&mut self, start: u16, end: u16) {
        self.slot_range = (start, end);
    }

    pub fn get_hash_slot(&self) -> SlotRange {
        self.slot_range.clone()
    }

    pub fn set_as_slave(&mut self, master_id: NodeId) {
        self.node_flags.set(SLAVE); // Marca este nodo como master
        self.node_flags.unset(MASTER); 
        self.master_id = Some(master_id);
    }

    pub fn set_as_master(&mut self) {
        self.node_flags.set(MASTER); // Marca este nodo como master
        self.node_flags.unset(SLAVE); 
        self.master_id = None;
    }


}