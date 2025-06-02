use super::flags::*;
use super::types::Epoch;
use super::types::NodeId;
use super::types::SlotRange;
use super::types::TimeStamp;
use std::net::SocketAddr;
use std::sync::Arc;
use crate::config::node_settings::NodeSettings;

#[derive(Debug, Clone)]
pub struct NodeData {
    pub node_id: NodeId,       // Id del nodo
    pub slot_range: SlotRange, // Rango de slots asignados al nodo (ej: 0-16383)

    current_epoch: Epoch,  // Epoch global del cluster
    config_epoch: Epoch,   // Epoch de la configuración del nodo
    node_flags: NodeFlags, // Bitmap de flags del nodo (ej: replica, master, etc)
    //Sender Tcp(Puerto para recibir info del cluster)
    cluster_state: bool,       // Estado del nodo en el cluster (activo/inactivo)
    master_id: Option<NodeId>, // Id del nodo master, si es que existe

    //Aca los campos relacionados al ping pong
    ping_send: Option<TimeStamp>,
    pong_received: Option<TimeStamp>,
    fail_time: Option<TimeStamp>,
    slots: Vec<u16>,
    addr: SocketAddr,
}

impl NodeData {
    pub fn new(configs: Arc<NodeSettings>, node_id: NodeId) -> Self {
        let addr = configs.get_addr();
        let slots = vec![];
        let mut data = NodeData {
            node_id,
            current_epoch: 0,
            config_epoch: 0,
            node_flags: NodeFlags::new(),
            slot_range: (0, 0), // Rango vacio
            cluster_state: false,
            master_id: None,
            ping_send: None,
            pong_received: None,
            fail_time: None,
            slots,
            addr,
        };

        data.node_flags.set(ME); // Marca este nodo como "ME"

        data
    }

    /// Define el nodo como replica, y asigna a su master.
    pub fn set_as_slave(&mut self, master_id: NodeId) {
        self.node_flags.set(SLAVE); // Marca este nodo como replica (slave)
        self.node_flags.unset(MASTER);
        self.master_id = Some(master_id);
    }

    // Marca este nodo como master
    pub fn set_as_master(&mut self) {
        self.node_flags.set(MASTER); // Marca este nodo como master
        self.node_flags.unset(SLAVE);
        self.master_id = None;
    }

    pub fn get_slots(&self) -> Vec<u16> {
        self.slots.clone()
    }

    //Esto ocurre cuando se crea un nuev nodo
    pub fn set_epoch(&mut self) {
        self.current_epoch = 0;
    }

    pub fn get_addr(&self) -> SocketAddr {
        self.addr.clone()
    }
}
