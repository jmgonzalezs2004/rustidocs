use crate::cluster::state::flags::*;
use crate::cluster::types::Epoch;
use crate::cluster::types::NodeId;
use crate::cluster::types::SlotRange;
use crate::cluster::types::TimeStamp;
use crate::config::node_settings::NodeSettings;
use std::net::SocketAddr;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct NodeData {
    pub node_id: NodeId, // Id del nodo

    pub slot_range: SlotRange, // Rango de slots asignados al nodo (ej: 0-16383)

    current_epoch: Epoch,    // Epoch global del cluster [CAMBIA]
    pub config_epoch: Epoch, // Epoch de la configuración del nodo [CAMBIA]
    node_flags: NodeFlags,   // Bitmap de flags del nodo (ej: replica, master, etc) [CAMBIA]
    //Sender Tcp(Puerto para recibir info del cluster)
    pub state: u8, // Estado del nodo en el cluster (activo/inactivo) [CAMBIA]
    master_id: Option<NodeId>, // Id del nodo master, si es que existe [CAMBIA]

    //Aca los campos relacionados al ping pong
    ping_send: Option<TimeStamp>,     // [CAMBIA]
    pong_received: Option<TimeStamp>, // [CAMBIA]
    fail_time: Option<TimeStamp>,     // [CAMBIA]
    addr: SocketAddr,
    pub role: u8, // [CAMBIA]
    pub port: String,
}

impl NodeData {
    pub fn new(configs: Arc<NodeSettings>, node_id: NodeId) -> Self {
        let addr = configs.get_addr();
        let port = configs.get_node_port();
        let mut data = NodeData {
            node_id,
            current_epoch: 0,
            config_epoch: 0,
            node_flags: NodeFlags::new(),
            slot_range: (0, 5000), // Rango vacio
            state: 0,
            master_id: None,
            ping_send: None,
            pong_received: None,
            fail_time: None,
            addr,
            role: 0,
            port,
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

    pub fn get_slots(&self) -> SlotRange {
        self.slot_range.clone()
    }

    //Esto ocurre cuando se crea un nuev nodo
    pub fn set_epoch(&mut self) {
        self.current_epoch = 0;
    }

    pub fn get_addr(&self) -> SocketAddr {
        self.addr.clone()
    }

     pub fn set_slots(&mut self, start: u16, end: u16) {
        if start > end || end > 16383 {
            panic!("Rango de slots inválido: {}-{}", start, end);
        }
        self.slot_range = (start, end);
        self.config_epoch += 1;
    }

    pub fn owns_slot(&self, slot: u16) -> bool {
        self.slot_range.0 <= slot && slot <= self.slot_range.1
    }
}
