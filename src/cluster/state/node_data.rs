//! Módulo encargado de mantener las propiedades del nodo respecto de
//! su ciclo de vida dentro del cluster.
//!
//! Diferencias con `NodeConfig`:
//! * Cambia dinámicamente;
//! * No posee información sobre las configuraciones locales.

use crate::cluster::state::flags::*;
use crate::cluster::types::NodeId;
use crate::cluster::types::SlotRange;
use crate::cluster::types::TimeStamp;
use crate::cluster::types::{Epoch, GossipEntry};
use crate::config::node_configs::NodeConfigs;
use std::net::SocketAddr;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct NodeData {
    node_id: NodeId, // Id del nodo
    port: u16,
    addr: SocketAddr,

    // TODO: Revisar si los definimos antes, o si van a cambiar en ejecucion
    slot_range: SlotRange, // Rango de slots asignados al nodo (ej: 0-16383)

    current_epoch: Epoch,  // Epoch global del cluster [CAMBIA]
    config_epoch: Epoch,   // Epoch de la configuración del nodo [CAMBIA]
    node_flags: NodeFlags, // Bitmap de flags del nodo (ej: replica, master, etc) [CAMBIA]
    //Sender Tcp(Puerto para recibir info del cluster)
    state: u8,                 // Estado del nodo en el cluster (activo/inactivo) [CAMBIA]
    master_id: Option<NodeId>, // Id del nodo master, si es que existe [CAMBIA]

    //Aca los campos relacionados al ping pong
    ping_send: Option<TimeStamp>,     // [CAMBIA]
    pong_received: Option<TimeStamp>, // [CAMBIA]
    fail_time: Option<TimeStamp>,     // [CAMBIA]
    role: u8,                         // [CAMBIA]
}

impl NodeData {
    pub fn new(configs: NodeConfigs, node_id: NodeId) -> Self {
        let addr = configs.get_addr();
        let port = configs.get_node_port();
        let mut data = NodeData {
            node_id,
            current_epoch: 0,
            config_epoch: 0,
            node_flags: NodeFlags::new(),
            slot_range: configs.get_hash_slots(), // Rango vacio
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
        println!("SLOTS DEL NODO {:?}", configs.get_hash_slots());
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

    pub fn get_role(&self) -> u8 {
        if self.node_flags.is_set(MASTER) {
            return 0;
        };
        1
    }

    pub fn get_state(&self) -> u8 {
        self.state
    }
    pub fn get_id(&self) -> NodeId {
        self.node_id.to_string()
    }

    pub fn get_slots(&self) -> SlotRange {
        self.slot_range.clone()
    }

    pub fn get_slots_len(&self) -> u16 {
        self.slot_range.1 - self.slot_range.0
    }

    pub fn set_slots(&mut self, range: SlotRange) {
        self.slot_range = range;
    }

    //Esto ocurre cuando se crea un nuev nodo
    pub fn set_epoch(&mut self) {
        self.current_epoch = 0;
    }

    pub fn get_cepoch(&self) -> Epoch {
        self.config_epoch
    }
    
    pub fn add_cepoch(&mut self) {
        self.config_epoch += 1;
    }

    pub fn get_addr(&self) -> SocketAddr {
        self.addr.clone()
    }

    pub fn get_port(&self) -> String {
        self.port.to_string()
    }

    pub fn get_own_gossip_entry(&self) -> GossipEntry {
        GossipEntry::new(
            self.node_id.clone(),
            self.addr.ip().to_string(),
            self.port,
            self.slot_range,
            self.config_epoch,
            self.state,
            self.role,
        )
    }

    pub fn owns_slot(&self, slot: u16) -> bool {
        if self.slot_range.0 < slot && self.slot_range.1 > slot {
            return true
        }
        false
    }
}
