use crate::cluster::{
    comms::gossip_message::{GossipEntry},
    state::flags::NodeFlags,
};
use std::collections::HashMap;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use crate::cluster::state::flags::PFAIL;

pub type NodeId = String;
pub type SlotRange = (u16, u16);
pub type TimeStamp = i64;
pub type Epoch = u64;
pub const GOSSIP_TYPE: u8 = 0; // Tipo de mensaje para gossip
pub const JOIN_TYPE: u8 = 1;
pub const REHASH_TYPE: u8 = 2;

// PARA ESTOS DOS STRUCTS HAY QUE IMPLEMENTAR UN PARSEO A BINARIO
// QUE ES EL PROTOCOLO DE ENVIO DE INFORMACION INTER NODAL
// NO SE USA EL PROTOCOLO RESP, SE USA PROTOCOLO BINARIO PROPIO
pub struct NodeMessage {
    // Aca irian los atributos del gossip message
    pub src_port: u16,
    pub request_type: u8, // 0 = ping, 1 = pong, 2 = gossip
    //pub sender_id: NodeId,
    //pub entries: Vec<GossipEntry>,
    //pub timestamp: TimeStamp,
    //pub epoch: Epoch,
    pub long_data: u16, // Opcional, para enviar datos adicionales, son bits
    pub data: Vec<u8>,  // Opcional, para enviar datos adicionales, son bits
}

impl NodeMessage {
    pub fn new(src_port: u16, request_type: u8, long_data: u16, data: Vec<u8>) -> Self {
        NodeMessage {
            src_port,
            request_type,
            long_data,
            data,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut res = Vec::new();
        res.extend_from_slice(&self.src_port.to_be_bytes());
        res.push(self.request_type);
        res.extend_from_slice(&self.long_data.to_be_bytes());
        res.extend_from_slice(&self.data);
        res
    }
}

#[derive(Clone, Debug)]
pub struct KnownNode {
    pub node_id: NodeId,
    pub node_ip: String,
    pub node_port: u16,
    pub slots: SlotRange,
    pub role: u8,
    pub state: u8,
    pub config_epoch: u64,
    // Otros campos como
    // slots
    // role
    // epoch
    pub flags: NodeFlags,
    pub master_id: Option<NodeId>,
    pub replicas_ids: Vec<NodeId>,
}

impl KnownNode {
    pub fn new(node_id: String, node_ip: String, node_port: u16) -> Self {
        // defaults, auxs
        KnownNode {
            node_id,
            node_ip,
            node_port,
            slots: (0 as u16, 0 as u16),
            role: 0,
            state: 0,
            config_epoch: 0,
            flags: NodeFlags::new(),
            master_id: None,
            replicas_ids: vec![],
        }
    }

    pub fn owns_slot(&self, slot: u16) -> bool {
        if self.slots.0 < slot && self.slots.1 > slot {
            return true;
        };
        false
    }

    pub fn update(&mut self, latest: GossipEntry) {
        if self.config_epoch > latest.get_cepoch() {
            return;
        }
        self.slots = latest.get_slots();
        self.role = latest.get_role();
        self.state = latest.get_state();
        self.config_epoch = latest.get_cepoch();
    }

    pub fn get_gossip_entry(&self) -> GossipEntry {
        let res = GossipEntry::new(
            self.node_id.clone(),
            self.node_ip.clone(),
            self.node_port,
            self.slots.clone(),
            self.config_epoch,
            self.state,
            self.role,
            self.flags.clone(),
        );
        res
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn get_slots(&self) -> SlotRange {
        self.slots.clone()
    }

    pub fn get_slots_len(&self) -> u16 {
        self.slots.1 - self.slots.0
    }

    pub fn contains(&self, slot: &u16) -> bool {
        if self.slots.0 < *slot && self.slots.1 > *slot {
            return true;
        };
        false
    }

    pub fn get_addr(&self) -> SocketAddr {
        let aux = format!("{}:{}", self.node_ip, self.node_port);
        aux.parse().unwrap()
    }

    pub fn set_hash_slots(&mut self, slots: SlotRange) {
        self.slots = slots;
    }

    pub fn flags(&self) -> &NodeFlags {
        &self.flags
    }

    pub fn flags_mut(&mut self) -> &mut NodeFlags {
        &mut self.flags
    }
    
    pub fn set_fail(&mut self) {
        self.flags.set(PFAIL);
    }

    pub fn set_master(&mut self, master_id: Option<NodeId>) {
        self.master_id = master_id;
    }

    pub fn get_master(&self) -> Option<&NodeId> {
        self.master_id.as_ref()
    }

    pub fn add_replica(&mut self, replica_id: NodeId) {
        self.replicas_ids.push(replica_id);
    }

    pub fn get_replicas(&self) -> &Vec<NodeId> {
        &self.replicas_ids
    }

    pub fn replica_count(&self) -> usize {
        self.replicas_ids.len()
    }
}

pub fn get_node_ip_for_slot(
    slot: u16,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Option<SocketAddr> {
    let known_nodes_aux = known_nodes.read().unwrap();
    for (_node_id, neighbor) in known_nodes_aux.iter() {
        println!("Neigbour {:?}, slot {:?}", neighbor, slot);
        if neighbor.contains(&slot) {
            // Assuming KnownNode has `ip` and `port` fields similar to NodeSettings
            let addr_str = format!("{}:{}", neighbor.node_ip, neighbor.node_port);
            if let Ok(addr) = addr_str.parse() {
                return Some(addr);
            }
        }
    }
    None
}
