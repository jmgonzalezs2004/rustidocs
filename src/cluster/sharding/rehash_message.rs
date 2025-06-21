use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, RwLock, RwLockWriteGuard};
use crate::cluster::comms::gossip_message::{GossipMessage, NO_PING_ID, NO_PONG_ID};
use crate::cluster::state::node_data::NodeData;
use crate::cluster::types::{NodeId, NodeMessage, GOSSIP_TYPE};

pub fn process_rehash_msg(
    data: Vec<u8>,
    node_data_lock: Arc<RwLock<NodeData>>,
    src_addr: SocketAddr,
) -> Result<(), String> {
    let rehash_msg = RehashMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the rehash message".to_string())?;

    let mut node_data = node_data_lock.write().unwrap();
    if rehash_msg.node_id == node_data.get_id() {
        node_data.set_slots((rehash_msg.start_slot, rehash_msg.end_slot));
        println!(
            "Actualizado hash_slots del nodo {}: {:?}",
            rehash_msg.node_id,
            node_data.get_slots()
        );
        // Mando un clon para no tener el write abierto mas de lo que debería.
        // TODO ANTES de mandar un node msg, tengo que declarar en el header el puerto src (la ip si o si la conozco)
        node_data.add_cepoch();
        send_first_gossip(src_addr, node_data)?;
        return Ok(());
    }
    println!(
        "RehashMessage no era para este nodo ({})",
        node_data.get_id()
    );
    Err("Wrong rehash msg".to_string())
}

fn send_first_gossip(
    addr: SocketAddr,
    node_data: RwLockWriteGuard<NodeData>,
) -> Result<(), String> {
    match TcpStream::connect(addr) {
        Ok(mut stream) => {
            let entry = node_data.get_own_gossip_entry();
            // TODO: Los campos de gossip message son los del header común, no van ahí.
            // TODO: Epoch sale del NodeData!
            // TODO: Debería pasar por el node output
            let gossip_msg = GossipMessage::new(
                NO_PING_ID,
                NO_PONG_ID,
                node_data.get_id(),
                node_data.get_addr().ip().to_string(),
                node_data.get_addr().port(),
                node_data.get_slots(),
                node_data.get_cepoch(),
                node_data.get_flags(),
                vec![entry],
            );
            let aux = gossip_msg.serialize();

            //println!("puerto seleccionado: {}", node_data.get_port());
            let message =
                NodeMessage::new(node_data.get_port(), GOSSIP_TYPE, aux.len() as u16, aux);
            match stream
                .write_all(&message.serialize())
                .map_err(|_| "Error {}")
            {
                Ok(_) => Ok(()),
                Err(_) => Err("Error sending data".to_string()),
            }
        }
        Err(e) => {
            println!("Failed to connect: {}", e);
            Err("Failed to connect to server".to_string())
        }
    }
}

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
