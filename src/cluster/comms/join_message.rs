use crate::cluster::state::node_data::NodeData;
use crate::{
    cluster::{
        cluster_node::REHASH_TYPE,
        sharding::rehash_message::RehashMessage,
        types::{KnownNode, NodeId},
    },
    config::node_configs::NodeConfigs,
};
use std::{
    collections::HashMap,
    io::Write,
    net::SocketAddr,
    str::FromStr,
    sync::{Arc, RwLock, mpsc::Sender},
};
use crate::cluster::types::NodeMessage;

#[derive(Debug, Clone)]
pub struct JoinMessage {
    pub node_id: NodeId,
    pub ip: String,
    pub port: u16,
}

impl JoinMessage {
    pub fn new(node_id: NodeId, ip: String, port: u16) -> Self {
        Self { node_id, ip, port }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        // Serialización básica
        let mut result = Vec::new();
        result.extend_from_slice(self.node_id.as_bytes());
        result.push(0); // Separador
        result.extend_from_slice(self.ip.as_bytes());
        result.push(0);
        result.extend_from_slice(&self.port.to_be_bytes());
        result
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self, String> {
        let parts: Vec<&[u8]> = data.split(|b| *b == 0).collect();
        if parts.len() != 3 {
            return Err("JoinMessage: expected 3 parts".to_string());
        }

        let node_id = String::from_utf8(parts[0].to_vec()).map_err(|e| e.to_string())?;
        let ip = String::from_utf8(parts[1].to_vec()).map_err(|e| e.to_string())?;
        let port = u16::from_be_bytes([parts[2][0], parts[2][1]]);

        Ok(Self { node_id, ip, port })
    }
}

pub fn handle_join_message(
    join_msg: JoinMessage,
    output_sender: &Sender<(NodeId, SocketAddr)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_id: &NodeId,
    node_data: &Arc<RwLock<NodeData>>,
) {
    let mut nodes = known_nodes.write().unwrap();

    // Si el nodo ya está, ignoramos
    if nodes.contains_key(&join_msg.node_id) {
        println!("Nodo {} ya estaba en known_nodes", join_msg.node_id);
        return;
    }

    // Insertar nuevo nodo
    let new_node = KnownNode::new(
        join_msg.node_id.clone(),
        join_msg.ip.clone(),
        join_msg.port,
    );
    let addr_str = format!(
        "{}:{}",
        join_msg.ip,
        join_msg.port,
    );
    let socket_addr = SocketAddr::from_str(&addr_str).unwrap();
    output_sender
        .send((new_node.get_id(), socket_addr))
        .unwrap();

    nodes.insert(join_msg.node_id.clone(), new_node);
    println!("Nuevo nodo agregado: {}", join_msg.node_id);

    // Rehashing muy simple: dividir los slots del nodo actual
    if let Ok(mut myself) = node_data.write() {
        let mut my_slots = myself.get_slots(); //8-16
        let aux = my_slots.1; // 16
        let half = myself.get_slots_len() / 2; // 4
        my_slots.1 = my_slots.0 + half; // 8+4 - 12 (8, 12)
        let new_node_slots = (my_slots.1 + 1, aux); // (12, 16)

        // Update my own slots
        myself.set_slots(my_slots);
        myself.add_cepoch();

        // Asignar al nuevo nodo
        if let Some(new_node) = nodes.get_mut(&join_msg.node_id) {
            new_node.set_hash_slots(new_node_slots);
        }

        println!(
            "Rehashing: asigné {} slots a {}",
            new_node_slots.1 - new_node_slots.0,
            join_msg.node_id
        );

        if new_node_slots.0 < new_node_slots.1 {
            let start = new_node_slots.0;
            let end = new_node_slots.1;

            let rehash_msg = RehashMessage::new(join_msg.node_id.clone(), start, end);
            let rehash_bytes = rehash_msg.to_bytes();
            
            let aux = NodeMessage::new(
                myself.get_addr().port(),
                REHASH_TYPE,
                rehash_bytes.len() as u16,
                rehash_bytes,
            );

            // Enviar tipo + tamaño + mensaje
            //let mut full_msg = vec![REHASH_TYPE];
            //let len = rehash_bytes.len() as u16;
            //full_msg.extend_from_slice(&len.to_be_bytes());
            //full_msg.extend_from_slice(&rehash_bytes);

            // TCP al nuevo nodo
            if let Ok(mut stream) = std::net::TcpStream::connect(socket_addr) {
                if let Err(e) = stream.write_all(&aux.serialize()) {
                    println!("Error enviando RehashMessage a {}: {}", join_msg.node_id, e);
                } else {
                    println!(
                        "RehashMessage enviado a {}: {:?}",
                        join_msg.node_id, rehash_msg
                    );
                }
            } else {
                println!(
                    "No se pudo conectar con el nuevo nodo {} para enviar RehashMessage",
                    join_msg.node_id
                );
            }
        } else {
            println!(
                "No hay slots para asignar al nuevo nodo {}",
                join_msg.node_id
            );
        }
    } else {
        println!("ERROR join!!");
    }
}
