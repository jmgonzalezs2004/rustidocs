use crate::cluster::state::flags::{MASTER, SLAVE};
use crate::{
    cluster::{
        cluster_node::REHASH_TYPE,
        sharding::rehash_message::RehashMessage,
        types::{KnownNode, NodeId},
    },
    config::node_settings::NodeSettings,
};
use std::{
    collections::HashMap,
    io::Write,
    net::SocketAddr,
    str::FromStr,
    sync::{Arc, RwLock, mpsc::Sender},
};
#[derive(Debug, Clone)]
pub struct JoinMessage {
    pub node_id: NodeId,
    pub ip: String,
    pub port: String,
}

impl JoinMessage {
    pub fn new(node_id: NodeId, ip: String, port: String) -> Self {
        Self { node_id, ip, port }
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }
    pub fn get_ip(&self) -> String {
        self.ip.clone()
    }
    pub fn get_port(&self) -> String {
        self.port.clone()
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        // Serialización básica
        let mut result = Vec::new();
        result.extend_from_slice(self.node_id.as_bytes());
        result.push(0); // Separador
        result.extend_from_slice(self.ip.as_bytes());
        result.push(0);
        result.extend_from_slice(self.port.as_bytes());
        result
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self, String> {
        let parts: Vec<&[u8]> = data.split(|b| *b == 0).collect();
        if parts.len() != 3 {
            return Err("JoinMessage: expected 3 parts".to_string());
        }

        let node_id = String::from_utf8(parts[0].to_vec()).map_err(|e| e.to_string())?;
        let ip = String::from_utf8(parts[1].to_vec()).map_err(|e| e.to_string())?;
        let port = String::from_utf8(parts[2].to_vec()).map_err(|e| e.to_string())?;

        Ok(Self { node_id, ip, port })
    }
}

pub fn handle_join_message(
    join_msg: JoinMessage,
    output_sender: &Sender<(NodeId, SocketAddr)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    settings: &Arc<RwLock<NodeSettings>>,
) {
    let mut nodes = known_nodes.write().unwrap();
    let new_id = join_msg.get_id();

    if nodes.contains_key(&new_id) {
        println!("[CLUSTER] Nodo {} ya estaba registrado, se ignora", new_id);
        return;
    }

    let mut new_node = KnownNode::new(join_msg.get_id(), join_msg.get_ip(), join_msg.get_port());

    let masters: Vec<_> = nodes
        .values()
        .filter(|n| n.flags().is_set(MASTER))
        .collect();

    println!(
        "[CLUSTER] Nodo {} se une. Total actuales: {} nodos, {} masters",
        new_id,
        nodes.len(),
        masters.len()
    );

    if nodes.len() < 3 {
        println!("[CLUSTER] Nodo {} asignado como MASTER", new_id);
        new_node.flags_mut().set(MASTER);
    } else {
        if masters.is_empty() {
            println!(
                "[CLUSTER] Error: No hay masters disponibles para asignar réplica a {}",
                new_id
            );
            return;
        }

        let master_index = nodes.len() % masters.len();
        let master_id = masters[master_index].get_id();
        println!(
            "[CLUSTER] Nodo {} asignado como SLAVE de {}",
            new_id, master_id
        );

        new_node.flags_mut().set(SLAVE);
        new_node.set_master(Some(master_id.clone()));

        if let Some(master_node) = nodes.get_mut(&master_id) {
            let before = master_node.get_replicas().len();
            master_node.add_replica(new_id.clone());
            let after = master_node.get_replicas().len();
            println!(
                "[CLUSTER] Master {} ahora tiene {} réplicas (antes tenía {})",
                master_id, after, before
            );
        }
    }

    // Agrega al mapa de nodos conocidos
    nodes.insert(new_id.clone(), new_node);

    // Dispara conexión hacia el nodo
    let addr_str = format!(
        "{}:{}",
        join_msg.get_ip(),
        join_msg.get_port().parse::<u16>().unwrap() + 10000
    );
    let addr = addr_str.parse().unwrap();
    let _ = output_sender.send((join_msg.get_id(), addr));
}
