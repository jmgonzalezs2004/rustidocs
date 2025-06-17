// TODO: Acá deberían ir las funciones que agreguen/actualicen la data de los nodos

use crate::cluster::types::{GossipMessage, KnownNode, NodeId};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};
use crate::cluster::state::node_data::NodeData;

// ID
pub fn process_gossip_msg(
    data: Vec<u8>,
    node_data_lock: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let gossip_msg = GossipMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the gossip message".to_string())?;
    //println!("Gossip msg recibido: {:?}", gossip_msg);
    let entries = gossip_msg.get_entries();
    let mut known_nodes_aux = known_nodes.write().unwrap();
    let node_data = node_data_lock.read().unwrap();
    let node_id = node_data.get_id();

    for entry in entries {
        if entry.get_id() == node_id {
            // No me voy a agregar a mi mismo en la lista de nodos conocidos.
            continue;
        }
        if let Some(known_node) = known_nodes_aux.get_mut(&entry.get_id()) {
            known_node.update(entry);
        } else {
            let aux = KnownNode::new(entry.get_id(), entry.get_ip(), entry.get_port());
            let node_addr = format!(
                "{}:{}",
                entry.get_ip(),
                &entry.get_port(),
            );
            known_nodes_aux.insert(entry.get_id(), aux.clone());
            let _ = output_sender.send((aux.get_id(), node_addr.parse().unwrap()));
        }
    }
    Ok(())
}
