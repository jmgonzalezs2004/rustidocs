// TODO: Acá deberían ir las funciones que agreguen/actualicen la data de los nodos

use crate::cluster::types::{GossipMessage, KnownNode, NodeId};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

// ID
pub fn process_gossip_msg(
    data: Vec<u8>,
    node_id: NodeId,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let gossip_msg = GossipMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the gossip message".to_string())?;
    println!("Gossip msg recibido: {:?}", gossip_msg);
    let entries = gossip_msg.get_entries();
    println!("Entro write GS!");
    let mut known_nodes_aux = known_nodes.write().unwrap();
    println!("Pase write GS");
    
    if !known_nodes_aux.contains_key(&gossip_msg.get_sender_id()) {
        let mut aux = KnownNode::new(
            gossip_msg.get_sender_id(),
            gossip_msg.get_sender_ip(),
            gossip_msg.get_sender_port(),
        );
        aux.set_hash_slots(gossip_msg.get_sender_slots());
        known_nodes_aux.insert(gossip_msg.get_sender_id(), aux.clone());
        let _ = output_sender.send((gossip_msg.get_sender_id(), aux.get_addr()));
    }

    for entry in entries {
        println!("ENTRRRRYYY {:?}", entry);
        if entry.get_id() == node_id {
            // No me voy a agregar a mi mismo en la lista de nodos conocidos.
            continue;
        }
        known_nodes_aux.entry(entry.get_id()).or_insert_with(|| {
            let aux = KnownNode::new(entry.get_id(), entry.get_ip(), entry.get_port());
            let node_addr = format!(
                "{}:{}",
                entry.get_ip(),
                &entry.get_port() + 10000,
            );
            let _ = output_sender.send((aux.get_id(), node_addr.parse().unwrap()));
            aux
        });
        // TODO: Update fields if something changed
    }
    println!("SALIIIII, write GS cerró");
    Ok(())
}
