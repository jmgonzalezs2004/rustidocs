// TODO: Acá deberían ir las funciones que agreguen/actualicen la data de los nodos

use crate::cluster::comms::gossip_message::{GossipEntry, GossipMessage};
use crate::cluster::comms::gossip_sender::{create_gossip_msg, set_gossip_data};
use crate::cluster::state::flags::{NodeFlags, ALIVE, PFAIL};
use crate::cluster::state::node_data::NodeData;
use crate::cluster::time_tracker::TimeTracker;
use crate::cluster::types::{KnownNode, NodeId};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

// ID
pub fn process_gossip_msg(
    data: Vec<u8>,
    node_data_lock: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>, // TODO: Podrian estar juntos, ser un option y ahi si hay payload means mando algo...
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    tracker_lock: Arc<RwLock<TimeTracker>>,
) -> Result<(), String> {
    let gossip_msg = GossipMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the gossip message".to_string())?;

    println!("# GOSSIP MSG {:?}", gossip_msg);
    let mut tracker = tracker_lock.write().unwrap();
    println!("# TRACKER {:?}", tracker);
    tracker.remove_entry(gossip_msg.get_pong_id());
    drop(tracker);

    process_gossip_entries(
        &known_nodes,
        &node_data_lock,
        gossip_msg.get_entries(),
        gossip_msg.get_sender_id(),
    );
    if gossip_msg.get_ping_id() != "_".to_string() {
        send_pong(
            gossip_msg.get_sender_id(),
            gossip_msg.get_sender_addr(),
            gossip_msg.get_ping_id(),
            node_data_lock,
            known_nodes,
            output_sender,
        );
    }
    Ok(())
}

pub fn process_gossip_entries(
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data_lock: &Arc<RwLock<NodeData>>,
    entries: Vec<GossipEntry>,
    sender_id: NodeId,
) {
    let mut known_nodes_aux = known_nodes.write().unwrap();
    let node_data = node_data_lock.read().unwrap();
    let node_id = node_data.get_id();
    for entry in entries {
        if entry.get_id() == node_id {
            // No me voy a agregar a mi mismo en la lista de nodos conocidos.
            continue;
        }

        if let Some(sender) = known_nodes_aux.get_mut(&sender_id) {
            if NodeFlags::state_contains(entry.get_state(), PFAIL) {
                sender.recognize_as_pfail(entry.get_id());
            } else if sender.recognized_as_pfail(&entry.get_id()) && NodeFlags::state_contains(entry.get_state(), ALIVE) {
                sender.recognize_as_alive(entry.get_id());
            }
        }

        if let Some(known_node) = known_nodes_aux.get_mut(&entry.get_id()) {
            known_node.update(entry);
        } else {
            let aux = KnownNode::new_from_entry(&entry);
            known_nodes_aux.insert(entry.get_id(), aux.clone());
            //let _ = output_sender.send((aux.get_id(), node_addr.parse().unwrap())); // TODO: EL canal solo lo abre al mandar un ping o otra cosa.
        }
    }
    drop(node_data);
    drop(known_nodes_aux);
}

pub fn send_pong(
    dst_id: NodeId,
    dst_addr: SocketAddr,
    pong_id: String,
    node_data: Arc<RwLock<NodeData>>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    data_sender: Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
) {
    let (pong_msg_entries, _) = set_gossip_data(&node_data, &known_nodes, 3).unwrap();
    println!("VOY A RESPONDER!!! {}", pong_id); // PRIMER GOSSIP RECIBIDO NO tiene stream
    
    
    
    let msg = create_gossip_msg("_".to_string(), pong_id, node_data, pong_msg_entries);
    data_sender
        .send((dst_id, dst_addr, Some(msg.serialize())))
        .expect("ERROR when sending"); // TODO: Hacer mejor el excpect
}
