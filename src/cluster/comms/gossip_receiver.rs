// TODO: Acá deberían ir las funciones que agreguen/actualicen la data de los nodos

use crate::cluster::comms::gossip_message::GossipMessage;
use crate::cluster::comms::gossip_sender::{create_gossip_msg, set_gossip_data};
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
    output_sender: Sender<(NodeId, SocketAddr)>,
    pong_sender: Sender<(NodeId, Vec<u8>)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    tracker_lock: Arc<RwLock<TimeTracker>>,
) -> Result<(), String> {
    let gossip_msg = GossipMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the gossip message".to_string())?;

    let mut tracker = tracker_lock.write().unwrap();
    tracker.remove_entry(gossip_msg.get_pong_id());
    drop(tracker);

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
            let mut aux = KnownNode::new(entry.get_id(), entry.get_ip(), entry.get_port());
            aux.set_last_pong_time(Some(entry.get_last_pong_time()));
            let node_addr = format!("{}:{}", entry.get_ip(), &entry.get_port(),);
            known_nodes_aux.insert(entry.get_id(), aux.clone());
            let _ = output_sender.send((aux.get_id(), node_addr.parse().unwrap()));
        }
    }
    drop(node_data);
    drop(known_nodes_aux);
    if gossip_msg.get_ping_id() != 0 {
        send_pong(
            gossip_msg.get_sender_id(),
            gossip_msg.get_ping_id(),
            node_data_lock,
            known_nodes,
            tracker_lock,
            pong_sender,
        );
    }
    Ok(())
}

pub fn send_pong(
    dst_id: NodeId,
    ping_id: u64,
    node_data: Arc<RwLock<NodeData>>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    tracker_lock: Arc<RwLock<TimeTracker>>,
    data_sender: Sender<(NodeId, Vec<u8>)>,
) {
    let (pong_msg_entries, _) = set_gossip_data(&node_data, known_nodes, &tracker_lock, 3).unwrap();
    let msg = create_gossip_msg(0, ping_id, node_data, pong_msg_entries);
    data_sender
        .send((dst_id, msg.serialize()))
        .expect("ERROR when sending"); // TODO: Hacer mejor el excpect
}
