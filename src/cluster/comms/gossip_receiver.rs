use crate::cluster::cluster_node::GOSSIP_SECTION_ENTRIES;
use crate::cluster::comms::gossip_message::{GossipEntry, GossipMessage, NO_PING_ID};
use crate::cluster::comms::gossip_sender::{create_gossip_msg, set_gossip_data};
use crate::cluster::state::flags::{CONNECTED, HANDSHAKE, NodeFlags, PFAIL};
use crate::cluster::state::node_data::NodeData;
use crate::cluster::time_tracker::TimeTracker;
use crate::cluster::types::{KnownNode, NodeId, NodeMessage};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

// ID
pub fn process_gossip_msg(
    message: NodeMessage,
    node_data_lock: &Arc<RwLock<NodeData>>,
    output_sender: &Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
    known_nodes_lock: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    tracker_lock: &Arc<RwLock<TimeTracker>>,
) -> Result<(), String> {
    let gossip_msg = GossipMessage::from_bytes(&message.get_payload())
        .map_err(|_| "Error when processing the gossip message".to_string())?;

    //println!("# GSP MSG {:?}", gossip_msg);
    let mut tracker = tracker_lock.write().unwrap();
    //println!("# TRACKER {:?}", tracker);
    tracker.remove_entry(gossip_msg.get_pong_id());
    drop(tracker);

    process_gossip_entries(
        &known_nodes_lock,
        &node_data_lock,
        gossip_msg.get_entries(),
        message.get_src_id(),
    );
    if gossip_msg.get_ping_id() != NO_PING_ID {
        send_pong(
            message.get_src_id(),
            message.get_addr(),
            gossip_msg.get_ping_id(),
            node_data_lock,
            known_nodes_lock,
            output_sender,
        )
        .map_err(|_| "Error when sending pong".to_string())?;
    }
    Ok(())
}

pub fn process_gossip_entries(
    known_nodes_lock: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data_lock: &Arc<RwLock<NodeData>>,
    entries: Vec<GossipEntry>,
    sender_id: NodeId,
) {
    let mut known_nodes = known_nodes_lock.write().unwrap();

    if let Some(sender) = known_nodes.get_mut(&sender_id) {
        if NodeFlags::state_contains(sender.get_state(), HANDSHAKE) {
            sender.set_connected();
        }
    }

    let node_data = node_data_lock.read().unwrap();
    let node_id = node_data.get_id();
    for entry in entries {
        if entry.get_id() == node_id {
            // No me voy a agregar a mí mismo en la lista de nodos conocidos.
            continue;
        }

        if let Some(sender) = known_nodes.get_mut(&sender_id) {
            if NodeFlags::state_contains(entry.get_state(), PFAIL) {
                sender.recognize_as_pfail(entry.get_id());
            } else if sender.recognized_as_pfail(&entry.get_id())
                && NodeFlags::state_contains(entry.get_state(), CONNECTED)
            {
                sender.recognize_as_alive(entry.get_id());
            }
        }

        if let Some(known_node) = known_nodes.get_mut(&entry.get_id()) {
            known_node.update(entry);
        } else {
            let aux = KnownNode::new_from_entry(&entry);
            known_nodes.insert(entry.get_id(), aux.clone());
        }
    }
    drop(node_data);
    drop(known_nodes);
}

pub fn send_pong(
    dst_id: NodeId,
    dst_addr: SocketAddr,
    pong_id: u64,
    node_data_lock: &Arc<RwLock<NodeData>>,
    known_nodes_lock: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    data_sender: &Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
) -> Result<(), String> {
    let (pong_msg_entries, _) =
        set_gossip_data(&node_data_lock, &known_nodes_lock, GOSSIP_SECTION_ENTRIES).unwrap();
    let msg = create_gossip_msg(NO_PING_ID, pong_id, node_data_lock, pong_msg_entries);

    if let Err(_) = data_sender.send((dst_id, dst_addr, Some(msg.serialize()))) {
        return Err("Error when sending pong message to node_output".to_string());
    }
    Ok(())
}
