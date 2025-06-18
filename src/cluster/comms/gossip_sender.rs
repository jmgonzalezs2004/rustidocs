//! Módulo encargado de la preparación de los mensajes tipo gossip.

// IMPORTS
use crate::cluster::{
    comms::{
        node_output::NodeOutput,
        gossip_message::{GossipEntry, GossipMessage},
    },
    state::node_data::NodeData,
    types::{KnownNode, NodeId, NodeMessage},
};
use std::sync::RwLockReadGuard;
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    thread,
    time::Duration,
};
use crate::cluster::state::flags::PFAIL;
use crate::cluster::time_tracker::TimeTracker;
use crate::cluster::types::GOSSIP_TYPE;

pub struct GossipSender {
    node_output: NodeOutput,
    tracker: Arc<RwLock<TimeTracker>>,
    ping_id: u64,
}

impl GossipSender {
    pub fn new(node_output: NodeOutput, tracker: Arc<RwLock<TimeTracker>>) -> Self {
        println!("Gossip sender");
        GossipSender { 
            node_output,
            tracker,
            ping_id: 0,
        }
    }

    pub fn ping(
        &mut self,
        node_data: Arc<RwLock<NodeData>>,
        known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
        k: u64,
        t: u64,
    ) {
        loop {
            self._ping(node_data.clone(), known_nodes.clone(), k);
            println!("Salí, waiting for {} seconds", t);
            thread::sleep(Duration::from_secs(t));
        }
    }

    fn _ping(
        &mut self,
        node_data: Arc<RwLock<NodeData>>,
        known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
        k: u64,
    ) {
        if let Some(gossip_data) = set_gossip_data(&node_data, known_nodes, &self.tracker, k) {
            self.ping_id += 1;
            println!("# valor {}", self.ping_id);
            let message = create_gossip_msg(self.ping_id, 0, node_data, gossip_data.0);
            self.node_output.send_to_node(gossip_data.1, message, Some(self.ping_id));
        }
    }
}

pub fn set_gossip_data(
    node_data: &Arc<RwLock<NodeData>>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    tracker_lock: &Arc<RwLock<TimeTracker>>,
    k: u64) -> Option<(Vec<GossipEntry>, NodeId)> {
    // Nodo no manda gossip a B si B está en la lista de los gossipeados.
    let known_nodes_aux = known_nodes.read().unwrap();

    if known_nodes_aux.len() == 0 {
        return None;
    }
    let ids: Vec<_> = known_nodes_aux.keys().cloned().collect();
    let node_data_aux = node_data.read().unwrap();

    println!("ID {:?} SLOTS {:?}", node_data_aux.get_id(), node_data_aux.get_slots());
    print_slots(&known_nodes_aux);

    // La selección del dst no tiene que estar sesgada, para poder enviarle al que creo fallado, por si revive
    let dst = select_dst_node(&node_data_aux.get_id(), &ids);
    drop(known_nodes_aux);


    let mut tracker = tracker_lock.write().unwrap();
    if let Some(node_id) = tracker.verify_timeout() {
        // TODO: TIMESTAMPSSSSS.
        let mut k_nodes_write = known_nodes.write().unwrap();
        // TODO AGREGAR PINGS ID Y SETEAR EL LUGAR PARA LOS PONGS!
        let mut failing_node = k_nodes_write.get_mut(&node_id).unwrap();
        failing_node.flags.set(PFAIL);
        drop(k_nodes_write);
    }
    drop(tracker);

    let known_nodes_aux = known_nodes.read().unwrap();
    let mut gossip_data = select_nodes_to_gossip(&known_nodes_aux, &ids, &dst, k);
    gossip_data.push(node_data_aux.get_own_gossip_entry());
    Some((gossip_data, dst))
}

fn print_slots(known_node: &RwLockReadGuard<HashMap<NodeId, KnownNode>>) {
    for node in known_node.values() {
        println!("ID {:?} SLOTS {:?} STATE {:?}", node.node_id, node.slots, node.flags);
    }
}

fn select_nodes_to_gossip(
    known_nodes: &RwLockReadGuard<HashMap<NodeId, KnownNode>>,
    ids: &Vec<NodeId>,
    dst: &NodeId,
    k: u64,
) -> Vec<GossipEntry> {
    let mut gossip_res = vec![];
    let mut node_id_res = vec![];

    let mut i = 0;
    for _ in 0..k {
        if i == k {
            break;
        }
        let chosen = {
            let random = rand::random::<usize>() % ids.len();
            ids[random].clone()
        };
        let selected_node = known_nodes.get(&chosen).unwrap();
        if selected_node.node_id == *dst {
            continue;
        }

        i += 1;
        let entry = selected_node.get_gossip_entry();
        gossip_res.push(entry);
        node_id_res.push(selected_node.node_id.clone());
    }
    gossip_res
}

pub fn create_gossip_msg(
    ping_id: u64,
    pong_id: u64,
    node_data_lock: Arc<RwLock<NodeData>>,
    gossip_data: Vec<GossipEntry>,
) -> NodeMessage {
    let node_data = node_data_lock.read().unwrap();
    let flags = [node_data.get_role(), node_data.get_state()];
    let aux = GossipMessage::new(
        ping_id,
        pong_id,
        node_data.get_id(),
        node_data.get_addr().ip().to_string(),
        node_data.get_addr().port(),
        node_data.get_slots(), // TODO, identificar y guardar el ping id
        node_data.get_cepoch(),
        flags,
        gossip_data,
    );
    let payload = aux.serialize();

    println!("# MANDO PING CON ID: {}", aux.get_ping_id());
    NodeMessage::new(
        node_data.get_port().parse::<u16>().unwrap(),
        GOSSIP_TYPE,
        payload.len() as u16,
        payload,
    )
}

fn select_dst_node(node_id: &NodeId, ids: &Vec<NodeId>) -> NodeId {
    loop {
        let random = rand::random::<usize>() % ids.len();
        if &ids[random] == node_id {
            continue;
        }
        return ids[random].clone();
    }
}
