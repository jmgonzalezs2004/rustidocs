//! Módulo encargado de la preparación de los mensajes tipo gossip.

// IMPORTS
use crate::cluster::{
    comms::node_output::NodeOutput,
    state::node_data::NodeData,
    types::{GossipEntry, GossipMessage, KnownNode, NodeId, NodeMessage},
};
use std::sync::RwLockReadGuard;
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    thread,
    time::Duration,
};

pub struct GossipSender {
    node_output: NodeOutput,
}

impl GossipSender {
    pub fn new(node_output: NodeOutput) -> Self {
        println!("Gossip sender");
        GossipSender { node_output }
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
        // Nodo no manda gossip a B si B está en la lista de los gossipeados.
        let known_nodes_aux = known_nodes.read().unwrap();
        
        if known_nodes_aux.len() == 0 {
            return;
        }
        let ids: Vec<_> = known_nodes_aux.keys().collect();
        let mut node_data_aux = node_data.read().unwrap();
        
        println!("KNOWN NODES {:?}", known_nodes_aux);
        //println!("ID {:?} SLOTS {:?}", node_data_aux.get_id(), node_data_aux.get_slots());
        //print_slots(&known_nodes_aux);
        
        let dst = select_dst_node(&node_data_aux.get_id(), &ids);
        let mut gossip_data= select_nodes_to_gossip(&known_nodes_aux, &ids, &dst, k);
        gossip_data.push(node_data_aux.get_own_gossip_entry());
        let message = create_gossip_msg(node_data_aux, gossip_data);
        self.node_output.send_to_node(dst, message);
        // TODO: Para contemplar fallos habría que trackear un timer con el nodo destino
    }
}

fn print_slots(known_node: &RwLockReadGuard<HashMap<NodeId, KnownNode>>) {
    for node in known_node.values() {
        println!("ID {:?} SLOTS {:?}", node.node_id, node.slots);
    }
}

fn select_nodes_to_gossip(
    known_nodes: &RwLockReadGuard<HashMap<NodeId, KnownNode>>,
    ids: &Vec<&NodeId>,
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
            ids[random]
        };
        let selected_node = known_nodes.get(chosen).unwrap();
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

fn create_gossip_msg(
    node_data: RwLockReadGuard<NodeData>,
    gossip_data: Vec<GossipEntry>,
) -> NodeMessage {
    let flags = [node_data.get_role(), node_data.get_state()];
    let aux = GossipMessage::new(
        node_data.get_id(),
        node_data.get_addr().ip().to_string(),
        node_data.get_addr().port(),
        node_data.get_slots(),
        node_data.get_cepoch(),
        flags,
        gossip_data,
    );
    let payload = aux.serialize();

    NodeMessage::new(
        node_data.get_port().parse::<u16>().unwrap(),
        0,
        payload.len() as u16,
        payload,
    )
}

fn select_dst_node(node_id: &NodeId, ids: &Vec<&NodeId>) -> NodeId {
    loop {
        let random = rand::random::<usize>() % ids.len();
        if ids[random] == node_id {
            continue;
        }
        return ids[random].clone();
    }
}
