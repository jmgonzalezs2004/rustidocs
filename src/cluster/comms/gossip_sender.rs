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
            //println!("Sending ping, waiting for {} seconds", t);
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
        //println!("Known nodes before gossiping, {:?}", known_nodes_aux);
        if known_nodes_aux.len() == 0 {
            return;
        }
        let ids: Vec<_> = known_nodes_aux.keys().collect();
        let (gossip_data, gossip_ids) = select_nodes_to_gossip(&known_nodes_aux, &ids, k);
        let node_data_aux = node_data.read().unwrap();
        let dst = select_dst_node(&node_data_aux.node_id, gossip_ids, ids);
        let message = create_gossip_msg(node_data_aux, gossip_data);
        self.node_output.send_to_node(dst, message);
        // TODO: Para contemplar fallos habría que trackear un timer con el nodo destino
    }
}

fn select_nodes_to_gossip(
    known_nodes: &RwLockReadGuard<HashMap<NodeId, KnownNode>>,
    ids: &Vec<&NodeId>,
    k: u64,
) -> (Vec<GossipEntry>, Vec<NodeId>) {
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
        i += 1;

        gossip_res.push(GossipEntry::new(
            selected_node.node_id.clone(),
            selected_node.node_ip.clone(),
            selected_node.node_port.clone(),
        ));
        node_id_res.push(selected_node.node_id.clone());
    }
    (gossip_res, node_id_res)
}

fn create_gossip_msg(
    node_data: RwLockReadGuard<NodeData>,
    gossip_data: Vec<GossipEntry>,
) -> NodeMessage {
    let flags = [node_data.role.clone(), node_data.state.clone()];
    let aux = GossipMessage::new(
        node_data.node_id.clone(),
        node_data.config_epoch.clone(),
        flags,
        node_data.port.clone(),
        gossip_data,
    );
    let payload = aux.serialize();

    NodeMessage::new(0, payload.len() as u16, payload)
}

fn select_dst_node(node_id: &NodeId, gossip_ids: Vec<NodeId>, ids: Vec<&NodeId>) -> NodeId {
    loop {
        let random = rand::random::<usize>() % ids.len();
        if gossip_ids.contains(ids[random]) || ids[random] == node_id {
            continue;
        }
        return ids[random].clone();
    }
}
