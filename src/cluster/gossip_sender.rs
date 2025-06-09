use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;
use crate::cluster::node_output::NodeOutput;
use crate::cluster::node_data::NodeData;
use crate::cluster::types::{GossipMessage, KnownNode, NodeId, NodeMessage};

pub struct GossipSender {
    node_output: NodeOutput,
}

impl GossipSender {

    pub fn new(node_output: NodeOutput) -> Self {

        GossipSender {
            node_output,
        }
    }
    
    pub fn ping(&mut self, node_data: &Arc<RwLock<NodeData>>, known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>, k: u64) {
        loop {
            self._ping(node_data.clone(), known_nodes, k);
            thread::sleep(Duration::from_secs(5));
        }
    }

    fn _ping(&mut self, node_data: Arc<RwLock<NodeData>>, known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>, _: u64) {
        {
            let known_nodes_aux = known_nodes.read().unwrap();
            if known_nodes_aux.len() == 0 {
                return;
            }
        }

        let gossip_data = vec![];

        let node_data_aux = known_nodes.read().unwrap();
        let chosen = {
            let ids: Vec<_> = node_data_aux.keys().collect();
            let random = rand::random::<usize>() % ids.len();
            ids[random]
        };
        {
            let node_data_aux = node_data.read().unwrap();
            let flags = [node_data_aux.role.clone(), node_data_aux.state.clone()];
            let aux = GossipMessage::new(node_data_aux.node_id.clone(), node_data_aux.config_epoch.clone(), flags, node_data_aux.port.clone(), gossip_data);
            let payload = aux.serialize();

            let message = NodeMessage::new(0, payload.len() as u16, payload);

            // Envio el ping a el nodo random con la data de abcd1
            self.node_output.send_to_node(chosen, message);
            // Para contemplar fallos habría que trackear un timer con el nodo destino
        }
    }

}