use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;
use crate::cluster::node_output::NodeOutput;
use crate::cluster::node_data::NodeData;
use crate::cluster::types::{GossipEntry, GossipMessage, KnownNode, NodeId, NodeMessage};

pub struct GossipSender {
    node_output: NodeOutput,
}

impl GossipSender {

    pub fn new(node_output: NodeOutput) -> Self {
        println!("Gossip sender");
        GossipSender {
            node_output,
        }
    }
    
    pub fn ping(&mut self, node_data: Arc<RwLock<NodeData>>, known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>, k: u64) {
        loop {
            self._ping(node_data.clone(), known_nodes.clone(), k);
            println!("Ping, espero 5");
            thread::sleep(Duration::from_secs(5));
        }
    }

    fn _ping(&mut self, node_data: Arc<RwLock<NodeData>>, known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>, k: u64) {
        println!("Entreee");

        let known_nodes_aux = known_nodes.read().unwrap();
        println!("{:?}", known_nodes_aux);
        if known_nodes_aux.len() == 0 {
            return;
        }


        let mut gossip_data = vec![];
        //loop from 0 to k
        let ids: Vec<_> = known_nodes_aux.keys().collect();

        let mut i = 0;
        for _ in 0..k {
            if i == k {
                break;
            }
            let chosen = {
                let random = rand::random::<usize>() % ids.len();
                ids[random]
            };
            let selected_node = known_nodes_aux.get(chosen).unwrap();
            i += 1;

            gossip_data.push(GossipEntry::new(selected_node.node_id.clone(), selected_node.node_ip.clone(), selected_node.node_port.clone()));
        }
        let dst = {
            let random = rand::random::<usize>() % ids.len();
            ids[random]
        };
        {
            // REMITENTE
            let node_data_aux = node_data.read().unwrap();
            let flags = [node_data_aux.role.clone(), node_data_aux.state.clone()];
            let aux = GossipMessage::new(node_data_aux.node_id.clone(), node_data_aux.config_epoch.clone(), flags, node_data_aux.port.clone(), gossip_data);
            let payload = aux.serialize();

            let message = NodeMessage::new(0, payload.len() as u16, payload);

            // Envio el ping a el nodo random con la data de abcd1
            println!("dst, gossip {:?}", dst);
            self.node_output.send_to_node(dst, message);
            // Para contemplar fallos habría que trackear un timer con el nodo destino
        }
    }

}