use crate::cluster::comms::gossip_message::GossipEntry;
use crate::cluster::comms::gossip_sender::set_gossip_data;
use crate::cluster::state::node_data::NodeData;
use crate::cluster::types::{Epoch, FAIL_TYPE, KnownNode, NodeId, NodeMessage};
use std::collections::HashMap;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;
use crate::cluster::comms::gossip_receiver::process_gossip_entries;

pub fn start_pfail_procedure(
    pfail_id: NodeId,
    sender_data: Arc<RwLock<NodeData>>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    broadcast_sender: Sender<Vec<u8>>,
) {
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(10000 * 2)); // TODO: NUMEROS MAGICOS!!!!!
        let known_nodes_aux = known_nodes.read().unwrap();
        let mut masters = 0;
        let mut recognizes_pfail = 1; // Me cuento a mi mismo

        for node in known_nodes_aux.iter() {
            if node.1.is_master() {
                masters += 1;
                if node.1.recognized_as_pfail(&pfail_id) {
                    // HashSet para buscar mas rápio
                    recognizes_pfail += 1;
                }
            }
        }

        drop(known_nodes_aux);
        if recognizes_pfail > masters / 2 {

            start_fail_procedure(pfail_id, sender_data, known_nodes, broadcast_sender);
        }
    });
}

fn start_fail_procedure(
    pfail_id: NodeId,
    sender_data: Arc<RwLock<NodeData>>,
    known_nodes_lock: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    broadcast_sender: Sender<Vec<u8>>,
) {
    println!("Se seteo uno como fail {}", pfail_id);
    let mut known_nodes = known_nodes_lock.write().unwrap();
    let failing_node = known_nodes.get_mut(&pfail_id).unwrap();
    failing_node.set_fail();
    drop(known_nodes);

    let fail_message = FailMessage::new(pfail_id, &sender_data, &known_nodes_lock);
    let bytes = fail_message.serialize();
    let aux = sender_data.read().unwrap();
    let broadcast_message = NodeMessage::new(aux.get_port(), FAIL_TYPE, bytes.len() as u16, bytes);
    
    drop(aux);
    if let Err(_) = broadcast_sender.send(broadcast_message.serialize()) {
        println!("Error al enviar el mensaje broadcast por el pipe");
    }
}


pub fn process_node_fail_msg(
    data: Vec<u8>,
    node_data: Arc<RwLock<NodeData>>,
    known_nodes_lock: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let fail_msg = FailMessage::from_bytes(&data)?;
    let failing_id = fail_msg.get_failing_id();

    let mut known_nodes = known_nodes_lock.write().unwrap();
    println!("#### KNOWN {:?} NODO {} BUSCA DECLARAR FAIL A {}", known_nodes, fail_msg.get_sender_id(), failing_id);
    let failing_node = known_nodes.get_mut(&failing_id).unwrap(); // TODO: Esta linea tiro un PANIC! -> De alguna manera me busco a mi mismo
    failing_node.set_fail();
    drop(known_nodes);

    process_gossip_entries(
        &known_nodes_lock,
        &node_data,
        fail_msg.get_gossip_entries(),
        fail_msg.get_sender_id(),
    );
    // TODO: Triggerear las demás acciones que le sigan al nodo declarado como FAIl!
    Ok(())
}

pub struct FailMessage {
    sender_id: NodeId,
    sender_ip: String,
    sender_port: u16,
    sender_config_epoch: Epoch,
    failing_id: NodeId,
    gossip_entries: Vec<GossipEntry>,
}

impl FailMessage {
    pub fn new(
        failing_id: NodeId,
        sender_data: &Arc<RwLock<NodeData>>,
        known_nodes_lock: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    ) -> Self {
        let node_data = sender_data.read().unwrap();
        let sender_id = node_data.get_id();
        let sender_addr = node_data.get_addr();
        let sender_ip = sender_addr.ip().to_string();
        let sender_port = sender_addr.port();
        let sender_config_epoch = node_data.get_cepoch();
        drop(node_data);

        let (gossip_entries, _) = set_gossip_data(&sender_data, known_nodes_lock, 3).unwrap();
        FailMessage {
            sender_id,
            sender_ip,
            sender_port,
            sender_config_epoch,
            failing_id,
            gossip_entries,
        }
    }

    pub fn get_sender_id(&self) -> NodeId {
        self.sender_id.clone()
    }

    pub fn get_failing_id(&self) -> NodeId {
        self.failing_id.clone()
    }

    pub fn get_gossip_entries(&self) -> Vec<GossipEntry> {
        self.gossip_entries.clone()
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut buffer = vec![];

        let sender_id_bytes = self.sender_id.as_bytes();
        let sender_id_len = sender_id_bytes.len() as u16;
        buffer.extend_from_slice(&sender_id_len.to_be_bytes());
        buffer.extend_from_slice(sender_id_bytes);

        let sender_ip_bytes = self.sender_ip.as_bytes();
        let sender_ip_len = sender_ip_bytes.len() as u16;
        buffer.extend_from_slice(&sender_ip_len.to_be_bytes());
        buffer.extend_from_slice(sender_ip_bytes);

        buffer.extend_from_slice(&self.sender_port.to_be_bytes());

        buffer.extend_from_slice(&self.sender_config_epoch.to_be_bytes());

        let pfail_id_bytes = self.failing_id.as_bytes();
        let pfail_id_len = pfail_id_bytes.len() as u16;
        buffer.extend_from_slice(&pfail_id_len.to_be_bytes());
        buffer.extend_from_slice(pfail_id_bytes);

        // TODO: Modularizar con el de gossip message
        let entries_len = self.gossip_entries.len() as u16;
        buffer.extend_from_slice(&entries_len.to_be_bytes());
        for entry in &self.gossip_entries {
            buffer.extend(entry.serialize());
        }

        buffer
    }

    pub fn from_bytes(mut data: &[u8]) -> Result<Self, String> {
        use std::io::Read;

        // TODO: Rehusar con el resto!
        fn read_u16(data: &mut &[u8]) -> Result<u16, String> {
            let mut buf = [0u8; 2];
            data.read_exact(&mut buf)
                .map_err(|_| "Unable to read u16")?;
            Ok(u16::from_be_bytes(buf))
        }

        // Read sender_id
        let sender_id_len = read_u16(&mut data)? as usize;
        let mut sender_id_bytes = vec![0u8; sender_id_len];
        data.read_exact(&mut sender_id_bytes)
            .map_err(|_| "sender_id buf")?;
        let sender_id = String::from_utf8(sender_id_bytes).map_err(|_| "sender_id")?;

        // Read sender_ip
        let sender_ip_len = read_u16(&mut data)? as usize;
        let mut sender_ip_bytes = vec![0u8; sender_ip_len];
        data.read_exact(&mut sender_ip_bytes)
            .map_err(|_| "sender_ip buf")?;
        let sender_ip = String::from_utf8(sender_ip_bytes).map_err(|_| "sender_ip")?;

        // Read sender_port
        let mut port_buf = [0u8; 2];
        data.read_exact(&mut port_buf)
            .map_err(|_| "sender_port buf")?;
        let sender_port = u16::from_be_bytes(port_buf);

        // Read sender_config_epoch
        let mut config_epoch_buf = [0u8; 8];
        data.read_exact(&mut config_epoch_buf)
            .map_err(|_| "sender_config_epoch buf")?;
        let sender_config_epoch = u64::from_be_bytes(config_epoch_buf);

        // Read failing_id
        let pfail_id_len = read_u16(&mut data)? as usize;
        let mut pfail_id_bytes = vec![0u8; pfail_id_len];
        data.read_exact(&mut pfail_id_bytes)
            .map_err(|_| "fail_id buf")?;
        let failing_id = String::from_utf8(pfail_id_bytes).map_err(|_| "fail_id")?;
        // Read gossip_entries
        let entries_len = read_u16(&mut data)? as usize;
        let mut gossip_entries = Vec::with_capacity(entries_len);
        for _ in 0..entries_len {
            if let Ok(entry) = GossipEntry::from_bytes(&mut data) {
                gossip_entries.push(entry);
            }
        }

        Ok(FailMessage {
            sender_id,
            sender_ip,
            sender_port,
            sender_config_epoch,
            failing_id,
            gossip_entries,
        })
    }
}
