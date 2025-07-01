use std::time::Duration;
use std::{
    collections::HashMap,
    io::{BufReader, Error, Write},
    net::TcpStream,
    thread,
};

use crate::{
    cluster::{sharding::hash_slot::hash_slot, types::SlotRange},
    network::{RespMessage, resp_parser::parse_resp_line},
};

use crate::command::utils::parse_flat_cluster_slots;

type HashRange = (u16, u16);
type NodeData = Vec<String>;

#[derive(Debug)]
pub enum ClusterError {
    GetKeyIsEmpty,
    GetInvalidData,
    InvalidRedisResponse,
    TcpConectionError,
    NotSubscribedToChannel,
    CannotGetClusterData,
}

/// Struct encargado de la conexion con un cluster de redis
#[derive(Debug)]
pub struct ClusterManager {
    // Place Holder de 1 solo nodo proximamente se deberian  tener mas
    pub active_node: TcpStream,
    node_address: String,
    cluster_data: HashMap<HashRange, Vec<NodeData>>,
    //TOOD: user: String,
    //TODO: password: String,
}

impl ClusterManager {
    /// Se le pasa la ip a 1 nodo del cluster,
    /// Devuelve error si no se pudo conectar.
    pub fn new(address: String, _: String, _: String) -> Result<Self, Error> {
        println!(
            "[ClusterManager::new] Connecting to node at address: {}",
            address
        );
        let node_stream = TcpStream::connect(&address)?;
        thread::sleep(Duration::from_millis(200));

        let mut cluster = Self {
            active_node: node_stream,
            node_address: address.clone(),
            //user,
            cluster_data: HashMap::new(),
            //password,
        };

        println!("[ClusterManager::new] Filling cluster data...");
        cluster.fill_cluster().unwrap_or_else(|e| {
            println!("[ClusterManager::new] Error filling cluster: {:?}", e);
        });

        for element in &cluster.cluster_data {
            println!("[ClusterManager::new] Cluster data element: {:?}", element)
        }

        Ok(cluster)
    }

    pub fn get(&mut self, key: &str) -> Result<Vec<u8>, ClusterError> {
        println!("[ClusterManager::get] Called with key: {}", key);
        match self.ensure_correct_node(key) {
            Ok(_) => println!("[ClusterManager::get] ensure_correct_node OK"),
            Err(e) => {
                println!("[ClusterManager::get] ensure_correct_node ERROR: {:?}", e);
                return Err(e);
            }
        }
        let resp = create_get(key);
        println!(
            "[ClusterManager::get] Sending GET command: {:?}",
            String::from_utf8_lossy(&resp)
        );
        self.active_node.write_all(&resp).unwrap_or_else(|e| {
            println!(
                "[ClusterManager::get] Error writing to active_node: {:?}",
                e
            );
        });
        let result = self.get_response();
        match &result {
            Ok(val) => println!(
                "[ClusterManager::get] Got value: {:?}",
                String::from_utf8_lossy(val)
            ),
            Err(e) => println!("[ClusterManager::get] get_response ERROR: {:?}", e),
        }
        result
    }

    fn ensure_correct_node(&mut self, key: &str) -> Result<(), ClusterError> {
        println!(
            "[ClusterManager::ensure_correct_node] Calculating hash slot for key: {}",
            key
        );
        let slot = hash_slot(key).unwrap();
        println!(
            "[ClusterManager::ensure_correct_node] Hash slot for key '{}': {}",
            key, slot
        );
        if let Some(master_node) = self.find_master_for_slot(slot) {
            let master_node_cloned = master_node.clone();
            let ip = &master_node_cloned[0];
            let port = &master_node_cloned[1];
            let address = format!("{}:{}", ip, port);
            println!(
                "[ClusterManager::ensure_correct_node] Master node for slot {}: {} (current: {})",
                slot, address, self.node_address
            );
            if self.node_address != address {
                println!(
                    "[ClusterManager::ensure_correct_node] Switching active node to: {}",
                    address
                );
                self.switch_active_node(&master_node_cloned)?;
            } else {
                println!("[ClusterManager::ensure_correct_node] Already on correct node.");
            }
            Ok(())
        } else {
            println!(
                "[ClusterManager::ensure_correct_node] Cannot find master for slot {}",
                slot
            );
            Err(ClusterError::CannotGetClusterData)
        }
    }

    fn get_response(&mut self) -> Result<Vec<u8>, ClusterError> {
        println!("[ClusterManager::get_response] Waiting for response...");
        let mut reader = BufReader::new(&self.active_node);
        if let Ok(message) = parse_resp_line(&mut reader) {
            println!(
                "[ClusterManager::get_response] Received message: {:?}",
                message
            );
            match message {
                RespMessage::Null(_) => {
                    println!("[ClusterManager::get_response] Null response (key is empty)");
                    Err(ClusterError::GetKeyIsEmpty)
                }
                RespMessage::BulkString(Some(data)) => {
                    println!(
                        "[ClusterManager::get_response] BulkString data: {:?}",
                        String::from_utf8_lossy(&data)
                    );
                    Ok(data)
                }
                _ => {
                    println!("[ClusterManager::get_response] Invalid data type in response");
                    Err(ClusterError::GetInvalidData)
                }
            }
        } else {
            println!("[ClusterManager::get_response] Invalid Redis response");
            Err(ClusterError::InvalidRedisResponse)
        }
    }

    pub fn set(&mut self, key: &str, value: &[u8]) -> Result<(), ClusterError> {
        println!("[ClusterManager::set] Called with key: {}", key);
        match self.ensure_correct_node(key) {
            Ok(_) => println!("[ClusterManager::set] ensure_correct_node OK"),
            Err(e) => {
                println!("[ClusterManager::set] ensure_correct_node ERROR: {:?}", e);
                return Err(e);
            }
        }
        let resp = create_set(key, value);
        println!(
            "[ClusterManager::set] Sending SET command: {:?}",
            String::from_utf8_lossy(&resp)
        );
        self.active_node.write_all(&resp).unwrap_or_else(|e| {
            println!(
                "[ClusterManager::set] Error writing to active_node: {:?}",
                e
            );
        });
        let result = self.set_response();
        match &result {
            Ok(_) => println!("[ClusterManager::set] Value set successfully"),
            Err(e) => println!("[ClusterManager::set] set_response ERROR: {:?}", e),
        }
        result
    }

    pub fn publish(&mut self, channel: &str, value: &[u8]) -> Result<(), ClusterError> {
        let resp = create_publish(channel, value);
        let _ = self.active_node.write_all(&resp);

        self.discard_response();

        Ok(())
    }

    pub fn subscribe(&mut self, channel: &str) -> Result<TcpStream, ClusterError> {
        let address = self.node_address.clone();
        let mut stream = self.create_stream(&address)?;
        thread::sleep(Duration::from_millis(200));

        let resp_message = create_subscribe(channel);
        stream.write_all(&resp_message).unwrap();

        //self.discard_response();

        Ok(stream)
    }

    fn fill_cluster(&mut self) -> Result<(), ClusterError> {
        self.active_node.write_all(&create_cluster_slot()).unwrap();

        let cluster_data: HashMap<HashRange, Vec<NodeData>> = self.cluster_slots_response()?;

        self.cluster_data = cluster_data;

        Ok(())
    }

    fn discard_response(&mut self) {
        let mut reader = BufReader::new(&self.active_node);
        let _ = parse_resp_line(&mut reader);
    }

    fn create_stream(&mut self, address: &str) -> Result<TcpStream, ClusterError> {
        match TcpStream::connect(address) {
            Ok(stream) => Ok(stream),
            Err(_) => Err(ClusterError::TcpConectionError),
        }
    }

    fn set_response(&mut self) -> Result<(), ClusterError> {
        println!("[ClusterManager::set_response] Waiting for response...");
        let mut reader = BufReader::new(&self.active_node);
        if let Ok(message) = parse_resp_line(&mut reader) {
            println!(
                "[ClusterManager::set_response] Received message: {:?}",
                message
            );
            match message {
                RespMessage::SimpleString(_) => {
                    println!("[ClusterManager::set_response] Response: OK");
                    Ok(())
                }
                _ => {
                    println!("[ClusterManager::set_response] Invalid response type");
                    Err(ClusterError::InvalidRedisResponse)
                }
            }
        } else {
            println!("[ClusterManager::set_response] Invalid Redis response");
            Err(ClusterError::InvalidRedisResponse)
        }
    }

    fn find_master_for_slot(&self, slot: u16) -> Option<&NodeData> {
        for ((start, end), nodes) in &self.cluster_data {
            if slot >= *start && slot <= *end {
                // The first node in the list is always the master node
                if let Some(master_node) = nodes.get(0) {
                    return Some(master_node);
                }
            }
        }
        None
    }
    fn switch_active_node(&mut self, node: &NodeData) -> Result<(), ClusterError> {
        let ip = &node[0];
        let port = &node[1];
        let address = format!("{}:{}", ip, port);
        println!(
            "[ClusterManager::switch_active_node] Switching to node at address: {}",
            address
        );
        match TcpStream::connect(&address) {
            Ok(stream) => {
                self.active_node = stream;
                self.node_address = address;
                self.fill_cluster()?; // Refresca la info del cluster si querés
                Ok(())
            }
            Err(e) => {
                println!(
                    "[ClusterManager::switch_active_node] Error connecting to {}: {:?}",
                    address, e
                );
                Err(ClusterError::TcpConectionError)
            }
        }
    }

    fn cluster_slots_response(
        &mut self,
    ) -> Result<HashMap<SlotRange, Vec<Vec<String>>>, ClusterError> {
        let mut reader = BufReader::new(&self.active_node);
        if let Ok(message) = parse_resp_line(&mut reader) {
            match array_to_vec(message) {
                Some(vec) => Ok(parse_flat_cluster_slots(&vec)),
                _ => Err(ClusterError::CannotGetClusterData),
            }
        } else {
            Err(ClusterError::CannotGetClusterData)
        }
    }
}
fn array_to_vec(array: RespMessage) -> Option<Vec<String>> {
    match array {
        RespMessage::Array(vec) => {
            let mut vec_string: Vec<String> = Vec::new();
            for message in vec {
                if let RespMessage::BulkString(Some(content)) = message {
                    vec_string.push(String::from_utf8_lossy(&content).to_string());
                }
            }
            Some(vec_string)
        }
        _ => None,
    }
}

fn create_subscribe(channel: &str) -> Vec<u8> {
    let mut resp: Vec<u8> = Vec::new();

    resp.extend_from_slice(b"*2\r\n");
    resp.extend_from_slice(b"$9\r\nSUBSCRIBE\r\n");
    resp.extend_from_slice(format!("${}\r\n", channel.len()).as_bytes());
    resp.extend_from_slice(channel.as_bytes());
    resp.extend_from_slice(b"\r\n");

    resp
}

fn create_publish(channel: &str, argument: &[u8]) -> Vec<u8> {
    let mut resp = Vec::new();

    resp.extend_from_slice(b"*3\r\n");
    resp.extend_from_slice(b"$7\r\nPUBLISH\r\n");
    resp.extend_from_slice(format!("${}\r\n", channel.len()).as_bytes());
    resp.extend_from_slice(channel.as_bytes());
    resp.extend_from_slice(b"\r\n");
    resp.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
    resp.extend_from_slice(&argument);
    resp.extend_from_slice(b"\r\n");

    resp
}

fn create_set(key: &str, argument: &[u8]) -> Vec<u8> {
    let mut resp: Vec<u8> = Vec::new();

    resp.extend_from_slice(b"*3\r\n");
    resp.extend_from_slice(b"$3\r\nSET\r\n");
    resp.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
    resp.extend_from_slice(key.as_bytes());
    resp.extend_from_slice(b"\r\n");
    resp.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
    resp.extend_from_slice(&argument);
    resp.extend_from_slice(b"\r\n");

    println!("{:?}", String::from_utf8_lossy(&resp));

    resp
}

fn create_get(key: &str) -> Vec<u8> {
    let mut resp: Vec<u8> = Vec::new();

    resp.extend_from_slice(b"*2\r\n");
    resp.extend_from_slice(b"$3\r\nGET\r\n");
    resp.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
    resp.extend_from_slice(key.as_bytes());
    resp.extend_from_slice(b"\r\n");

    resp
}

fn create_cluster_slot() -> Vec<u8> {
    let mut resp: Vec<u8> = Vec::new();

    resp.extend_from_slice(b"*2\r\n");
    resp.extend_from_slice(b"$7\r\nCLUSTER\r\n");
    resp.extend_from_slice(b"$5\r\nSLOTS\r\n");

    resp
}
