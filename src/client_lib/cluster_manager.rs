use std::{collections::HashMap, io::{BufReader, Error, Write}, net::TcpStream};


use eframe::egui::{accesskit::Node, Key};

use crate::{cluster::{sharding::hash_slot::hash_slot, types::SlotRange}, network::{resp_parser::{parse_resp_line, RespParserError}, RespMessage}};

use crate::command::utils::parse_flat_cluster_slots;


type HashRange = (u16,u16);
type NodeData = Vec<String>;


#[derive(Debug)]
pub enum ClusterError{
    GetKeyIsEmpty,
    GetInvalidData,
    InvalidRedisResponse,
    TcpConectionError,
    NotSubscribedToChannel,
    CannotGetClusterData,
}


/// Struct encargado de la conexion con un cluster de redis
#[derive(Debug)]
pub struct ClusterManager{
    // Place Holder de 1 solo nodo proximamente se deberian  tener mas
    pub active_node: TcpStream,
    node_address: String,
    cluster_data: HashMap<HashRange,Vec<NodeData>>,
    user: String,
    password: String,
}

impl ClusterManager{

    /// Se le pasa la ip a 1 nodo del cluster,
    /// Devuelve error si no se pudo conectar.
    pub fn new(address: String,user: String, password: String) -> Result<Self,Error>{
        let node_stream = TcpStream::connect(&address)?;

        let mut cluster = Self{
            active_node: node_stream,
            node_address: address,
            user,
            cluster_data: HashMap::new(),
            password,
        };

        cluster.fill_cluster();


        for element in &cluster.cluster_data{
            println!("{:?}",element)
        }

        Ok(cluster)
    }

    pub fn get(&mut self,key: &str) -> Result<Vec<u8>,ClusterError>{
        let resp = create_get(key);

        self.active_node.write_all(&resp);

        self.get_response()
    }

    pub fn set(&mut self, key:&str, value: &[u8]) -> Result<(),ClusterError>{
        let resp = create_set(key,value);
        self.active_node.write_all(&resp);

        self.set_response()
    }


    pub fn publish(&mut self, channel:&str, value: &[u8]) -> Result<(),ClusterError>{
        let resp = create_publish(channel, value);
        self.active_node.write_all(&resp);

        self.discard_response();


        Ok(())

    }

    pub fn subscribe(&mut self, channel: &str) -> Result<TcpStream,ClusterError>{
        let address = self.node_address.clone();
        let mut stream = self.create_stream(&address)?;

        let resp_message = create_subscribe(channel);
        stream.write_all(&resp_message).unwrap();

        //self.discard_response();

        Ok(stream)
    
    }

    fn fill_cluster(&mut self) -> Result<(),ClusterError> {
        self.active_node.write_all(&create_cluster_slot()).unwrap();

        let cluster_data: HashMap<HashRange,Vec<NodeData>> = self.cluster_slots_response()?;

        self.cluster_data = cluster_data;

        Ok(())
    }

    fn discard_response(&mut self){
        let mut reader = BufReader::new(&self.active_node);
        parse_resp_line(&mut reader);
    }
 
    fn create_stream(&mut self, address:&str) -> Result<TcpStream,ClusterError>{
        match  TcpStream::connect(address){ 
            Ok(stream) => Ok(stream),
            Err(_) => Err(ClusterError::TcpConectionError),
        }
    }

    fn get_response(&mut self)  -> Result<Vec<u8>,ClusterError>{
            let mut reader = BufReader::new(&self.active_node);
            if let Ok(message) = parse_resp_line(&mut reader) {
                match message{
                    RespMessage::Null(_) => Err(ClusterError::GetKeyIsEmpty),
                    RespMessage::BulkString(Some(data)) => Ok(data),
                    _ => Err(ClusterError::GetInvalidData),
                }
            }
            else{
                Err(ClusterError::InvalidRedisResponse)
            }
    }

    fn set_response(&mut self) -> Result<(),ClusterError> {
        self.discard_response();
        Ok(())
    }

    fn find_master_for_slot(&self, slot: u16) -> Option<&NodeData> {
    for ((start, end), nodes) in &self.cluster_data {
        if slot >= *start && slot <= *end {
            for node in nodes {
                if node.len() > 3 && node[3] == "master" {
                    return Some(node);
                }
            }
        }
    }
    None
    }

    fn switch_active_node(&mut self, node: &NodeData) -> Result<(), ClusterError> {
        let ip = &node[0];
        let port = &node[1];
        let address = format!("{}:{}", ip, port);
        match TcpStream::connect(&address) {
            Ok(stream) => {
                self.active_node = stream;
                self.node_address = address;
                self.fill_cluster()?; // Refresca la info del cluster si querés
                Ok(())
            }
            Err(_) => Err(ClusterError::TcpConectionError),
        }
    }

    fn ensure_correct_node(&mut self, key: &str) -> Result<(), ClusterError> {
    let slot = hash_slot(key).unwrap();
    if let Some(master_node) = self.find_master_for_slot(slot) {
        // Clone the node data to avoid holding an immutable borrow of self
        let master_node_cloned = master_node.clone();
        let ip = &master_node_cloned[0];
        let port = &master_node_cloned[1];
        let address = format!("{}:{}", ip, port);
        if self.node_address != address {
            self.switch_active_node(&master_node_cloned)?;
        }
        Ok(())
    } else {
        Err(ClusterError::CannotGetClusterData)
    }
}

    fn cluster_slots_response(&mut self) -> Result<HashMap<SlotRange, Vec<Vec<String>>>,ClusterError>{
        let mut reader = BufReader::new(&self.active_node);
            if let Ok(message) = parse_resp_line(&mut reader) {
                match array_to_vec(message){
                        Some(vec) =>{
                        Ok(parse_flat_cluster_slots(&vec))
                    },
                    _ => Err(ClusterError::CannotGetClusterData),
                }
            }
            else{
                Err(ClusterError::CannotGetClusterData)
            }
    }

}
    fn array_to_vec(array: RespMessage) -> Option<Vec<String>>{
        match array{
            RespMessage::Array(vec) =>{
                let mut vec_string:Vec<String> = Vec::new();
                for message in vec{
                    if let RespMessage::BulkString(Some(content)) = message{
                        vec_string.push(String::from_utf8_lossy(&content).to_string());
                    }
                }
                Some(vec_string)
            }
            _ => None,
        }
    }

    fn create_subscribe(channel:&str) -> Vec<u8>{
        let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"*2\r\n");
        resp.extend_from_slice(b"$9\r\nSUBSCRIBE\r\n");
        resp.extend_from_slice(format!("${}\r\n", channel.len()).as_bytes());
        resp.extend_from_slice(channel.as_bytes());
        resp.extend_from_slice(b"\r\n");
    
        resp

    }
    
    fn create_publish(channel:&str, argument: &[u8]) -> Vec<u8>{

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

  fn create_set(key:&str,argument: &[u8]) -> Vec<u8>{
        let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"*3\r\n");
        resp.extend_from_slice(b"$3\r\nSET\r\n");
        resp.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
        resp.extend_from_slice(key.as_bytes());
        resp.extend_from_slice(b"\r\n");
        resp.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        resp.extend_from_slice(&argument);
        resp.extend_from_slice(b"\r\n");

        println!("{:?}",String::from_utf8_lossy(&resp));
    
        resp
    }

    fn create_get(key: &str) -> Vec<u8>{
        let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"*2\r\n");
        resp.extend_from_slice(b"$3\r\nGET\r\n");
        resp.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
        resp.extend_from_slice(key.as_bytes());
        resp.extend_from_slice(b"\r\n");

        resp
    }

    fn create_cluster_slot() -> Vec<u8>{
        let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"*2\r\n");
        resp.extend_from_slice(b"$7\r\nCLUSTER\r\n");
        resp.extend_from_slice(b"$5\r\nSLOTS\r\n");
    
        resp

    }