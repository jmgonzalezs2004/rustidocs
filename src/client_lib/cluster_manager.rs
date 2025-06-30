use std::{collections::HashMap, io::{BufReader, Error, Write}, net::TcpStream};


use crate::network::{resp_parser::{parse_resp_line, RespParserError}, RespMessage};

#[derive(Debug)]
pub enum ClusterError{
    GetKeyIsEmpty,
    GetInvalidData,
    InvalidRedisResponse,
    TcpConectionError,
    NotSubscribedToChannel,
}


/// Struct encargado de la conexion con un cluster de redis
#[derive(Debug)]
pub struct ClusterManager{
    // Place Holder de 1 solo nodo proximamente se deberian  tener mas
    pub active_node: TcpStream,
    node_address: String,
    subscribe_channels: HashMap<String,TcpStream>,
    user: String,
    password: String,
}

impl ClusterManager{

    /// Se le pasa la ip a 1 nodo del cluster,
    /// Devuelve error si no se pudo conectar.
    pub fn new(address: String,user: String, password: String) -> Result<Self,Error>{
        let node_stream = TcpStream::connect(&address)?;

        Ok(Self{
            active_node: node_stream,
            node_address: address,
            subscribe_channels: HashMap::new(),
            user,
            password,
        })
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

    pub fn read_channel(&mut self,channel:&str) -> Result<Vec<u8>,ClusterError>{
        Ok(Vec::new())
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

        self.discard_response();

        Ok(stream)
    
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