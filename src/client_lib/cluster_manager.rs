use std::{io::Error, net::TcpStream};

use crate::{network::RespMessage};

pub enum ClusterError{

}


/// Struct encargado de la conexion con un cluster de redis
pub struct ClusterManager{
    // Place Holder de 1 solo nodo proximamente se deberian  tener mas
    active_node: TcpStream,
    node_address: String,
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
            user,
            password,
        })
    }


    pub fn get(&mut self,key: &str) -> Result<RespMessage,ClusterError>{
        Ok(RespMessage::Null(None))
    }

    pub fn set(&mut self, key:&str, value: &[u8]) -> Result<RespMessage,ClusterError>{
        Ok(RespMessage::Null(None))
    }

    pub fn publish(&mut self, channel: String, value: &[u8]) -> Result<(),ClusterError>{
        Ok(())
    }
  
    
  /* 
   pub fn subscribe(&mut self, channel: String) -> Result<(),ClusterError>{
        Ok(())
    }


    pub fn unsubscribe(&mut self, channel: String) -> Result<(),ClusterError>{
        Ok(())
    }*/
}