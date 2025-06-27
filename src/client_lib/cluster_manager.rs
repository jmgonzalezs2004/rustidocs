use std::{io::Error, net::TcpStream};

pub enum ClusterError{

}


/// Struct encargado de la conexion con un cluster de redis
pub struct ClusterManager{
    // Place Holder de 1 solo nodo proximamente se deberian  tener mas
    active_node: TcpStream,
}

impl ClusterManager{

    /// Se le pasa la ip a 1 nodo del cluster,
    /// Devuelve error si no se pudo conectar.
    pub fn new(address: String) -> Result<Self,Error>{
        let node_stream = TcpStream::connect(address)?;

        Ok(Self{
            active_node: node_stream,
        })
    }

    pub fn get() -> Result<(),ClusterError>{
        Ok(())
    }

     pub fn set() -> Result<(),ClusterError>{
        Ok(())
    }

    pub fn publish(channel: String) -> Result<(),ClusterError>{
        Ok(())
    }

    pub fn subscribe(channel: String) -> Result<(),ClusterError>{
        Ok(())
    }

    pub fn unsubscribe(channel: String) -> Result<(),ClusterError>{
        Ok(())
    }
}