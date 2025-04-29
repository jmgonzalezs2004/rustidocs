use crate::network::nodo::Nodo;
use crate::network::connector::Connector;
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, Mutex};
use std::thread::{self, spawn,JoinHandle };

struct Handler{
    node: Arc<Mutex<Nodo>>,
    connections: Vec<JoinHandle<()>>,
    address: SocketAddr,
}

impl Handler {
    pub fn new(node: Arc<Mutex<Nodo>>, address: SocketAddr) -> Self {
        Self {
            node,
            connections: Vec::new(),
            address,
        } 
    }

    pub fn init(&mut self){
        self.recieve_conection();
    }

    fn recieve_conection(&mut self){
        let listener = TcpListener::bind(self.address).unwrap();
        loop{
            let (client_stream, _socket_addr) = listener.accept().unwrap();
            let node_shared = Arc::clone(&self.node);
            let connector  = thread::spawn(move || {
            let connector = Connector::new(node_shared, client_stream);});
            self.connections.push(connector);
        }
    }

    }