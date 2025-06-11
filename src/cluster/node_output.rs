use std::collections::HashMap;
use crate::cluster::node_data::NodeData;
use crate::config::node_settings::NodeSettings;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, RwLock};
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::Duration;
use super::types::NodeId;
use super::types::NodeMessage;


/// Recibe un paquete de datos y a que nodo enviarselo
/// a diferencia de ClientOutput que cada instancia contenia la salida de un solo cliente.
/// node output contiene el socket de todos los nodos del cluster.
pub struct NodeOutput {
    node_sockets: Arc<RwLock<HashMap<NodeId, TcpStream>>>,
}

impl NodeOutput {
    pub fn new(node_receiver: Receiver<(NodeId, SocketAddr)>) -> Self {


        let mut res = NodeOutput {
            node_sockets: Arc::new(RwLock::new(HashMap::new())),
        };
        res.run(node_receiver);
        res
    }

    pub fn run(&mut self, node_receiver: Receiver<(NodeId, SocketAddr)>) {
        let aux = self.node_sockets.clone();
        thread::spawn(move || {
            loop {
                match node_receiver.try_recv() {
                    Ok(data) => {
                        // TODO: Shutwdown msg o Drop!
                        NodeOutput::add_node_socket(aux.clone(), data.0, data.1);
                    }
                    Err(_) => {
                        thread::sleep(Duration::from_secs(2));
                    }
                }
            }
        });
    }


use std::net::SocketAddr;
use std::sync::Arc;

    /// Agrega un socket para un nodo específico.
    fn add_node_socket(map: Arc<RwLock<HashMap<NodeId, TcpStream>>>, node_id: NodeId, node_addr: SocketAddr) {
        // TODO: Usar cuando llega al input nodeentries nuevas!!!"
        match TcpStream::connect(node_addr) {
            Ok(stream) => {
                let mut sockets = map.write().unwrap();
                println!("Neuva conexion con {:?} en {:?}", node_id, node_addr);
                sockets.insert(node_id, stream);
            },
            Err(e) => {
                println!("Error al guardar stream: {}", e);
            }
        }
    }

// TODO: Función para enviar datos a un único nodo
// Idealmente mando todo a un nodo a un nodo que conozco
//pub fn send_data(settings: Arc<NodeSettings>, node_data: Arc<NodeData>, data: &[u8]) {
pub fn send_data(settings: &Arc<NodeSettings>, node_addr: String, data: &[u8]) {
    //let addr = node_data.get_addr();
    let addr: SocketAddr = node_addr.parse().unwrap();
    if let Ok(mut stream) = std::net::TcpStream::connect(addr) {
        let _ = stream.write_all(data);
        println!("Data sent to {:?}", addr);
        //largo del data en bytes
        println!("Data length: {}", data.len());
    } else {
        // TODO: implementar algo más para la lógica del nodo desconectado
        println!("Un nodo está desconectado!");
    }
}