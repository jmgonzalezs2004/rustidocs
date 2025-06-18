use crate::cluster::types::{NodeId, GOSSIP_TYPE};
use crate::cluster::types::NodeMessage;
use std::collections::HashMap;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;
use crate::cluster::time_tracker::TimeTracker;

/// Recibe un paquete de datos y a que nodo enviarselo
/// a diferencia de ClientOutput que cada instancia contenia la salida de un solo cliente.
/// node output contiene el socket de todos los nodos del cluster.
pub struct NodeOutput {
    node_sockets: Arc<RwLock<HashMap<NodeId, TcpStream>>>,
    tracker: Arc<RwLock<TimeTracker>>,
}

impl NodeOutput {
    pub fn new(node_receiver: Receiver<(NodeId, SocketAddr)>, data_receiver: Receiver<(NodeId, Vec<u8>)>, tracker: Arc<RwLock<TimeTracker>>) -> Self {
        let mut res = NodeOutput {
            node_sockets: Arc::new(RwLock::new(HashMap::new())),
            tracker,
        };
        res.run(node_receiver);
        res.departure_handler(data_receiver);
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
    
    pub fn departure_handler(&mut self, data_receiver: Receiver<(NodeId, Vec<u8>)>) {
        let aux = self.node_sockets.clone();
        thread::spawn(move || {
            loop {
                match data_receiver.try_recv() {
                    Ok(data) => {
                        // TODO: Shutwdown msg o Drop!
                        let mut connected_nodes = aux.write().unwrap();
                        if let Some(stream) = connected_nodes.get_mut(&data.0) {
                            match stream.write_all(&data.1) {
                                Ok(_) => {},
                                Err(_) => {
                                    println!("ERROR AL MANDAR DATOS DESDE SENDER!!!");
                                }
                            }
                        }
                    }
                    Err(_) => {
                        thread::sleep(Duration::from_millis(200));
                    }
                }
            }
        });
    }

    /// Agrega un socket para un nodo específico.
    fn add_node_socket(
        map: Arc<RwLock<HashMap<NodeId, TcpStream>>>,
        node_id: NodeId,
        node_addr: SocketAddr,
    ) {
        let max_retries = 5;
        let mut attempt = 0;

        while attempt < max_retries {
            match TcpStream::connect(node_addr) {
                Ok(stream) => {
                    let mut sockets = map.write().unwrap();
                    println!("Nueva conexión con {:?} en {:?}", node_id, node_addr);
                    sockets.insert(node_id, stream);
                    return; // Éxito, salimos
                }
                Err(e) => {
                    println!(
                        "Intento {} de {}: error al conectar con {}: {}",
                        attempt + 1,
                        max_retries,
                        node_addr,
                        e,
                    );
                    attempt += 1;
                    thread::sleep(Duration::from_millis(500));
                }
            }
        }

        println!(
            "No se pudo establecer conexión con nodo {} en {}",
            node_id, node_addr
        );
    }

    pub fn send_to_node(&mut self, node_id: NodeId, msg: NodeMessage, ping_id: Option<u64>) {
        // TODO redirigir al hilo sender!!! porque esto es lo mismo que el otro
        let map = self.node_sockets.read().unwrap();
        if let Some(mut stream) = map.get(&node_id) {
            match stream.write_all(&*msg.serialize()) {
                Ok(_) => {
                    if let Some(id) = ping_id {
                        let mut tracker = self.tracker.write().unwrap();
                        tracker.add_entry(node_id, id);
                    }
                    
                }
                Err(e) => {
                    println!("Error al enviar stream desde output: {}", e);
                }
            }
        }
    }
}
