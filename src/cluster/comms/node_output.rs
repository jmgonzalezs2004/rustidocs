use crate::cluster::time_tracker::TimeTracker;
use crate::cluster::types::NodeId;
use crate::cluster::types::NodeMessage;
use std::collections::HashMap;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;

/// Recibe un paquete de datos y a que nodo enviarselo
/// a diferencia de ClientOutput que cada instancia contenia la salida de un solo cliente.
/// node output contiene el socket de todos los nodos del cluster.
pub struct NodeOutput {
    node_sockets: Arc<RwLock<HashMap<NodeId, TcpStream>>>,
    tracker: Arc<RwLock<TimeTracker>>,
}

impl NodeOutput {
    pub fn new(
        node_receiver: Receiver<(NodeId, SocketAddr, Option<Vec<u8>>)>,
        tracker: Arc<RwLock<TimeTracker>>,
    ) -> Self {
        let mut res = NodeOutput {
            node_sockets: Arc::new(RwLock::new(HashMap::new())),
            tracker,
        };
        res.run(node_receiver);
        res
    }

    pub fn run(&mut self, node_receiver: Receiver<(NodeId, SocketAddr, Option<Vec<u8>>)>) {
        let aux = self.node_sockets.clone();
        thread::spawn(move || {
            loop {
                match node_receiver.try_recv() {
                    Ok(data) => {
                        // TODO: Shutwdown msg o Drop!
                        NodeOutput::add_node_socket(aux.clone(), data.0.clone(), data.1); // Si ya existe el id no lo agrega
                        if let Some(payload) = data.2 {
                            let mut connected_nodes = aux.write().unwrap();
                            if let Some(stream) = connected_nodes.get_mut(&data.0) {
                                if let Err(_) = stream.write_all(&payload) {
                                    println!("ERROR AL MANDAR DATOS DESDE SENDER!!!");
                                }
                            } else {
                                println!("#### NO HAY UNA CONEXION #############");
                            }
                        }
                        
                    }
                    Err(_) => {
                        thread::sleep(Duration::from_secs(2));
                    }
                }
            }
        });
    }

    pub fn set_broadcast_channel(&self) -> Sender<Vec<u8>> {
        let (sender, receiver) = channel::<Vec<u8>>();
        let node_sockets = self.node_sockets.clone();
        thread::spawn(move || {
            while let Ok(data) = receiver.recv() {
                let mut sockets = node_sockets.write().unwrap();
                for stream in sockets.values_mut() {
                    if let Err(e) = stream.write_all(&data) {
                        eprintln!("Error sending broadcast: {:?}", e);
                    }
                }
            }
        });
        sender
    }

    /// Agrega un socket para un nodo específico.
    fn add_node_socket(
        map: Arc<RwLock<HashMap<NodeId, TcpStream>>>,
        node_id: NodeId,
        node_addr: SocketAddr,
    ) {
        if map.read().unwrap().contains_key(&node_id) {
            return
        }
        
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

    pub fn open_connection_with(&mut self, node_id: NodeId, node_addr: SocketAddr) {
        NodeOutput::add_node_socket(self.node_sockets.clone(), node_id, node_addr);
    }

    pub fn send_to_node(&mut self, node_id: &NodeId, msg: NodeMessage, ping_id: Option<String>) {
        // TODO redirigir al hilo sender!!! porque esto es lo mismo que el otro
        let map = self.node_sockets.read().unwrap();

        if let Some(mut stream) = map.get(node_id) {
            match stream.write_all(&*msg.serialize()) {
                Ok(_) => {
                    if let Some(id) = ping_id {
                        let mut tracker = self.tracker.write().unwrap();
                        tracker.add_entry(node_id.clone(), id);
                    }
                }
                Err(e) => {
                    println!("Error al enviar stream desde output: {}", e);
                }
            }
        } else {
            println!("No hay conexión con el nodo: {}", node_id);
        }
    }
}
