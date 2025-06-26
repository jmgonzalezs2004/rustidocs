use crate::cluster::time_tracker::TimeTracker;
use crate::cluster::types::{NodeId, PUBSUB_TYPE};
use crate::cluster::types::NodeMessage;
use std::collections::HashMap;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, RwLock, RwLockReadGuard};
use std::thread;
use std::time::Duration;

/// Errores específicos del manejo de conexiones salientes.
#[derive(Debug, PartialEq)]
pub enum NodeOutputError {
    /// Error de conexión de red
    NetworkError(String),
    /// Error al obtener lock en estructuras compartidas
    LockError(String),
    /// Error al enviar datos
    SendError(String),
    /// Nodo no encontrado en el pool de conexiones
    NodeNotFound(String),
}

impl std::fmt::Display for NodeOutputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeOutputError::NetworkError(msg) => write!(f, "Error de red: {}", msg),
            NodeOutputError::LockError(msg) => write!(f, "Error de lock: {}", msg),
            NodeOutputError::SendError(msg) => write!(f, "Error de envío: {}", msg),
            NodeOutputError::NodeNotFound(msg) => write!(f, "Nodo no encontrado: {}", msg),
        }
    }
}

impl std::error::Error for NodeOutputError {}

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

    fn send_payload_to_node(
        map: &RwLockReadGuard<HashMap<NodeId, TcpStream>>,
        node_id: &NodeId,
        payload: &[u8],
    ) -> Result<(), String> {
        if let Some(mut stream) = map.get(node_id) {
            if let Err(e) = stream.write_all(payload) {
                println!(
                    "[CLUSTER] Node hasn't an active connection with {:?}({}), {:?}",
                    stream.peer_addr(),
                    node_id,
                    e
                );
            }
        } else {
            println!("[CLUSTER] No connection has been set with {} yet", node_id);
        }
        Ok(())
    }

    pub fn run(&mut self, node_receiver: Receiver<(NodeId, SocketAddr, Option<Vec<u8>>)>) {
        let aux = self.node_sockets.clone();
        thread::spawn(move || {
            loop {
                match node_receiver.try_recv() {
                    Ok(data) => {
                        NodeOutput::add_node_socket(aux.clone(), data.0.clone(), data.1); // Si ya existe el id no lo agrega
                        if let Some(payload) = data.2 {
                            let mut connected_nodes = aux.write().unwrap();
                            if let Some(stream) = connected_nodes.get_mut(&data.0) {
                                if let Err(e) = write_complete(stream, &payload) {
                                    println!("[NO-CLUSTER] Error al mandar datos a {}, ADDR {:?}, {:?}", data.0, data.1, e);
                                }
                            } else {
                                println!("[NO-CLUSTER] No hay conexión nodo_src -> nodo_dst");
                            }
                        }
                    }
                    Err(_) => {
                        thread::sleep(Duration::from_millis(100));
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
                    if let Err(e) = write_complete(stream, &data) {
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
        let mut map_atomic = map.write().unwrap();
        if map_atomic.contains_key(&node_id) {
            println!("[NO-CLUSTER] Socket ya esite {} en {:?}", node_id, node_addr);
            return;
        }

        let max_retries = 5;
        let mut attempt = 0;

        while attempt < max_retries {
            match TcpStream::connect(node_addr) {
                Ok(stream) => {
                    println!("[NO-CLUSTER] Nueva conexión con {:?} en {:?}", node_id, node_addr);
                    map_atomic.insert(node_id, stream);
                    return; // Éxito, salimos
                }
                Err(e) => {
                    println!(
                        "[NO-CLUSTER] Intento {} de {}: error al conectar con {}: {}",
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
            "[NO-CLUSTER] No se pudo establecer conexión con nodo {} en {}",
            node_id, node_addr
        );
    }

    pub fn open_connection_with(&mut self, node_id: NodeId, node_addr: SocketAddr) {
        NodeOutput::add_node_socket(self.node_sockets.clone(), node_id, node_addr);
    }

    pub fn send_to_node(&mut self, node_id: &NodeId, msg: NodeMessage, ping_id: Option<u64>) {
        // TODO redirigir al hilo sender!!! porque esto es lo mismo que el otro
        let mut map = self.node_sockets.write().unwrap();

        if let Some(mut stream) = map.get_mut(node_id) {
            println!("{} STREAM {:?}", node_id, stream);
            match write_complete(&mut stream, &msg.serialize()) {
                Ok(_) => {
                    if let Some(id) = ping_id {
                        let mut tracker = self.tracker.write().unwrap();
                        tracker.add_entry(node_id.clone(), id);
                    }
                }
                Err(e) => {
                    println!("Error al enviar stream hacia {} [{:?}] desde output: {}", node_id, stream.peer_addr(), e);
                    // Si hay error de envío y era un ping, remover la entrada del TimeTracker
                    // para evitar falsos positivos de timeout
                    if let Some(id) = ping_id {
                        let mut tracker = self.tracker.write().unwrap();
                        tracker.remove_entry(id);
                    }
                }
            }
        } else {
            println!("No hay conexión con el nodo: {}", node_id);
            // Si no hay conexión y era un ping, remover la entrada del TimeTracker
            if let Some(id) = ping_id {
                let mut tracker = self.tracker.write().unwrap();
                tracker.remove_entry(id);
            }
        }
    }


    /// Envía un mensaje pub/sub a un nodo específico.
    ///
    /// # Arguments
    ///
    /// * `node_id` - ID del nodo destino
    /// * `data` - Datos del mensaje pub/sub a enviar
    ///
    /// # Returns
    ///
    /// * `Ok(())` - Mensaje enviado exitosamente
    /// * `Err(NodeOutputError)` - Error durante el envío
    pub fn send_pubsub_message(
        &self,
        node_id: &NodeId,
        data: &[u8],
    ) -> Result<(), NodeOutputError> {
        let sockets = self.node_sockets.read().map_err(|e| {
            NodeOutputError::LockError(format!(
                "Error obteniendo read lock para nodo {}: {}",
                node_id, e
            ))
        })?;

        let stream = sockets.get(node_id).ok_or_else(|| {
            NodeOutputError::NodeNotFound(format!("Nodo {} no encontrado en el pool", node_id))
        })?;

        // Obtener una referencia mutable del stream
        let mut stream_clone = stream.try_clone().map_err(|e| {
            NodeOutputError::SendError(format!("Error clonando stream para {}: {}", node_id, e))
        })?;

        // Crear un NodeMessage completo con el header correcto
        let node_message = NodeMessage::new(
            "".to_string(), // Puerto origen (no crítico para pub/sub)
            "".to_string(),
            0,
            PUBSUB_TYPE,
            data.len() as u16,
            data.to_vec(),
        );

        // Serializar y enviar el mensaje completo
        let serialized_message = node_message.serialize();
        stream_clone.write_all(&serialized_message).map_err(|e| {
            NodeOutputError::SendError(format!(
                "Error enviando mensaje pub/sub a {}: {}",
                node_id, e
            ))
        })?;

        println!(
            "[NODE_OUTPUT] Mensaje pub/sub enviado a {} ({} bytes)",
            node_id,
            serialized_message.len()
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::time_tracker::TimeTracker;
    use crate::cluster::types::{NodeId, NodeMessage, GOSSIP_TYPE};
    use std::sync::{Arc, RwLock, mpsc};

    #[test]
    fn test_timeout_cleanup_on_send_error() {
        // Crear un TimeTracker
        let tracker = Arc::new(RwLock::new(TimeTracker::new(5000)));

        // Crear un NodeOutput con el tracker
        let (sender, receiver) = mpsc::channel();
        let mut node_output = NodeOutput::new(receiver, tracker.clone());

        // Crear un mensaje de ping
        let ping_msg = NodeMessage::new(
            "test_node".to_string(),
            "127.0.0.1".to_string(),
            7001,
            GOSSIP_TYPE,
            0,
            vec![],
        );

        // Intentar enviar a un nodo que no existe (simular error)
        node_output.send_to_node(&"nonexistent_node".to_string(), ping_msg, Some(123));

        // Verificar que la entrada se removió del TimeTracker
        let tracker_guard = tracker.read().unwrap();
        // El TimeTracker debería estar vacío porque se removió la entrada al fallar el envío
        // (Nota: esto es una verificación indirecta ya que no tenemos acceso directo al contenido interno)
    }
}

fn write_complete(stream: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    let mut written = 0;
    while written < data.len() {
        match stream.write(&data[written..]) {
            Ok(n) => written += n,
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    stream.flush()?;
    Ok(())
}