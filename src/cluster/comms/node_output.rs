//! Módulo encargado del manejo de conexiones salientes hacia otros nodos del cluster.
//!
//! Este módulo implementa la funcionalidad para establecer y mantener conexiones TCP
//! con otros nodos del cluster, así como el envío de mensajes a través de estas conexiones.
//! Maneja un pool de conexiones activas y proporciona reintentos automáticos para
//! conexiones fallidas.

use crate::cluster::types::NodeId;
use crate::cluster::types::NodeMessage;
use crate::cluster::types::PUBSUB_TYPE;
use std::collections::HashMap;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, RwLock};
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

/// Gestor de conexiones salientes hacia otros nodos del cluster.
///
/// Esta estructura mantiene un pool de conexiones TCP activas hacia otros nodos
/// y proporciona funcionalidad para enviar mensajes de forma eficiente.
/// Maneja automáticamente la creación de nuevas conexiones cuando se notifican
/// nuevos nodos a través del canal de recepción.
///
/// # Características
///
/// - Pool de conexiones TCP reutilizables
/// - Reintentos automáticos para conexiones fallidas
/// - Manejo thread-safe de conexiones concurrentes
/// - Logging detallado de operaciones de red
#[derive(Clone)]
pub struct NodeOutput {
    /// Pool de sockets TCP indexados por ID de nodo
    node_sockets: Arc<RwLock<HashMap<NodeId, TcpStream>>>,
}

impl NodeOutput {
    /// Crea una nueva instancia de NodeOutput e inicia el procesamiento de conexiones.
    ///
    /// Esta función crea el gestor de conexiones y automáticamente inicia
    /// un hilo en segundo plano que escucha notificaciones de nuevos nodos
    /// para establecer conexiones con ellos.
    ///
    /// # Argumentos
    ///
    /// * `node_receiver` - Canal que recibe notificaciones de nuevos nodos (ID, dirección)
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `NodeOutput` con el hilo de procesamiento iniciado.
    ///
    /// # Comportamiento
    ///
    /// - Inicia inmediatamente un hilo para procesar conexiones entrantes
    /// - El hilo se ejecuta indefinidamente hasta que se cierre el canal
    /// - Cada nueva conexión se establece con reintentos automáticos
    pub fn new(node_receiver: Receiver<(NodeId, SocketAddr)>) -> Self {
        let mut res = NodeOutput {
            node_sockets: Arc::new(RwLock::new(HashMap::new())),
        };
        res.run(node_receiver);
        res
    }

    /// Inicia el hilo de procesamiento de conexiones entrantes.
    ///
    /// Esta función crea un hilo en segundo plano que continuamente
    /// escucha el canal de recepción para nuevas notificaciones de nodos
    /// y establece conexiones TCP con ellos.
    ///
    /// # Argumentos
    ///
    /// * `node_receiver` - Canal para recibir notificaciones de nuevos nodos
    ///
    /// # Comportamiento
    ///
    /// - Polling continuo del canal con `try_recv()`
    /// - Pausa de 2 segundos entre intentos cuando no hay mensajes
    /// - Cada nueva conexión se maneja de forma asíncrona
    /// - El hilo se ejecuta hasta que el canal se cierre
    ///
    /// # Nota
    ///
    /// Esta función no bloquea el hilo principal ya que crea su propio hilo.
    pub fn run(&mut self, node_receiver: Receiver<(NodeId, SocketAddr)>) {
        let aux = self.node_sockets.clone();
        thread::spawn(move || {
            println!("[NODE_OUTPUT] Iniciando procesamiento de conexiones");
            loop {
                match node_receiver.try_recv() {
                    Ok(data) => {
                        println!(
                            "[NODE_OUTPUT] Nueva solicitud de conexión: {} -> {}",
                            data.0, data.1
                        );
                        if let Err(e) = Self::add_node_socket(aux.clone(), data.0, data.1) {
                            eprintln!("[NODE_OUTPUT] Error estableciendo conexión: {}", e);
                        }
                    }
                    Err(std::sync::mpsc::TryRecvError::Empty) => {
                        // No hay mensajes, esperar un poco
                        thread::sleep(Duration::from_secs(2));
                    }
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        println!("[NODE_OUTPUT] Canal desconectado, terminando hilo");
                        break;
                    }
                }
            }
        });
    }

    /// Establece una conexión TCP con un nodo específico.
    ///
    /// Esta función implementa la lógica de conexión con reintentos automáticos.
    /// Intenta conectar múltiples veces antes de fallar definitivamente,
    /// con pausas entre intentos para evitar saturar la red.
    ///
    /// # Argumentos
    ///
    /// * `map` - Pool compartido de conexiones TCP
    /// * `node_id` - Identificador único del nodo destino
    /// * `node_addr` - Dirección TCP del nodo destino
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Conexión establecida exitosamente
    /// * `Err(NodeOutputError)` - Error durante el establecimiento de conexión
    ///
    /// # Comportamiento
    ///
    /// - Máximo 5 intentos de conexión
    /// - Pausa de 500ms entre intentos
    /// - Logging detallado de cada intento
    /// - La conexión exitosa se almacena en el pool compartido
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - No se puede obtener el lock del pool de conexiones
    /// - Todos los intentos de conexión TCP fallan
    /// - La dirección de red es inválida o inalcanzable
    fn add_node_socket(
        map: Arc<RwLock<HashMap<NodeId, TcpStream>>>,
        node_id: NodeId,
        node_addr: SocketAddr,
    ) -> Result<(), NodeOutputError> {
        const MAX_RETRIES: usize = 5;
        const RETRY_DELAY_MS: u64 = 500;

        for attempt in 1..=MAX_RETRIES {
            match TcpStream::connect(node_addr) {
                Ok(stream) => {
                    let mut sockets = map.write().map_err(|e| {
                        NodeOutputError::LockError(format!(
                            "Error obteniendo write lock para nodo {}: {}",
                            node_id, e
                        ))
                    })?;

                    println!(
                        "[NODE_OUTPUT] Conexión establecida exitosamente: {} -> {}",
                        node_id, node_addr
                    );
                    sockets.insert(node_id, stream);
                    return Ok(());
                }
                Err(e) => {
                    println!(
                        "[NODE_OUTPUT] Intento {}/{} fallido para {}: {}",
                        attempt, MAX_RETRIES, node_addr, e
                    );

                    if attempt < MAX_RETRIES {
                        thread::sleep(Duration::from_millis(RETRY_DELAY_MS));
                    }
                }
            }
        }

        Err(NodeOutputError::NetworkError(format!(
            "No se pudo establecer conexión con nodo {} en {} después de {} intentos",
            node_id, node_addr, MAX_RETRIES
        )))
    }

    /// Envía un mensaje a un nodo específico del cluster.
    ///
    /// Esta función busca la conexión TCP correspondiente al nodo destino
    /// y envía el mensaje serializado a través de ella. Si la conexión
    /// no existe, retorna un error.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - Identificador del nodo destino
    /// * `data` - Mensaje a enviar (será serializado automáticamente)
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Mensaje enviado exitosamente
    /// * `Err(NodeOutputError)` - Error durante el envío
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - No se puede obtener el lock del pool de conexiones
    /// - El nodo destino no tiene una conexión establecida
    /// - Falla la escritura en el socket TCP (conexión cerrada, red caída, etc.)
    pub fn send_to_node(
        &mut self,
        node_id: NodeId,
        data: NodeMessage,
    ) -> Result<(), NodeOutputError> {
        let mut map = self.node_sockets.write().map_err(|e| {
            NodeOutputError::LockError(format!(
                "Error obteniendo write lock para envío a {}: {}",
                node_id, e
            ))
        })?;

        if let Some(stream) = map.get_mut(&node_id) {
            let serialized_data = data.serialize();
            stream.write_all(&serialized_data).map_err(|e| {
                NodeOutputError::SendError(format!(
                    "Error escribiendo datos al nodo {}: {}",
                    node_id, e
                ))
            })?;

            println!(
                "[NODE_OUTPUT] Mensaje enviado exitosamente a {} ({} bytes)",
                node_id,
                serialized_data.len()
            );
            Ok(())
        } else {
            Err(NodeOutputError::NodeNotFound(format!(
                "No hay conexión establecida con el nodo {}",
                node_id
            )))
        }
    }

    /// Obtiene el número de conexiones activas en el pool.
    ///
    /// Esta función es útil para monitoreo y debugging del estado
    /// del gestor de conexiones.
    ///
    /// # Retorna
    ///
    /// * `Ok(usize)` - Número de conexiones activas
    /// * `Err(NodeOutputError)` - Error al acceder al pool
    #[allow(dead_code)]
    pub fn get_connection_count(&self) -> Result<usize, NodeOutputError> {
        let sockets = self.node_sockets.read().map_err(|e| {
            NodeOutputError::LockError(format!("Error obteniendo read lock: {}", e))
        })?;
        Ok(sockets.len())
    }

    /// Verifica si existe una conexión activa con un nodo específico.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - Identificador del nodo a verificar
    ///
    /// # Retorna
    ///
    /// * `Ok(bool)` - `true` si existe conexión, `false` en caso contrario
    /// * `Err(NodeOutputError)` - Error al acceder al pool
    #[allow(dead_code)]
    pub fn has_connection(&self, node_id: &NodeId) -> Result<bool, NodeOutputError> {
        let sockets = self.node_sockets.read().map_err(|e| {
            NodeOutputError::LockError(format!("Error obteniendo read lock: {}", e))
        })?;
        Ok(sockets.contains_key(node_id))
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
        let node_message = NodeMessage::new_unchecked(
            0, // Puerto origen (no crítico para pub/sub)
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
    use std::sync::mpsc;

    /// Crea un NodeMessage de prueba
    fn create_test_message() -> NodeMessage {
        NodeMessage::new_unchecked(8080, 1, 5, vec![1, 2, 3, 4, 5])
    }

    /// Crea un NodeOutput de prueba con canal
    fn create_test_node_output() -> (NodeOutput, mpsc::Sender<(NodeId, SocketAddr)>) {
        let (tx, rx) = mpsc::channel();
        let node_output = NodeOutput::new(rx);
        (node_output, tx)
    }

    #[test]
    fn test_node_output_creation() {
        let (_node_output, _tx) = create_test_node_output();
        // Si llegamos aquí sin panic, la creación fue exitosa
    }

    #[test]
    fn test_get_connection_count_empty() {
        let (node_output, _tx) = create_test_node_output();
        let count = node_output.get_connection_count().unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn test_has_connection_nonexistent() {
        let (node_output, _tx) = create_test_node_output();
        let has_conn = node_output
            .has_connection(&"nonexistent_node".to_string())
            .unwrap();
        assert!(!has_conn);
    }

    #[test]
    fn test_send_to_nonexistent_node() {
        let (mut node_output, _tx) = create_test_node_output();
        let message = create_test_message();
        let result = node_output.send_to_node("nonexistent_node".to_string(), message);

        assert!(result.is_err());
        match result.unwrap_err() {
            NodeOutputError::NodeNotFound(_) => (),
            _ => panic!("Se esperaba error NodeNotFound"),
        }
    }

    #[test]
    fn test_add_node_socket_invalid_address() {
        let map = Arc::new(RwLock::new(HashMap::new()));
        let invalid_addr = "0.0.0.0:0".parse().unwrap(); // Puerto 0 no es válido para conexiones

        let result = NodeOutput::add_node_socket(map, "test_node".to_string(), invalid_addr);

        assert!(result.is_err());
        match result.unwrap_err() {
            NodeOutputError::NetworkError(_) => (),
            _ => panic!("Se esperaba error NetworkError"),
        }
    }

    #[test]
    fn test_node_output_error_display() {
        let network_error = NodeOutputError::NetworkError("connection failed".to_string());
        let lock_error = NodeOutputError::LockError("lock poisoned".to_string());
        let send_error = NodeOutputError::SendError("write failed".to_string());
        let not_found_error = NodeOutputError::NodeNotFound("node_123".to_string());

        assert!(network_error.to_string().contains("Error de red"));
        assert!(lock_error.to_string().contains("Error de lock"));
        assert!(send_error.to_string().contains("Error de envío"));
        assert!(not_found_error.to_string().contains("Nodo no encontrado"));
    }

    #[test]
    fn test_connection_management() {
        let (node_output, tx) = create_test_node_output();

        // Verificar estado inicial
        assert_eq!(node_output.get_connection_count().unwrap(), 0);
        assert!(
            !node_output
                .has_connection(&"test_node".to_string())
                .unwrap()
        );

        // Enviar notificación de nuevo nodo (no se puede probar la conexión real sin servidor)
        let test_addr = "127.0.0.1:0".parse().unwrap();
        let _ = tx.send(("test_node".to_string(), test_addr));

        // Dar tiempo para que el hilo procese (aunque fallará la conexión)
        thread::sleep(Duration::from_millis(100));
    }

    #[test]
    fn test_node_output_error_traits() {
        let error = NodeOutputError::NetworkError("test".to_string());

        // Verificar que implementa Debug
        let debug_str = format!("{:?}", error);
        assert!(debug_str.contains("NetworkError"));

        // Verificar que implementa Display
        let display_str = error.to_string();
        assert!(display_str.contains("Error de red"));

        // Verificar que implementa Error trait
        let _: &dyn std::error::Error = &error;
    }

    #[test]
    fn test_message_creation() {
        let message = create_test_message();
        let serialized = message.serialize();
        assert!(!serialized.is_empty());
    }
}
