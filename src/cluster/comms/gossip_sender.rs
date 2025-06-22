//! Módulo encargado de la preparación y envío de mensajes gossip.
//!
//! Este módulo implementa el protocolo de gossip para la comunicación entre nodos
//! del cluster. Se encarga de seleccionar nodos destinatarios, preparar mensajes
//! con información de nodos conocidos, y enviarlos periódicamente para mantener
//! la consistencia del estado del cluster.

// IMPORTS
use crate::cluster::{
    comms::node_output::NodeOutput,
    state::node_data::NodeData,
    types::{GossipEntry, GossipMessage, KnownNode, NodeId, NodeMessage},
};
use crate::logs::aof_logger::AofLogger;
use std::sync::RwLockReadGuard;
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    thread,
    time::Duration,
};

/// Errores específicos del envío de mensajes gossip.
#[derive(Debug, PartialEq)]
pub enum GossipSenderError {
    /// Error al obtener lock de lectura en estructuras compartidas
    LockError(String),
    /// Error al parsear datos del nodo
    ParseError(String),
    /// No hay nodos conocidos para enviar gossip
    NoKnownNodes,
}

impl std::fmt::Display for GossipSenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GossipSenderError::LockError(msg) => write!(f, "Error de lock: {}", msg),
            GossipSenderError::ParseError(msg) => write!(f, "Error de parsing: {}", msg),
            GossipSenderError::NoKnownNodes => write!(f, "No hay nodos conocidos disponibles"),
        }
    }
}

impl std::error::Error for GossipSenderError {}

/// Gestor para el envío periódico de mensajes gossip a otros nodos del cluster.
///
/// El `GossipSender` implementa el protocolo gossip que permite a los nodos
/// intercambiar información sobre el estado del cluster de forma distribuida.
/// Cada nodo envía periódicamente mensajes gossip a un subconjunto aleatorio
/// de nodos conocidos.
pub struct GossipSender {
    /// Canal de salida para enviar mensajes a otros nodos
    node_output: NodeOutput,
    /// Logger para registrar eventos de gossip
    logger: Arc<AofLogger>,
}

impl GossipSender {
    /// Crea una nueva instancia de `GossipSender`.
    ///
    /// # Argumentos
    ///
    /// * `node_output` - Canal de salida para enviar mensajes a otros nodos
    /// * `logger` - Logger para registrar eventos de gossip
    ///
    /// # Retorna
    ///
    /// Una nueva instancia de `GossipSender` lista para usar.
    pub fn new(node_output: NodeOutput, logger: Arc<AofLogger>) -> Self {
        logger.log_notice("Gossip sender iniciado".to_string());
        GossipSender {
            node_output,
            logger,
        }
    }

    /// Inicia el bucle de envío periódico de mensajes gossip.
    ///
    /// Esta función ejecuta un bucle infinito que envía mensajes gossip
    /// cada `t` segundos. En cada iteración, selecciona hasta `k` nodos
    /// destinatarios y les envía información sobre nodos conocidos.
    ///
    /// # Argumentos
    ///
    /// * `node_data` - Referencia compartida al estado local del nodo
    /// * `known_nodes` - Mapa compartido de nodos conocidos en el cluster
    /// * `k` - Número máximo de nodos a incluir en cada mensaje gossip
    /// * `t` - Intervalo en segundos entre envíos de gossip
    ///
    /// # Nota
    ///
    /// Esta función nunca retorna ya que ejecuta un bucle infinito.
    /// Debe ser ejecutada en un hilo separado para no bloquear la aplicación.
    pub fn ping(
        &mut self,
        node_data: Arc<RwLock<NodeData>>,
        known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
        k: u64,
        t: u64,
    ) {
        let mut consecutive_errors = 0;
        const MAX_CONSECUTIVE_ERRORS: u32 = 5;

        loop {
            match self.send_gossip_round(node_data.clone(), known_nodes.clone(), k) {
                Ok(()) => {
                    if consecutive_errors > 0 {
                        self.logger.log_debug(format!(
                            "Ronda de gossip completada exitosamente (después de {} errores consecutivos)",
                            consecutive_errors
                        ));
                        consecutive_errors = 0;
                    }
                }
                Err(GossipSenderError::NoKnownNodes) => {
                    consecutive_errors += 1;
                    if consecutive_errors <= MAX_CONSECUTIVE_ERRORS {
                        self.logger.log_debug(format!(
                            "No hay nodos conocidos disponibles para gossip (intento {}/{})",
                            consecutive_errors, MAX_CONSECUTIVE_ERRORS
                        ));
                    } else if consecutive_errors == MAX_CONSECUTIVE_ERRORS + 1 {
                        self.logger.log_warning(
                            "No hay nodos conocidos disponibles para gossip (suprimiendo mensajes adicionales hasta que se resuelva)".to_string()
                        );
                    }
                    // No mostrar más mensajes después del límite
                }
                Err(e) => {
                    consecutive_errors += 1;
                    self.logger
                        .log_error(format!("Error en ronda de gossip: {}", e));
                }
            }

            thread::sleep(Duration::from_secs(t));
        }
    }

    /// Ejecuta una sola ronda de envío de gossip.
    ///
    /// Esta función implementa la lógica core del protocolo gossip:
    /// 1. Verifica que hay nodos conocidos disponibles
    /// 2. Selecciona un nodo destino aleatoriamente
    /// 3. Selecciona hasta `k` nodos para incluir en el mensaje
    /// 4. Crea y envía el mensaje gossip
    ///
    /// # Argumentos
    ///
    /// * `node_data` - Referencia compartida al estado local del nodo
    /// * `known_nodes` - Mapa compartido de nodos conocidos
    /// * `k` - Número máximo de nodos a incluir en el gossip
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Si el gossip se envió correctamente
    /// * `Err(GossipSenderError)` - Si hubo algún error durante el proceso
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - No se puede obtener acceso de lectura a las estructuras compartidas
    /// - No hay nodos conocidos disponibles
    /// - Hay errores al parsear datos del nodo local
    /// - Falla el envío del mensaje
    pub fn send_gossip_round(
        &mut self,
        node_data: Arc<RwLock<NodeData>>,
        known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
        k: u64,
    ) -> Result<(), GossipSenderError> {
        // Obtener acceso de lectura a los nodos conocidos
        let known_nodes_guard = known_nodes.read().map_err(|e| {
            GossipSenderError::LockError(format!("Error al leer known_nodes: {}", e))
        })?;

        // Verificar que hay nodos conocidos
        if known_nodes_guard.is_empty() {
            return Err(GossipSenderError::NoKnownNodes);
        }

        // Obtener lista de IDs de nodos conocidos
        let node_ids: Vec<&NodeId> = known_nodes_guard.keys().collect();

        // Obtener acceso de lectura al estado del nodo local
        let node_data_guard = node_data
            .read()
            .map_err(|e| GossipSenderError::LockError(format!("Error al leer node_data: {}", e)))?;

        let local_node_id = node_data_guard.get_id();

        // Debug: mostrar información del nodo local
        println!(
            "DEBUG: Enviando gossip desde nodo ID: {}, SLOTS: {:?}",
            local_node_id,
            node_data_guard.get_slots()
        );

        // Debug: mostrar slots de nodos conocidos
        log_known_nodes_slots(&known_nodes_guard);

        // Seleccionar nodo destino (diferente al nodo local)
        let destination_node = select_destination_node(&local_node_id, &node_ids)
            .ok_or(GossipSenderError::NoKnownNodes)?;

        // Seleccionar nodos para incluir en el gossip
        let mut gossip_entries =
            select_nodes_for_gossip(&known_nodes_guard, &node_ids, &destination_node, k)?;

        // Incluir información del nodo local
        gossip_entries.push(node_data_guard.get_own_gossip_entry());

        // Crear mensaje gossip
        let gossip_message = create_gossip_message(node_data_guard, gossip_entries)?;

        // Enviar mensaje al nodo destino
        let _ = self
            .node_output
            .send_to_node(destination_node, gossip_message);

        Ok(())
    }
}

/// Registra información de slots de todos los nodos conocidos para debugging.
///
/// # Argumentos
///
/// * `known_nodes` - Guard de lectura a los nodos conocidos
fn log_known_nodes_slots(known_nodes: &RwLockReadGuard<HashMap<NodeId, KnownNode>>) {
    for node in known_nodes.values() {
        println!(
            "DEBUG: Nodo conocido - ID: {:?}, SLOTS: {:?}",
            node.node_id, node.slots
        );
    }
}

/// Selecciona nodos para incluir en un mensaje gossip.
///
/// Esta función implementa la selección aleatoria de nodos para gossip,
/// evitando incluir el nodo destino y seleccionando hasta `k` nodos únicos.
///
/// # Argumentos
///
/// * `known_nodes` - Guard de lectura a los nodos conocidos
/// * `node_ids` - Lista de IDs de nodos disponibles
/// * `destination_node` - ID del nodo destino (se excluye de la selección)
/// * `k` - Número máximo de nodos a seleccionar
///
/// # Retorna
///
/// Vector de `GossipEntry` con los nodos seleccionados para el gossip.
///
/// # Errores
///
/// Retorna error si no se puede acceder a la información de algún nodo.
fn select_nodes_for_gossip(
    known_nodes: &RwLockReadGuard<HashMap<NodeId, KnownNode>>,
    node_ids: &[&NodeId],
    destination_node: &NodeId,
    k: u64,
) -> Result<Vec<GossipEntry>, GossipSenderError> {
    let mut gossip_entries = Vec::new();
    let mut selected_count = 0;

    // Intentar seleccionar hasta k nodos, evitando repeticiones y el destino
    for _ in 0..(k * 2) {
        // Intentar más veces para evitar bucles infinitos
        if selected_count >= k {
            break;
        }

        // Seleccionar un nodo aleatorio
        let random_index = rand::random::<usize>() % node_ids.len();
        let selected_node_id = node_ids[random_index];

        // Saltar si es el nodo destino
        if selected_node_id == destination_node {
            continue;
        }

        // Verificar si ya fue seleccionado
        if gossip_entries
            .iter()
            .any(|entry: &GossipEntry| entry.get_id() == *selected_node_id)
        {
            continue;
        }

        // Obtener información del nodo y agregarlo
        if let Some(known_node) = known_nodes.get(selected_node_id) {
            gossip_entries.push(known_node.get_gossip_entry());
            selected_count += 1;
        }
    }

    Ok(gossip_entries)
}

/// Crea un mensaje gossip completo listo para enviar.
///
/// Esta función construye un `NodeMessage` que contiene el mensaje gossip
/// serializado con toda la información de nodos a compartir.
///
/// # Argumentos
///
/// * `node_data` - Guard de lectura al estado del nodo local
/// * `gossip_entries` - Lista de entradas de nodos para incluir en el gossip
///
/// # Retorna
///
/// * `Ok(NodeMessage)` - Mensaje gossip listo para enviar
/// * `Err(GossipSenderError)` - Si hay errores al parsear datos del nodo
///
/// # Errores
///
/// Esta función puede fallar si:
/// - No se puede parsear el puerto del nodo local como u16
/// - Hay problemas al serializar el mensaje gossip
fn create_gossip_message(
    node_data: RwLockReadGuard<NodeData>,
    gossip_entries: Vec<GossipEntry>,
) -> Result<NodeMessage, GossipSenderError> {
    let flags = [node_data.get_role(), node_data.get_state()];

    // Crear el mensaje gossip
    let gossip_message = GossipMessage::new_unchecked(
        node_data.get_id(),
        node_data.get_addr().ip().to_string(),
        node_data.get_addr().port(),
        node_data.get_slots(),
        node_data.get_cepoch(),
        flags,
        gossip_entries,
    );

    // Serializar el payload
    let payload = gossip_message.serialize();

    // Parsear el puerto local
    let local_port: u16 = node_data
        .get_port()
        .parse()
        .map_err(|e| GossipSenderError::ParseError(format!("Error parsing port: {}", e)))?;

    // Crear el mensaje de nodo
    let node_message = NodeMessage::new_unchecked(
        local_port,
        0, // request_type para gossip
        payload.len() as u16,
        payload,
    );

    Ok(node_message)
}

/// Selecciona un nodo destino aleatorio diferente al nodo local.
///
/// Esta función implementa la selección aleatoria del nodo destino
/// para el envío de gossip, asegurándose de que no sea el nodo local.
///
/// # Argumentos
///
/// * `local_node_id` - ID del nodo local (se excluye de la selección)
/// * `available_node_ids` - Lista de IDs de nodos disponibles
///
/// # Retorna
///
/// * `Some(NodeId)` - ID del nodo destino seleccionado
/// * `None` - Si no hay nodos disponibles diferentes al local
///
/// # Nota
///
/// Esta función tiene protección contra bucles infinitos limitando
/// el número de intentos de selección.
fn select_destination_node(
    local_node_id: &NodeId,
    available_node_ids: &[&NodeId],
) -> Option<NodeId> {
    const MAX_ATTEMPTS: usize = 100;

    for _ in 0..MAX_ATTEMPTS {
        let random_index = rand::random::<usize>() % available_node_ids.len();
        let selected_node_id = available_node_ids[random_index];

        if selected_node_id != local_node_id {
            return Some(selected_node_id.clone());
        }
    }

    None // No se encontró un nodo diferente al local después de MAX_ATTEMPTS intentos
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::state::node_data::NodeData;
    use crate::config::node_configs::NodeConfigs;
    use std::sync::mpsc;

    /// Crea un NodeData de prueba con configuración predeterminada
    fn create_test_node_data(node_id: &str) -> Arc<RwLock<NodeData>> {
        let configs = NodeConfigs::new(&"./test/test_utils/test.conf".to_string())
            .expect("No se pudo cargar la configuración de prueba");
        let node_data = NodeData::new(configs, node_id.to_string()).unwrap();
        Arc::new(RwLock::new(node_data))
    }

    /// Crea un conjunto de nodos conocidos para pruebas
    fn create_test_known_nodes() -> Arc<RwLock<HashMap<NodeId, KnownNode>>> {
        let mut known_nodes = HashMap::new();

        // Agregar algunos nodos de prueba
        known_nodes.insert(
            "node_1".to_string(),
            KnownNode::new("node_1".to_string(), "192.168.1.1".to_string(), 8001),
        );
        known_nodes.insert(
            "node_2".to_string(),
            KnownNode::new("node_2".to_string(), "192.168.1.2".to_string(), 8002),
        );
        known_nodes.insert(
            "node_3".to_string(),
            KnownNode::new("node_3".to_string(), "192.168.1.3".to_string(), 8003),
        );

        Arc::new(RwLock::new(known_nodes))
    }

    /// Crea un NodeOutput mock para pruebas
    fn create_test_node_output() -> NodeOutput {
        let (_tx, rx) = mpsc::channel();
        NodeOutput::new(rx)
    }

    /// Crea un AofLogger mock para pruebas
    fn create_test_logger() -> Arc<AofLogger> {
        let configs = NodeConfigs::new(&"./test/test_utils/test.conf".to_string())
            .expect("No se pudo cargar la configuración de prueba");
        AofLogger::new(configs)
    }

    #[test]
    fn test_gossip_sender_new() {
        let node_output = create_test_node_output();
        let logger = create_test_logger();
        let gossip_sender = GossipSender::new(node_output, logger);

        // Verificar que se creó correctamente
        // (No hay mucho que verificar ya que NodeOutput no es comparable)
        drop(gossip_sender); // Simplemente verificamos que se puede crear y destruir
    }

    #[test]
    fn test_send_gossip_round_success() {
        let mut gossip_sender = GossipSender::new(create_test_node_output(), create_test_logger());
        let node_data = create_test_node_data("local_node");
        let known_nodes = create_test_known_nodes();

        // Ejecutar una ronda de gossip
        let result = gossip_sender.send_gossip_round(node_data, known_nodes, 2);

        // Verificar que se ejecuta sin errores
        assert!(
            result.is_ok(),
            "La ronda de gossip debería ejecutarse correctamente"
        );
    }

    #[test]
    fn test_send_gossip_round_no_known_nodes() {
        let mut gossip_sender = GossipSender::new(create_test_node_output(), create_test_logger());
        let node_data = create_test_node_data("local_node");
        let known_nodes = Arc::new(RwLock::new(HashMap::new())); // Sin nodos conocidos

        // Ejecutar una ronda de gossip
        let result = gossip_sender.send_gossip_round(node_data, known_nodes, 2);

        // Verificar que falla apropiadamente
        assert!(result.is_err());
        match result.unwrap_err() {
            GossipSenderError::NoKnownNodes => (),
            _ => panic!("Se esperaba error NoKnownNodes"),
        }
    }

    #[test]
    fn test_select_destination_node_success() {
        let local_node_id = "local_node".to_string();
        let node_1 = "node_1".to_string();
        let node_2 = "node_2".to_string();
        let node_3 = "node_3".to_string();
        let available_nodes = vec![&node_1, &node_2, &node_3];

        let result = select_destination_node(&local_node_id, &available_nodes);

        assert!(result.is_some(), "Debería seleccionar un nodo destino");
        let selected = result.unwrap();
        assert_ne!(
            selected, local_node_id,
            "El nodo seleccionado no debería ser el local"
        );
        assert!(
            available_nodes.iter().any(|&id| *id == selected),
            "El nodo seleccionado debería estar en la lista disponible"
        );
    }

    #[test]
    fn test_select_destination_node_only_local_available() {
        let local_node_id = "local_node".to_string();
        let local_node_clone = "local_node".to_string();
        let available_nodes = vec![&local_node_clone]; // Solo el nodo local disponible

        let result = select_destination_node(&local_node_id, &available_nodes);

        assert!(
            result.is_none(),
            "No debería seleccionar nodo cuando solo está disponible el local"
        );
    }

    #[test]
    fn test_select_nodes_for_gossip_success() {
        let mut known_nodes = HashMap::new();
        known_nodes.insert(
            "node_1".to_string(),
            KnownNode::new("node_1".to_string(), "192.168.1.1".to_string(), 8001),
        );
        known_nodes.insert(
            "node_2".to_string(),
            KnownNode::new("node_2".to_string(), "192.168.1.2".to_string(), 8002),
        );
        known_nodes.insert(
            "node_3".to_string(),
            KnownNode::new("node_3".to_string(), "192.168.1.3".to_string(), 8003),
        );
        known_nodes.insert(
            "destination".to_string(),
            KnownNode::new("destination".to_string(), "192.168.1.100".to_string(), 9000),
        );

        let known_nodes = RwLock::new(known_nodes);
        let known_nodes_guard = known_nodes.read().unwrap();
        let node_ids: Vec<&NodeId> = known_nodes_guard.keys().collect();
        let destination_node = "destination".to_string();

        let result = select_nodes_for_gossip(&known_nodes_guard, &node_ids, &destination_node, 2);

        assert!(result.is_ok());
        let gossip_entries = result.unwrap();
        assert!(
            gossip_entries.len() <= 2,
            "No debería seleccionar más de k nodos"
        );

        // Verificar que el destino no está incluido
        assert!(
            !gossip_entries
                .iter()
                .any(|entry| entry.get_id() == destination_node),
            "El nodo destino no debería estar en las entradas de gossip"
        );
    }

    #[test]
    fn test_create_gossip_message_success() {
        let node_data = create_test_node_data("test_node");
        let node_data_guard = node_data.read().unwrap();

        let gossip_entries = vec![crate::cluster::types::GossipEntry::new_unchecked(
            "node_1".to_string(),
            "192.168.1.1".to_string(),
            8001,
            (0, 100),
            1,
            0,
            0,
        )];

        let result = create_gossip_message(node_data_guard, gossip_entries);

        assert!(
            result.is_ok(),
            "Debería crear el mensaje gossip correctamente"
        );

        let message = result.unwrap();
        assert!(message.data.len() > 0, "El mensaje debería tener datos");
        assert_eq!(
            message.request_type, 0,
            "El tipo de request debería ser 0 para gossip"
        );
    }

    #[test]
    fn test_log_known_nodes_slots() {
        let mut known_nodes = HashMap::new();
        known_nodes.insert(
            "node_1".to_string(),
            KnownNode::new("node_1".to_string(), "192.168.1.1".to_string(), 8001),
        );

        let known_nodes = RwLock::new(known_nodes);
        let known_nodes_guard = known_nodes.read().unwrap();

        // Esta función solo registra logs, no debería fallar
        log_known_nodes_slots(&known_nodes_guard);
        // No hay mucho que verificar aquí ya que solo es logging
    }

    #[test]
    fn test_gossip_sender_error_display() {
        let lock_error = GossipSenderError::LockError("test error".to_string());
        let parse_error = GossipSenderError::ParseError("parse issue".to_string());
        let no_nodes_error = GossipSenderError::NoKnownNodes;

        assert!(lock_error.to_string().contains("Error de lock"));
        assert!(parse_error.to_string().contains("Error de parsing"));
        assert!(
            no_nodes_error
                .to_string()
                .contains("No hay nodos conocidos")
        );
    }
}
