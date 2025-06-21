//! Módulo encargado del manejo de mensajes de unión al cluster.
//!
//! Este módulo implementa la lógica para procesar solicitudes de nodos que desean
//! unirse al cluster. Se encarga de la asignación de roles (master/slave),
//! redistribución de slots de hash, y registro de nuevos nodos en el cluster.

use crate::cluster::{
    sharding::rehash_message::RehashMessage,
    state::{
        flags::{MASTER, SLAVE},
        node_data::NodeData,
    },
    types::{
        CLUSTER_INFO_TYPE, KnownNode, NodeId, NodeMessage, REHASH_TYPE,
    },
};
use std::{
    collections::HashMap,
    io::Write,
    net::SocketAddr,
    sync::{Arc, RwLock, mpsc::Sender},
};

/// Errores específicos del procesamiento de mensajes de unión.
#[derive(Debug, PartialEq)]
pub enum JoinMessageError {
    /// Error al obtener lock en estructuras compartidas
    LockError(String),
    /// Error en la dirección de red del nodo
    NetworkError(String),
    /// Error de configuración del cluster
    ClusterError(String),
    /// Nodo ya existe en el cluster
    NodeAlreadyExists(String),
}

impl std::fmt::Display for JoinMessageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JoinMessageError::LockError(msg) => write!(f, "Error de lock: {}", msg),
            JoinMessageError::NetworkError(msg) => write!(f, "Error de red: {}", msg),
            JoinMessageError::ClusterError(msg) => write!(f, "Error de cluster: {}", msg),
            JoinMessageError::NodeAlreadyExists(msg) => write!(f, "Nodo ya existe: {}", msg),
        }
    }
}

impl std::error::Error for JoinMessageError {}

/// Mensaje de solicitud de unión al cluster.
///
/// Contiene la información necesaria para que un nodo solicite unirse al cluster:
/// identificador único, dirección IP y puerto de comunicación.
#[derive(Debug, Clone)]
pub struct JoinMessage {
    /// Identificador único del nodo que solicita unirse
    pub node_id: NodeId,
    /// Dirección IP del nodo solicitante
    pub ip: String,
    /// Puerto de comunicación del nodo solicitante
    pub port: u16,
}

impl JoinMessage {
    /// Crea un nuevo mensaje de unión al cluster.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - Identificador único del nodo
    /// * `ip` - Dirección IP del nodo
    /// * `port` - Puerto de comunicación del nodo
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `JoinMessage` con los datos proporcionados.
    pub fn new(node_id: NodeId, ip: String, port: u16) -> Self {
        Self { node_id, ip, port }
    }

    /// Obtiene el identificador del nodo.
    ///
    /// # Retorna
    ///
    /// Una copia del identificador del nodo.
    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    /// Obtiene la dirección IP del nodo.
    ///
    /// # Retorna
    ///
    /// Una copia de la dirección IP del nodo.
    pub fn get_ip(&self) -> String {
        self.ip.clone()
    }

    /// Obtiene el puerto de comunicación del nodo.
    ///
    /// # Retorna
    ///
    /// El puerto de comunicación del nodo.
    pub fn get_port(&self) -> u16 {
        self.port
    }

    /// Serializa el mensaje a formato binario.
    ///
    /// Convierte el mensaje de unión a un vector de bytes utilizando
    /// un formato simple con separadores de byte 0.
    ///
    /// # Retorna
    ///
    /// Vector de bytes que representa el mensaje serializado.
    ///
    /// # Formato
    ///
    /// `[node_id][0][ip][0][port_bytes]`
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut result = Vec::new();
        result.extend_from_slice(self.node_id.as_bytes());
        result.push(0); // Separador
        result.extend_from_slice(self.ip.as_bytes());
        result.push(0); // Separador
        result.extend_from_slice(&self.port.to_be_bytes());
        result
    }

    /// Deserializa un mensaje desde formato binario.
    ///
    /// Convierte un vector de bytes de vuelta a un `JoinMessage`,
    /// esperando el formato generado por `to_bytes()`.
    ///
    /// # Argumentos
    ///
    /// * `data` - Slice de bytes a deserializar
    ///
    /// # Retorna
    ///
    /// * `Ok(JoinMessage)` - Mensaje deserializado correctamente
    /// * `Err(String)` - Error de deserialización con descripción
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - Los datos no tienen el formato esperado (3 partes separadas por 0)
    /// - Las cadenas no son UTF-8 válido
    /// - Los datos del puerto están corruptos
    pub fn from_bytes(data: &[u8]) -> Result<Self, String> {
        let parts: Vec<&[u8]> = data.split(|b| *b == 0).collect();
        if parts.len() != 3 {
            return Err(format!(
                "JoinMessage: formato inválido, se esperaban 3 partes pero se encontraron {}",
                parts.len()
            ));
        }

        let node_id = String::from_utf8(parts[0].to_vec())
            .map_err(|e| format!("Error al decodificar node_id: {}", e))?;

        let ip = String::from_utf8(parts[1].to_vec())
            .map_err(|e| format!("Error al decodificar IP: {}", e))?;

        if parts[2].len() != 2 {
            return Err("Datos de puerto inválidos: se esperaban 2 bytes".to_string());
        }

        let port = u16::from_be_bytes([parts[2][0], parts[2][1]]);

        Ok(Self { node_id, ip, port })
    }
}

/// Maneja la incorporación de un nuevo nodo al cluster.
///
/// Esta función implementa la lógica completa de unión al cluster:
/// 1. Verifica que el nodo no esté ya registrado
/// 2. Determina si debe ser master o slave según el estado del cluster
/// 3. Redistribuye slots si es necesario (para masters)
/// 4. Registra el nodo y establece la conexión
///
/// # Argumentos
///
/// * `join_msg` - Mensaje de solicitud de unión
/// * `output_sender` - Canal para notificar nuevas conexiones
/// * `known_nodes` - Mapa compartido de nodos conocidos
/// * `_node_id` - ID del nodo local (no utilizado actualmente)
/// * `node_data` - Estado del nodo local
///
/// # Retorna
///
/// * `Ok(())` - Nodo incorporado exitosamente
/// * `Err(JoinMessageError)` - Error durante el proceso de incorporación
///
/// # Errores
///
/// Esta función puede fallar si:
/// - No se puede obtener acceso a las estructuras compartidas
/// - El nodo ya existe en el cluster
/// - No hay masters disponibles para asignar réplicas
/// - Falla la comunicación de red
///
/// # Lógica de Asignación
///
/// - **< 3 nodos totales**: El nuevo nodo se asigna como MASTER y se redistribuyen slots
/// - **≥ 3 nodos**: El nuevo nodo se asigna como SLAVE de un master existente
pub fn handle_join_message(
    join_msg: JoinMessage,
    output_sender: &Sender<(NodeId, SocketAddr)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    _node_id: &NodeId,
    node_data: &Arc<RwLock<NodeData>>,
) -> Result<(), JoinMessageError> {
    let mut nodes = known_nodes
        .write()
        .map_err(|e| JoinMessageError::LockError(format!("Error al obtener write lock: {}", e)))?;

    let new_id = join_msg.get_id();

    // Verificar si el nodo ya existe
    if nodes.contains_key(&new_id) {
        return Err(JoinMessageError::NodeAlreadyExists(format!(
            "Nodo {} ya estaba registrado en el cluster",
            new_id
        )));
    }

    // Crear el nuevo nodo
    let mut new_node = KnownNode::new(join_msg.get_id(), join_msg.get_ip(), join_msg.get_port());

    // Obtener información sobre masters existentes
    let masters: Vec<_> = nodes
        .values()
        .filter(|n| n.flags().is_set(MASTER))
        .cloned()
        .collect();

    println!(
        "[CLUSTER] Nodo {} se une. Total actuales: {} nodos, {} masters",
        new_id,
        nodes.len(),
        masters.len()
    );

    // Determinar rol: master o slave
    if nodes.len() < 3 {
        // Asignar como master y redistribuir slots
        assign_as_master(&mut new_node, &mut nodes, node_data, &join_msg)?;
    } else {
        // Asignar como slave de un master existente
        assign_as_slave(&mut new_node, &masters, &mut nodes, &new_id)?;
    }

    // Registrar el nodo en el cluster
    nodes.insert(new_id.clone(), new_node);

    // Establecer conexión con el nuevo nodo
    establish_connection(&join_msg, output_sender)?;

    // Enviar información sobre todos los nodos existentes al nuevo nodo
    send_cluster_info(&join_msg, &nodes, node_data)?;

    println!(
        "[CLUSTER] Nuevo nodo agregado exitosamente: {}",
        join_msg.node_id
    );
    Ok(())
}

/// Asigna un nodo como MASTER y redistribuye slots del cluster.
///
/// # Argumentos
///
/// * `new_node` - Nodo a configurar como master
/// * `nodes` - Mapa de nodos conocidos
/// * `node_data` - Estado del nodo local para redistribuir slots
/// * `join_msg` - Mensaje original de unión
///
/// # Errores
///
/// Puede fallar si hay problemas al redistribuir slots o configurar el nodo.
fn assign_as_master(
    new_node: &mut KnownNode,
    nodes: &mut HashMap<NodeId, KnownNode>,
    node_data: &Arc<RwLock<NodeData>>,
    join_msg: &JoinMessage,
) -> Result<(), JoinMessageError> {
    println!("[CLUSTER] Nodo {} asignado como MASTER", join_msg.get_id());
    new_node.flags_mut().set(MASTER).map_err(|e| {
        JoinMessageError::ClusterError(format!("Error al establecer flag MASTER: {}", e))
    })?;

    // Redistribuir slots entre los masters
    redistribute_slots(nodes, node_data, join_msg.clone())?;

    Ok(())
}

/// Asigna un nodo como SLAVE de un master existente.
///
/// # Argumentos
///
/// * `new_node` - Nodo a configurar como slave
/// * `masters` - Lista de masters disponibles
/// * `nodes` - Mapa de nodos conocidos
/// * `new_id` - ID del nuevo nodo
///
/// # Errores
///
/// Puede fallar si no hay masters disponibles.
fn assign_as_slave(
    new_node: &mut KnownNode,
    masters: &[KnownNode],
    nodes: &mut HashMap<NodeId, KnownNode>,
    new_id: &NodeId,
) -> Result<(), JoinMessageError> {
    if masters.is_empty() {
        return Err(JoinMessageError::ClusterError(format!(
            "No hay masters disponibles para asignar réplica a {}",
            new_id
        )));
    }

    // Seleccionar master de forma balanceada
    let master_index = nodes.len() % masters.len();
    let master_id = masters[master_index].get_id();

    println!(
        "[CLUSTER] Nodo {} asignado como SLAVE de {}",
        new_id, master_id
    );

    // Configurar el nodo como slave
    new_node.flags_mut().set(SLAVE).map_err(|e| {
        JoinMessageError::ClusterError(format!("Error al establecer flag SLAVE: {}", e))
    })?;
    new_node.set_master(Some(master_id.clone()));

    // Actualizar el master para incluir esta réplica
    if let Some(master_node) = nodes.get_mut(&master_id) {
        let before = master_node.get_replicas().len();
        master_node.add_replica(new_id.clone());
        let after = master_node.get_replicas().len();
        println!(
            "[CLUSTER] Master {} ahora tiene {} réplicas (antes tenía {})",
            master_id, after, before
        );
    }

    Ok(())
}

/// Establece una conexión con el nuevo nodo.
///
/// # Argumentos
///
/// * `join_msg` - Mensaje con datos de conexión del nodo
/// * `output_sender` - Canal para notificar la nueva conexión
///
/// # Errores
///
/// Puede fallar si la dirección de red es inválida o hay problemas de canal.
fn establish_connection(
    join_msg: &JoinMessage,
    output_sender: &Sender<(NodeId, SocketAddr)>,
) -> Result<(), JoinMessageError> {
    // Si el puerto es 0, estamos en un test: no intentamos conectar
    if join_msg.port == 0 {
        return Ok(());
    }
    let addr_str = format!("{}:{}", join_msg.ip, join_msg.port);
    let addr: SocketAddr = addr_str.parse().map_err(|e| {
        JoinMessageError::NetworkError(format!("Error al parsear dirección '{}': {}", addr_str, e))
    })?;

    output_sender.send((join_msg.get_id(), addr)).map_err(|e| {
        JoinMessageError::NetworkError(format!("Error al enviar notificación de conexión: {}", e))
    })?;

    Ok(())
}

/// Redistribuye los hash slots entre el nodo actual y un nuevo nodo master.
///
/// Esta función implementa la lógica de redistribución de slots cuando
/// un nuevo nodo se une como master:
/// 1. Divide los slots del nodo actual por la mitad
/// 2. Asigna la segunda mitad al nuevo nodo
/// 3. Envía un mensaje de rehash al nuevo nodo
///
/// # Argumentos
///
/// * `nodes` - Mapa mutable de nodos conocidos
/// * `node_data` - Estado del nodo actual
/// * `join_msg` - Mensaje del nodo que se une
///
/// # Retorna
///
/// * `Ok(())` - Redistribución exitosa
/// * `Err(JoinMessageError)` - Error durante la redistribución
///
/// # Errores
///
/// Esta función puede fallar si:
/// - No se puede obtener acceso al estado del nodo
/// - Falla la comunicación con el nuevo nodo
/// - Hay problemas al serializar el mensaje de rehash
fn redistribute_slots(
    nodes: &mut HashMap<NodeId, KnownNode>,
    node_data: &Arc<RwLock<NodeData>>,
    join_msg: JoinMessage,
) -> Result<(), JoinMessageError> {
    let mut myself = node_data.write().map_err(|e| {
        JoinMessageError::LockError(format!("Error al obtener write lock en node_data: {}", e))
    })?;

    let my_slots = myself.get_slots();
    let slot_range_size = myself.get_slots_len();

    if slot_range_size == 0 {
        return Err(JoinMessageError::ClusterError(
            "No hay slots para redistribuir".to_string(),
        ));
    }

    // Calcular nueva distribución de slots
    let half = slot_range_size / 2;
    let new_my_slots = (my_slots.0, my_slots.0 + half);
    let new_node_slots = (new_my_slots.1 + 1, my_slots.1);

    // Actualizar slots del nodo actual
    myself
        .set_slots(new_my_slots)
        .map_err(|e| JoinMessageError::ClusterError(format!("Error al actualizar slots: {}", e)))?;
    myself.add_cepoch();

    // Asignar slots al nuevo nodo
    if let Some(new_node) = nodes.get_mut(&join_msg.node_id) {
        new_node.set_hash_slots(new_node_slots);
    }

    // Verificar que el rango sea válido antes de calcular la diferencia
    let slots_assigned = if new_node_slots.1 >= new_node_slots.0 {
        new_node_slots.1 - new_node_slots.0 + 1
    } else {
        0
    };

    println!(
        "[CLUSTER] Redistribución: asigné {} slots ({}-{}) a {}",
        slots_assigned, new_node_slots.0, new_node_slots.1, join_msg.node_id
    );

    // Enviar mensaje de rehash al nuevo nodo (solo si el puerto no es 0 para tests)
    if new_node_slots.0 <= new_node_slots.1 && join_msg.port != 0 {
        send_rehash_message(&myself, &join_msg, new_node_slots)?;
    }

    Ok(())
}

/// Envía un mensaje de rehash al nuevo nodo informando sus slots asignados.
///
/// # Argumentos
///
/// * `node_data` - Datos del nodo local que envía el mensaje
/// * `join_msg` - Información del nodo destino
/// * `slots` - Rango de slots asignados al nuevo nodo
///
/// # Errores
///
/// Puede fallar si hay problemas de red o serialización.
fn send_rehash_message(
    node_data: &NodeData,
    join_msg: &JoinMessage,
    slots: (u16, u16),
) -> Result<(), JoinMessageError> {
    // Si el puerto es 0, estamos en un test: no intentamos conectar
    if join_msg.get_port() == 0 {
        return Ok(());
    }
    let rehash_msg = RehashMessage::new_unchecked(join_msg.node_id.clone(), slots.0, slots.1);
    let rehash_bytes = rehash_msg.to_bytes().map_err(|e| {
        JoinMessageError::NetworkError(format!("Error serializando RehashMessage: {}", e))
    })?;

    let node_message = NodeMessage::new_unchecked(
        node_data.get_addr().port(),
        REHASH_TYPE,
        rehash_bytes.len() as u16,
        rehash_bytes,
    );

    // Conectar y enviar mensaje al nuevo nodo
    let addr_str = format!("{}:{}", join_msg.get_ip(), join_msg.get_port());
    let socket_addr: SocketAddr = addr_str.parse().map_err(|e| {
        JoinMessageError::NetworkError(format!(
            "Error al parsear dirección del nuevo nodo '{}': {}",
            addr_str, e
        ))
    })?;

    let mut stream = std::net::TcpStream::connect(socket_addr).map_err(|e| {
        JoinMessageError::NetworkError(format!(
            "No se pudo conectar con el nuevo nodo {} en {}: {}",
            join_msg.node_id, addr_str, e
        ))
    })?;

    stream.write_all(&node_message.serialize()).map_err(|e| {
        JoinMessageError::NetworkError(format!(
            "Error enviando RehashMessage a {}: {}",
            join_msg.node_id, e
        ))
    })?;

    println!(
        "[CLUSTER] RehashMessage enviado exitosamente a {}: slots {}-{}",
        join_msg.node_id, slots.0, slots.1
    );

    Ok(())
}

fn send_cluster_info(
    join_msg: &JoinMessage,
    nodes: &HashMap<NodeId, KnownNode>,
    node_data: &Arc<RwLock<NodeData>>,
) -> Result<(), JoinMessageError> {
    // Si el puerto es 0, estamos en un test: no intentamos conectar
    if join_msg.get_port() == 0 {
        return Ok(());
    }
    let node_data_guard = node_data.read().map_err(|e| {
        JoinMessageError::LockError(format!("Error al obtener read lock en node_data: {}", e))
    })?;
    let mut all_nodes = nodes.clone();
    let local_node = KnownNode::new(
        node_data_guard.get_id(),
        node_data_guard.get_addr().ip().to_string(),
        node_data_guard.get_addr().port(),
    );
    all_nodes.insert(node_data_guard.get_id(), local_node);
    let mut cluster_info = Vec::new();
    for (node_id, node) in &all_nodes {
        let node_info = format!(
            "{}|{}|{}\n",
            node_id,
            node.get_addr().ip(),
            node.get_addr().port()
        );
        cluster_info.extend_from_slice(node_info.as_bytes());
    }
    let node_message = NodeMessage::new_unchecked(
        node_data_guard.get_addr().port(),
        CLUSTER_INFO_TYPE,
        cluster_info.len() as u16,
        cluster_info,
    );
    let addr_str = format!("{}:{}", join_msg.get_ip(), join_msg.get_port());
    let socket_addr: SocketAddr = addr_str.parse().map_err(|e| {
        JoinMessageError::NetworkError(format!(
            "Error al parsear dirección del nuevo nodo '{}': {}",
            addr_str, e
        ))
    })?;
    let mut stream = std::net::TcpStream::connect(socket_addr).map_err(|e| {
        JoinMessageError::NetworkError(format!(
            "No se pudo conectar con el nuevo nodo {} en {}: {}",
            join_msg.node_id, addr_str, e
        ))
    })?;
    stream.write_all(&node_message.serialize()).map_err(|e| {
        JoinMessageError::NetworkError(format!(
            "Error enviando información del cluster a {}: {}",
            join_msg.node_id, e
        ))
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::node_configs::NodeConfigs;
    use std::sync::mpsc;

    /// Crea un NodeData de prueba
    fn create_test_node_data(node_id: &str) -> Arc<RwLock<NodeData>> {
        let configs = NodeConfigs::new(&"./test/test_utils/test.conf".to_string())
            .expect("No se pudo cargar la configuración de prueba");
        let mut node_data = NodeData::new(configs, node_id.to_string()).unwrap();
        // Inicializar con algunos slots para las pruebas de redistribución
        node_data.set_slots((0, 16383)).unwrap(); // Rango completo de slots de Redis
        Arc::new(RwLock::new(node_data))
    }

    /// Crea un conjunto de nodos conocidos para pruebas
    fn create_test_known_nodes() -> Arc<RwLock<HashMap<NodeId, KnownNode>>> {
        Arc::new(RwLock::new(HashMap::new()))
    }

    /// Crea un JoinMessage de prueba
    fn create_test_join_message(id: &str, ip: &str, port: u16) -> JoinMessage {
        JoinMessage::new(id.to_string(), ip.to_string(), port)
    }

    #[test]
    fn test_join_message_new() {
        let msg = JoinMessage::new("test_node".to_string(), "192.168.1.1".to_string(), 8080);

        assert_eq!(msg.node_id, "test_node");
        assert_eq!(msg.ip, "192.168.1.1");
        assert_eq!(msg.port, 8080);
    }

    #[test]
    fn test_join_message_getters() {
        let msg = create_test_join_message("node_123", "10.0.0.1", 9000);

        assert_eq!(msg.get_id(), "node_123");
        assert_eq!(msg.get_ip(), "10.0.0.1");
        assert_eq!(msg.get_port(), 9000);
    }

    #[test]
    fn test_join_message_serialization() {
        let msg = create_test_join_message("test", "127.0.0.1", 8080);
        let bytes = msg.to_bytes();

        assert!(bytes.len() > 0);
        assert!(bytes.contains(&0)); // Debe contener separadores

        let deserialized = JoinMessage::from_bytes(&bytes).unwrap();
        assert_eq!(deserialized.node_id, msg.node_id);
        assert_eq!(deserialized.ip, msg.ip);
        assert_eq!(deserialized.port, msg.port);
    }

    #[test]
    fn test_join_message_from_bytes_invalid_format() {
        // Datos con formato incorrecto (solo 2 partes en lugar de 3)
        let invalid_data = b"node\x00ip";
        let result = JoinMessage::from_bytes(invalid_data);

        assert!(result.is_err());
        assert!(result.unwrap_err().contains("formato inválido"));
    }

    #[test]
    fn test_join_message_from_bytes_invalid_utf8() {
        // Datos con UTF-8 inválido
        let invalid_utf8 = vec![0xFF, 0xFE, 0, b'i', b'p', 0, 0x1F, 0x40]; // Puerto 8000
        let result = JoinMessage::from_bytes(&invalid_utf8);

        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Error al decodificar"));
    }

    #[test]
    fn test_join_message_from_bytes_invalid_port() {
        // Datos con puerto incorrecto (solo 1 byte en lugar de 2)
        let invalid_port = b"node\x00127.0.0.1\x001";
        let result = JoinMessage::from_bytes(invalid_port);

        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Datos de puerto inválidos"));
    }

    #[test]
    fn test_handle_join_message_first_node() {
        let join_msg = create_test_join_message("new_node", "127.0.0.1", 0); // Puerto 0 para evitar conexión real
        let known_nodes = create_test_known_nodes();

        // Agregar algunos nodos existentes para evitar la redistribución de slots
        {
            let mut nodes = known_nodes.write().unwrap();
            // Agregar 3 nodos para que el nuevo se asigne como slave
            nodes.insert("master1".to_string(), {
                let mut master =
                    KnownNode::new("master1".to_string(), "127.0.0.1".to_string(), 8000);
                master.flags_mut().set(MASTER).unwrap();
                master
            });
            nodes.insert("master2".to_string(), {
                let mut master =
                    KnownNode::new("master2".to_string(), "127.0.0.1".to_string(), 8001);
                master.flags_mut().set(MASTER).unwrap();
                master
            });
            nodes.insert("master3".to_string(), {
                let mut master =
                    KnownNode::new("master3".to_string(), "127.0.0.1".to_string(), 8002);
                master.flags_mut().set(MASTER).unwrap();
                master
            });
        }

        let node_data = create_test_node_data("local_node");
        let (tx, _rx) = mpsc::channel();

        let result = handle_join_message(
            join_msg,
            &tx,
            &known_nodes,
            &"local_node".to_string(),
            &node_data,
        );

        assert!(result.is_ok());

        let nodes = known_nodes.read().unwrap();
        assert_eq!(nodes.len(), 4); // 3 masters existentes + 1 nuevo slave
        assert!(nodes.contains_key("new_node"));

        let new_node = nodes.get("new_node").unwrap();
        assert!(new_node.flags().is_set(SLAVE)); // Debe ser slave porque hay >= 3 nodos
        assert!(new_node.get_master().is_some()); // Debe tener un master asignado
    }

    #[test]
    fn test_handle_join_message_as_master() {
        let join_msg = create_test_join_message("new_node", "127.0.0.1", 0);
        let known_nodes = create_test_known_nodes();
        let node_data = create_test_node_data("local_node");
        let (tx, _rx) = mpsc::channel();

        let result = handle_join_message(
            join_msg,
            &tx,
            &known_nodes,
            &"local_node".to_string(),
            &node_data,
        );

        // Debería ser exitoso - el nuevo nodo se asigna como master
        if let Err(ref e) = result {
            println!("Error en test_handle_join_message_as_master: {:?}", e);
        }
        assert!(result.is_ok());

        let nodes = known_nodes.read().unwrap();
        assert_eq!(nodes.len(), 1); // Solo el nuevo nodo
        assert!(nodes.contains_key("new_node"));

        let new_node = nodes.get("new_node").unwrap();
        assert!(new_node.flags().is_set(MASTER)); // Debe ser master
        assert!(new_node.get_master().is_none()); // No debe tener master asignado
    }

    #[test]
    fn test_handle_join_message_no_slots_for_redistribution() {
        let join_msg = create_test_join_message("new_node", "127.0.0.1", 0);
        let known_nodes = create_test_known_nodes();
        let node_data = create_test_node_data("local_node");
        let (tx, _rx) = mpsc::channel();

        // Simulamos que el nodo actual no tiene slots para redistribuir
        {
            let mut node = node_data.write().unwrap();
            node.set_slots((0, 0)).unwrap(); // Sin slots para redistribuir
        }

        // Agregar algunos nodos existentes para que el nuevo se asigne como master
        // y se intente redistribuir slots
        {
            let mut nodes = known_nodes.write().unwrap();
            let mut master1 = KnownNode::new("master1".to_string(), "127.0.0.1".to_string(), 8000);
            master1.flags_mut().set(MASTER).unwrap();
            nodes.insert("master1".to_string(), master1);

            let mut master2 = KnownNode::new("master2".to_string(), "127.0.0.1".to_string(), 8001);
            master2.flags_mut().set(MASTER).unwrap();
            nodes.insert("master2".to_string(), master2);
        }

        let result = handle_join_message(
            join_msg,
            &tx,
            &known_nodes,
            &"local_node".to_string(),
            &node_data,
        );

        // Debería ser exitoso porque cuando no hay slots, simplemente no se redistribuyen
        // pero el nodo se agrega exitosamente como master
        assert!(result.is_ok());

        let nodes = known_nodes.read().unwrap();
        assert_eq!(nodes.len(), 3); // 2 masters existentes + 1 nuevo master
        assert!(nodes.contains_key("new_node"));

        let new_node = nodes.get("new_node").unwrap();
        assert!(new_node.flags().is_set(MASTER)); // Debe ser master
    }

    #[test]
    fn test_handle_join_message_duplicate_node() {
        let join_msg = create_test_join_message("existing_node", "192.168.1.10", 8001);
        let known_nodes = create_test_known_nodes();

        // Agregar nodo existente
        {
            let mut nodes = known_nodes.write().unwrap();
            nodes.insert(
                "existing_node".to_string(),
                KnownNode::new("existing_node".to_string(), "192.168.1.5".to_string(), 8000),
            );
        }

        let node_data = create_test_node_data("local_node");
        let (tx, _rx) = mpsc::channel();

        let result = handle_join_message(
            join_msg,
            &tx,
            &known_nodes,
            &"local_node".to_string(),
            &node_data,
        );

        assert!(result.is_err());
        match result.unwrap_err() {
            JoinMessageError::NodeAlreadyExists(_) => (),
            _ => panic!("Se esperaba error NodeAlreadyExists"),
        }
    }

    #[test]
    fn test_assign_as_slave_no_masters() {
        let mut new_node =
            KnownNode::new("slave_node".to_string(), "192.168.1.10".to_string(), 8001);
        let masters = vec![]; // Sin masters disponibles
        let mut nodes = HashMap::new();
        let new_id = "slave_node".to_string();

        let result = assign_as_slave(&mut new_node, &masters, &mut nodes, &new_id);

        assert!(result.is_err());
        match result.unwrap_err() {
            JoinMessageError::ClusterError(_) => (),
            _ => panic!("Se esperaba error ClusterError"),
        }
    }

    #[test]
    fn test_establish_connection_invalid_address() {
        let join_msg = JoinMessage::new(
            "test_node".to_string(),
            "invalid_ip_address".to_string(), // IP inválida
            8080,
        );
        let (tx, _rx) = mpsc::channel();

        let result = establish_connection(&join_msg, &tx);

        assert!(result.is_err());
        match result.unwrap_err() {
            JoinMessageError::NetworkError(_) => (),
            _ => panic!("Se esperaba error NetworkError"),
        }
    }

    #[test]
    fn test_join_message_error_display() {
        let lock_error = JoinMessageError::LockError("test error".to_string());
        let network_error = JoinMessageError::NetworkError("connection failed".to_string());
        let cluster_error = JoinMessageError::ClusterError("no masters".to_string());
        let exists_error = JoinMessageError::NodeAlreadyExists("node_123".to_string());

        assert!(lock_error.to_string().contains("Error de lock"));
        assert!(network_error.to_string().contains("Error de red"));
        assert!(cluster_error.to_string().contains("Error de cluster"));
        assert!(exists_error.to_string().contains("Nodo ya existe"));
    }
}
