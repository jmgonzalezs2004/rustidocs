//! Módulo encargado del procesamiento de mensajes gossip entrantes.
//!
//! Este módulo contiene la lógica para procesar mensajes de gossip recibidos
//! de otros nodos del cluster, actualizando la información de nodos conocidos
//! y enviando notificaciones de nuevos nodos descubiertos.

use crate::cluster::state::node_data::NodeData;
use crate::cluster::types::{GossipMessage, KnownNode, NodeId};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

/// Procesa un mensaje gossip recibido de otro nodo del cluster.
///
/// Esta función se encarga de deserializar el mensaje gossip entrante,
/// extraer las entradas de nodos y actualizar el estado local del cluster
/// con la nueva información de nodos.
///
/// # Argumentos
///
/// * `data` - Vector de bytes que contiene el mensaje gossip serializado
/// * `node_data_lock` - Referencia compartida al estado local del nodo
/// * `output_sender` - Canal para enviar notificaciones de nuevos nodos descubiertos
/// * `known_nodes` - Mapa compartido que mantiene la información de todos los nodos conocidos
///
/// # Retorna
///
/// * `Ok(())` - Si el mensaje se procesó correctamente
/// * `Err(String)` - Si hubo algún error durante el procesamiento
///
/// # Errores
///
/// Esta función puede fallar si:
/// - Los datos no pueden ser deserializados como un mensaje gossip válido
/// - No se puede obtener acceso de lectura/escritura a las estructuras compartidas
/// - La dirección IP de un nodo no es válida
pub fn process_gossip_msg(
    data: Vec<u8>,
    node_data_lock: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    // Deserializar el mensaje gossip desde los datos binarios
    let gossip_msg = GossipMessage::from_bytes(&data)
        .map_err(|e| format!("Error al deserializar mensaje gossip: {}", e))?;

    // Obtener las entradas de nodos del mensaje
    let entries = gossip_msg.get_entries();

    // Obtener acceso de escritura a la lista de nodos conocidos
    let mut known_nodes_guard = known_nodes
        .write()
        .map_err(|_| "Error al obtener lock de escritura en known_nodes".to_string())?;

    // Obtener acceso de lectura al estado del nodo local
    let node_data = node_data_lock
        .read()
        .map_err(|_| "Error al obtener lock de lectura en node_data".to_string())?;

    let local_node_id = node_data.get_id();

    // Procesar cada entrada del gossip
    for entry in entries {
        // Ignorar nuestra propia entrada para evitar agregarnos a nosotros mismos
        if entry.get_id() == local_node_id {
            continue;
        }

        // Actualizar nodo existente o crear uno nuevo
        if let Some(known_node) = known_nodes_guard.get_mut(&entry.get_id()) {
            // Actualizar información del nodo existente
            known_node.update(entry);
        } else {
            // Crear nuevo nodo y agregarlo a la lista de nodos conocidos
            let new_node = create_and_register_new_node(entry, &output_sender)?;
            known_nodes_guard.insert(new_node.get_id(), new_node);
        }
    }

    Ok(())
}

/// Crea un nuevo nodo conocido y envía una notificación sobre su descubrimiento.
///
/// Esta función auxiliar se encarga de:
/// 1. Crear una nueva instancia de `KnownNode` basada en la entrada del gossip
/// 2. Validar que la dirección IP sea parseable
/// 3. Enviar una notificación al sistema sobre el nuevo nodo descubierto
///
/// # Argumentos
///
/// * `entry` - La entrada del gossip que contiene la información del nuevo nodo
/// * `output_sender` - Canal para enviar la notificación del nuevo nodo
///
/// # Retorna
///
/// * `Ok(KnownNode)` - El nuevo nodo creado y listo para ser registrado
/// * `Err(String)` - Si hay un error al parsear la dirección o enviar la notificación
///
/// # Errores
///
/// Esta función puede fallar si:
/// - La dirección IP del nodo no es válida
/// - No se puede enviar la notificación por el canal
fn create_and_register_new_node(
    entry: crate::cluster::types::GossipEntry,
    output_sender: &Sender<(NodeId, SocketAddr)>,
) -> Result<KnownNode, String> {
    let node_id = entry.get_id();
    let node_ip = entry.get_ip();
    let node_port = entry.get_port();

    // Crear el nuevo nodo conocido
    let new_known_node = KnownNode::new(node_id.clone(), node_ip.clone(), node_port);

    // Construir y validar la dirección del socket
    let node_addr_str = format!("{}:{}", node_ip, node_port);
    let node_addr: SocketAddr = node_addr_str
        .parse()
        .map_err(|e| format!("Error al parsear dirección '{}': {}", node_addr_str, e))?;

    // Enviar notificación sobre el nuevo nodo descubierto
    output_sender
        .send((new_known_node.get_id(), node_addr))
        .map_err(|e| format!("Error al enviar notificación de nuevo nodo: {}", e))?;

    Ok(new_known_node)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::state::node_data::NodeData;
    use crate::cluster::types::{GossipEntry, GossipMessage};
    use crate::config::node_configs::NodeConfigs;
    use std::net::SocketAddr;
    use std::sync::mpsc;

    /// Crea un NodeData de prueba con configuración predeterminada
    fn create_test_node_data(node_id: &str) -> Arc<RwLock<NodeData>> {
        let configs = NodeConfigs::new(&"./test/test_utils/test.conf".to_string())
            .expect("No se pudo cargar la configuración de prueba");
        let node_data = NodeData::new(configs, node_id.to_string()).unwrap();
        Arc::new(RwLock::new(node_data))
    }

    /// Crea una entrada de gossip de prueba
    fn create_test_gossip_entry(node_id: &str, ip: &str, port: u16) -> GossipEntry {
        GossipEntry::new_unchecked(
            node_id.to_string(),
            ip.to_string(),
            port,
            (0, 500), // slots range
            1,        // config_epoch
            0,        // state
            0,        // role
        )
    }

    /// Crea un mensaje gossip serializado de prueba
    fn create_test_gossip_message(entries: Vec<GossipEntry>) -> Vec<u8> {
        let gossip_msg = GossipMessage::new_unchecked(
            "sender123".to_string(),
            "127.0.0.1".to_string(),
            9000,
            (0, 100),
            1,
            [0, 0], // flags
            entries,
        );
        gossip_msg.serialize()
    }

    #[test]
    fn test_process_gossip_msg_adds_new_node_successfully() {
        // Configurar el entorno de prueba
        let node_data = create_test_node_data("local_node");
        let known_nodes = Arc::new(RwLock::new(HashMap::new()));
        let (tx, rx) = mpsc::channel();

        // Crear entrada de un nodo remoto
        let remote_entry = create_test_gossip_entry("remote_node_123", "192.168.1.10", 8081);
        let gossip_data = create_test_gossip_message(vec![remote_entry]);

        // Ejecutar la función
        let result = process_gossip_msg(gossip_data, node_data, tx, known_nodes.clone());

        // Verificar resultados
        assert!(result.is_ok(), "La función debería ejecutarse sin errores");

        // Verificar que el nodo fue agregado
        let nodes = known_nodes.read().unwrap();
        assert_eq!(nodes.len(), 1, "Debería haber exactamente un nodo conocido");
        assert!(
            nodes.contains_key("remote_node_123"),
            "El nodo remoto debería estar presente"
        );

        // Verificar la notificación enviada
        let (notified_id, notified_addr) = rx.recv().unwrap();
        assert_eq!(
            notified_id, "remote_node_123",
            "El ID notificado debería coincidir"
        );
        assert_eq!(
            notified_addr,
            "192.168.1.10:8081".parse::<SocketAddr>().unwrap(),
            "La dirección notificada debería coincidir"
        );
    }

    #[test]
    fn test_process_gossip_msg_ignores_local_node() {
        // Configurar el entorno con un nodo local específico
        let node_data = create_test_node_data("local_node");
        let known_nodes = Arc::new(RwLock::new(HashMap::new()));
        let (tx, _rx) = mpsc::channel();

        // Crear entradas que incluyen el nodo local y uno remoto
        let local_entry = create_test_gossip_entry("local_node", "127.0.0.1", 8080);
        let remote_entry = create_test_gossip_entry("remote_node", "192.168.1.10", 8081);
        let gossip_data = create_test_gossip_message(vec![local_entry, remote_entry]);

        // Ejecutar la función
        let result = process_gossip_msg(gossip_data, node_data, tx, known_nodes.clone());

        // Verificar que solo el nodo remoto fue agregado
        assert!(result.is_ok());

        let nodes = known_nodes.read().unwrap();
        assert_eq!(nodes.len(), 1, "Solo debería haber un nodo (el remoto)");
        assert!(
            nodes.contains_key("remote_node"),
            "El nodo remoto debería estar presente"
        );
        assert!(
            !nodes.contains_key("local_node"),
            "El nodo local NO debería estar presente"
        );
    }

    #[test]
    fn test_process_gossip_msg_updates_existing_node() {
        // Configurar con un nodo ya existente
        let node_data = create_test_node_data("local_node");
        let known_nodes = Arc::new(RwLock::new(HashMap::new()));

        // Agregar un nodo existente manualmente
        {
            let mut nodes = known_nodes.write().unwrap();
            nodes.insert(
                "existing_node".to_string(),
                KnownNode::new(
                    "existing_node".to_string(),
                    "192.168.1.100".to_string(),
                    9000,
                ),
            );
        }

        let (tx, _rx) = mpsc::channel();

        // Crear una entrada con información actualizada del nodo existente
        let updated_entry = create_test_gossip_entry("existing_node", "192.168.1.100", 9000);
        let gossip_data = create_test_gossip_message(vec![updated_entry]);

        // Ejecutar la función
        let result = process_gossip_msg(gossip_data, node_data, tx, known_nodes.clone());

        // Verificar que el nodo sigue existiendo (fue actualizado)
        assert!(result.is_ok());

        let nodes = known_nodes.read().unwrap();
        assert_eq!(nodes.len(), 1, "Debería seguir habiendo un nodo");
        assert!(
            nodes.contains_key("existing_node"),
            "El nodo existente debería seguir presente"
        );
    }

    #[test]
    fn test_process_gossip_msg_handles_invalid_data() {
        // Configurar el entorno
        let node_data = create_test_node_data("local_node");
        let known_nodes = Arc::new(RwLock::new(HashMap::new()));
        let (tx, _rx) = mpsc::channel();

        // Datos inválidos que no pueden ser deserializados
        let invalid_data = vec![1, 2, 3, 4, 5];

        // Ejecutar la función
        let result = process_gossip_msg(invalid_data, node_data, tx, known_nodes);

        // Verificar que falla apropiadamente
        assert!(
            result.is_err(),
            "La función debería fallar con datos inválidos"
        );
        assert!(
            result.unwrap_err().contains("deserializar"),
            "El error debería mencionar problemas de deserialización"
        );
    }

    #[test]
    fn test_process_gossip_msg_handles_multiple_nodes() {
        // Configurar el entorno
        let node_data = create_test_node_data("local_node");
        let known_nodes = Arc::new(RwLock::new(HashMap::new()));
        let (tx, rx) = mpsc::channel();

        // Crear múltiples entradas de nodos
        let entries = vec![
            create_test_gossip_entry("node_1", "192.168.1.1", 8001),
            create_test_gossip_entry("node_2", "192.168.1.2", 8002),
            create_test_gossip_entry("node_3", "192.168.1.3", 8003),
        ];
        let gossip_data = create_test_gossip_message(entries);

        // Ejecutar la función
        let result = process_gossip_msg(gossip_data, node_data, tx, known_nodes.clone());

        // Verificar que todos los nodos fueron agregados
        assert!(result.is_ok());

        let nodes = known_nodes.read().unwrap();
        assert_eq!(nodes.len(), 3, "Deberían haberse agregado tres nodos");
        assert!(nodes.contains_key("node_1"));
        assert!(nodes.contains_key("node_2"));
        assert!(nodes.contains_key("node_3"));

        // Verificar que se enviaron tres notificaciones
        for _i in 1..=3 {
            let (notified_id, _) = rx.recv().unwrap();
            assert!(
                notified_id.starts_with("node_"),
                "El ID debería corresponder a un nodo"
            );
        }
    }

    #[test]
    fn test_create_and_register_new_node_success() {
        // Configurar el entorno
        let (tx, rx) = mpsc::channel();
        let entry = create_test_gossip_entry("test_node", "10.0.0.1", 7000);

        // Ejecutar la función
        let result = create_and_register_new_node(entry, &tx);

        // Verificar el resultado
        assert!(result.is_ok());
        let new_node = result.unwrap();
        assert_eq!(new_node.get_id(), "test_node");

        // Verificar la notificación
        let (notified_id, notified_addr) = rx.recv().unwrap();
        assert_eq!(notified_id, "test_node");
        assert_eq!(
            notified_addr,
            "10.0.0.1:7000".parse::<SocketAddr>().unwrap()
        );
    }

    #[test]
    fn test_create_and_register_new_node_invalid_ip() {
        // Configurar con IP inválida
        let (tx, _rx) = mpsc::channel();
        let entry = GossipEntry::new_unchecked(
            "test_node".to_string(),
            "invalid_ip_address".to_string(), // IP inválida
            7000,
            (0, 100),
            1,
            0,
            0,
        );

        // Ejecutar la función
        let result = create_and_register_new_node(entry, &tx);

        // Verificar que falla apropiadamente
        assert!(result.is_err());
        let error = result.unwrap_err();
        assert!(
            error.contains("parsear dirección"),
            "El error debería mencionar problemas de parseo"
        );
        assert!(
            error.contains("invalid_ip_address"),
            "El error debería incluir la IP inválida"
        );
    }
}
