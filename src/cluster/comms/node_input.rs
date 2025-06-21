//! Módulo encargado del procesamiento de conexiones y mensajes de comunicación internodal.
//!
//! Este módulo implementa la lógica para recibir, procesar y responder a diferentes tipos
//! de mensajes en el cluster, incluyendo gossip, join y rehash. Maneja las conexiones TCP
//! entrantes y el despacho de mensajes a los procesadores correspondientes.

// IMPORTS
use crate::cluster::comms::gossip_receiver::process_gossip_msg;
use crate::cluster::state::node_data::NodeData;
use crate::cluster::types::NodeMessage;
use crate::pubsub::PubSubMessage;
use crate::{
    cluster::{
        comms::join_message::{JoinMessage, handle_join_message},
        sharding::rehash_message::RehashMessage,
        types::{
            GOSSIP_TYPE, GossipMessage, JOIN_TYPE, KnownNode, NodeId, PUBSUB_TYPE, REHASH_TYPE,
        },
    },
    config::node_configs::NodeConfigs,
    pubsub::ClusterCommunicationManager,
};
use std::sync::RwLockWriteGuard;
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{Arc, RwLock, mpsc::Sender},
    thread,
};
// TODO: estaría bueno poner la lógica de cada tipo de mensaje en una estructura
// separada, para que node_input.rs no tenga toda la implementación de los mensajes,
// sino que solo se encargue de recibirlos y despacharlos a la estructura correspondiente.

/// Errores específicos del procesamiento de entrada de nodos.
#[derive(Debug, PartialEq)]
pub enum NodeInputError {
    /// Error de conexión de red
    NetworkError(String),
    /// Error al procesar mensaje
    MessageProcessingError(String),
    /// Tipo de mensaje no reconocido
    UnknownMessageType(u8),
    /// Error al procesar mensaje pub/sub
    PubSubError(String),
}

impl std::fmt::Display for NodeInputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeInputError::NetworkError(msg) => write!(f, "Error de red: {}", msg),
            NodeInputError::MessageProcessingError(msg) => {
                write!(f, "Error procesando mensaje: {}", msg)
            }
            NodeInputError::UnknownMessageType(msg_type) => {
                write!(f, "Tipo de mensaje desconocido: {}", msg_type)
            }
            NodeInputError::PubSubError(msg) => {
                write!(f, "Error procesando mensaje pub/sub: {}", msg)
            }
        }
    }
}

impl std::error::Error for NodeInputError {}

/// Inicia el servidor de escucha para comunicación internodal.
///
/// Esta función establece un servidor TCP que escucha conexiones entrantes
/// de otros nodos del cluster. Para cada conexión, crea un hilo separado
/// que maneja la comunicación con ese nodo.
///
/// # Argumentos
///
/// * `configs` - Configuración del nodo local
/// * `node_data` - Estado compartido del nodo local
/// * `output_sender` - Canal para notificar nuevas conexiones salientes
/// * `known_nodes` - Mapa compartido de nodos conocidos en el cluster
/// * `pubsub_sender` - Canal para notificar mensajes pub/sub
///
/// # Comportamiento
///
/// - Escucha en `ip:puerto+10000` (puerto de comunicación internodal)
/// - Crea un hilo por cada conexión entrante
/// - Maneja errores de conexión de forma robusta
///
/// # Panics
///
/// Esta función puede hacer panic si no puede parsear la dirección o
/// establecer el listener TCP.
pub fn start_listening(
    configs: NodeConfigs,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    pubsub_sender: Sender<PubSubMessage>,
) {
    let addr = configs.get_addr();
    let port = addr.port();
    let ip = addr.ip();
    let id = configs.get_id();

    let node_ip_str = format!("{}:{}", ip, port + 10000);
    let node_addr: SocketAddr = node_ip_str
        .parse()
        .expect("Error al parsear dirección del nodo");

    let listener = TcpListener::bind(node_addr).expect("Error al establecer listener TCP");

    println!(
        "[NODE_INPUT] Escuchando comunicación internodal en: {}",
        node_addr
    );

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let peer_addr = match stream.peer_addr() {
                    Ok(addr) => addr,
                    Err(e) => {
                        eprintln!("[NODE_INPUT] Error obteniendo dirección del peer: {}", e);
                        continue;
                    }
                };

                println!("[NODE_INPUT] Nueva conexión desde: {}", peer_addr);

                let node_data_clone = node_data.clone();
                let output_sender_clone = output_sender.clone();
                let known_nodes_clone = known_nodes.clone();
                let id_clone = id.clone();
                let pubsub_sender_clone = pubsub_sender.clone();

                thread::spawn(move || {
                    if let Err(e) = handle_connection(
                        stream,
                        id_clone,
                        node_data_clone,
                        output_sender_clone,
                        known_nodes_clone,
                        peer_addr,
                        pubsub_sender_clone,
                    ) {
                        eprintln!(
                            "[NODE_INPUT] Error manejando conexión desde {}: {}",
                            peer_addr, e
                        );
                    }
                });
            }
            Err(e) => {
                eprintln!("[NODE_INPUT] Error aceptando conexión: {}", e);
            }
        }
    }
}

/// Maneja una conexión TCP individual con otro nodo.
///
/// Esta función procesa una conexión entrante de forma continua,
/// leyendo y procesando mensajes hasta que la conexión se cierre.
///
/// # Argumentos
///
/// * `stream` - Stream TCP de la conexión
/// * `node_id` - ID del nodo local
/// * `node_data` - Estado compartido del nodo local
/// * `output_sender` - Canal para notificar conexiones salientes
/// * `known_nodes` - Mapa de nodos conocidos
/// * `src_addr` - Dirección del nodo remoto
/// * `pubsub_sender` - Canal para notificar mensajes pub/sub
///
/// # Retorna
///
/// * `Ok(())` - Conexión manejada exitosamente
/// * `Err(NodeInputError)` - Error durante el manejo de la conexión
///
/// # Comportamiento
///
/// - Lee mensajes de forma continua usando peek para detectar datos
/// - Procesa cada mensaje usando `read_stream`
/// - Se cierra cuando no hay más datos o ocurre un error
fn handle_connection(
    stream: TcpStream,
    node_id: NodeId,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    src_addr: SocketAddr,
    pubsub_sender: Sender<PubSubMessage>,
) -> Result<(), NodeInputError> {
    println!("[NODE_INPUT] Procesando conexión desde: {}", src_addr);

    let mut buffer = BufReader::new(&stream);

    loop {
        // Usar peek para verificar si hay datos disponibles
        let mut peek_buf = [0u8; 1];
        match buffer.get_ref().peek(&mut peek_buf) {
            Ok(0) => {
                // No hay datos disponibles, esperar un poco
                thread::sleep(std::time::Duration::from_millis(10));
                continue;
            }
            Ok(_) => {
                // Hay datos disponibles, procesar
                read_stream(
                    &mut buffer,
                    node_id.clone(),
                    &node_data,
                    &output_sender,
                    &known_nodes,
                    &src_addr,
                    &pubsub_sender,
                )?;
            }
            Err(e) => {
                return Err(NodeInputError::NetworkError(format!(
                    "Error al hacer peek en el stream: {}",
                    e
                )));
            }
        }
    }
}

/// Lee y procesa un mensaje completo del stream TCP.
///
/// Esta función implementa el protocolo de mensajes internodales:
/// 1. Lee el puerto origen (2 bytes)
/// 2. Lee el tipo de mensaje (1 byte)
/// 3. Lee la longitud de datos (2 bytes)
/// 4. Lee los datos del mensaje
/// 5. Procesa el mensaje según su tipo
///
/// # Argumentos
///
/// * `buffer` - Buffer de lectura del stream TCP
/// * `node_id` - ID del nodo local
/// * `node_data` - Estado del nodo local
/// * `output_sender` - Canal para conexiones salientes
/// * `known_nodes` - Mapa de nodos conocidos
/// * `src_addr` - Dirección del nodo remoto
/// * `pubsub_sender` - Canal para notificar mensajes pub/sub
///
/// # Retorna
///
/// * `Ok(())` - Mensaje procesado exitosamente
/// * `Err(NodeInputError)` - Error durante la lectura o procesamiento
///
/// # Protocolo de Mensaje
///
/// ```text
/// [puerto_origen: 2 bytes][tipo: 1 byte][longitud: 2 bytes][datos: N bytes]
/// ```
fn read_stream(
    buffer: &mut BufReader<&TcpStream>,
    node_id: NodeId,
    node_data: &Arc<RwLock<NodeData>>,
    output_sender: &Sender<(NodeId, SocketAddr)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    src_addr: &SocketAddr,
    pubsub_sender: &Sender<PubSubMessage>,
) -> Result<(), NodeInputError> {
    // Leer puerto origen (2 bytes)
    let mut src_port_bytes = [0u8; 2];
    buffer
        .read_exact(&mut src_port_bytes)
        .map_err(|e| NodeInputError::NetworkError(format!("Error leyendo puerto origen: {}", e)))?;
    let src_port = u16::from_be_bytes(src_port_bytes);

    // Construir dirección completa del origen
    let complete_src_addr: SocketAddr =
        format!("{}:{}", src_addr.ip(), src_port)
            .parse()
            .map_err(|e| {
                NodeInputError::NetworkError(format!("Error parseando dirección completa: {}", e))
            })?;

    // Leer tipo de mensaje (1 byte)
    let mut req_type_bytes = [0u8; 1];
    buffer.read_exact(&mut req_type_bytes).map_err(|e| {
        NodeInputError::NetworkError(format!("Error leyendo tipo de mensaje: {}", e))
    })?;
    let request_type = req_type_bytes[0];

    // Leer longitud de datos (2 bytes)
    let mut data_len_bytes = [0u8; 2];
    buffer.read_exact(&mut data_len_bytes).map_err(|e| {
        NodeInputError::NetworkError(format!("Error leyendo longitud de datos: {}", e))
    })?;
    let data_len = u16::from_be_bytes(data_len_bytes);

    // Leer datos del mensaje
    let mut data = vec![0u8; data_len as usize];
    buffer.read_exact(&mut data).map_err(|e| {
        NodeInputError::NetworkError(format!("Error leyendo datos del mensaje: {}", e))
    })?;

    println!(
        "[NODE_INPUT] Mensaje recibido - Puerto: {}, Tipo: {}, Longitud: {}, Datos: {:?}",
        complete_src_addr, request_type, data_len, data
    );

    // Procesar el mensaje según su tipo
    process_message(
        request_type,
        data,
        node_id,
        node_data.clone(),
        output_sender.clone(),
        known_nodes.clone(),
        *src_addr,
        pubsub_sender.clone(),
    )
}

/// Procesa un mensaje según su tipo.
///
/// Esta función actúa como dispatcher, dirigiendo cada mensaje
/// al procesador específico según el tipo de mensaje.
///
/// # Argumentos
///
/// * `request_type` - Tipo de mensaje (GOSSIP_TYPE, JOIN_TYPE, REHASH_TYPE)
/// * `data` - Datos del mensaje
/// * `node_id` - ID del nodo local
/// * `node_data` - Estado del nodo local
/// * `output_sender` - Canal para conexiones salientes
/// * `known_nodes` - Mapa de nodos conocidos
/// * `src_addr` - Dirección del nodo remoto
/// * `pubsub_sender` - Canal para notificar mensajes pub/sub
///
/// # Retorna
///
/// * `Ok(())` - Mensaje procesado exitosamente
/// * `Err(NodeInputError)` - Error durante el procesamiento
///
/// # Tipos de Mensaje Soportados
///
/// - `GOSSIP_TYPE` - Mensajes de protocolo gossip
/// - `JOIN_TYPE` - Mensajes de solicitud de unión al cluster
/// - `REHASH_TYPE` - Mensajes de redistribución de slots
fn process_message(
    request_type: u8,
    data: Vec<u8>,
    node_id: NodeId,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    src_addr: SocketAddr,
    pubsub_sender: Sender<PubSubMessage>,
) -> Result<(), NodeInputError> {
    match request_type {
        GOSSIP_TYPE => {
            process_gossip_msg(data, node_data, output_sender, known_nodes).map_err(|e| {
                NodeInputError::MessageProcessingError(format!(
                    "Error procesando mensaje gossip: {}",
                    e
                ))
            })
        }
        JOIN_TYPE => process_join_message(data, node_id, node_data, output_sender, known_nodes)
            .map_err(|e| {
                NodeInputError::MessageProcessingError(format!(
                    "Error procesando mensaje join: {}",
                    e
                ))
            }),
        REHASH_TYPE => process_rehash_message(data, node_data, src_addr).map_err(|e| {
            NodeInputError::MessageProcessingError(format!(
                "Error procesando mensaje rehash: {}",
                e
            ))
        }),
        PUBSUB_TYPE => process_pubsub_message(data, pubsub_sender).map_err(|e| {
            NodeInputError::PubSubError(format!("Error procesando mensaje pub/sub: {}", e))
        }),
        _ => Err(NodeInputError::UnknownMessageType(request_type)),
    }
}

/// Procesa un mensaje de solicitud de unión al cluster.
///
/// Esta función deserializa el mensaje de unión y lo pasa al
/// manejador específico para incorporar el nuevo nodo al cluster.
///
/// # Argumentos
///
/// * `data` - Datos serializados del mensaje de unión
/// * `node_id` - ID del nodo local
/// * `node_data` - Estado del nodo local
/// * `output_sender` - Canal para conexiones salientes
/// * `known_nodes` - Mapa de nodos conocidos
///
/// # Retorna
///
/// * `Ok(())` - Mensaje procesado exitosamente
/// * `Err(String)` - Error durante el procesamiento
///
/// # Comportamiento
///
/// 1. Deserializa el `JoinMessage` desde los datos
/// 2. Llama a `handle_join_message` para procesar la solicitud
/// 3. Registra el resultado del procesamiento
fn process_join_message(
    data: Vec<u8>,
    node_id: NodeId,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let join_msg = JoinMessage::from_bytes(&data)
        .map_err(|e| format!("Error deserializando mensaje de unión: {}", e))?;

    println!("[NODE_INPUT] JoinMessage recibido: {:?}", join_msg);

    handle_join_message(join_msg, &output_sender, &known_nodes, &node_id, &node_data)
        .map_err(|e| format!("Error procesando mensaje de unión: {}", e))?;

    Ok(())
}

/// Envía el primer mensaje gossip a un nodo específico.
///
/// Esta función se utiliza para iniciar la comunicación gossip
/// con un nuevo nodo, enviando información sobre el estado actual
/// del nodo local.
///
/// # Argumentos
///
/// * `addr` - Dirección del nodo destino
/// * `node_data` - Estado del nodo local (con write lock)
///
/// # Retorna
///
/// * `Ok(())` - Mensaje enviado exitosamente
/// * `Err(String)` - Error durante el envío
///
/// # Comportamiento
///
/// 1. Crea un `GossipMessage` con el estado actual del nodo
/// 2. Serializa el mensaje en un `NodeMessage`
/// 3. Establece conexión TCP con el nodo destino
/// 4. Envía el mensaje serializado
pub fn send_first_gossip(
    addr: SocketAddr,
    node_data: RwLockWriteGuard<NodeData>,
) -> Result<(), String> {
    // Establecer conexión TCP
    let mut stream =
        TcpStream::connect(addr).map_err(|e| format!("Error conectando a {}: {}", addr, e))?;

    // Crear mensaje gossip con información del nodo local
    let entry = node_data.get_own_gossip_entry();
    let gossip_msg = GossipMessage::new_unchecked(
        node_data.get_id(),
        node_data.get_addr().ip().to_string(),
        node_data.get_addr().port(),
        node_data.get_slots(),
        node_data.get_cepoch(),
        [node_data.get_role(), 0],
        vec![entry],
    );

    // Serializar mensaje gossip
    let gossip_data = gossip_msg.serialize();

    // Crear mensaje de nodo con header
    let port = node_data
        .get_port()
        .parse::<u16>()
        .map_err(|e| format!("Error parseando puerto: {}", e))?;

    let node_message =
        NodeMessage::new_unchecked(port, GOSSIP_TYPE, gossip_data.len() as u16, gossip_data);

    // Enviar mensaje
    stream
        .write_all(&node_message.serialize())
        .map_err(|e| format!("Error enviando datos: {}", e))?;

    println!("[NODE_INPUT] Primer gossip enviado exitosamente a {}", addr);
    Ok(())
}

/// Procesa un mensaje de redistribución de slots (rehash).
///
/// Esta función maneja los mensajes que informan sobre cambios
/// en la asignación de slots de hash en el cluster.
///
/// # Argumentos
///
/// * `data` - Datos serializados del mensaje rehash
/// * `node_data_lock` - Estado compartido del nodo local
/// * `src_addr` - Dirección del nodo que envió el mensaje
///
/// # Retorna
///
/// * `Ok(())` - Mensaje procesado exitosamente
/// * `Err(String)` - Error durante el procesamiento
///
/// # Comportamiento
///
/// 1. Deserializa el `RehashMessage`
/// 2. Verifica si el mensaje es para este nodo
/// 3. Actualiza los slots asignados si corresponde
/// 4. Envía un gossip de confirmación al nodo origen
fn process_rehash_message(
    data: Vec<u8>,
    node_data_lock: Arc<RwLock<NodeData>>,
    src_addr: SocketAddr,
) -> Result<(), String> {
    let rehash_msg = RehashMessage::from_bytes(&data)
        .map_err(|e| format!("Error deserializando mensaje rehash: {}", e))?;

    println!("[NODE_INPUT] RehashMessage recibido: {:?}", rehash_msg);

    let mut node_data = node_data_lock
        .write()
        .map_err(|e| format!("Error obteniendo write lock: {}", e))?;

    // Verificar si el mensaje es para este nodo
    if rehash_msg.node_id == node_data.get_id() {
        // Actualizar slots asignados
        node_data
            .set_slots((rehash_msg.start_slot, rehash_msg.end_slot))
            .map_err(|e| format!("Error al actualizar slots: {}", e))?;
        println!(
            "[NODE_INPUT] Slots actualizados para nodo {}: {:?}",
            rehash_msg.node_id,
            node_data.get_slots()
        );

        // Incrementar epoch y enviar gossip de confirmación
        node_data.add_cepoch();
        send_first_gossip(src_addr, node_data)?;

        println!("[NODE_INPUT] Procesamiento de rehash completado");
        Ok(())
    } else {
        Err(format!(
            "RehashMessage no era para este nodo (esperado: {}, recibido: {})",
            node_data.get_id(),
            rehash_msg.node_id
        ))
    }
}

/// Procesa un mensaje de pub/sub entre nodos.
///
/// Esta función maneja los mensajes de comunicación pub/sub
/// que se propagan entre nodos del cluster.
///
/// # Argumentos
///
/// * `data` - Datos serializados del mensaje pub/sub
/// * `pubsub_sender` - Canal para notificar mensajes pub/sub
///
/// # Retorna
///
/// * `Ok(())` - Mensaje procesado exitosamente
/// * `Err(String)` - Error durante el procesamiento
///
/// # Comportamiento
///
/// 1. Deserializa el `PubSubMessage`
/// 2. Reenvía el mensaje al gestor de pub/sub local
/// 3. El gestor local se encarga de entregar el mensaje a los clientes suscritos
fn process_pubsub_message(
    data: Vec<u8>,
    pubsub_sender: Sender<crate::pubsub::PubSubMessage>,
) -> Result<(), String> {
    // Deserializar directamente el mensaje pub/sub
    let pubsub_msg = ClusterCommunicationManager::deserialize_pubsub_message(&data)
        .map_err(|e| format!("Error deserializando mensaje pub/sub: {}", e))?;

    println!("[NODE_INPUT] PubSubMessage recibido: {:?}", pubsub_msg);

    // Enviar directamente al canal pubsub_sender
    pubsub_sender
        .send(pubsub_msg)
        .map_err(|e| format!("Error enviando mensaje pub/sub: {}", e))?;

    Ok(())
}

/// Serializa un vector de bytes en un formato específico para transmisión.
///
/// Esta función convierte un vector de bytes en un formato serializado
/// que incluye información de longitud para cada elemento, facilitando
/// la reconstrucción posterior de los datos.
///
/// # Argumentos
///
/// * `vec` - Vector de bytes a serializar
///
/// # Retorna
///
/// Vector de bytes serializado con formato:
/// `[longitud_total_bits: 1 byte][longitud_elemento: 1 byte][elemento: 1 byte]...`
#[allow(dead_code)]
pub fn save_data_from_vector(vec: Vec<u8>) -> Vec<u8> {
    let mut vec_serialized: Vec<u8> = Vec::new();

    // Guardar longitud total en bits (cada byte = 8 bits)
    let len_bits = (vec.len() * 8) as u8;
    vec_serialized.extend_from_slice(&len_bits.to_be_bytes());

    // Serializar cada elemento con su longitud
    for &element in &vec {
        let elem_len_bits = 8u8; // Cada byte son 8 bits
        vec_serialized.push(elem_len_bits);
        vec_serialized.push(element);
    }

    vec_serialized
}

/// Reconstruye un vector de bytes desde su formato serializado.
///
/// Esta función deserializa un vector que fue serializado usando
/// `save_data_from_vector`, recuperando los datos originales.
///
/// # Argumentos
///
/// * `vec_serialized` - Vector serializado a reconstruir
///
/// # Retorna
///
/// Vector de bytes reconstruido, o vector vacío si hay errores.
///
/// # Comportamiento
///
/// 1. Lee la longitud total desde el primer byte
/// 2. Calcula el número de elementos
/// 3. Lee cada elemento ignorando la información de longitud
/// 4. Retorna el vector reconstruido
#[allow(dead_code)]
pub fn reconstruct_vector(vec_serialized: Vec<u8>) -> Vec<u8> {
    let mut vec_reconstructed: Vec<u8> = Vec::new();

    if vec_serialized.len() < 2 {
        return vec_reconstructed;
    }

    // Leer longitud total en bits
    let total_bits = vec_serialized[0] as usize;
    let len = total_bits / 8; // Convertir a número de bytes

    let mut index = 1;
    for _ in 0..len {
        if index + 1 >= vec_serialized.len() {
            break; // Datos insuficientes
        }

        // Saltar la longitud del elemento (no la necesitamos)
        let _elem_len_bits = vec_serialized[index];
        let elem = vec_serialized[index + 1];
        vec_reconstructed.push(elem);
        index += 2;
    }

    vec_reconstructed
}

/// Inicia la sincronización de una réplica con su master.
///
/// Esta función implementa el protocolo PSYNC de Redis para
/// sincronizar una réplica con su nodo master asignado.
///
/// # Argumentos
///
/// * `local_node_id` - ID del nodo réplica local
/// * `known_nodes` - Mapa de nodos conocidos en el cluster
///
/// # Comportamiento
///
/// 1. Busca el master asignado para este nodo
/// 2. Establece conexión TCP con el master
/// 3. Envía comando PSYNC para iniciar sincronización
/// 4. Lee respuestas del master de forma continua
/// 5. Se ejecuta en un hilo separado para no bloquear
///
/// # Nota
///
/// Esta función crea un hilo separado y no retorna errores
/// directamente. Los errores se reportan via println.
#[allow(dead_code)]
pub fn start_replica_sync(
    local_node_id: NodeId,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) {
    thread::spawn(move || {
        let (master_id, master_addr) = {
            let nodes = match known_nodes.read() {
                Ok(nodes) => nodes,
                Err(e) => {
                    eprintln!(
                        "[REPLICA {}] Error obteniendo read lock: {}",
                        local_node_id, e
                    );
                    return;
                }
            };

            let local_node = match nodes.get(&local_node_id) {
                Some(n) => n,
                None => {
                    eprintln!(
                        "[REPLICA {}] No se encontró el nodo en known_nodes",
                        local_node_id
                    );
                    return;
                }
            };

            let master_id = match local_node.get_master() {
                Some(id) => id.clone(),
                None => {
                    eprintln!("[REPLICA {}] No tiene master asignado", local_node_id);
                    return;
                }
            };

            let master_addr = match nodes.get(&master_id) {
                Some(m) => m.get_addr(),
                None => {
                    eprintln!(
                        "[REPLICA {}] No se encontró al master {} en known_nodes",
                        local_node_id, master_id
                    );
                    return;
                }
            };

            (master_id, master_addr)
        };

        println!(
            "[REPLICA {}] Conectando a master {} en {}",
            local_node_id, master_id, master_addr
        );

        // Establecer conexión con el master
        let mut stream = match TcpStream::connect(master_addr) {
            Ok(stream) => stream,
            Err(e) => {
                eprintln!(
                    "[REPLICA {}] No pudo conectar a master {} en {}: {}",
                    local_node_id, master_id, master_addr, e
                );
                return;
            }
        };

        // Enviar comando PSYNC
        let sync_command = b"PSYNC ? -1\n";
        if let Err(e) = stream.write_all(sync_command) {
            eprintln!(
                "[REPLICA {}] Error al enviar PSYNC al master {}: {}",
                local_node_id, master_id, e
            );
            return;
        }

        println!(
            "[REPLICA {}] Enviado PSYNC ? -1 a master {}",
            local_node_id, master_id
        );

        // Leer respuestas del master
        let stream_clone = match stream.try_clone() {
            Ok(stream) => stream,
            Err(e) => {
                eprintln!("[REPLICA {}] Error clonando stream: {}", local_node_id, e);
                return;
            }
        };

        let mut reader = BufReader::new(stream_clone);
        let mut line = String::new();

        while let Ok(n) = reader.read_line(&mut line) {
            if n == 0 {
                break; // Conexión cerrada
            }
            println!("[REPLICA {}] Recibido: {}", local_node_id, line.trim());
            line.clear();
        }

        println!("[REPLICA {}] Sincronización terminada", local_node_id);
    });
}

fn process_cluster_info_message(
    data: Vec<u8>,
    _node_data: Arc<RwLock<NodeData>>,
    _output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let cluster_info = String::from_utf8(data)
        .map_err(|e| format!("Error deserializando información del cluster: {}", e))?;
    let mut nodes = known_nodes
        .write()
        .map_err(|e| format!("Error al obtener write lock en known_nodes: {}", e))?;
    for line in cluster_info.lines() {
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split('|').collect();
        if parts.len() != 3 {
            continue;
        }
        let node_id = parts[0].to_string();
        let ip = parts[1].to_string();
        let port = parts[2]
            .parse::<u16>()
            .map_err(|e| format!("Error parseando puerto '{}': {}", parts[2], e))?;
        if !nodes.contains_key(&node_id) {
            let new_node = KnownNode::new(node_id.clone(), ip, port);
            nodes.insert(node_id, new_node);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    /// Crea datos de prueba para vector serialization
    fn create_test_vector() -> Vec<u8> {
        vec![1, 2, 3, 4, 5]
    }

    #[test]
    fn test_save_data_from_vector() {
        let data = create_test_vector();
        let serialized = save_data_from_vector(data.clone());

        // Verificar que la serialización no esté vacía
        assert!(!serialized.is_empty());

        // Verificar que el primer byte contenga la longitud en bits
        let expected_len_bits = (data.len() * 8) as u8;
        assert_eq!(serialized[0], expected_len_bits);

        // Verificar que la longitud total sea correcta
        // 1 byte para longitud + 2 bytes por elemento (longitud + dato)
        let expected_total_len = 1 + (data.len() * 2);
        assert_eq!(serialized.len(), expected_total_len);
    }

    #[test]
    fn test_reconstruct_vector() {
        let original_data = create_test_vector();
        let serialized = save_data_from_vector(original_data.clone());
        let reconstructed = reconstruct_vector(serialized);

        // Verificar que la reconstrucción sea idéntica al original
        assert_eq!(reconstructed, original_data);
    }

    #[test]
    fn test_reconstruct_vector_empty() {
        let empty_data = Vec::new();
        let serialized = save_data_from_vector(empty_data.clone());
        let reconstructed = reconstruct_vector(serialized);

        assert_eq!(reconstructed, empty_data);
    }

    #[test]
    fn test_reconstruct_vector_invalid_data() {
        // Datos insuficientes (menos de 2 bytes)
        let invalid_data = vec![10];
        let reconstructed = reconstruct_vector(invalid_data);

        assert!(reconstructed.is_empty());
    }

    #[test]
    fn test_save_reconstruct_roundtrip() {
        let test_cases = vec![
            vec![],
            vec![0],
            vec![255],
            vec![1, 2, 3, 4, 5],
            vec![100, 200, 50, 75, 125, 175, 225],
        ];

        for original in test_cases {
            let serialized = save_data_from_vector(original.clone());
            let reconstructed = reconstruct_vector(serialized);
            assert_eq!(
                reconstructed, original,
                "Roundtrip failed for {:?}",
                original
            );
        }
    }

    #[test]
    fn test_node_input_error_display() {
        let network_error = NodeInputError::NetworkError("connection failed".to_string());
        let msg_error = NodeInputError::MessageProcessingError("invalid format".to_string());
        let unknown_error = NodeInputError::UnknownMessageType(99);

        assert!(network_error.to_string().contains("Error de red"));
        assert!(msg_error.to_string().contains("Error procesando mensaje"));
        assert!(
            unknown_error
                .to_string()
                .contains("Tipo de mensaje desconocido")
        );
    }

    #[test]
    fn test_process_message_unknown_type() {
        let (tx_pubsub, _rx_pubsub) = mpsc::channel::<crate::pubsub::PubSubMessage>();
        let (tx_output, _rx_output) = mpsc::channel::<(String, std::net::SocketAddr)>();
        let known_nodes = Arc::new(RwLock::new(HashMap::new()));
        // Crear un NodeData mínimo para testing (puede fallar pero es solo para verificar tipos)
        let configs = match NodeConfigs::new(&"./test/test_utils/test.conf".to_string()) {
            Ok(configs) => configs,
            Err(_) => {
                return;
            } // Skip test si no hay config disponible
        };
        let node_data = Arc::new(RwLock::new(
            NodeData::new(configs, "test_node".to_string()).unwrap(),
        ));
        let src_addr = "127.0.0.1:8000".parse().unwrap();

        let result = process_message(
            255, // Tipo de mensaje no válido
            vec![1, 2, 3],
            "test_node".to_string(),
            node_data,
            tx_output,
            known_nodes,
            src_addr,
            tx_pubsub,
        );

        assert!(result.is_err());
        match result.unwrap_err() {
            NodeInputError::UnknownMessageType(255) => (),
            _ => panic!("Se esperaba UnknownMessageType"),
        }
    }
}
