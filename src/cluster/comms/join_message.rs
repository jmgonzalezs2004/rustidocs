use crate::cluster::state::flags::{ALIVE};
use crate::cluster::{
    sharding::rehash_message::RehashMessage,
    state::{
        flags::{MASTER, SLAVE},
        node_data::NodeData,
    },
    types::{KnownNode, NodeId, NodeMessage, REHASH_TYPE},
};
use std::{
    collections::HashMap,
    io::Write,
    net::SocketAddr,
    sync::{Arc, RwLock, mpsc::Sender},
};


pub fn process_join_msg(
    data: Vec<u8>,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let join_msg = JoinMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the join message".to_string())?;
    //println!("JoinMessage recibido: {:?}", join_msg);
    handle_join_message(join_msg, &output_sender, &known_nodes, &node_data);
    Ok(())
}

#[derive(Debug, Clone)]
pub struct JoinMessage {
    pub node_id: NodeId,
    pub ip: String,
    pub port: u16,
}

impl JoinMessage {
    pub fn new(node_id: NodeId, ip: String, port: u16) -> Self {
        Self { node_id, ip, port }
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }
    pub fn get_ip(&self) -> String {
        self.ip.clone()
    }
    pub fn get_port(&self) -> u16 {
        self.port
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        // Serialización básica
        let mut result = Vec::new();
        result.extend_from_slice(self.node_id.as_bytes());
        result.push(0); // Separador
        result.extend_from_slice(self.ip.as_bytes());
        result.push(0);
        result.extend_from_slice(&self.port.to_be_bytes());
        result
    }

    pub fn from_bytes(data: &[u8]) -> Result<Self, String> {
        let parts: Vec<&[u8]> = data.split(|b| *b == 0).collect();
        if parts.len() != 3 {
            println!("ERROR JOIN PARSE");
            return Err("JoinMessage: expected 3 parts".to_string());
        }
        println!("PARTS {:?}", parts);
        let node_id = String::from_utf8(parts[0].to_vec()).map_err(|e| e.to_string())?;
        let ip = String::from_utf8(parts[1].to_vec()).map_err(|e| e.to_string())?;
        let port = u16::from_be_bytes([parts[2][0], parts[2][1]]);

        Ok(Self { node_id, ip, port })
    }
}

/// Maneja la incorporación de un nuevo nodo al cluster.
///
/// Este procedimiento:
/// - Rechaza el nodo si ya está registrado.
/// - Si hay menos de 3 nodos en total, lo asigna como `MASTER` y redistribuye slots.
/// - Si ya hay suficientes masters, lo asigna como `SLAVE` de un master existente.
/// - Finalmente, registra el nodo y dispara la conexión saliente.
///
/// Parámetros:
/// - `join_msg`: mensaje recibido del nodo que desea unirse.
/// - `output_sender`: canal para notificar que se debe abrir una conexión con el nuevo nodo.
/// - `known_nodes`: hash con todos los nodos conocidos.
/// - `actual_node`: información del nodo actual (por si necesita redistribuir slots).
///
pub fn handle_join_message(
    join_msg: JoinMessage,
    output_sender: &Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data: &Arc<RwLock<NodeData>>,
) {
    let mut nodes = known_nodes.write().unwrap();
    let new_id = join_msg.get_id();
    if nodes.contains_key(&new_id) {
        println!("[CLUSTER] Nodo {} ya estaba registrado, se ignora", new_id);
        return;
    }

    // Insertar nuevo nodo
    let mut new_node = KnownNode::new(join_msg.get_id(), join_msg.get_ip(), join_msg.get_port());
    new_node.get_flags_mut().set(ALIVE);
    //new_node.get_flags_mut().set(NOADDR);
    let masters: Vec<_> = nodes
        .values()
        .filter(|n| n.get_flags().is_set(MASTER))
        .cloned()
        .collect();
    println!(
        "[CLUSTER] Nodo {} se une. Total actuales: {} nodos, {} masters",
        new_id,
        nodes.len(),
        masters.len()
    );

    // Decisión: master o slave
    if nodes.len() < 3 {
        // Si hay menos de 3 nodos en total, lo asignamos como master
        println!("[CLUSTER] Nodo {} asignado como MASTER", new_id);
        new_node.get_flags_mut().set(MASTER);

        // Redistribuir slots entre los masters
        rehash(&mut *nodes, &node_data, join_msg.clone());
    } else {
        // Si ya hay suficientes masters, asignar como slave
        new_node.get_flags_mut().set(SLAVE);
        if masters.is_empty() {
            println!(
                "[CLUSTER] Error: No hay masters disponibles para asignar réplica a {}",
                new_id
            );
            return;
        }

        let master_refs: Vec<_> = masters.iter().collect();
        join_slave(new_id.clone(), &mut new_node, &master_refs, &mut *nodes);
    }

    nodes.insert(new_id.clone(), new_node);

    let addr_str = format!("{}:{}", join_msg.ip, join_msg.port);
    let addr = addr_str.parse().unwrap();
    let _ = output_sender.send((join_msg.get_id(), addr, None));

    println!("Nuevo nodo agregado: {}", join_msg.node_id);
}

/*
 * Redistribuye los hash slots entre el nodo actual y un nuevo nodo que se une al cluster.
 *
 * Este procedimiento:
 * - Toma la mitad de los slots del nodo actual.
 * - Asigna esos slots al nuevo nodo.
 * - Actualiza localmente los rangos de slots de ambos nodos.
 * - Envía un mensaje `RehashMessage` al nuevo nodo para notificarle los slots asignados.
 *
 * Parámetros:
 * - `new_node`: referencia mutable al nuevo nodo que se incorpora al cluster.
 * - `nodes`: mapa mutable de nodos conocidos, usado para actualizar el nuevo nodo.
 * - `actual_node`: referencia al estado del nodo actual, usado para redistribuir slots.
 * - `join_msg`: mensaje original de unión del nuevo nodo, con sus datos de red.
 * - `output_sender`: canal que podría usarse para disparar comunicaciones (no se usa en esta función, pero se deja por consistencia).
*/
fn rehash(
    nodes: &mut HashMap<NodeId, KnownNode>,
    actual_node: &Arc<RwLock<NodeData>>,
    join_msg: JoinMessage,
) {
    let mut myself = actual_node.write().unwrap();
    let mut my_slots = myself.get_slots(); //8-16
    let aux = my_slots.1; // 16
    let half = myself.get_slots_len() / 2; // 4
    my_slots.1 = my_slots.0 + half; // 8+4 - 12 (8, 12)
    let new_node_slots = (my_slots.1 + 1, aux); // (12, 16)

    // Update my own slots
    myself.set_slots(my_slots);
    myself.add_cepoch();

    // Asignar al nuevo nodo
    if let Some(new_node) = nodes.get_mut(&join_msg.node_id) {
        new_node.set_hash_slots(new_node_slots);
    }

    println!(
        "Rehashing: asigné {} slots a {}",
        new_node_slots.1 - new_node_slots.0,
        join_msg.node_id
    );

    if new_node_slots.0 < new_node_slots.1 {
        let start = new_node_slots.0;
        let end = new_node_slots.1;

        let rehash_msg = RehashMessage::new(join_msg.node_id.clone(), start, end);
        let rehash_bytes = rehash_msg.to_bytes();

        let aux = NodeMessage::new(
            myself.get_addr().port(),
            REHASH_TYPE,
            rehash_bytes.len() as u16,
            rehash_bytes,
        );

        // Enviar tipo + tamaño + mensaje
        //let mut full_msg = vec![REHASH_TYPE];
        //let len = rehash_bytes.len() as u16;
        //full_msg.extend_from_slice(&len.to_be_bytes());
        //full_msg.extend_from_slice(&rehash_bytes);

        // TCP al nuevo nodo
        let addr_str = format!("{}:{}", join_msg.get_ip(), join_msg.get_port());
        if let Ok(socket_addr) = addr_str.parse::<SocketAddr>() {
            if let Ok(mut stream) = std::net::TcpStream::connect(socket_addr) {
                if let Err(e) = stream.write_all(&aux.serialize()) {
                    println!("Error enviando RehashMessage a {}: {}", join_msg.node_id, e);
                } else {
                    println!(
                        "RehashMessage enviado a {}: {:?}",
                        join_msg.node_id, rehash_msg
                    );
                }
            } else {
                println!(
                    "No se pudo conectar con el nuevo nodo {} para enviar RehashMessage",
                    join_msg.node_id
                );
            }
        } else {
            println!(
                "No se pudo parsear la dirección del nuevo nodo {} para enviar RehashMessage",
                join_msg.node_id
            );
        }
    } else {
        println!(
            "No hay slots para asignar al nuevo nodo {}",
            join_msg.node_id
        );
    }
}

/*
 * Asigna un nodo nuevo como réplica (SLAVE) de uno de los masters existentes.
 *
 * Este procedimiento:
 * - Selecciona un master de forma balanceada (round-robin).
 * - Marca al nuevo nodo como SLAVE.
 * - Establece en el nuevo nodo su master asignado.
 * - Agrega el nuevo nodo a la lista de réplicas del master correspondiente.
 *
 * Parámetros:
 * - `new_id`: ID del nodo que se está incorporando.
 * - `new_node`: referencia mutable al nuevo nodo a configurar como SLAVE.
 * - `masters`: lista de referencias a los nodos master actualmente activos.
 * - `nodes`: mapa de nodos conocidos, usado para actualizar el nodo master.
 */
fn join_slave(
    new_id: NodeId,
    new_node: &mut KnownNode,
    masters: &[&KnownNode],
    nodes: &mut HashMap<NodeId, KnownNode>,
) {
    let master_index = nodes.len() % masters.len();
    let master_id = masters[master_index].get_id();
    println!(
        "[CLUSTER] Nodo {} asignado como SLAVE de {}",
        new_id, master_id
    );

    new_node.get_flags_mut().set(SLAVE);
    new_node.set_master(Some(master_id.clone()));

    if let Some(master_node) = nodes.get_mut(&master_id) {
        let before = master_node.get_replicas().len();
        master_node.add_replica(new_id.clone());
        let after = master_node.get_replicas().len();
        println!(
            "[CLUSTER] Master {} ahora tiene {} réplicas (antes tenía {})",
            master_id, after, before
        );
    }
}
