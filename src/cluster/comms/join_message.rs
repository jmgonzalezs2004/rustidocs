use crate::cluster::state::flags::{NodeFlags, CONNECTED, FAIL, HANDSHAKE};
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
    net::SocketAddr,
    sync::{Arc, RwLock, mpsc::Sender},
};
use std::sync::RwLockWriteGuard;

static MAX_AMOUNT_MASTERS: usize = 3;

pub fn process_join_msg(
    message: NodeMessage,
    node_data: &Arc<RwLock<NodeData>>,
    output_sender: &Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let join_msg = JoinMessage::from_bytes(&message.get_payload())
        .map_err(|_| "Error when processing the join message".to_string())?;
    //println!("JoinMessage recibido: {:?}", join_msg);
    handle_join_message(join_msg, output_sender, known_nodes, node_data);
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
    node_data_lock: &Arc<RwLock<NodeData>>,
) {
    let mut nodes = known_nodes.write().unwrap();
    let new_node_id = join_msg.get_id();
    if nodes.contains_key(&new_node_id) {
        println!("[CLUSTER] Nodo {} ya estaba registrado, se ignora", new_node_id);
        return;
    }

    // Insertar nuevo nodo
    let mut new_node = KnownNode::new(join_msg.get_id(), join_msg.get_ip(), join_msg.get_port());
    new_node.get_flags_mut().set(CONNECTED);
    new_node.get_flags_mut().set(HANDSHAKE);
    let masters: Vec<_> = nodes
        .values()
        .filter(|n| n.get_flags().is_set(MASTER))
        .cloned()
        .collect();
    println!(
        "[CLUSTER] Nodo {} se une. Total actuales: {} nodos, {} masters",
        new_node_id,
        nodes.len(),
        masters.len()
    );

    let addr_str = format!("{}:{}", join_msg.get_ip(), join_msg.get_port());
    let addr = addr_str.parse().unwrap();
    let node_data = node_data_lock.read().unwrap();
    
    // Reviso de todos esos masters los que siguen conectados...
    let total_masters: Vec<&KnownNode> = masters.iter().filter(|n: &&KnownNode| !n.get_flags().is_set(FAIL)).collect();
    // Me agrego si soy un master
    let total_valid_masters = total_masters.len() + if NodeFlags::state_contains(node_data.get_state(), MASTER) { 1 } else { 0 };
    drop(node_data);

    // Decisión: master o slave
    if total_valid_masters < MAX_AMOUNT_MASTERS {
        // Si hay menos de 3 nodos en total, lo asignamos como master
        println!("[CLUSTER] Node {} assigned as MASTER", new_node_id);
        new_node.get_flags_mut().set(MASTER);
        // Redistribuir slots entre los masters
        let rehash_msg = rehash(&mut nodes, &node_data_lock, join_msg.clone());
        let _ = output_sender.send((new_node_id.clone(), addr, Some(rehash_msg.serialize())));
    } else {
        // Si ya hay suficientes masters, asignar como slave
        new_node.get_flags_mut().set(SLAVE);
        if masters.is_empty() {
            println!(
                "[CLUSTER] Error - Not enough MASTERS, assigning {} as SLAVE",
                new_node_id
            );
            return;
        }
        let master_refs: Vec<_> = masters.iter().collect();
        join_slave(
            &node_data_lock,
            &mut new_node,
            &master_refs,
            &mut *nodes,
            &output_sender,
        );
    }
    nodes.insert(new_node_id.clone(), new_node);
    println!("[CLUSTER] New node added {}", join_msg.node_id);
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
    nodes: &mut RwLockWriteGuard<HashMap<NodeId, KnownNode>>,
    actual_node: &Arc<RwLock<NodeData>>,
    join_msg: JoinMessage,
) -> NodeMessage {
    let mut myself = actual_node.write().unwrap();
    let mut my_slots = myself.get_slots();
    let aux = my_slots.1;
    let half = myself.get_slots_len() / 2;
    my_slots.1 = my_slots.0 + half;
    let new_node_slots = (my_slots.1 + 1, aux);

    myself.set_slots(my_slots);
    myself.add_cepoch();

    // Asignar al nuevo nodo
    if let Some(new_node) = nodes.get_mut(&join_msg.node_id) {
        new_node.set_hash_slots(new_node_slots);
    }

    println!(
        "[CLUSTER] Slots {} reassigned to {}",
        new_node_slots.1 - new_node_slots.0,
        join_msg.get_id(),
    );

    let start = new_node_slots.0;
    let end = new_node_slots.1;

    let rehash_msg = RehashMessage::new(join_msg.get_id(), MASTER, start, end, "".to_string());
    let rehash_bytes = rehash_msg.serialize();

    let aux = NodeMessage::new(
        myself.get_id(),
        myself.get_ip(),
        myself.get_port(),
        REHASH_TYPE,
        rehash_bytes.len() as u16,
        rehash_bytes,
    );
    aux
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
    node_data_lock: &Arc<RwLock<NodeData>>,
    new_node: &mut KnownNode,
    masters: &[&KnownNode],
    nodes: &mut HashMap<NodeId, KnownNode>,
    output_sender: &Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
) {
    let master_id = get_master_with_least_slaves(nodes, node_data_lock).unwrap();
    println!(
        "[CLUSTER] Nodo {} asignado como SLAVE de {}",
        new_node.get_id(), master_id
    );

    new_node.get_flags_mut().set(SLAVE);
    new_node.set_master(Some(master_id.clone()));

    if let Some(master_node) = nodes.get_mut(&master_id) {
        let before = master_node.get_replicas().len();
        master_node.add_replica(new_node.get_id());
        let after = master_node.get_replicas().len();
        println!(
            "[CLUSTER] Master {} ahora tiene {} réplicas (antes tenía {})",
            master_id, after, before
        );

        let slots = master_node.get_slots();
        let rehash_msg =
            RehashMessage::new(new_node.get_id(), SLAVE, slots.0, slots.1, master_id.clone());
        let rehash_bytes = rehash_msg.serialize();
        let rehash_bytes_len = rehash_bytes.len() as u16;
        let node_data = node_data_lock.read().unwrap();
        let new_node_addr = SocketAddr::new(new_node.get_addr().ip(), new_node.get_addr().port());

        let msg = NodeMessage::new(
            node_data.get_id(),
            node_data.get_ip(),
            node_data.get_port(),
            REHASH_TYPE,
            rehash_bytes_len,
            rehash_bytes,
        );

        let _ = output_sender.send((new_node.get_id(), new_node_addr, Some(msg.serialize())));
    }
}

fn get_master_with_least_slaves(nodes: &HashMap<NodeId, KnownNode>, node_data_lock: &Arc<RwLock<NodeData>>) -> Option<NodeId> {
    let mut master_counts: HashMap<NodeId, usize> = HashMap::new();
    let node_data = node_data_lock.read().unwrap();
    if NodeFlags::state_contains(node_data.get_state(), MASTER) {
        master_counts.insert(node_data.get_id(), 0);
    }
    drop(node_data);
    for (node_id, data) in nodes.iter() {
        if data.is_master() {
            master_counts.insert(node_id.clone(), 0);
        }
    }

    for (_, node) in nodes.iter() {
        if let Some(master_id) = node.get_master_id() {
            if let Some(count) = master_counts.get_mut(&master_id.clone()) {
                *count += 1;
            }
        }
    }

    master_counts
        .into_iter()
        .min_by_key(|&(_, count)| count)
        .map(|(master_id, _)| master_id)
}