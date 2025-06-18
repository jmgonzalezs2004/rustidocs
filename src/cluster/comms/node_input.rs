//! Funciones relacionadas con el procesamiento de las conexiones
//! y los mensajes propios de la comunicación internodal.

// IMPORTS
use crate::cluster::comms::gossip_receiver::process_gossip_msg;
use crate::cluster::state::node_data::NodeData;
use crate::cluster::types::NodeMessage;
use crate::{
    cluster::{
        comms::join_message::{JoinMessage, handle_join_message},
        sharding::rehash_message::RehashMessage,
        types::{GOSSIP_TYPE, JOIN_TYPE, KnownNode, NodeId, REHASH_TYPE},
    },
    config::node_configs::NodeConfigs,
};
use std::sync::RwLockWriteGuard;
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    str::FromStr,
    sync::{Arc, RwLock, mpsc::Sender},
    thread,
};
use crate::cluster::comms::gossip_message::GossipMessage;
use crate::cluster::time_tracker::TimeTracker;
// TODO: estaría bueno poner la lógica de cada tipo de mensaje en una estructura
// separada, para que node_input.rs no tenga toda la implementación de los mensajes,
// sino que solo se encargue de recibirlos y despacharlos a la estructura correspondiente.

pub fn start_listening(
    //TODO: Orden de las llamadas, afecta
    configs: NodeConfigs,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    pong_sender: Sender<(NodeId, Vec<u8>)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    tracker_lock: Arc<RwLock<TimeTracker>>,
) {
    let addr = configs.get_addr();
    let port = addr.port();
    let ip = addr.ip();
    let id = configs.get_id();

    let node_ip_str = format!("{}:{}", ip, port + 10000);
    let node_addr: SocketAddr = node_ip_str.parse().unwrap();

    let listener = TcpListener::bind(node_addr).unwrap();
    println!("Listening node communication on: {}", node_addr);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("Nuevo stream con: {}", stream.peer_addr().unwrap());
                let node_data_aux = node_data.clone();
                let output_sender_aux = output_sender.clone();
                let pong_sender_aux = pong_sender.clone();
                let known_nodes_aux = known_nodes.clone();
                let id_aux = id.clone();
                let addr_aux = stream.peer_addr().unwrap();
                let tracker_lock_aux = tracker_lock.clone();
                thread::spawn(move || {
                    handle_connection(
                        stream,
                        id_aux,
                        node_data_aux,
                        output_sender_aux,
                        pong_sender_aux,
                        known_nodes_aux,
                        addr_aux,
                        tracker_lock_aux,
                    );
                });
            }
            Err(e) => {
                println!("Connection failed: {}", e);
            }
        }
    }
}

fn handle_connection(
    stream: TcpStream,
    node_id: NodeId,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    pong_sender: Sender<(NodeId, Vec<u8>)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    src_addr: SocketAddr,
    tracker_lock: Arc<RwLock<TimeTracker>>,
) {
    println!("Node connected from: {}", stream.peer_addr().unwrap());

    let mut buffer = BufReader::new(&stream);
    loop {
        let mut peek_buf = [0u8; 1];
        match buffer.get_ref().peek(&mut peek_buf) {
            Ok(0) => {
                // El cliente no ha mandado nada todavía
                thread::sleep(std::time::Duration::from_millis(10));
                continue;
            }
            Ok(_) => {
                if let Err(e) = read_stream(
                    &mut buffer,
                    node_id.clone(),
                    &node_data,
                    &output_sender,
                    &pong_sender,
                    &known_nodes,
                    &src_addr,
                    &tracker_lock,
                ) {
                    println!("error al leer stream: {}", e);
                    break;
                }
            }
            Err(e) => {
                println!("Error while peeking: {}", e);
                break;
            }
        }
    }
    // TODO: Canal al output para triggerear? Hay que responder con el pong/gossip de nuevo!
    println!("Closing node connection");
}

fn read_stream(
    buffer: &mut BufReader<&TcpStream>,
    node_id: NodeId,
    node_data: &Arc<RwLock<NodeData>>,
    output_sender: &Sender<(NodeId, SocketAddr)>,
    pong_sender: &Sender<(NodeId, Vec<u8>)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    src_addr: &SocketAddr,
    tracker_lock: &Arc<RwLock<TimeTracker>>,
) -> Result<(), String> {
    // Ahora sí intentamos leer los 3 bloques: tipo (1 byte), len (2 bytes), datos
    let mut src_port_bytes = [0u8; 2];
    buffer
        .read_exact(&mut src_port_bytes)
        .map_err(|_| "Error while reading src_port".to_string())?;
    let src_port = u16::from_be_bytes(src_port_bytes);
    let src_addr = format!("{}:{}", src_addr.ip(), src_port).parse().unwrap();

    let mut req_type_bytes = [0u8; 1];
    buffer
        .read_exact(&mut req_type_bytes)
        .map_err(|_| "Error while reading request_type".to_string())?;
    let request_type = req_type_bytes[0];

    let mut large_data_bytes = [0u8; 2];
    buffer
        .read_exact(&mut large_data_bytes)
        .map_err(|_| "Error while reading data length".to_string())?;
    let large_data_len = u16::from_be_bytes(large_data_bytes);

    let mut data = vec![0u8; large_data_len as usize];
    buffer
        .read_exact(&mut data)
        .map_err(|e| format!("Error while reading data itself {}", e))?;
    
    println!("port: {}, type: {}, len: {}, data: {:?}", src_addr,  request_type, large_data_len, data);
    process_message(
        request_type,
        data,
        node_id.clone(),
        node_data.clone(),
        output_sender.clone(),
        pong_sender.clone(),
        known_nodes.clone(),
        src_addr,
        tracker_lock.clone(),
    )
}

fn process_message(
    // TODO: otro mas que cambia el orden
    request_type: u8,
    data: Vec<u8>,
    node_id: NodeId,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    pong_sender: Sender<(NodeId, Vec<u8>)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    src_addr: SocketAddr,
    tracker_lock: Arc<RwLock<TimeTracker>>,
) -> Result<(), String> {
    match request_type {
        GOSSIP_TYPE => process_gossip_msg(data, node_data, output_sender, pong_sender, known_nodes, tracker_lock),
        JOIN_TYPE => process_join_msg(data, node_id, node_data, output_sender, known_nodes),
        REHASH_TYPE => process_rehash_msg(data, node_data, src_addr),
        _ => Err("Wrong message type received".to_string()),
    }
}

fn process_join_msg(
    data: Vec<u8>,
    node_id: NodeId,
    node_data: Arc<RwLock<NodeData>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let join_msg = JoinMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the join message".to_string())?;
    println!("JoinMessage recibido: {:?}", join_msg);
    handle_join_message(join_msg, &output_sender, &known_nodes, &node_id, &node_data);
    Ok(())
}

pub fn send_first_gossip(
    addr: SocketAddr,
    node_data: RwLockWriteGuard<NodeData>,
) -> Result<(), String> {
    match TcpStream::connect(addr) {
        Ok(mut stream) => {
            let entry = node_data.get_own_gossip_entry();
            // TODO: Los campos de gossip message son los del header común, no van ahí.
            // TODO: Epoch sale del NodeData!
            let gossip_msg = GossipMessage::new(
                1010,
                0,
                node_data.get_id(),
                node_data.get_addr().ip().to_string(),
                node_data.get_addr().port(),
                node_data.get_slots(),
                node_data.get_cepoch(),
                [node_data.get_role(), 0],
                vec![entry],
            );
            let aux = gossip_msg.serialize();

            //println!("puerto seleccionado: {}", node_data.get_port());
            let message = NodeMessage::new(
                node_data.get_port().parse::<u16>().unwrap(),
                0,
                aux.len() as u16,
                aux,
            );
            match stream
                .write_all(&message.serialize())
                .map_err(|_| "Error {}")
            {
                Ok(_) => Ok(()),
                Err(_) => Err("Error sending data".to_string()),
            }
        }
        Err(e) => {
            println!("Failed to connect: {}", e);
            Err("Failed to connect to server".to_string())
        }
    }
}

// ID ->
fn process_rehash_msg(
    data: Vec<u8>,
    node_data_lock: Arc<RwLock<NodeData>>,
    src_addr: SocketAddr,
) -> Result<(), String> {
    let rehash_msg = RehashMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the rehash message".to_string())?;
    println!("RehashMessage recibido: {:?}", rehash_msg);
    // Guardo la conexión si es nueva.

    let mut node_data = node_data_lock.write().unwrap();
    if rehash_msg.node_id == node_data.get_id() {
        // TODO: No va a andar, este cambio tiene que ser en NodeData ya no mas settings!
        node_data.set_slots((rehash_msg.start_slot, rehash_msg.end_slot));
        println!(
            "Actualizado hash_slots del nodo {}: {:?}",
            rehash_msg.node_id,
            node_data.get_slots()
        );
        // Mando un clon para no tener el write abierto mas de lo que debería.
        // TODO ANTES de mandar un node msg, tengo que declarar en el header el puerto src (la ip si o si la conozco)
        node_data.add_cepoch();
        send_first_gossip(src_addr, node_data)?;
        println!("Sali, cerre write del rehash");
        return Ok(());
    }
    println!(
        "RehashMessage no era para este nodo ({})",
        node_data.get_id()
    );
    Err("Wrong rehash msg".to_string())
}

pub fn save_data_from_vector(vec: Vec<u8>) -> Vec<u8> {
    let mut vec_serialized: Vec<u8> = Vec::new();

    let len_bits = (vec.len() * 8) as u8;
    let len_bits_bytes = len_bits.to_be_bytes();
    vec_serialized.extend_from_slice(&len_bits_bytes);

    for &element in &vec {
        let elem_len_bits = 8u8;
        vec_serialized.push(elem_len_bits);
        vec_serialized.push(element);
    }

    vec_serialized
}

pub fn reconstruct_vector(vec_serialized: Vec<u8>) -> Vec<u8> {
    let mut vec_reconstructed: Vec<u8> = Vec::new();

    if vec_serialized.len() < 2 {
        return vec_reconstructed;
    }

    let total_bits = vec_serialized[0] as usize;
    let len = total_bits / 8;

    let mut index = 1;
    for _ in 0..len {
        if index + 1 >= vec_serialized.len() {
            break;
        }
        let _elem_len_bits = vec_serialized[index];
        let elem = vec_serialized[index + 1];
        vec_reconstructed.push(elem);
        index += 2;
    }

    vec_reconstructed
}

//metodo para que las réplicas se sincronicen con el master
pub fn start_replica_sync(
    local_node_id: NodeId,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) {
    std::thread::spawn(move || {
        let master_id;
        let master_addr;

        {
            let nodes = known_nodes.read().unwrap();
            let local_node = match nodes.get(&local_node_id) {
                Some(n) => n,
                None => {
                    println!(
                        "[REPLICA {}] No se encontró el nodo en known_nodes",
                        local_node_id
                    );
                    return;
                }
            };

            master_id = match local_node.get_master() {
                Some(id) => id.clone(),
                None => {
                    println!("[REPLICA {}] No tiene master asignado", local_node_id);
                    return;
                }
            };

            master_addr = match nodes.get(&master_id) {
                Some(m) => m.get_addr(),
                None => {
                    println!(
                        "[REPLICA {}] No se encontró al master {} en known_nodes",
                        local_node_id, master_id
                    );
                    return;
                }
            };
        }

        println!(
            "[REPLICA {}] Conectando a master {} en {}",
            local_node_id, master_id, master_addr
        );

        if let Ok(mut stream) = TcpStream::connect(master_addr) {
            let sync_command = b"PSYNC ? -1\n";
            if let Err(e) = stream.write_all(sync_command) {
                println!(
                    "[REPLICA {}] Error al enviar PSYNC al master {}: {}",
                    local_node_id, master_id, e
                );
                return;
            }

            println!(
                "[REPLICA {}] Enviado PSYNC ? -1 a master {}",
                local_node_id, master_id
            );

            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            while let Ok(n) = reader.read_line(&mut line) {
                if n == 0 {
                    break;
                }
                println!("[REPLICA {}] Recibido: {}", local_node_id, line.trim());
                line.clear();
            }
        } else {
            println!(
                "[REPLICA {}] No pudo conectar a master {} en {}",
                local_node_id, master_id, master_addr
            );
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_save_data_from_vector() {
        let data = vec![1, 2, 3, 4, 5];
        let serialized = save_data_from_vector(data.clone());
        println!("Serialized data: {:?}", serialized);
    }

    #[test]
    fn test_reconstruct_vector() {
        let data = vec![1, 2, 3, 4, 59, 7];
        let serialized = save_data_from_vector(data.clone());
        let reconstructed = reconstruct_vector(serialized.clone());
        println!("Reconstructed data: {:?}", reconstructed);
        println!("Original data: {:?}", serialized);
    }
}
