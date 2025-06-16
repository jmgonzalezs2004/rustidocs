//! Funciones relacionadas con el procesamiento de las conexiones
//! y los mensajes propios de la comunicación internodal.

// IMPORTS
use crate::{
    cluster::{
        comms::join_message::{JoinMessage, handle_join_message},
        sharding::rehash_message::RehashMessage,
        state::flags::{MASTER, SLAVE},
        state::node_data,
        types::{GOSSIP_TYPE, GossipMessage, JOIN_TYPE, KnownNode, NodeId, REHASH_TYPE},
    },
    config::node_settings::NodeSettings,
};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    str::FromStr,
    sync::{Arc, RwLock, mpsc::Sender},
    thread,
};

pub fn start_listening(
    settings: Arc<RwLock<NodeSettings>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data: Arc<RwLock<node_data::NodeData>>,
) {
    let addr = settings.read().unwrap().get_addr();
    let port = addr.port();
    let ip = addr.ip();

    let node_ip_str = format!("{}:{}", ip, port + 10000);
    let node_addr: SocketAddr = node_ip_str.parse().unwrap();

    let listener = TcpListener::bind(node_addr).unwrap();
    println!("Listening node communication on: {}", node_addr);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let settings_aux = settings.clone();
                let output_sender_aux = output_sender.clone();
                let known_nodes_aux = known_nodes.clone();
                let node_data_aux = node_data.clone();
                thread::spawn(move || {
                    handle_connection(
                        stream,
                        settings_aux,
                        output_sender_aux,
                        known_nodes_aux,
                        node_data_aux,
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
    settings: Arc<RwLock<NodeSettings>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data: Arc<RwLock<node_data::NodeData>>,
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
                if let Err(_) = read_stream(
                    &mut buffer,
                    &settings,
                    &output_sender,
                    &known_nodes,
                    &node_data,
                ) {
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
    settings: &Arc<RwLock<NodeSettings>>,
    output_sender: &Sender<(NodeId, SocketAddr)>,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data: &Arc<RwLock<node_data::NodeData>>,
) -> Result<(), String> {
    // Ahora sí intentamos leer los 3 bloques: tipo (1 byte), len (2 bytes), datos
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
        .map_err(|_| "Error while reading data itself".to_string())?;
    process_message(
        request_type,
        data,
        settings.clone(),
        output_sender.clone(),
        known_nodes.clone(),
        node_data.clone(),
    )
}

fn process_message(
    request_type: u8,
    data: Vec<u8>,
    settings: Arc<RwLock<NodeSettings>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data: Arc<RwLock<node_data::NodeData>>,
) -> Result<(), String> {
    match request_type {
        GOSSIP_TYPE => process_gossip_msg(data, settings, output_sender, known_nodes),
        JOIN_TYPE => process_join_msg(data, output_sender, known_nodes, node_data),
        REHASH_TYPE => process_rehash_msg(data, &settings, node_data),
        _ => Err("Wrong message type received".to_string()),
    }
}

fn process_gossip_msg(
    data: Vec<u8>,
    settings: Arc<RwLock<NodeSettings>>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Result<(), String> {
    let gossip_msg = GossipMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the gossip message".to_string())?;
    let entries = gossip_msg.get_entries();
    let mut known_nodes_aux = known_nodes.write().unwrap();
    let settings_aux = settings.read().unwrap();

    for entry in entries {
        if entry.get_id() == settings_aux.get_id() {
            // No me voy a agregar a mi mismo en la lista de nodos conocidos.
            continue;
        }
        known_nodes_aux.entry(entry.get_id()).or_insert_with(|| {
            let aux = KnownNode::new(entry.get_id(), entry.get_ip(), entry.get_port());
            let node_addr = format!(
                "{}:{}",
                entry.get_ip(),
                (usize::from_str(&*entry.get_port()).unwrap()) + 10000
            );
            let _ = output_sender.send((aux.get_id(), node_addr.parse().unwrap()));
            aux
        });
        // TODO: Update fields if something changed
    }
    Ok(())
}

fn process_join_msg(
    data: Vec<u8>,
    output_sender: Sender<(NodeId, SocketAddr)>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data: Arc<RwLock<node_data::NodeData>>,
) -> Result<(), String> {
    let join_msg = JoinMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the join message".to_string())?;
    println!("JoinMessage recibido: {:?}", join_msg);

    handle_join_message(join_msg.clone(), &output_sender, &known_nodes, &node_data);
    // 🚀 Si el nodo se agregó como SLAVE, lanzamos sincronización
    let node_id = join_msg.get_id();
    let nodes = known_nodes.read().unwrap();
    if let Some(node) = nodes.get(&node_id) {
        if node.flags().is_set(SLAVE) {
            println!(
                "[CLUSTER] Nodo {} es SLAVE, iniciando sincronización con master...",
                node_id
            );
            start_replica_sync(node_id.clone(), known_nodes.clone());
        }
    }

    Ok(())
}

fn process_rehash_msg(
    data: Vec<u8>,
    settings: &Arc<RwLock<NodeSettings>>,
    node_data: Arc<RwLock<node_data::NodeData>>,
) -> Result<(), String> {
    let rehash_msg = RehashMessage::from_bytes(&data)
        .map_err(|_| "Error when processing the rehash message".to_string())?;
    println!("RehashMessage recibido: {:?}", rehash_msg);
    if rehash_msg.node_id == settings.read().unwrap().get_id() {
        node_data
            .write()
            .unwrap()
            .set_slots(rehash_msg.start_slot, rehash_msg.end_slot);
    }
    println!(
        "RehashMessage no era para este nodo ({})",
        settings.read().unwrap().get_id()
    );
    Ok(())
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
