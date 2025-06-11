use eframe::egui::accesskit::Node;

use crate::cluster::types::GossipMessage;
use crate::cluster::types::NodeMessage;
use crate::config::node_settings::NodeSettings;
use std::io::{BufReader, Read};
use std::net::TcpStream;
use std::net::{SocketAddr, TcpListener};
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use std::sync::mpsc::Sender;

// TODO: estaría bueno poner la lógica de cada tipo de mensaje en una estructura
// separada, para que node_input.rs no tenga toda la implementación de los mensajes,
// sino que solo se encargue de recibirlos y despacharlos a la estructura correspondiente.
use std::thread;

const GOSSIPTYPE: u8 = 0; // Tipo de mensaje para gossip
const JOINTYPE: u8 = 1;
const REHASHTYPE: u8 = 2;

pub fn start_listening(settings: Arc<RwLock<NodeSettings>>, output_sender: Sender<(NodeId, SocketAddr)>, known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>) {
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
                let _settings = Arc::clone(&settings);
                thread::spawn(move || {
                    handle_connection(stream);
                });
            }
            Err(e) => {
                println!("Connection failed: {}", e);
            }
        }
    }
}

fn handle_connection(stream: TcpStream) {
    println!("Cliente conectado desde: {}", stream.peer_addr().unwrap());

    let mut buffer = BufReader::new(&stream);

                    // Leer 1 byte (8 bits)
                    let mut raw_bytes = [0u8; 1];
                    buffer.read_exact(&mut raw_bytes).unwrap();
                    let request_type = u8::from_be_bytes(raw_bytes);
    loop {
        // 🔍 Verificamos si hay al menos un byte antes de intentar leer
        let mut peek_buf = [0u8; 1];
        match buffer.get_ref().peek(&mut peek_buf) {
            Ok(0) => {
                // El cliente no ha mandado nada todavía
                std::thread::sleep(std::time::Duration::from_millis(10));
                continue;
            }
            Ok(_) => {
                // OK, hay datos
            }
            Err(e) => {
                println!("Error al hacer peek: {}", e);
                break;
            }
        }

        // Ahora sí intentamos leer los 3 bloques: tipo (1 byte), len (2 bytes), datos

        // Leer tipo de mensaje
        let mut raw_bytes = [0u8; 1];
        if let Err(e) = buffer.read_exact(&mut raw_bytes) {
            println!("Cliente desconectado o error al leer tipo: {}", e);
            break;
        }
        let request_type = raw_bytes[0];

        // Leer longitud del mensaje
        let mut large_data = [0u8; 2];
        if let Err(e) = buffer.read_exact(&mut large_data) {
            println!("Cliente desconectado o error al leer longitud: {}", e);
            break;
        }
        let raw_bytes_large_data = u16::from_be_bytes(large_data);

        // Leer el payload
        let mut data = vec![0u8; raw_bytes_large_data as usize];
        if let Err(e) = buffer.read_exact(&mut data) {
            println!("Error leyendo datos del stream: {}", e);
            break;
        }

                    match request_type {
                        GOSSIPTYPE => {
                            match GossipMessage::from_bytes(&data) {
                                Ok(gossip_msg) => {
                                    println!("GossipMessage recibido: {:?}", gossip_msg);
                                    let entries = gossip_msg.get_entries();
                                    {
                                        let mut known_nodes_aux = known_nodes.write().unwrap();
                                        for entry in entries {
                                            known_nodes_aux
                                                .entry(entry.get_id())
                                                .or_insert_with(|| {
                                                    println!("inserte nuevo nodo {:?}", entry.get_id());
                                                    let aux = KnownNode::new(entry.get_id(), entry.get_ip(), entry.get_port());
                                                    let node_addr = format!("{}:{}", entry.get_ip(), (usize::from_str(&*entry.get_port()).unwrap())+10000);
                                                    output_sender.send((aux.get_id(), node_addr.parse().unwrap())).unwrap();
                                                    aux
                                                });
                                            // TODO: Update fields si algo cambio
                                        }
                                        println!("after : {:?}", known_nodes_aux);
                                    }
                                }
                                Err(e) => {
                                    println!("Error al deserializar GossipMessage: {}", e);
                                }
                            }
                        },
                        JOINTYPE => {
                            match JoinMessage::from_bytes(&data) {
                                Ok(join_msg) => {
                                    println!("JoinMessage recibido: {:?}", join_msg);
                                    handle_join_message(join_msg, &output_sender, &known_nodes, &settings);
                                }
                                Err(e) => {
                                    println!("Error al deserializar JoinMessage: {}", e);
                                }
                            }
                        },
                        REHASHTYPE => {
                            match RehashMessage::from_bytes(&data) {
                                Ok(rehash_msg) => {
                                    println!("RehashMessage recibido: {:?}", rehash_msg);
                                    if rehash_msg.node_id == settings.read().unwrap().get_node_id() {
                                        {
                                            let mut settings_guard = settings.write().unwrap();
                                            settings_guard.set_hash_slots((rehash_msg.start_slot, rehash_msg.end_slot));
                                            println!(
                                                "Actualizado hash_slots del nodo {}: {:?}",
                                                rehash_msg.node_id,
                                                settings_guard.get_hash_slots()
                                            );
                                        }
                                    } else {
                                        println!("RehashMessage no era para este nodo ({})", settings.read().unwrap().get_node_id());
                                    }
                                }
                                Err(e) => {
                                    println!("Error al deserializar RehashMessage: {}", e);
                                }
                            }
                        },
                        _ => {
                        // NodeMessage normal
                        let aux = NodeMessage::new(request_type, raw_bytes_large_data, data);
                        handle_node_message(aux);
                        }
                    }
                    // TODO: Canal al output para triggerear? Hay que responder con el pong/gossip de nuevo!
                }
                Err(_) => {
                    println!("Something happened while receiving data from node!");
                }
            }
        // Procesar mensaje
        if request_type == GOSSIPTYPE {
            match GossipMessage::from_bytes(&data) {
                Ok(gossip_msg) => {
                    println!("GossipMessage recibido: {:?}", gossip_msg);
                    // Procesar el gossip
                }
                Err(e) => {
                    println!("Error al deserializar GossipMessage: {}", e);
                }
            }
        } else {
            let aux = NodeMessage::new(request_type, data, raw_bytes_large_data);
            handle_node_message(aux);
        }
    }

    println!("Cerrando conexión con el cliente.");
}

//funcion para ver que hacer con la data del NodeMessage
pub fn handle_node_message(message: NodeMessage) {
    // Aquí se puede implementar la lógica para manejar el mensaje del nodo
    // Por ejemplo, procesar el tipo de solicitud y los datos asociados

    match message.requestType {
        GOSSIPTYPE => println!("Received ping with data: {:?}", message.data),
        _ => println!("Unknown request type"),
    }
}

pub fn save_data_from_vector(vec: Vec<u8>) -> Vec<u8> {
    let mut vec_serialized: Vec<u8> = Vec::new();

    // Paso la longitud total del vector en bits (u16, 2 bytes)
    let len_bits = (vec.len() * 8) as u8;
    let len_bits_bytes = len_bits.to_be_bytes();
    vec_serialized.extend_from_slice(&len_bits_bytes);

    // Itero en el vector, para cada elemento:
    for &element in &vec {
        // Guardo la longitud en bits del elemento (siempre 8 para u8)
        let elem_len_bits = 8u8;
        vec_serialized.push(elem_len_bits);

        // Guardo el elemento serializado (ya es un byte)
        vec_serialized.push(element);
    }

    // Retorno el vector serializado en bytes
    vec_serialized
}

//recivo el vec en bytes y lo reconstruyo
// Aquí se puede implementar la lógica para reconstruir el vector a partir de los bytes
pub fn reconstruct_vector(vec_serialized: Vec<u8>) -> Vec<u8> {
    let mut vec_reconstructed: Vec<u8> = Vec::new();

    if vec_serialized.len() < 2 {
        return vec_reconstructed;
    }

    // Tomo la longitud total en bits del primer byte
    let total_bits = vec_serialized[0] as usize;
    let len = total_bits / 8;

    // Empiezo a leer desde el índice 1
    let mut index = 1;
    for _ in 0..len {
        if index + 1 >= vec_serialized.len() {
            break;
        }
        let _elem_len_bits = vec_serialized[index]; // normalmente 8
        let elem = vec_serialized[index + 1];
        vec_reconstructed.push(elem);
        index += 2;
    }

    vec_reconstructed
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
