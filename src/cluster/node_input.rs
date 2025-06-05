use eframe::egui::accesskit::Node;

use crate::cluster::types::NodeMessage;
use crate::config::node_settings::NodeSettings;
use crate::network::RespMessage;
use crate::network::resp_parser::parse_resp_line;
use std::io::{BufReader, Read};
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;

const GOSSIPTYPE: u8 = 0; // Tipo de mensaje para gossip

pub fn start_listening(settings: Arc<NodeSettings>) {
    // TODO: La idea es que se llame desde el nodo y se quede escuchando todo lo
    // que se envíe al nodo en sí (comunicación nodo a nodo solo)
    let addr = settings.get_addr();
    let port = addr.port();
    let ip = addr.ip();

    let node_ip_str = format!("{}:{}", ip, port + 10000);
    let node_addr: SocketAddr = node_ip_str.parse().unwrap();

    let listener = TcpListener::bind(node_addr).unwrap();
    println!("Listening node communication on: {}", node_addr);

    loop {
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let mut buffer = BufReader::new(&stream);

                    // Leer 1 byte (8 bits)
                    let mut raw_bytes = [0u8; 1];
                    buffer.read_exact(&mut raw_bytes).unwrap();
                    let request_type = raw_bytes[0];

                    // Leer 2 bytes (16 bits)
                    let mut large_data = [0u8; 2];
                    buffer.read_exact(&mut large_data).unwrap();
                    let raw_bytes_large_data = u16::from_be_bytes(large_data); // o from_le_bytes según tu protocolo

                    // Leer el resto de los datos, cuyo tamaño es raw_bytes_large_data
                    let mut data = vec![0u8; raw_bytes_large_data as usize];
                    buffer.read_exact(&mut data).unwrap();

                    let aux = NodeMessage::new(request_type, data, raw_bytes_large_data);
                }
                Err(_) => {
                    println!("Something happened while receiving data from node!");
                }
            }
        }
    }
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
