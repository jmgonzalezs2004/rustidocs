use std::io::{BufReader};
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use crate::config::node_settings::NodeSettings;
use crate::network::resp_parser::parse_resp_line;
use crate::network::RespMessage;

pub fn start_listening(settings: Arc<NodeSettings>) {
    // TODO: La idea es que se llame desde el nodo y se quede escuchando todo lo
    // que se envíe al nodo en sí (comunicación nodo a nodo solo)
    let addr = settings.get_addr();
    let port = addr.port();
    let ip = addr.ip();
    
    let node_ip_str = format!("{}:{}", ip, port+10000);
    let node_addr: SocketAddr = node_ip_str.parse().unwrap();
    
    let listener = TcpListener::bind(node_addr).unwrap();
    println!("Listening node communication on: {}", node_addr);
    
    loop {
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    // Ejemplo de posible llagada: let bytes: &[u8, len] = b"......";
                    // Van a llegar cosas diferentes -> Si o si tiene que armarse todo como un array
                    // Resp message -> array de strings
                    let mut buffer = BufReader::new(&stream);
                    let parsed = parse_resp_line(&mut buffer).unwrap_or_else(|| {
                        RespMessage::Null(None)
                    });
                    println!("Recibido {:?} desde {:?}", parsed, stream.peer_addr());
                    // TODO: Modularizar
                    match parsed {
                        RespMessage::Array(array) => {
                            match array[0] {
                                RespMessage::SimpleString(_) => {
                                },
                                RespMessage::Integer(_) => {},
                                _ => {},
                            }
                        },
                        _ => {},
                    }
                }
                Err(_) => {
                    println!("Something happened while receiving data from node!");
                }
            }
        }
    }
}
