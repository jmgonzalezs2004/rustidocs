use std::io::{Read, Write};
use std::net::TcpStream;

pub struct TcpClient {
    address: String,
}

impl TcpClient {
    pub fn new(address: String) -> Self {
        Self { address }
    }

    pub fn connect(&self) -> Option<TcpStream> {
        match TcpStream::connect(&self.address) {
            Ok(stream) => {
                println!("Conectado al servidor en {}", self.address);
                Some(stream)
            }
            Err(e) => {
                eprintln!("Error al conectar: {}", e);
                None
            }
        }
    }

    pub fn send_message(stream: &mut TcpStream, message: &str) {
        stream
            .write_all(message.as_bytes())
            .expect("Error escribiendo al servidor");
        stream.flush().expect("Error flusheando al servidor");
    }

    pub fn receive_message(stream: &mut TcpStream) {
        let mut buffer = [0u8; 512];
        match stream.read(&mut buffer) {
            Ok(size) => {
                let received = String::from_utf8_lossy(&buffer[..size]);
                println!("Recibido: {}", received);
            }
            Err(e) => {
                eprintln!("Error al leer respuesta: {}", e);
            }
        }
    }
}
