use std::net::TcpListener;
use crate::network::ConnectionHandler;

pub struct TcpServer {
    address: String,
}

impl TcpServer {
    pub fn new(address: String) -> Self {
        Self { address }
    }

    pub fn start(&self) {
        let listener = TcpListener::bind(&self.address).expect("No se pudo enlazar al puerto");
        println!("Servidor escuchando en {}", self.address);

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    std::thread::spawn(move || {
                        let mut handler = ConnectionHandler::new(stream);
                        handler.handle_connection();
                    });
                }
                Err(e) => {
                    eprintln!("Error al aceptar conexión: {}", e);
                }
            }
        }
    }
}

