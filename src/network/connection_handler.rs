use crate::command::CommandExecutor;
use crate::network::RespParser;
use crate::storage::DataStore;
use std::io::{Read, Write};
use std::net::TcpStream;

pub struct ConnectionHandler {
    stream: TcpStream,
}

impl ConnectionHandler {
    pub fn new(stream: TcpStream) -> Self {
        Self { stream }
    }

    pub fn handle_connection(&mut self) {
        let mut buffer = [0; 512];

        loop {
            match self.stream.read(&mut buffer) {
                Ok(0) => {
                    println!("Cliente desconectado");
                    break;
                }
                Ok(bytes_read) => {
                    let message = String::from_utf8_lossy(&buffer[..bytes_read]);
                    println!("Mensaje recibido: {}", message);

                    match RespParser::parse(&message) {
                        Some(instruction) => {
                            let mut executor = CommandExecutor::new(DataStore::new());
                            let response = executor.execute_instruction(instruction);
                            let response_bytes = response.as_bytes();
                            self.stream
                                .write_all(&response_bytes)
                                .expect("Error enviando respuesta");
                            self.stream.flush().expect("Error flusheando respuesta");
                        }
                        None => {
                            let error_response = b"Error: mensaje vacio.\r\n";
                            self.stream
                                .write_all(error_response)
                                .expect("Error enviando error");
                        }
                    }
                }
                Err(e) => {
                    println!("Error leyendo del cliente: {}", e);
                    break;
                }
            }
        }
    }
}
