use crate::command::Instruction;
use crate::network::resp_parser::parse_resp_line;

use super::resp_message::RespMessage;
use crate::logs::aof_logger::AofLogger;
use std::io::BufReader;
use std::net::TcpStream;
use std::sync::mpsc::Sender;
use std::sync::{Arc, mpsc};

pub struct ClientInput {
    id: usize,
    connection: TcpStream,
    sender: Sender<(Instruction, Sender<RespMessage>)>,
    output_sender: Sender<RespMessage>,
    logger: Arc<AofLogger>,
}

impl ClientInput {
    pub fn new(
        id: usize,
        sender: mpsc::Sender<(Instruction, Sender<RespMessage>)>,
        conection: TcpStream,
        output_sender: mpsc::Sender<RespMessage>,
        logger: Arc<AofLogger>,
    ) -> Self {
        Self {
            id,
            sender,
            connection: conection,
            output_sender,
            logger,
        }
    }

    pub fn run(&mut self) {
        let mut reader = BufReader::new(&self.connection);

        loop {
            // Llama a resp_parser para parsear el mensaje -> devuelve RespMessage
            let parsed = match parse_resp_line(&mut reader) {
                Some(msg) => msg,
                None => {
                    self.logger
                        .log_notice(format!("Client {} disconnected", self.id));
                    eprintln!("Error al parsear el mensaje RESP o conexión cerrada.");
                    break;
                }
            };

            // Llama a try_from para convertir RespMessage en instruccioón -> devuelve Instruction
            let instruction = match Instruction::try_from(parsed) {
                Ok(inst) => {
                    self.logger.log_debug(format!(
                        "Client {} issued {} with {:?}",
                        self.id, inst.instruction_type, inst.arguments
                    ));
                    inst
                }
                Err(e) => {
                    eprintln!("Error al convertir RespMessage a Instruction: {}", e);
                    let error_response = RespMessage::Error(format!("Error: {}", e));
                    if let Err(e) = self.output_sender.send(error_response) {
                        eprintln!("Error al enviar la respuesta de error al cliente: {}", e);
                        break;
                    }
                    continue;
                }
            };

            // Crear un canal para recibir la respuesta del ejecutor de comandos
            let (response_tx, response_rx) = mpsc::channel();

            // Enviar la instrucción al ejecutor de comandos junto con el canal de respuesta
            if let Err(e) = self.sender.send((instruction, response_tx)) {
                eprintln!("Error al enviar la instrucción al ejecutor: {}", e);
                break;
            }

            // Esperar la respuesta del ejecutor de comandos
            match response_rx.recv() {
                Ok(response) => {
                    // Enviar la respuesta al client_output
                    if let Err(e) = self.output_sender.send(response) {
                        eprintln!("Error al enviar la respuesta al client_output: {}", e);
                        break;
                    }
                }
                Err(e) => {
                    eprintln!("Error al recibir la respuesta del ejecutor: {}", e);
                    break;
                }
            }
        }
    }
}
