use crate::command::Instruction;
use crate::network::resp_parser::parse_resp_line;

use super::resp_message::RespMessage;
use crate::logs::aof_logger::AofLogger;
use std::io::BufReader;
use std::net::TcpStream;
use std::sync::mpsc::Sender;
use std::sync::{Arc, mpsc};

pub struct ClientInput {
    id: String,
    connection: TcpStream,
    sender: Sender<(Instruction, Sender<RespMessage>)>,
    output_sender: Sender<RespMessage>,
    logger: Arc<AofLogger>,
}

impl ClientInput {
    pub fn new(
        id: String,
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

            if instruction.instruction_type == "DISCONNECT" {
                if let Err(e) = self.output_sender.send(RespMessage::Disconnect) {
                    eprintln!("Error al enviar mensaje de desconexión: {}", e);
                }

                break; // Terminar ejecución
            }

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::node_settings::NodeSettings;
    use crate::network::resp_message::RespMessage;
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::Duration;

    fn setup_listener_and_client() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        (client, server)
    }

    #[test]
    fn test_client_input_ping() {
        let (mut client, server_socket) = setup_listener_and_client();

        let (instruction_tx, instruction_rx) = mpsc::channel();
        let (output_tx, output_rx) = mpsc::channel();

        // Mensaje PING como RESP: *1\r\n$4\r\nPING\r\n
        let ping_command = b"*1\r\n$4\r\nPING\r\n";
        client.write_all(ping_command).unwrap();
        client.flush().unwrap();
        let settings = NodeSettings::new(&"./redis.conf".to_string()).unwrap();
        let logger = AofLogger::new(settings);
        // TODO: Revisar client ID
        // Hilo que corre el ClientInput
        thread::spawn(move || {
            let mut client_input = ClientInput::new(
                "AA000".to_string(),
                instruction_tx,
                server_socket,
                output_tx,
                logger,
            );
            client_input.run();
        });

        // Ejecutar el mock del command_executor
        let (instr, responder) = instruction_rx.recv().unwrap();
        assert_eq!(instr.instruction_type, "PING");

        responder
            .send(RespMessage::SimpleString("PONG".into()))
            .unwrap();

        let response = output_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        match response {
            RespMessage::SimpleString(s) => assert_eq!(s, "PONG"),
            _ => panic!("Respuesta incorrecta"),
        }
    }

    #[test]
    fn test_client_input_disconnect() {
        use std::time::Duration;

        let (mut client, server_socket) = setup_listener_and_client();

        let (instruction_tx, instruction_rx) = mpsc::channel();
        let (output_tx, output_rx) = mpsc::channel();

        // Comando RESP para DISCONNECT: *1\r\n$10\r\nDISCONNECT\r\n
        let disconnect_command = b"*1\r\n$10\r\nDISCONNECT\r\n";
        client.write_all(disconnect_command).unwrap();
        client.flush().unwrap();
        let settings = NodeSettings::new(&"./redis.conf".to_string()).unwrap();
        let logger = AofLogger::new(settings);
        // Ejecutar ClientInput TODO: Revisar client ID
        thread::spawn(move || {
            let mut client_input = ClientInput::new(
                "AA000".to_string(),
                instruction_tx,
                server_socket,
                output_tx,
                logger,
            );
            client_input.run();
        });

        // Verificar que NO haya llegado Instruction::Disconnect al command_executor
        assert!(instruction_rx.recv_timeout(Duration::from_secs(1)).is_err());

        // Verificar que se haya enviado RespMessage::Disconnect al cliente a través del output
        let received_response = output_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(received_response, RespMessage::Disconnect);

        // Verificar que no haya más interacciones (sin más respuestas al cliente)
        assert!(output_rx.recv_timeout(Duration::from_millis(500)).is_err());
    }
}
