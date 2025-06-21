//! Módulo de entrada de cliente para procesamiento de mensajes RESP
//!
//! Este módulo proporciona la funcionalidad para manejar la comunicación de entrada
//! desde clientes Redis, procesando mensajes en formato RESP (Redis Serialization Protocol)
//! y convirtiéndolos en instrucciones ejecutables.
//!
//! # Características principales
//!
//! - **Parsing de mensajes RESP**: Convierte mensajes RESP en estructuras de datos Rust
//! - **Conversión a instrucciones**: Transforma mensajes RESP en objetos `Instruction`
//! - **Comunicación asíncrona**: Utiliza canales para comunicación con el ejecutor de comandos
//! - **Manejo robusto de errores**: Enum específico para diferentes tipos de errores
//! - **Logging integrado**: Registra eventos y errores para debugging
//! - **Gestión de conexiones**: Maneja conexiones TCP y detecta desconexiones

use super::resp_message::RespMessage;
use crate::command::Instruction;
use crate::logs::aof_logger::AofLogger;
use crate::network::resp_parser::parse_resp_line;
use std::fmt;
use std::io::{BufReader, Error as IoError};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::mpsc::{SendError, Sender};

/// Error que puede ocurrir durante el procesamiento de entrada del cliente.
#[derive(Debug, Clone, PartialEq)]
pub enum ClientInputError {
    /// Error de entrada/salida
    IoError(String),
    /// Error al enviar instrucción al ejecutor
    SendInstructionError(String),
    /// Error al enviar respuesta al cliente
    SendResponseError(String),
    /// Error al parsear mensaje RESP
    ParseError(String),
    /// Error al convertir RespMessage a Instruction
    ConversionError(String),
    /// Cliente desconectado
    ClientDisconnected(String),
}

impl fmt::Display for ClientInputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientInputError::IoError(msg) => write!(f, "Error de I/O: {}", msg),
            ClientInputError::SendInstructionError(msg) => {
                write!(f, "Error al enviar instrucción: {}", msg)
            }
            ClientInputError::SendResponseError(msg) => {
                write!(f, "Error al enviar respuesta: {}", msg)
            }
            ClientInputError::ParseError(msg) => write!(f, "Error al parsear mensaje: {}", msg),
            ClientInputError::ConversionError(msg) => write!(f, "Error de conversión: {}", msg),
            ClientInputError::ClientDisconnected(msg) => write!(f, "Cliente desconectado: {}", msg),
        }
    }
}

impl std::error::Error for ClientInputError {}

impl From<IoError> for ClientInputError {
    fn from(err: IoError) -> Self {
        ClientInputError::IoError(err.to_string())
    }
}

impl From<SendError<(String, Instruction, Sender<RespMessage>)>> for ClientInputError {
    fn from(err: SendError<(String, Instruction, Sender<RespMessage>)>) -> Self {
        ClientInputError::SendInstructionError(err.to_string())
    }
}

impl From<SendError<RespMessage>> for ClientInputError {
    fn from(err: SendError<RespMessage>) -> Self {
        ClientInputError::SendResponseError(err.to_string())
    }
}

/// Maneja la entrada de datos desde un cliente conectado.
///
/// Esta estructura procesa los mensajes RESP entrantes del cliente, los convierte
/// en instrucciones y los envía al ejecutor de comandos para su procesamiento.
#[derive(Debug)]
pub struct ClientInput {
    /// ID único del cliente
    client_id: String,
    /// Conexión TCP con el cliente
    connection: TcpStream,
    /// Canal para enviar instrucciones al ejecutor de comandos
    instruction_sender: Sender<(String, Instruction, Sender<RespMessage>)>,
    /// Canal para enviar respuestas al cliente
    output_sender: Sender<RespMessage>,
    /// Logger para registrar eventos
    logger: Arc<AofLogger>,
}

impl ClientInput {
    /// Crea una nueva instancia de ClientInput.
    ///
    /// # Arguments
    ///
    /// * `client_id` - ID único del cliente
    /// * `instruction_sender` - Canal para enviar instrucciones al ejecutor
    /// * `connection` - Conexión TCP con el cliente
    /// * `output_sender` - Canal para enviar respuestas al cliente
    /// * `logger` - Logger para registrar eventos
    ///
    /// # Returns
    ///
    /// Nueva instancia de ClientInput
    pub fn new(
        client_id: String,
        instruction_sender: Sender<(String, Instruction, Sender<RespMessage>)>,
        connection: TcpStream,
        output_sender: Sender<RespMessage>,
        logger: Arc<AofLogger>,
    ) -> Self {
        Self {
            client_id,
            instruction_sender,
            connection,
            output_sender,
            logger,
        }
    }

    /// Ejecuta el bucle principal de procesamiento de entrada del cliente.
    ///
    /// Este método procesa continuamente los mensajes RESP entrantes del cliente,
    /// los convierte en instrucciones y los envía al ejecutor de comandos.
    ///
    /// # Returns
    ///
    /// `Result<(), ClientInputError>` - Resultado de la ejecución
    pub fn run(&mut self) -> Result<(), ClientInputError> {
        let mut reader = BufReader::new(&self.connection);

        loop {
            // Parsear el mensaje RESP
            let parsed = match parse_resp_line(&mut reader) {
                Ok(msg) => msg,
                Err(e) => {
                    self.logger
                        .log_notice(format!("Client {} disconnected: {}", self.client_id, e));
                    return Err(ClientInputError::ParseError(e.to_string()));
                }
            };

            // Convertir RespMessage a Instruction
            let instruction = match Instruction::try_from(parsed) {
                Ok(inst) => {
                    self.logger.log_debug(format!(
                        "Client {} issued {} with {:?}",
                        self.client_id, inst.instruction_type, inst.arguments
                    ));
                    inst
                }
                Err(e) => {
                    let error_msg = format!("Error al convertir RespMessage a Instruction: {}", e);
                    self.logger.log_debug(error_msg.clone());

                    let error_response = RespMessage::Error(format!("Error: {}", e));
                    if let Err(send_err) = self.output_sender.send(error_response) {
                        return Err(ClientInputError::SendResponseError(send_err.to_string()));
                    }
                    continue;
                }
            };

            // Manejar comando DISCONNECT
            if instruction.instruction_type == "DISCONNECT" {
                if let Err(send_err) = self.output_sender.send(RespMessage::Disconnect) {
                    return Err(ClientInputError::SendResponseError(send_err.to_string()));
                }
                break;
            }

            // Enviar la instrucción al ejecutor de comandos
            if let Err(send_err) = self.instruction_sender.send((
                self.client_id.clone(),
                instruction,
                self.output_sender.clone(),
            )) {
                return Err(ClientInputError::SendInstructionError(send_err.to_string()));
            }
        }

        Ok(())
    }

    /// Obtiene el ID del cliente.
    ///
    /// # Returns
    ///
    /// Referencia al ID del cliente
    pub fn get_client_id(&self) -> &str {
        &self.client_id
    }

    /// Verifica si la conexión del cliente está activa.
    ///
    /// # Returns
    ///
    /// `true` si la conexión está activa, `false` en caso contrario
    pub fn is_connection_active(&self) -> bool {
        self.connection.peer_addr().is_ok()
    }

    /// Envía un mensaje de error al cliente.
    ///
    /// # Arguments
    ///
    /// * `error_message` - Mensaje de error a enviar
    ///
    /// # Returns
    ///
    /// `Result<(), ClientInputError>` - Resultado de la operación de envío
    pub fn send_error(&self, error_message: String) -> Result<(), ClientInputError> {
        let error_response = RespMessage::Error(error_message);
        self.output_sender
            .send(error_response)
            .map_err(|e| ClientInputError::SendResponseError(e.to_string()))
    }

    /// Envía un mensaje de éxito al cliente.
    ///
    /// # Arguments
    ///
    /// * `message` - Mensaje de éxito a enviar
    ///
    /// # Returns
    ///
    /// `Result<(), ClientInputError>` - Resultado de la operación de envío
    pub fn send_success(&self, message: String) -> Result<(), ClientInputError> {
        let success_response = RespMessage::SimpleString(message);
        self.output_sender
            .send(success_response)
            .map_err(|e| ClientInputError::SendResponseError(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::node_configs::NodeConfigs;
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    /// Configura un listener TCP y un cliente conectado para testing.
    ///
    /// # Returns
    ///
    /// Tupla con (cliente_stream, servidor_stream)
    fn setup_listener_and_client() -> Result<(TcpStream, TcpStream), ClientInputError> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .map_err(|e| ClientInputError::IoError(e.to_string()))?;
        let addr = listener
            .local_addr()
            .map_err(|e| ClientInputError::IoError(e.to_string()))?;
        let client =
            TcpStream::connect(addr).map_err(|e| ClientInputError::IoError(e.to_string()))?;
        let (server, _) = listener
            .accept()
            .map_err(|e| ClientInputError::IoError(e.to_string()))?;
        Ok((client, server))
    }

    /// Crea un logger de prueba.
    fn create_test_logger() -> Arc<AofLogger> {
        let settings = NodeConfigs::new(&"./redis.conf".to_string()).unwrap();
        AofLogger::new(settings)
    }

    #[test]
    fn test_client_input_new() {
        let (instruction_tx, _) = mpsc::channel();
        let (output_tx, _) = mpsc::channel();

        // Usar setup_listener_and_client en lugar de conectar a un puerto fijo
        let (_, server_socket) = setup_listener_and_client().unwrap();
        let logger = create_test_logger();

        let client_input = ClientInput::new(
            "test_client".to_string(),
            instruction_tx,
            server_socket,
            output_tx,
            logger,
        );

        assert_eq!(client_input.get_client_id(), "test_client");
    }

    #[test]
    fn test_client_input_ping() {
        let (mut client, server_socket) = setup_listener_and_client().unwrap();
        let (instruction_tx, instruction_rx) = mpsc::channel();
        let (output_tx, output_rx) = mpsc::channel();

        // Mensaje PING como RESP: *1\r\n$4\r\nPING\r\n
        let ping_command = b"*1\r\n$4\r\nPING\r\n";
        client.write_all(ping_command).unwrap();
        client.flush().unwrap();

        let logger = create_test_logger();

        // Hilo que ejecuta el ClientInput
        thread::spawn(move || {
            let mut client_input = ClientInput::new(
                "AA000".to_string(),
                instruction_tx,
                server_socket,
                output_tx,
                logger,
            );
            let _ = client_input.run();
        });

        // Verificar que la instrucción llegó al ejecutor
        let (client_id, instr, responder) = instruction_rx.recv().unwrap();
        assert_eq!(client_id, "AA000");
        assert_eq!(instr.instruction_type, "PING");

        // Simular respuesta del ejecutor
        responder
            .send(RespMessage::SimpleString("PONG".into()))
            .unwrap();

        // Verificar que la respuesta llegó al cliente
        let response = output_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        match response {
            RespMessage::SimpleString(s) => assert_eq!(s, "PONG"),
            _ => panic!("Respuesta incorrecta"),
        }
    }

    #[test]
    fn test_client_input_disconnect() {
        let (mut client, server_socket) = setup_listener_and_client().unwrap();
        let (instruction_tx, instruction_rx) = mpsc::channel();
        let (output_tx, output_rx) = mpsc::channel();

        // Comando RESP para DISCONNECT: *1\r\n$10\r\nDISCONNECT\r\n
        let disconnect_command = b"*1\r\n$10\r\nDISCONNECT\r\n";
        client.write_all(disconnect_command).unwrap();
        client.flush().unwrap();

        let logger = create_test_logger();

        // Ejecutar ClientInput
        thread::spawn(move || {
            let mut client_input = ClientInput::new(
                "AA000".to_string(),
                instruction_tx,
                server_socket,
                output_tx,
                logger,
            );
            let _ = client_input.run();
        });

        // Verificar que NO haya llegado Instruction al command_executor
        assert!(instruction_rx.recv_timeout(Duration::from_secs(1)).is_err());

        // Verificar que se haya enviado RespMessage::Disconnect al cliente
        let received_response = output_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(received_response, RespMessage::Disconnect);

        // Verificar que no haya más interacciones
        assert!(output_rx.recv_timeout(Duration::from_millis(500)).is_err());
    }

    #[test]
    fn test_client_input_invalid_command() {
        let (mut client, server_socket) = setup_listener_and_client().unwrap();
        let (instruction_tx, instruction_rx) = mpsc::channel();
        let (output_tx, output_rx) = mpsc::channel();

        // Comando RESP inválido
        let invalid_command = b"*1\r\n$3\r\nXXX\r\n";
        client.write_all(invalid_command).unwrap();
        client.flush().unwrap();

        let logger = create_test_logger();

        // Ejecutar ClientInput
        thread::spawn(move || {
            let mut client_input = ClientInput::new(
                "AA000".to_string(),
                instruction_tx,
                server_socket,
                output_tx,
                logger,
            );
            let _ = client_input.run();
        });

        // Verificar que se envió una instrucción al ejecutor (el comando XXX se convierte a Instruction)
        let (client_id, instr, responder) =
            instruction_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(client_id, "AA000");
        assert_eq!(instr.instruction_type, "XXX");

        // Simular respuesta de error del ejecutor (comando desconocido)
        responder
            .send(RespMessage::Error("Unknown command: XXX".to_string()))
            .unwrap();

        // Verificar que la respuesta de error llegó al cliente
        let error_response = output_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        match error_response {
            RespMessage::Error(msg) => assert!(msg.contains("Unknown command")),
            _ => panic!("Se esperaba un mensaje de error"),
        }
    }

    #[test]
    fn test_client_input_connection_active() {
        let (_, server_socket) = setup_listener_and_client().unwrap();
        let (instruction_tx, _) = mpsc::channel();
        let (output_tx, _) = mpsc::channel();
        let logger = create_test_logger();

        let client_input = ClientInput::new(
            "test_client".to_string(),
            instruction_tx,
            server_socket,
            output_tx,
            logger,
        );

        assert!(client_input.is_connection_active());
    }

    #[test]
    fn test_client_input_send_error() {
        let (_, server_socket) = setup_listener_and_client().unwrap();
        let (instruction_tx, _) = mpsc::channel();
        let (output_tx, output_rx) = mpsc::channel();
        let logger = create_test_logger();

        let client_input = ClientInput::new(
            "test_client".to_string(),
            instruction_tx,
            server_socket,
            output_tx,
            logger,
        );

        let result = client_input.send_error("Test error".to_string());
        assert!(result.is_ok());

        let response = output_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        match response {
            RespMessage::Error(msg) => assert_eq!(msg, "Test error"),
            _ => panic!("Se esperaba un mensaje de error"),
        }
    }

    #[test]
    fn test_client_input_send_success() {
        let (_, server_socket) = setup_listener_and_client().unwrap();
        let (instruction_tx, _) = mpsc::channel();
        let (output_tx, output_rx) = mpsc::channel();
        let logger = create_test_logger();

        let client_input = ClientInput::new(
            "test_client".to_string(),
            instruction_tx,
            server_socket,
            output_tx,
            logger,
        );

        let result = client_input.send_success("OK".to_string());
        assert!(result.is_ok());

        let response = output_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        match response {
            RespMessage::SimpleString(msg) => assert_eq!(msg, "OK"),
            _ => panic!("Se esperaba un mensaje de éxito"),
        }
    }

    #[test]
    fn test_client_input_error_display() {
        let io_error = ClientInputError::IoError("Connection failed".to_string());
        assert_eq!(io_error.to_string(), "Error de I/O: Connection failed");

        let send_error = ClientInputError::SendInstructionError("Channel closed".to_string());
        assert_eq!(
            send_error.to_string(),
            "Error al enviar instrucción: Channel closed"
        );

        let parse_error = ClientInputError::ParseError("Invalid format".to_string());
        assert_eq!(
            parse_error.to_string(),
            "Error al parsear mensaje: Invalid format"
        );
    }

    #[test]
    fn test_client_input_error_from_io_error() {
        let io_error = IoError::new(std::io::ErrorKind::ConnectionRefused, "Connection refused");
        let client_error: ClientInputError = io_error.into();

        match client_error {
            ClientInputError::IoError(_) => (),
            _ => panic!("Se esperaba error IoError"),
        }
    }

    #[test]
    fn test_client_input_error_from_send_error() {
        let (tx, _) = mpsc::channel::<(String, Instruction, Sender<RespMessage>)>();
        let tx_clone = tx.clone();
        drop(tx); // Esto hará que el envío falle

        let instruction = Instruction::new("TEST".to_string(), vec![]);
        let (output_tx, _) = mpsc::channel::<RespMessage>();

        let send_result = tx_clone.send(("test".to_string(), instruction, output_tx));

        if let Err(send_error) = send_result {
            let client_error: ClientInputError = send_error.into();
            match client_error {
                ClientInputError::SendInstructionError(_) => (),
                _ => panic!("Se esperaba error SendInstructionError"),
            }
        } else {
            panic!("Se esperaba que el envío fallara");
        }
    }
}
