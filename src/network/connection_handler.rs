use super::client_input::ClientInput;
use super::client_output::ClientOutput;
use crate::command::Instruction;
use crate::config::node_settings::NodeSettings;
use crate::logs::aof_logger::AofLogger;
use crate::network::RespMessage;
use super::connection_supervisor::*;
use crate::security::user_base::UserBase;
use std::net::TcpListener;
use std::sync::mpsc::channel;
use std::sync::mpsc::Sender;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};

pub struct Handler {
    next_id: String,
    supervisor_thread: JoinHandle<()>,
    instruction_sender: mpsc::Sender<(String, Instruction, Sender<RespMessage>)>,
    disconnect_sender: Sender<SupervisorInstruction>,
    user_base: Arc<UserBase>,
    settings: Arc<NodeSettings>,
    logger: Arc<AofLogger>,
}

impl Handler {
    pub fn new(
        instruction_sender: Sender<(String, Instruction, Sender<RespMessage>)>,
        settings: Arc<NodeSettings>,
        logger: Arc<AofLogger>,
        user_base: UserBase
    ) -> Self {
        let (disconnect_sender, disconnect_receiver) = mpsc::channel();
        let mut supervisor = Supervisor::new(disconnect_receiver);
        let supervisor_thread = thread::spawn( move ||{
            supervisor.init();
        });

        
        Self {
            instruction_sender,
            supervisor_thread,
            settings,
            logger,
            next_id: "AAA000".to_string(),
            user_base: Arc::new(user_base),
            disconnect_sender,
        }
    }

   

    // Inicializa la conexión de un nuevo cliente al servidor.
    pub fn init(&mut self) {
        let listener = TcpListener::bind(self.settings.get_addr()).unwrap();
        self.logger
            .log_notice(format!("Server listening on {}", self.settings.get_addr()));

        loop {
            let (client_stream, socket_addr) = listener.accept().unwrap();
            self.logger.log_event(format!(
                "Accepted {}:{} connected, ID {}",
                socket_addr.ip(),
                socket_addr.port(),
                self.next_id,
            ));

            let (output_sender, output_receiver) = mpsc::channel();

            let client_stream_clone = client_stream.try_clone().unwrap();
            let instruction_sender_clone = self.instruction_sender.clone();
            let client_id = self.next_id.clone();

            let client_logger = self.logger.clone();
            let clone_user_base = self.user_base.clone();
            let input = thread::spawn(move || {
                let mut client = ClientInput::new(
                    client_id,
                    instruction_sender_clone,
                    client_stream_clone,
                    output_sender,
                    client_logger,
                    clone_user_base,
                );
                client.run();
            });

            let client_stream_clone = client_stream.try_clone().unwrap();
            let disconnect_sender_clone = self.disconnect_sender.clone();
            let client_id = self.next_id.clone();
            self.update_id();

            let output = thread::spawn(move || {
                let mut client = ClientOutput::new(
                    client_id,
                    client_stream_clone,
                    output_receiver,
                    disconnect_sender_clone,
                );
                client.run();
            });

            let client_id = self.next_id.clone();
            self.disconnect_sender.send(SupervisorInstruction::Add(self.next_id.clone(), (input, output))).unwrap();
        }
    }


    /*
        // Termina la ejecución del servidor, cerrando todos los clientes antes.
        fn shut_down(&mut self) {
            // Join de todos los hilos de los clientes.
            for (_id, input_handle, output_handle) in self.connections.drain(..) {
                let _ = input_handle.join();
                let _ = output_handle.join();
            }

            // Avisarle al command_executor que el servidor está cerrando
            // Si el command_executor tiene que hacer algo (por ejemplo, limpiar la base de datos) lo hace a partir de la recepción de este mensaje.
            let _ = self.instruction_sender.send((Instruction::Shutdown, self.disconnect_sender.clone()));
        }
    */
    // Función para generar un nuevo ID
    fn update_id(&mut self) {
        let (letters, number) = self.split_id(&self.next_id);

        let new_number = if number == 999 { 0 } else { number + 1 };

        let new_letters = if new_number == 0 {
            self.increment_letters(letters)
        } else {
            letters
        };

        self.next_id = format!("{}{:03}", new_letters, new_number);
    }

    // Dividir el ID en letras y número
    fn split_id(&self, id: &str) -> (String, usize) {
        let letters = &id[..3]; // Primeros 3 caracteres
        let number = id[3..].parse::<usize>().unwrap(); // Últimos 3 caracteres convertidos a número

        (letters.to_string(), number)
    }

    // Incrementar las letras del ID
    fn increment_letters(&self, letters: String) -> String {
        let mut carry = true;
        let mut new_letters = letters.chars().collect::<Vec<_>>();

        for i in (0..3).rev() {
            if carry {
                if new_letters[i] == 'Z' {
                    new_letters[i] = 'A';
                } else {
                    new_letters[i] = (new_letters[i] as u8 + 1) as char;
                    carry = false;
                }
            }
        }

        new_letters.iter().collect::<String>()
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::TcpStream;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use crate::command::Instruction;
    use crate::config::node_settings::NodeSettings;
    use crate::logs::aof_logger::AofLogger;
    use crate::network::RespMessage;
    use crate::network::connection_handler::Handler;
    use crate::security::user_base::UserBase;

    #[test]
    fn test_handler_acepta_conexion_y_procesa_comando() {
        // Paso 1: creamos canal para recibir el Instruction desde ClientInput
        let (instruction_tx, instruction_rx) =
            mpsc::channel::<(String, Instruction, mpsc::Sender<RespMessage>)>();

        // Paso 2: obtenemos una dirección disponible dinámica
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        drop(listener); // liberamos para que el handler la use
        let settings = NodeSettings::new(&"./redis.conf".to_string()).unwrap();
        let logger = AofLogger::new(settings.clone());

        // Paso 3: iniciamos el handler en un hilo
        let mut handler = Handler::new(instruction_tx, settings.clone(), logger,UserBase::new());
        thread::spawn(move || {
            handler.init();
        });

        // Paso 4: conectamos como cliente
        thread::sleep(Duration::from_millis(300)); // tiempo para que se inicie el handler

        // Paso 5: conectarse como cliente y mandar comando RESP
        let mut stream =
            TcpStream::connect(settings.get_addr()).expect("No se pudo conectar al servidor");
        let comando = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
        stream.write_all(comando).unwrap();
        stream.flush().unwrap();

        // Paso 6: verificamos que el Instruction llegue
        let (_, received_instruction, _response_sender) = instruction_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("No se recibió Instruction");

        assert_eq!(received_instruction.instruction_type, "GET");
        assert_eq!(received_instruction.arguments[0], "foo");
    }

    #[test]
    fn test_update_id() {
        let dummy_sender = mpsc::channel().0;
        let settings = NodeSettings::new(&"./redis.conf".to_string()).unwrap();
        let logger = AofLogger::new(settings.clone());
        let handler = Handler::new(dummy_sender, settings, logger,UserBase::new());
        let mut handler = handler;

        assert_eq!(handler.next_id, "AAA000");

        handler.update_id();
        assert_eq!(handler.next_id, "AAA001");

        for _ in 1..999 {
            handler.update_id();
        }
    }
}
