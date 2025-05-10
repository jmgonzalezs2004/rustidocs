use super::client_input::ClientInput;
use super::client_output::ClientOutput;
use crate::command::Instruction;
use crate::logs::aof_logger::AofLogger;
use crate::network::RespMessage;
use std::net::{SocketAddr, TcpListener};
use std::sync::mpsc::Sender;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};

pub struct Handler {
    connections: Vec<(JoinHandle<()>, JoinHandle<()>)>, //El primero es el que client input y el segundo el output
    sender: mpsc::Sender<(Instruction, Sender<RespMessage>)>,
    address: SocketAddr,
    logger: Arc<AofLogger>,
}

impl Handler {
    pub fn new(
        sender: mpsc::Sender<(Instruction, Sender<RespMessage>)>,
        address: SocketAddr,
        logger: Arc<AofLogger>,
    ) -> Self {
        // Este sender es el extremo de escritura al command_executor.
        Self {
            sender,
            connections: Vec::new(),
            address,
            logger,
        }
    }

    pub fn init(&mut self) {
        self.recieve_conection();
    }

    fn recieve_conection(&mut self) {
        let listener = TcpListener::bind(self.address).unwrap();
        self.logger
            .log_notice(format!("Server listening on {}", self.address));
        let mut curr_cli_id: usize = 1;
        loop {
            let (client_stream, socket_addr) = listener.accept().unwrap();
            self.logger.log_event(format!(
                "Accepted {}:{} connected, ID {}",
                socket_addr.ip(),
                socket_addr.port(),
                curr_cli_id
            ));

            //Este channel se manda junta a la instruccion para que llegue el resultado al output
            let (tx, rx) = mpsc::channel();

            let client_stream_clone = client_stream.try_clone().unwrap();
            let sender_clone = self.sender.clone();

            let client_logger = self.logger.clone();
            let input = thread::spawn(move || {
                let mut client = ClientInput::new(
                    curr_cli_id,
                    sender_clone,
                    client_stream_clone,
                    tx,
                    client_logger,
                );
                client.run();
            });

            let client_stream_clone = client_stream.try_clone().unwrap();

            let output = thread::spawn(move || {
                let mut client = ClientOutput::new(client_stream_clone, rx);
                client.run();
            });

            self.connections.push((input, output));
            curr_cli_id += 1;
        }
    }
}
