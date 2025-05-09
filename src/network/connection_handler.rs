use super::client_input::ClientInput;
use super::client_output::ClientOutput;
use crate::command::Instruction;
use crate::network::RespMessage;
use std::net::{SocketAddr, TcpListener};
use std::sync::mpsc;
use std::sync::mpsc::Sender;
use std::thread::{self, JoinHandle};

pub struct Handler {
    connections: Vec<(JoinHandle<()>, JoinHandle<()>)>, //El primero es el que client input y el segundo el output
    sender: mpsc::Sender<(Instruction, Sender<RespMessage>)>,
    address: SocketAddr,
}

impl Handler {
    pub fn new(
        sender: mpsc::Sender<(Instruction, Sender<RespMessage>)>,
        address: SocketAddr,
    ) -> Self {
        // Este sender es el extremo de escritura al command_executor.
        Self {
            sender,
            connections: Vec::new(),
            address,
        }
    }

    pub fn init(&mut self) {
        self.recieve_conection();
    }

    fn recieve_conection(&mut self) {
        let listener = TcpListener::bind(self.address).unwrap();
        loop {
            let (client_stream, _socket_addr) = listener.accept().unwrap();

            //Este channel se manda junta a la instruccion para que llegue el resultado al output
            let (tx, rx) = mpsc::channel();

            let client_stream_clone = client_stream.try_clone().unwrap();
            let sender_clone = self.sender.clone();

            let input = thread::spawn(move || {
                let mut client = ClientInput::new(sender_clone, client_stream_clone, tx);
                client.run();
            });

            let client_stream_clone = client_stream.try_clone().unwrap();

            let output = thread::spawn(move || {
                let mut client = ClientOutput::new(client_stream_clone, rx);
                client.run();
            });

            self.connections.push((input, output));
        }
    }
}
