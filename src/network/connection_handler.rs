
use std::net::{SocketAddr, TcpListener};
use std::process::Output;
use std::thread::{self, spawn,JoinHandle };
use std::sync::mpsc::{self, channel};
use crate::command::Instruction;
use super::client_input::ClientInput;
use super::client_output::ClientOutput;



struct Handler{
    connections: Vec<(JoinHandle<()>,JoinHandle<()>)>,//El primero es el que client input y el segundo el output
    sender: mpsc::Sender<Instruction>,
    address: SocketAddr,
}

impl Handler {
    pub fn new( sender: mpsc::Sender<Instruction>, address: SocketAddr) -> Self {
        Self {
            sender,
            connections: Vec::new(),
            address,
        }
    }

    pub fn init(&mut self){
        self.recieve_conection();
    }

    fn recieve_conection(&mut self){
        let listener = TcpListener::bind(self.address).unwrap();
        loop{
            let (client_stream, _socket_addr) = listener.accept().unwrap();

            //Este channel se manda junta a la instruccion para que llegue el resultado al output
            let (tx, rx) = mpsc::channel(); 

            let client_stream_clone = client_stream.try_clone().unwrap();
            let sender_clone = self.sender.clone();

            let input  = thread::spawn(move || {
                let mut client = ClientInput::new(sender_clone, client_stream_clone,tx);
                client.run();
            });

            let client_stream_clone = client_stream.try_clone().unwrap();
            
            let output  = thread::spawn(move || {
                let mut  client = ClientOutput::new(client_stream_clone,rx, );
                client.run();
            });

            self.connections.push((input,output));

        }
    }

    }


//use std::io::{BufReader, BufRead, Write};


/* 
use std::io::{Read, Write};
use std::net::TcpStream;
use crate::network::RespParser;
use crate::command::CommandExecutor;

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
                            let mut executor = CommandExecutor::new();
                            let response = executor.execute_instruction(instruction);
                            let response_bytes = response.as_bytes();
                            self.stream.write_all(&response_bytes).expect("Error enviando respuesta");
                            self.stream.flush().expect("Error flusheando respuesta");
                        }
                        None => {
                            let error_response = b"Error: mensaje vacio.\r\n";
                            self.stream.write_all(error_response).expect("Error enviando error");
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

*/
