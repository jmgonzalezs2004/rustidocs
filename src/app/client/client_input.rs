use crate::app::network::header::{InstructionType, Message};
use crate::app::network::redis_parser::read_resp_bulk_string;
use crate::app::operation::generic::Instruction;
use crate::app::operation::generic::ParsableBytes;
use std::io::BufReader;
use std::net::TcpStream;
use std::sync::mpsc::Sender;

use std::marker::PhantomData;

pub struct ClientInput<D, O>
where
    O: Clone + ParsableBytes,
        D: ParsableBytes,

{
    pub socket: TcpStream,
    pub sender: Sender<Instruction<O>>,
    client_id: u64,
    _marker: PhantomData<D>,
}

impl<D, O> ClientInput<D, O>
where
    O: Clone + ParsableBytes,
        D: ParsableBytes,

{
    pub fn new(socket: TcpStream, sender: Sender<Instruction<O>>,client_id: u64,
) -> Self {
        ClientInput::<D, O> {
            socket,
            sender,
            client_id,
            _marker: PhantomData,
        }
    }

    pub fn run(&mut self) {
        let mut reader = BufReader::new(self.socket.try_clone().unwrap());
        loop {
            match read_resp_bulk_string(&mut reader) {
                Err(ref e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    println!("Socket cerrado por el servidor.");
                    break;
                }
                Err(e) => {
                    eprintln!("Error leyendo del socket: {}", e);
                    break;
                }
                Ok(contenido) => {
                    if let Some(message) = Message::<D, O>::resp_to_message(&contenido) {
                        match message {
                            Message::State(_,_,_) => {
                                // Manejar el estado si es necesario
                                println!("Recibido estado, pero no implementado.");
                            }

                            Message::Instruction(instruction_type, instruction) => {
                                match instruction_type {
                                    // Ignora las request de otros clientes
                                    InstructionType::Request => {
                                        continue;
                                    }

                                    // Envia las responses del servidor
                                    InstructionType::Response => {
                                        self.sender.send(instruction).unwrap();
                                    }
                                }
                            }
                            _ => continue,
                        }
                    } else {
                        eprintln!("No se pudo parsear la oepracion: {:?}", contenido);
                        break;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn test_read_resp_bulk_string() {
        let data = b"$5\r\nhello\r\n";
        let mut cursor = Cursor::new(data);
        let result = read_resp_bulk_string(&mut cursor).unwrap();
        assert_eq!(result, b"hello");
    }

    #[test]
    fn test_read_resp_double_bulk_string() {
        let data = b"$5\r\nhello\r\n$5\r\nworld\r\n";
        let mut cursor = Cursor::new(data);
        let result = read_resp_bulk_string(&mut cursor).unwrap();
        assert_eq!(result, b"hello");

        let result2 = read_resp_bulk_string(&mut cursor).unwrap();
        assert_eq!(result2, b"world");
    }

    #[test]
    fn test_read_resp_bulk_string_invalid_header() {
        let data = b"invalid header";
        let mut cursor = Cursor::new(data);
        assert!(read_resp_bulk_string(&mut cursor).is_err());
    }
}
