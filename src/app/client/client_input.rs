use crate::app::network::header::{InstructionType, Message};
use crate::app::operation::generic::Instruction;
use crate::app::operation::generic::{Applicable, ParsableBytes, Transformable};
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::sync::mpsc::Sender;

use std::marker::PhantomData;

pub struct ClientInput<D, O>
where
    O: Clone + ParsableBytes,
{
    pub socket: TcpStream,
    pub sender: Sender<Instruction<O>>,
    _marker: PhantomData<D>,
}

impl<D, O> ClientInput<D, O>
where
    O: Clone + ParsableBytes,
{
    pub fn new(socket: TcpStream, sender: Sender<Instruction<O>>) -> Self {
        ClientInput::<D, O> {
            socket,
            sender,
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
                            Message::State(_) => {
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

fn read_resp_bulk_string<R: BufRead>(reader: &mut R) -> Result<Vec<u8>, std::io::Error> {
    let mut header = Vec::new();
    // Lee el header hasta \n (incluye \r\n)
    reader.read_until(b'\n', &mut header)?;
    // Ejemplo de header: b"$5\r\n"
    if header.len() < 4 || header[0] != b'$' {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Header RESP inválido",
        ));
    }
    // Extrae la longitud
    let len_str = std::str::from_utf8(&header[1..header.len() - 2]).unwrap();
    let len: usize = len_str.parse().unwrap();

    // Lee el contenido exacto
    let mut content = vec![0u8; len];
    reader.read_exact(&mut content)?;

    // Lee el \r\n final
    let mut crlf = [0u8; 2];
    reader.read_exact(&mut crlf)?;

    Ok(content)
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
