use crate::app::operation::generic::Instruction;
use crate::app::operation::generic::{Applicable, ParsableBytes, Transformable};
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::sync::mpsc::Sender;

pub struct ClientInput<O>
where
    O: Clone + ParsableBytes,
{
    pub socket: TcpStream,
    pub sender: Sender<Instruction<O>>,
}

impl<O> ClientInput<O>
where
    O: Clone + ParsableBytes,
{
    pub fn new(socket: TcpStream, sender: Sender<Instruction<O>>) -> Self {
        ClientInput { socket, sender }
    }

    pub fn run(&mut self) {
        let reader = BufReader::new(&self.socket);
        for line in reader.lines() {
            match line {
                Ok(message) => {
                    let resp_string = extract_resp_string(&message);
                    if let Some(resp) = resp_string {
                        // Parse the RESP message into an Instruction
                        if let Some((instruction, _)) = Instruction::from_bytes(resp.as_bytes()) {
                            // Send the instruction to the sender channel
                            if self.sender.send(instruction).is_err() {
                                // Handle the error, e.g., log or break
                                break;
                            }
                        } else {
                            // Handle parsing error, e.g., log or break
                            break;
                        }
                    } else {
                        // Handle case where resp_string is None, e.g., log or break
                        break;
                    }
                }
                Err(e) => {
                    // Handle the error, e.g., log or break
                    break;
                }
            }
        }
    }
}

pub fn extract_resp_string(resp: &str) -> Option<&str> {
    // Busca el primer salto de línea (fin del header RESP)
    let mut parts = resp.splitn(2, "\r\n");
    let _header = parts.next()?;
    let rest = parts.next()?;
    // Busca el siguiente salto de línea (fin del mensaje)
    let mut msg_parts = rest.splitn(2, "\r\n");
    let msg = msg_parts.next()?;
    Some(msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_resp_string() {
        let resp = "$23\r\nhe$lo esto es un string\r\n";
        let result = extract_resp_string(resp);
        assert_eq!(result, Some("he$lo esto es un string"));

        let resp2 = "$5\r\nabcde\r\n";
        let result2 = extract_resp_string(resp2);
        assert_eq!(result2, Some("abcde"));

        // Caso con formato incorrecto
        let resp3 = "$5\nabcde\n";
        let result3 = extract_resp_string(resp3);
        assert_eq!(result3, None);
    }
}
