use crate::app::operation::generic::{Applicable, Instruction, ParsableBytes, Transformable};
use crate::command::instruction;
use crate::parser::response_parser::format_resp_message;
use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc::Receiver;

pub struct ClientOutput<O>
where
    O: Clone + ParsableBytes,
{
    pub socket: TcpStream,
    pub receiver: Receiver<Instruction<O>>,
    pub channel_name: String,
}

impl<O> ClientOutput<O>
where
    O: Clone + ParsableBytes,
{
    pub fn new(
        socket: TcpStream,
        receiver: Receiver<Instruction<O>>,
        channel_name: String,
    ) -> Self {
        ClientOutput {
            socket,
            receiver,
            channel_name,
        }
    }

    pub fn run(&mut self) {
        for instruction in self.receiver.iter() {
            let resp_message = self.instruction_to_resp(&instruction);
            self.socket.write(&resp_message).unwrap();
        }
    }

    pub fn instruction_to_resp(&self, instruction: &Instruction<O>) -> Vec<u8> {
        let instruction_bytes = instruction.to_bytes();
        let mut resp = Vec::new();
        resp.extend_from_slice(b"*3\r\n");
        resp.extend_from_slice(b"$3\r\nPUB\r\n");
        resp.extend_from_slice(format!("${}\r\n", self.channel_name.len()).as_bytes());
        resp.extend_from_slice(self.channel_name.as_bytes());
        resp.extend_from_slice(b"\r\n");
        resp.extend_from_slice(format!("${}\r\n", instruction_bytes.len()).as_bytes());
        resp.extend_from_slice(&instruction_bytes);
        resp.extend_from_slice(b"\r\n");

        resp
    }
}
