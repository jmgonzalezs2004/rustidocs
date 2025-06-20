use crate::app::operation::generic::{Applicable, Instruction, ParsableBytes, Transformable};
use std::net::TcpStream;
use std::sync::mpsc::Sender;

pub struct ClientInput<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
{
    pub socket: TcpStream,
    pub sender: Sender<Instruction<O>>,
    pub PLACEHOLDER: D,
}

impl<D, O> ClientInput<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
{
    pub fn new(socket: TcpStream, sender: Sender<Instruction<O>>, PLACEHOLDER: D) -> Self {
        ClientInput {
            socket,
            sender,
            PLACEHOLDER,
        }
    }

    pub fn run(&mut self) {
        // Aquí se implementaría la lógica para leer del socket y enviar instrucciones al sender.
        // Por simplicidad, este método está vacío.
    }
}
