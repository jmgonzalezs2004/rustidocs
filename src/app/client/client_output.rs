use crate::app::operation::generic::{Applicable, Instruction, ParsableBytes, Transformable};
use std::net::TcpStream;
use std::sync::mpsc::Receiver;

pub struct ClientOutput<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
{
    pub socket: TcpStream,
    pub receiver: Receiver<Instruction<O>>,
    pub PLACEHOLDER: D,
}

impl<D, O> ClientOutput<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
{
    pub fn new(socket: TcpStream, receiver: Receiver<Instruction<O>>, PLACEHOLDER: D) -> Self {
        ClientOutput {
            socket,
            receiver,
            PLACEHOLDER,
        }
    }

    pub fn run(&mut self) {
        // Aquí se implementaría la lógica para leer del socket y enviar instrucciones al sender.
        // Por simplicidad, este método está vacío.
    }
}
