use crate::app::operation::generic::{Applicable, Instruction, Transformable};
use std::net::TcpStream;
use std::sync::mpsc::Sender;

pub struct ClientInput<D, O>
where
    O: Applicable<D> + Transformable + Clone,
{
    pub socket: TcpStream,
    pub sender: Sender<Instruction<O>>,
}

impl<D, O> ClientInput<D, O>
where
    O: Applicable<D> + Transformable + Clone,
{
    pub fn new(socket: TcpStream, sender: Sender<Instruction<O>>) -> Self {
        ClientInput { socket, sender }
    }

    pub fn run(&mut self) {
        // Aquí se implementaría la lógica para leer del socket y enviar instrucciones al sender.
        // Por simplicidad, este método está vacío.
    }
}
