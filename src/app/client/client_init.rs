use crate::app::operation::generic::Applicable;
use crate::app::operation::generic::Instruction;
use crate::app::operation::generic::ParsableBytes;
use crate::app::operation::generic::Transformable;
use crate::app::client::client_data::Client;
use std::net::TcpStream;
use std::sync::mpsc::{channel, Receiver};
use std::thread::JoinHandle;
/* 
pub struct ClientThread
{
    input_threath: JoinHandle<()>,
    output_threath: JoinHandle<()>,
}

impl ClientThread {
    pub fn new<D, O>(
        client: Client<D, O>,
        input_stream: TcpStream,
        output_stream: TcpStream,
    ) -> (Self, Receiver<Instruction<O>>)
    where
        O: Applicable<D> + Transformable + Clone + ParsableBytes,
            D: ParsableBytes,

    {
       
    }
}
*/