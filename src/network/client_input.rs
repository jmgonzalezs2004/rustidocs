/*

    Franca Aca va lo del parser y agregale un loop para que lea del tcp y mande la instruccion al sender

*/
use crate::command::Instruction;

use std::io::{BufRead, BufReader, Lines};
use std::net::{TcpListener, TcpStream};
use std::str::FromStr;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};

use super::resp_message::RespMessage;


pub struct ClientInput {
    conection: TcpStream,
    sender: mpsc::Sender<Instruction>,
    output_sender: mpsc::Sender<RespMessage>,
}

impl ClientInput {
    pub fn new(sender: mpsc::Sender<Instruction>, conection: TcpStream,     output_sender: mpsc::Sender<RespMessage>,
    ) -> Self {
        Self { sender, conection,output_sender }
    }

    pub fn run(&mut self) {
        ()
    }
}

