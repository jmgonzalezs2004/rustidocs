/*

    Franca Aca va lo del parser y agregale un loop para que lea del tcp y mande la instruccion al sender

*/
use crate::command::Instruction;

use std::io::{BufRead, BufReader, Lines};
use std::net::{TcpListener, TcpStream};
use std::str::FromStr;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};


pub struct ClientInput {
    conection: TcpStream,
    sender: mpsc::Sender<Instruction>,
}

impl ClientInput {
    pub fn new(sender: mpsc::Sender<Instruction>, conection: TcpStream) -> Self {
        Self { sender, conection }
    }

    pub fn run(&mut self) {
        ()
    }
}