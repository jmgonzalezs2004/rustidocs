use std::sync::mpsc::{Sender, Receiver, channel};
use crate::network::resp_message::RespMessage;

struct indentifier {
    id: String,
    sender: Sender<RespMessage>,
}

impl indentifier {
    pub fn new(id: String, sender: Sender<RespMessage>) -> Self {
        Self { id, sender }
    }
    
    pub fn run(&mut self) {
        // Implement the logic for the identifier
        // This could involve listening for messages and processing them
        // For now, we'll just print the id
        println!("Identifier running with id: {}", self.id);
    }
}