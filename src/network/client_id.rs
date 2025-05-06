use std::sync::mpsc::{Sender, Receiver, channel};
use crate::network::resp_message::RespMessage;

pub struct ClientId {
    id: String,
    sender: Sender<RespMessage>,
}

impl ClientId {
    pub fn new(id: String, sender: Sender<RespMessage>) -> Self {
        Self { id, sender }
    }
    
    pub fn send(&self, message: RespMessage) {
        self.sender.send(message).unwrap();
    }

    pub fn get_id(&self) -> &String {
        &self.id
    }
}

impl PartialEq for ClientId {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}