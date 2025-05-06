use std::sync::mpsc::{Sender, Receiver,channel};
use crate::network::resp_message::RespMessage;
use crate::network::client_id::ClientId;
pub struct channel{
    pub channel_id: usize,
    pub receiver: Receiver<RespMessage>,
    pub subscribers: Vec<ClientId>,
}

impl channel{
    pub fn new(channel_id: usize,receiver:Receiver<RespMessage>) -> Self {
        Self {
            channel_id,
            receiver, 
            subscribers: Vec::new(),
        }
    }

    pub fn run(&mut self){
        for instruction in self.receiver.iter(){
            match instruction{

            }

        }
        
    }
    
}


