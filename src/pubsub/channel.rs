/*

Comento los archivos pub/sub porque me daban errores de compilación

use std::sync::mpsc::Receiver;
use crate::network::client_id::ClientId;
use super::pubsub_instruction::PubSubInstruction;
use std::collections::HashMap;


pub struct Channel{
    pub channel_id: usize,
    pub receiver: Receiver<PubSubInstruction>,
    pub subscribers: HashMap<String,ClientId>,
}

impl Channel{
    pub fn new(channel_id: usize,receiver:Receiver<PubSubInstruction>) -> Self {
        Self {
            channel_id,
            receiver, 
            subscribers: HashMap::new(),
        }
    }

    pub fn run(&mut self){
        for instruction in self.receiver.iter(){
            match instruction{
                PubSubInstruction::Subscribe(client_id) => {
                    self.subscribers.insert(client_id.get_id().to_string(),client_id);
                }
                PubSubInstruction::Unsubscribe(client_id) => {
                    self.subscribers.remove(client_id.get_id());
                }
                PubSubInstruction::Publish(message) => {
                    for client in self.subscribers.values() {
                        client.send(message.clone());
                    }
                }

            }

        }
        
    }
 
}


*/