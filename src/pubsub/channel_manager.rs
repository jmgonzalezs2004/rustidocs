use crate::network::client_id::ClientId;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::channel;
use std::sync::mpsc::Sender;
use std::thread;
use std::thread::JoinHandle;
use super::{channel::{self, Channel}, pubsub_instruction::PubSubInstruction};
use crate::command::types::Command;
pub struct ChannelManager {
    channels: HashMap<usize,(JoinHandle<()>,Sender<PubSubInstruction>)>,
    receiver: Receiver<(Command,ClientId)>,
}

impl ChannelManager {
    pub fn new(receiver: Receiver<(Command,ClientId)>) -> Self {
        Self {
            channels: HashMap::new(),
            receiver,
        }
    }

    pub fn run(&mut self) {
        for (instruction,client) in self.receiver.iter() {
            match instruction {
                Command::Subscribe(channel) => {
                    if !self.channels.contains_key(&channel) {
                        self.create_channel(channel);
                    }
                    self.subscribe(channel, client);
                }
                Command::Unsubscribe(client_id) => {
                    self.unsubscribe(channel_id, client_id);
                }
                Command::Publish(channel,message) => {
                    self.publish(channel_id, message);
                }
                _ =>{
                    println!("No deberia haber recibido esto"); //Profundizar en el futuro
                    }
                }
            }
    }

    
    fn unsubscribe(&mut self, channel_id: usize, client_id: ClientId) {
        if let Some((_, tx)) = self.channels.get_mut(&channel_id) {
            let instruction = PubSubInstruction::Unsubscribe(client_id);
            tx.send(instruction).unwrap();
        }
    }
    fn publish(&mut self, channel_id: usize, message: String) {
        if let Some((_, tx)) = self.channels.get_mut(&channel_id) {
            let instruction = PubSubInstruction::Publish(message);
            tx.send(instruction).unwrap();
        }
    }
    fn subscribe(&mut self, channel_id: usize, client_id: ClientId) {
        if let Some((_, tx)) = self.channels.get_mut(&channel_id) {
            let instruction = PubSubInstruction::Subscribe(client_id);
            tx.send(instruction).unwrap();
        }
    }
    fn create_channel(&mut self, channel_id: usize) {
        let (tx, rx) = channel();        
        let channel_join  = thread::spawn(move || {
            let mut  channel= Channel::new(channel_id.clone(),rx, );
            channel.run();
        });
        self.channels.insert(channel_id,(channel_join,tx));
    }

}
