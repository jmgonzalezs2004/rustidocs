/*

Comento los archivos pub/sub porque me daban errores de compilación

use crate::command::instruction;
use crate::network::client_id::ClientId;
use crate::network::resp_message::RespMessage;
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
        while let Ok((instruction, client)) = self.receiver.recv() {
            match instruction {
                Command::Subscribe(channel_id) => {
                    let channel_sender = self.get_channel_sender(channel_id);
                    self.subscribe(channel_sender, client);
                }
                Command::Unsubscribe(channel_id) => {
                    let channel_sender = self.get_channel_sender(channel_id);
                    self.unsubscribe(channel_sender, client);
                }
                Command::Publish(channel_id,message) => {
                    let channel_sender = self.get_channel_sender(channel_id);
                    self.publish(channel_sender, message);
                }
                _ =>{
                    println!("No deberia haber recibido esto"); //Profundizar en el futuro
                    }
                }
            }
    }

    fn get_channel_sender(&mut self, channel_id: usize) -> Sender<PubSubInstruction> {
        if let Some((_, sender)) = self.channels.get(&channel_id) {
            sender.clone()
        } else {
            self.create_channel(channel_id)
        }
    }
 
    fn unsubscribe(&self, channel_sender: Sender<PubSubInstruction>, client_id: ClientId) {
            let instruction = PubSubInstruction::Unsubscribe(client_id);
            channel_sender.send(instruction).unwrap();
        }
    
    fn publish(&self, channel_sender: Sender<PubSubInstruction>, message: RespMessage) {
            let instruction = PubSubInstruction::Publish(message);
            channel_sender.send(instruction).unwrap();
        }
    
    fn subscribe(&self, channel_sender: Sender<PubSubInstruction>, client_id: ClientId) {
            let instruction = PubSubInstruction::Subscribe(client_id);
            channel_sender.send(instruction).unwrap();
    }

    fn create_channel(&mut self, channel_id: usize) -> Sender<PubSubInstruction> {
        let (tx, rx) = channel();        
        let channel_join  = thread::spawn(move || {
            let mut  channel= Channel::new(channel_id,rx, );
            channel.run();
        });
        self.channels.insert(channel_id,(channel_join,tx.clone()));
        tx
    }

}
*/