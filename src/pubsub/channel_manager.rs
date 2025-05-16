use crate::command::types::Command;
use crate::network::resp_message::RespMessage;
use std::collections::HashMap;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

// Si se hace SUSCRIBE de un canal que no exite, se crea
// Un cliente puede hacer PUBLISH aunque no se encuentre suscripto a un canal
// Si un canal se queda sus suscriptores, se elimina.

pub struct ChannelManager {
    receiver: Receiver<(String, Command, Sender<String>, Sender<RespMessage>)>, // (client_id, Command, response_sender, client_sender)
    channels: HashMap<String, HashMap<String, Sender<RespMessage>>>, // channel_id -> { client_id -> sender al cliente }
}

impl ChannelManager {
    pub fn new(receiver: Receiver<(String, Command, Sender<String>, Sender<RespMessage>)>) -> Self {
        Self {
            receiver,
            channels: HashMap::new(),
        }
    }

    pub fn run(&mut self) {
        while let Ok((client_id, command, response_sender, client_sender)) = self.receiver.recv() {
            match command {
                Command::Subscribe(channel_id) => {
                    self.channels
                        .entry(channel_id.clone())
                        .or_insert_with(HashMap::new);

                    if self.channels[&channel_id].contains_key(&client_id) {
                        let _ = response_sender.send("Ya estás suscripto a ese canal".to_string());
                        continue;
                    }

                    self.channels
                        .get_mut(&channel_id)
                        .unwrap()
                        .insert(client_id.clone(), client_sender);

                    let _ = response_sender.send("".to_string()); // "" indica éxito
                }

                Command::Unsubscribe(channel_id) => {
                    if let Some(subs) = self.channels.get_mut(&channel_id) {
                        if subs.remove(&client_id).is_some() {
                            if subs.is_empty() {
                                self.channels.remove(&channel_id);
                            }
                            let _ = response_sender.send("".to_string());
                        } else {
                            let _ = response_sender
                                .send("No estabas suscripto a ese canal.".to_string());
                        }
                    } else {
                        let _ = response_sender.send("El canal no existe".to_string());
                    }
                }

                Command::Publish(channel_id, message) => {
                    if let Some(subs) = self.channels.get(&channel_id) {
                        for (_sub_id, sub_sender) in subs {
                            let _ = sub_sender.send(message.clone());
                        }
                    } else {
                        let _ = response_sender.send("El canal no existe".to_string());
                    }
                    let _ = response_sender.send("".to_string());
                }

                _ => {
                    let _ =
                        response_sender.send("Comando no soportado en ChannelManager".to_string());
                }
            }
        }
    }
}
