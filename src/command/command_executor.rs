//! Implementación de la estructura ejecutora de comandos
//! y los comandos en sí.

// IMPORTS
use crate::command::Instruction;
use crate::command::ResponseType;
use crate::command::commands::*;
pub(crate) use crate::command::types::Command;
use crate::network::resp_message::RespMessage;
use crate::storage::data_store::DataStore;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

// CÓDIGO
pub struct CommandExecutor {
    pub db: DataStore,
    instruction_receiver: Receiver<(String, Instruction, Sender<RespMessage>)>,
    pubsub_sender: Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
}

impl CommandExecutor {
    pub fn new(
        db: DataStore,
        instruction_receiver: Receiver<(String, Instruction, Sender<RespMessage>)>,
        pubsub_sender: Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
    ) -> Self {
        Self {
            db,
            instruction_receiver,
            pubsub_sender,
        }
    }
    pub fn run(&mut self) {
        while let Ok((client_id, instruction, response_sender)) = self.instruction_receiver.recv() {
            let pubsub_sender = self.pubsub_sender.clone();
            let response = self.execute_instruction(client_id, instruction, &pubsub_sender, &response_sender);
            let _ = response_sender.send(response);
        }
    }

    pub fn execute_instruction(&mut self, client_id: String, instruction: Instruction, pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>, response_sender: &Sender<RespMessage>) -> RespMessage {
        match instruction.to_command() {
            Ok(command) => match Command::execute(&command, client_id, &mut self.db, pubsub_sender, &response_sender) {
                Ok(response) => RespMessage::from_response(response),
                Err(e) => RespMessage::Error(e),
            },
            Err(e) => RespMessage::Error(e),
        }
    }
}

impl Command {
    pub fn execute(&self, client_id: String, store: &mut DataStore, pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>, response_sender: &Sender<RespMessage>) -> Result<ResponseType, String> {
        match self {
            // STRING COMMANDS
            Command::Append(key, val) => str_concat(store, &key, &val),
            Command::Echo(val) => Ok(ResponseType::Str(format!("{}", val))),
            Command::Del(keys) => bulk_delete(store, &keys),
            Command::Get(key) => get(store, &key),
            Command::Getdel(key) => retrieve_delete(store, &key),
            Command::Set(key, value) => set(store, key.clone(), value.clone()),
            Command::Strlen(key) => get_len(store, &key, &self),
            Command::Substr(key, start, end) | Command::Getrange(key, start, end) => {
                string_slice(store, &key, &start, &end)
            }

            // LIST COMMANDS
            Command::Llen(key) => get_len(store, key, &self),
            Command::Lpop(key, amount) | Command::Rpop(key, amount) => {
                list_pop(store, key, amount, &self)
            }
            Command::Lpush(key, val) => left_push(store, key, val),
            Command::Lrange(key, start, end) => get_slice(store, key, *start, *end),
            Command::Rpush(key, values) => append(store, key.clone(), values.clone()),

            // SET COMMANDS
            Command::Sadd(key, values) => sadd(store, key.clone(), values.clone()),
            Command::Scard(key) => get_len(store, key, &self),
            Command::Sismember(key, val) => get_set_data(store, key, val),
            Command::Smembers(key) => get_set_items(store, key),
            Command::SMove(source, destination, value) => {
                move_data_to_other_set(store, source, destination, value)
            }
            Command::Spop(key, amount) => set_pop(store, key, amount),

            // PUBSUB COMMANDS
            Command::Subscribe(channel_id) => subscribe(client_id, channel_id.clone(), pubsub_sender, &response_sender),
            Command::Unsubscribe(channel_id) => unsubscribe(client_id, channel_id.clone(), pubsub_sender),
            Command::Publish(channel_id, message) => publish(client_id, channel_id.to_string(), pubsub_sender, message),
            
        }
    }
}