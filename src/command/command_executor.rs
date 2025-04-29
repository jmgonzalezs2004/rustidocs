use std::collections::HashMap;
use crate::network::resp_message::RespMessage;
use super::types::DataType;
use crate::command::Instruction;
use crate::command::types::Command;
use crate::command::ResponseType;
use crate::command::commands::*;


pub struct CommandExecutor {
    pub db: HashMap<String, DataType>,
}

impl CommandExecutor {
    pub fn new() -> Self {
        CommandExecutor {
            db: HashMap::new(),
        }
    }

    pub fn execute_instruction(&mut self, instruction: Instruction) -> RespMessage {
        match instruction.to_command() {
            Ok(command) => match command.execute(&mut self.db) {
                Ok(response) => RespMessage::from_response(response),
                Err(e) => RespMessage::error(e),
            },
            Err(e) => RespMessage::error(e),
        }
    }
}

impl Command {
    pub fn execute(&self, db: &mut HashMap<String, DataType>) -> Result<ResponseType, String> {
        match self {
            Command::Set(key, val) => set_item(db, key, val),
            Command::Get(key) => get_item(db, key),
            Command::Rpush(key, val) | Command::Sadd(key, val) => append_item(db, key, val, &self),
            Command::Lrange(key, start, end) => get_slice(db, key, start, end),
            Command::Smembers(key) => get_set_items(db, key),
            Command::Scard(key) => get_set_data(db, key, None, &self),
            Command::Sismember(key, val) => get_set_data(db, key, Some(val), &self),
            Command::SMove(source, destination, value) => {
                move_data_to_other_set(db, source, destination, value)
            }
        }
    }
}