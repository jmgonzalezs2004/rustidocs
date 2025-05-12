//! Implementación de la estructura ejecutora de comandos
//! y los comandos en sí.

// IMPORTS
use crate::command::Instruction;
use crate::command::ResponseType;
use crate::command::commands::*;
pub(crate) use crate::command::types::Command;
use crate::logs::aof_logger::AofLogger;
use crate::network::resp_message::RespMessage;
use crate::storage::data_store::DataStore;
use crate::storage::snapshot_manager::create_dump;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

// CÓDIGO

/// Estructura ejecutora de comandos, responsabilidades:
/// * Guardar la base de datos del nodo.
/// * Ejecutar las instrucciones recibidas.
pub struct CommandExecutor {
    pub guard: Arc<RwLock<DataStore>>,
    instruction_receiver: Receiver<(Instruction, Sender<RespMessage>)>,
    logger: Arc<AofLogger>,
    counter: u64,
    backup_counter: u64,
}

impl CommandExecutor {
    pub fn new(
        guard: Arc<RwLock<DataStore>>,
        instruction_receiver: Receiver<(Instruction, Sender<RespMessage>)>,
        logger: Arc<AofLogger>,
        backup_counter: u64,
    ) -> Self {
        Self {
            guard,
            instruction_receiver,
            logger,
            counter: 0,
            backup_counter,
        }
    }

    pub fn run(&mut self) {
        while let Ok((instruction, response_sender)) = self.instruction_receiver.recv() {
            let response = self.execute_instruction(instruction);
            let _ = response_sender.send(response);
        }
    }

    fn try_execute(&mut self, instruction: Instruction) -> Result<RespMessage, String> {
        // TODO: Modularizar cositas
        let command = instruction.to_command().map_err(|e| {
            format!(
                "ERROR on {} with {:?}, {}",
                instruction.instruction_type, instruction.arguments, e
            )
        })?;

        let mut guard = self.guard.write().map_err(|e| {
            format!(
                "ERROR when trying to read on {} with {:?}, {}",
                instruction.instruction_type, instruction.arguments, e
            )
        })?;

        let response =
            Command::execute(&command, &mut guard, self.logger.clone()).map_err(|e| {
                format!(
                    "ERROR on {} with {:?}, {}",
                    instruction.instruction_type, instruction.arguments, e
                )
            })?;
        self.counter += 1;
        Ok(RespMessage::from_response(response))
    }

    pub fn execute_instruction(&mut self, instruction: Instruction) -> RespMessage {
        if self.counter % self.backup_counter == 0 {
            let guard = self.guard.read().unwrap();
            let dst = "./dump.rdb".to_string();
            if let Err(e) = create_dump(&guard, &dst) {
                self.logger.log_error(format!("{}", e));
            }
        }
        self.try_execute(instruction).unwrap_or_else(|e| {
            self.logger.log_debug(format!("{}", e));
            RespMessage::Error(e)
        })
    }
}

impl Command {
    /// Ejecutar la operacion asociada sobre la base de datos seleccionada.
    /// # Returns
    /// * `ResponseType` Respuesta de la operación.
    /// # Raises
    /// * `WRONGTYPE` El valor asociado a la clave no es del tipo soportado por la op.
    pub fn execute(
        &self,
        store: &mut DataStore,
        logger: Arc<AofLogger>,
    ) -> Result<ResponseType, String> {
        match self {
            // STRING COMMANDS
            Command::Append(key, val) => str_concat(store, key, val),
            Command::Echo(val) => Ok(ResponseType::Str(format!("{}", val))),
            Command::Del(keys) => bulk_delete(store, keys),
            Command::Get(key) => get(store, key),
            Command::Getdel(key) => retrieve_delete(store, key),
            Command::Set(key, value) => set(store, key.clone(), value.clone()),
            Command::Strlen(key) => get_len(store, key, &self),
            Command::Substr(key, start, end) | Command::Getrange(key, start, end) => {
                string_slice(store, key, start, end)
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

            Command::BgSave => backup_ds(store, logger, true),
            Command::Save => backup_ds(store, logger, false),
        }
    }
}
