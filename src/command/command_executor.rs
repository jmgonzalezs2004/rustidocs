//! Implementación de la estructura ejecutora de comandos
//! y los comandos en sí.

// IMPORTS
use crate::command::Instruction;
use crate::command::ResponseType;
use crate::command::commands::*;
use crate::command::types::{Command, Context};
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
    context: Arc<Context>,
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
            context: Arc::new(Context::new(logger)),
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

    fn format_reading_error(ins_type: &String, args: &Vec<String>, e: String) -> String {
        format!(
            "ERROR when trying to read on {} with {:?}, {}",
            ins_type, args, e
        )
    }

    fn format_op_error(ins_type: &String, args: &Vec<String>, e: String) -> String {
        format!("ERROR on {} with {:?}, {}", ins_type, args, e)
    }
    
    fn execute_read_command(&self, instruction: Instruction, command: Command) -> Result<RespMessage, String> {
        let guard = self.guard.read().map_err(|e| {
            Self::format_reading_error(
                &instruction.instruction_type,
                &instruction.arguments,
                e.to_string(),
            )
        })?;
        let response = command
            .execute_read(&guard, Some(self.context.clone()))
            .map_err(|e| {
                Self::format_op_error(&instruction.instruction_type, &instruction.arguments, e)
            })?;
        Ok(RespMessage::from_response(response))
    }
    
    fn execute_write_command(&mut self, instruction: Instruction, command: Command) -> Result<RespMessage, String> {
        let mut guard = self.guard.write().map_err(|e| {
            Self::format_reading_error(
                &instruction.instruction_type,
                &instruction.arguments,
                e.to_string(),
            )
        })?;
        let response = command
            .execute_write(&mut *guard, Some(self.context.clone()))
            .map_err(|e| {
                Self::format_op_error(&instruction.instruction_type, &instruction.arguments, e)
            })?;
        self.counter += 1;
        Ok(RespMessage::from_response(response))
    }

    fn try_execute(&mut self, instruction: Instruction) -> Result<RespMessage, String> {
        let command = instruction.to_command().map_err(|e| {
            Self::format_op_error(&instruction.instruction_type, &instruction.arguments, e)
        })?;

        if command.writes_on_db() {
            return self.execute_write_command(instruction, command)
        }
        self.execute_read_command(instruction, command)
    }

    pub fn execute_instruction(&mut self, instruction: Instruction) -> RespMessage {
        if self.counter % self.backup_counter == 0 {
            let guard = self.guard.read().unwrap();
            let dst = "./dump.rdb".to_string();
            if let Err(e) = create_dump(&guard, &dst) {
                self.context.logger.log_error(format!("{}", e));
            }
        }
        self.try_execute(instruction).unwrap_or_else(|e| {
            self.context.logger.log_debug(format!("{}", e));
            RespMessage::Error(e)
        })
    }
}

impl Command {
    
    /// Ejecuta la operación de **escritura** asociada sobre la base de datos seleccionada.
    /// # Returns
    /// * `ResponseType` Respuesta de la operación.
    /// # Raises
    /// * `WRONGTYPE` El valor asociado a la clave no es del tipo soportado por la op.
    pub fn execute_write(
        &self,
        store: &mut DataStore,
        _: Option<Arc<Context>>,
    ) -> Result<ResponseType, String> {
        match self {
            // STRING COMMANDS
            Command::Append(key, val) => str_concat(store, key, val),
            Command::Del(keys) => bulk_delete(store, keys),
            Command::Getdel(key) => retrieve_delete(store, key),
            Command::Set(key, value) => set(store, key.clone(), value.clone()),

            // LIST COMMANDS
            Command::Lpop(key, amount) | Command::Rpop(key, amount) => {
                list_pop(store, key, amount, &self)
            }
            Command::Lpush(key, val) => left_push(store, key, val),
            Command::Rpush(key, values) => append(store, key.clone(), values.clone()),

            // SET COMMANDS
            Command::Sadd(key, values) => sadd(store, key.clone(), values.clone()),
            Command::SMove(source, destination, value) => {
                move_data_to_other_set(store, source, destination, value)
            }
            Command::Spop(key, amount) => set_pop(store, key, amount),

            _ => Err("Error non write command".to_string()),
        }
    }

    /// Ejecuta la operación de **lectura** asociada sobre la base de datos seleccionada.
    /// Precondición: Ejecutarla con un lock no bloqueante de tipo lectura del DataStore.
    /// # Returns
    /// * `ResponseType` Respuesta de la operación.
    /// # Raises
    /// * `WRONGTYPE` El valor asociado a la clave no es del tipo soportado por la op.
    pub fn execute_read(
        &self,
        store: &DataStore,
        context: Option<Arc<Context>>,
    ) -> Result<ResponseType, String> {
        let logger = context.unwrap().logger.clone();
        match self {
            // TODO: Si pub sub no tocan la DataStore, van acá!
            // STRING COMMANDS
            Command::Echo(val) => Ok(ResponseType::Str(format!("{}", val))),
            Command::Get(key) => get(store, key),
            Command::Substr(key, start, end) | Command::Getrange(key, start, end) => {
                string_slice(store, key, start, end)
            }
            Command::Strlen(key) => get_len(store, key, &self),

            // LIST COMMANDS
            Command::Llen(key) => get_len(store, key, &self),
            Command::Lrange(key, start, end) => get_slice(store, key, *start, *end),

            // SET COMMANDS
            Command::Scard(key) => get_len(store, key, &self),
            Command::Sismember(key, val) => get_set_data(store, key, val),
            Command::Smembers(key) => get_set_items(store, key),

            // PERSISTENCE COMMANDS
            Command::BgSave => backup_ds(store, logger, true),
            Command::Save => backup_ds(store, logger, false),
            _ => Err("Error non only-read command".to_string()),
        }
    }

    pub fn writes_on_db(&self) -> bool {
        match self {
            Command::Append(_, _)
            | Command::Del(_)
            | Command::Set(_, _)
            | Command::Getdel(_)
            | Command::Lpop(_, _)
            | Command::Rpop(_, _)
            | Command::Lpush(_, _)
            | Command::Rpush(_, _)
            | Command::Sadd(_, _)
            | Command::SMove(_, _, _)
            | Command::Spop(_, _) => true,
            _ => false,
        }
    }
}
