//! Implementación de la estructura ejecutora de comandos
//! y los comandos en sí.

// IMPORTS
use crate::{
    cluster::{
        sharding::hash_slot::hash_slot,
        types::{KnownNode, NodeId},
    },
    command::{
        Instruction, ResponseType,
        commands::*,
        types::{Command, PubSubContext},
    },
    config::node_settings::NodeSettings,
    logs::aof_logger::AofLogger,
    network::resp_message::RespMessage,
    storage::{data_store::DataStore, snapshot_manager::create_dump},
};
use crate::cluster::state::node_data::NodeData;
use std::{
    collections::HashMap,
    sync::{
        Arc, RwLock,
        mpsc::{Receiver, Sender},
    },
};

// CÓDIGO
/// Estructura ejecutora de comandos, responsabilidades:
/// * Guardar la base de datos del nodo.
/// * Ejecutar las instrucciones recibidas.
pub struct CommandExecutor {
    ds_guard: Arc<RwLock<DataStore>>,
    instruction_receiver: Receiver<(String, Instruction, Sender<RespMessage>)>,
    counter: u64,
    settings: Arc<NodeSettings>,
    logger: Arc<AofLogger>,
    pubsub_sender: Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
    nodes_list: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    node_data: Arc<RwLock<NodeData>>,
}

impl CommandExecutor {
    pub fn new(
        ds_guard: Arc<RwLock<DataStore>>,
        instruction_receiver: Receiver<(String, Instruction, Sender<RespMessage>)>,
        settings: Arc<NodeSettings>,
        logger: Arc<AofLogger>,
        pubsub_sender: Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
        nodes_list: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
        node_data: Arc<RwLock<NodeData>>,
    ) -> Self {
        Self {
            ds_guard,
            instruction_receiver,
            logger,
            counter: 0,
            settings,
            pubsub_sender,
            nodes_list,
            node_data,
        }
    }

    pub fn run(&mut self) {
        while let Ok((client_id, instruction, response_sender)) = self.instruction_receiver.recv() {
            if client_id.is_empty() {
                self.logger.log_debug("Closing executor thread".to_string());
                break;
            }
            let pubsub_sender = self.pubsub_sender.clone();
            let response =
                self.execute_instruction(client_id, instruction, &pubsub_sender, &response_sender);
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

    fn execute_read_command(
        &self,
        instruction: Instruction,
        command: Command,
        client_id: String,
        pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
        response_sender: &Sender<RespMessage>,
    ) -> Result<RespMessage, String> {
        let guard = self.ds_guard.read().map_err(|e| {
            Self::format_reading_error(
                &instruction.instruction_type,
                &instruction.arguments,
                e.to_string(),
            )
        })?;
        let response = command
            .execute_read(
                &guard,
                Some(self.settings.clone()),
                Some(self.logger.clone()),
                Some(PubSubContext::new(
                    client_id,
                    pubsub_sender,
                    response_sender,
                )),
            )
            .map_err(|e| {
                Self::format_op_error(&instruction.instruction_type, &instruction.arguments, e)
            })?;
        Ok(RespMessage::from_response(response))
    }

    fn execute_write_command(
        &mut self,
        instruction: Instruction,
        command: Command,
    ) -> Result<RespMessage, String> {
        let mut guard = self.ds_guard.write().map_err(|e| {
            Self::format_reading_error(
                &instruction.instruction_type,
                &instruction.arguments,
                e.to_string(),
            )
        })?;
        let response = command
            .execute_write(&mut *guard, None, None)
            .map_err(|e| {
                Self::format_op_error(&instruction.instruction_type, &instruction.arguments, e)
            })?;
        self.counter += 1;
        Ok(RespMessage::from_response(response))
    }

    fn try_execute(
        &mut self,
        client_id: String,
        instruction: Instruction,
        pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
        response_sender: &Sender<RespMessage>,
    ) -> Result<RespMessage, String> {
        let command = instruction.to_command().map_err(|e| {
            Self::format_op_error(&instruction.instruction_type, &instruction.arguments, e)
        })?;

        if let Some(key) = get_key_for_command(&command) {
            let slot = hash_slot(&key);

            if !self.node_data.read().unwrap().owns_slot(slot) {
                // El nodo no maneja este slot, se debe redirigir
                let nodes_list = self.nodes_list.read().unwrap();

                // Buscar qué nodo se encarga del slot
                if let Some((_, node)) = nodes_list
                    .iter()
                    .find(|(_, node)| {
                        node.owns_slot(slot)
                    })
                {
                    let redirect_ip = format!("{}", node.get_addr());
                    return Ok(RespMessage::Error(format!("MOVED {} {}", slot, redirect_ip)));
                } else {
                    return Ok(RespMessage::Error(format!(
                        "Slot {} not handled and no known owner",
                        slot
                    )));
                }
            }
        }

        if command.writes_on_db() {
            return self.execute_write_command(instruction, command);
        }

        self.execute_read_command(
            instruction,
            command,
            client_id,
            pubsub_sender,
            response_sender,
        )
    }

    pub fn execute_instruction(
        &mut self,
        client_id: String,
        instruction: Instruction,
        pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
        response_sender: &Sender<RespMessage>,
    ) -> RespMessage {
        if self.counter > 0 && self.counter % self.settings.get_snapshot_k_changes() == 0 {
            let guard = self.ds_guard.read();
            if let Ok(guard) = guard {
                let dst = &self.settings.get_snapshot_dst();
                if let Err(e) = create_dump(&guard, dst) {
                    self.logger.log_error(format!("{}", e.to_string()));
                }
            } else {
                self.logger
                    .log_error("Lock error when trying to auto-save db".to_string());
            }
        }
        self.try_execute(client_id, instruction, pubsub_sender, response_sender)
            .unwrap_or_else(|e| {
                self.logger.log_debug(format!("{}", e.to_string()));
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
        _: Option<Arc<NodeSettings>>,
        _: Option<Arc<AofLogger>>,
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
        settings: Option<Arc<NodeSettings>>,
        logger: Option<Arc<AofLogger>>,
        pub_sub_context: Option<PubSubContext>,
    ) -> Result<ResponseType, String> {
        match self {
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
            Command::BgSave => {
                let settings = unwrap_or_fail_arc(settings, "settings")?;
                let logger = unwrap_or_fail_arc(logger, "logger")?;
                backup_ds(store, logger, settings, true)
            }
            Command::Save => {
                let settings = unwrap_or_fail_arc(settings, "settings")?;
                let logger = unwrap_or_fail_arc(logger, "logger")?;
                backup_ds(store, logger, settings, false)
            }

            // PUBSUB COMMANDS
            Command::Subscribe(channel_id) => {
                let context = pub_sub_context.unwrap();
                subscribe(
                    context.get_cid(),
                    channel_id.clone(),
                    context.get_sender(),
                    &context.get_res_sender(),
                )
            }
            Command::Unsubscribe(channel_id) => {
                let context = pub_sub_context.unwrap();
                unsubscribe(context.get_cid(), channel_id.clone(), context.get_sender())
            }
            Command::Publish(channel_id, message) => {
                let context = pub_sub_context.unwrap();
                publish(
                    context.get_cid(),
                    channel_id.to_string(),
                    context.get_sender(),
                    message,
                )
            }
            Command::Meet(ip) => {
                let settings = settings.clone().unwrap();
                send_first_ping(ip, settings)
            }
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

fn unwrap_or_fail_arc<T>(opt: Option<Arc<T>>, name: &str) -> Result<Arc<T>, String> {
    opt.ok_or_else(|| format!("Missing required dependency: {}", name))
}

/// Extrae la clave principal del comando si aplica (para hash slot).
fn get_key_for_command(cmd: &Command) -> Option<String> {
    match cmd {
        Command::Append(key, _)
        | Command::Get(key)
        | Command::Getdel(key)
        | Command::Set(key, _)
        | Command::Strlen(key)
        | Command::Substr(key, _, _)
        | Command::Getrange(key, _, _)
        | Command::Llen(key)
        | Command::Lpop(key, _)
        | Command::Rpop(key, _)
        | Command::Lpush(key, _)
        | Command::Rpush(key, _)
        | Command::Lrange(key, _, _)
        | Command::Scard(key)
        | Command::Sismember(key, _)
        | Command::Smembers(key)
        | Command::Sadd(key, _)
        | Command::Spop(key, _) => Some(key.clone()),

        //Command::Del(keys) => Some(keys), TODO: Caso especial porque debería haber un return por cada key
        Command::SMove(source, destination, ..) => {
            // Requiere que ambos estén en el mismo slot
            let slot_src = hash_slot(source);
            let slot_dst = hash_slot(destination);
            if slot_src != slot_dst {
                return Some(format!(
                    "CROSSSLOT Keys {} and {} hash to different slots",
                    source, destination
                ));
            }
            Some(source.clone()) // Usamos una para comprobar si el nodo lo maneja
        }

        // Comandos sin clave (como PING, QUIT, SUBSCRIBE, etc.)
        _ => None,
    }
}
