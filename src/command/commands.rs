//! Funciones que proveen funcionalidad a los comandos
//! (command_executor.rs, Command)

// IMPORTS
use super::types::ResponseType;
use crate::cluster::comms::join_message::JoinMessage;
use crate::cluster::types::GOSSIP_TYPE;
use crate::cluster::types::JOIN_TYPE;
use crate::cluster::types::{GossipEntry, GossipMessage, NodeMessage};
use crate::command::types::Command;
use crate::config::node_settings::NodeSettings;
use crate::logs::aof_logger::AofLogger;
use crate::network::RespMessage;
use crate::storage::DataStore;
use crate::storage::snapshot_manager::create_dump;
use std::collections::HashSet;
use std::io::Write;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::mpsc;
use std::sync::mpsc::Sender;
use std::thread;
// MENSAJES DE ERROR
static ERR_WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
static ERR_WRONG_NUM_ARGS: &str = "ERR wrong number of arguments for '_' command";

// CÓDIGOS DE ERROR
const STR_CODE: i64 = 0;
const LIST_CODE: i64 = 1;
const SET_CODE: i64 = 2;

// CÓDIGO

/// Revisa que la clave no sea del tipo deseado.
///
/// # Arguments
///
/// * `store` Store de hashmaps
/// * `key` Clave a buscar
/// * `code` Código de tipo de dato buscar
///
/// # Returns
///
/// Verdadero si el valor no es del tipo buscado. Caso contrario, Falso.
fn wrong_type_error(store: &DataStore, key: &String, code: i64) -> bool {
    match code {
        STR_CODE => store.list_db.contains_key(key) || store.set_db.contains_key(key),
        LIST_CODE => store.string_db.contains_key(key) || store.set_db.contains_key(key),
        SET_CODE => store.string_db.contains_key(key) || store.list_db.contains_key(key),
        _ => false,
    }
}

pub fn set(store: &mut DataStore, key: String, value: String) -> Result<ResponseType, String> {
    store.list_db.remove(&key);
    store.set_db.remove(&key);
    store.string_db.insert(key, value);
    Ok(ResponseType::Str("OK".to_string()))
}

pub fn get(store: &DataStore, key: &String) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, STR_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    if let Some(value) = store.string_db.get(key) {
        return Ok(ResponseType::Str(value.clone()));
    }
    Ok(ResponseType::Null(None))
}

pub fn append(
    store: &mut DataStore,
    key: String,
    values: Vec<String>,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, &key, LIST_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    if let Some(list) = store.list_db.get_mut(&key) {
        list.extend(values);
        return Ok(ResponseType::Int(list.len() as i64));
    }
    let original_len = values.len();
    let mut new_list = Vec::new();
    new_list.extend(values);
    store.list_db.insert(key, new_list);
    Ok(ResponseType::Int(original_len as i64))
}

pub fn sadd(
    store: &mut DataStore,
    key: String,
    values: Vec<String>,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, &key, SET_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    let set = store.set_db.entry(key).or_insert_with(HashSet::new);
    let mut added = 0;
    for v in values {
        if set.insert(v) {
            added += 1;
        }
    }
    Ok(ResponseType::Int(added))
}

pub fn get_slice(
    store: &DataStore,
    key: &String,
    start: i64,
    end: i64,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, LIST_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    if let Some(list) = store.list_db.get(key) {
        let len = list.len() as i64;
        let s = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };
        let e = if end < 0 || end >= len { len - 1 } else { end };

        if s > e {
            return Ok(ResponseType::List(vec![]));
        }
        let s_usize = s as usize;
        let e_usize = e as usize;
        return Ok(ResponseType::List(list[s_usize..=e_usize].to_vec()));
    }
    Ok(ResponseType::List(vec![]))
}

pub fn move_vec_to_set(set: &mut HashSet<String>, vec: &Vec<String>) {
    for val in vec {
        set.insert(val.clone());
    }
}

pub fn get_set_items(store: &DataStore, key: &String) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, SET_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    if let Some(set) = store.set_db.get(key) {
        return Ok(ResponseType::Set(set.clone()));
    }
    Ok(ResponseType::Set(HashSet::new()))
}

pub fn get_set_data(store: &DataStore, key: &String, val: &String) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, SET_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    if let Some(set) = store.set_db.get(key) {
        if set.contains(val) {
            return Ok(ResponseType::Int(1));
        }
    }
    Ok(ResponseType::Int(0))
}

pub fn move_data_to_other_set(
    store: &mut DataStore,
    src_key: &String,
    dst_key: &String,
    value: &String,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, src_key, SET_CODE) || wrong_type_error(store, dst_key, SET_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    if let Some(src_set) = store.set_db.get_mut(src_key) {
        if src_set.contains(value) {
            src_set.remove(value);
            let dest_set = store
                .set_db
                .entry(dst_key.clone())
                .or_insert_with(HashSet::new);
            dest_set.insert(value.clone());
            return Ok(ResponseType::Int(1));
        }
    }
    Ok(ResponseType::Int(0))
}

pub fn left_push(
    store: &mut DataStore,
    key: &String,
    vec: &Vec<String>,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, LIST_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }

    if let Some(list) = store.list_db.get_mut(key) {
        for item in vec.iter().rev() {
            list.insert(0, item.clone());
        }
        return Ok(ResponseType::Int(list.len() as i64));
    }

    // Si la key no existe, la creo y después hago push
    let mut new_list = Vec::new();
    for item in vec.iter().rev() {
        new_list.insert(0, item.clone());
    }
    store.list_db.insert(key.clone(), new_list);
    Ok(ResponseType::Int(vec.len() as i64))
}

pub fn string_slice(
    store: &DataStore,
    key: &String,
    start: &i64,
    end: &i64,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, STR_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    if let Some(value) = store.string_db.get(key) {
        let len = value.len() as i64;
        let floor = if *start < 0 { len + *start } else { *start };
        let roof = if *end < 0 { len + *end } else { *end };

        if floor < 0 || floor >= len || floor > roof {
            return Ok(ResponseType::Str("".to_string()));
        }

        let floor = floor.max(0) as usize;

        let aux = roof.min(len) as usize;
        let roof = if aux == value.len() { aux } else { aux + 1 };

        return Ok(ResponseType::Str(value[floor..roof].to_string()));
    }
    Ok(ResponseType::Str("".to_string()))
}

pub fn get_len(store: &DataStore, key: &String, op: &Command) -> Result<ResponseType, String> {
    if let Command::Llen(_) = op {
        if let Some(list) = store.list_db.get(key) {
            return Ok(ResponseType::Int(list.len() as i64));
        }
    }
    if let Command::Scard(_) = op {
        if let Some(set) = store.set_db.get(key) {
            return Ok(ResponseType::Int(set.len() as i64));
        }
    }
    if let Command::Strlen(_) = op {
        if let Some(s) = store.string_db.get(key) {
            return Ok(ResponseType::Int(s.len() as i64));
        }
    }

    if store.list_db.contains_key(key)
        || store.set_db.contains_key(key)
        || store.string_db.contains_key(key)
    {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    Ok(ResponseType::Int(0))
}

pub fn str_concat(
    store: &mut DataStore,
    key: &String,
    val: &String,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, STR_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }

    if let Some(str) = store.string_db.get_mut(key) {
        str.push_str(val);
        return Ok(ResponseType::Int(str.len() as i64));
    }

    let new_str = val.to_string();
    let res = new_str.len();
    store.string_db.insert(key.clone(), new_str);
    Ok(ResponseType::Int(res as i64))
}

pub fn retrieve_delete(store: &mut DataStore, key: &String) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, STR_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }

    if let Some(value) = store.string_db.remove(key) {
        return Ok(ResponseType::Str(value));
    }
    Ok(ResponseType::Null(None))
}

pub fn bulk_delete(store: &mut DataStore, keys: &Vec<String>) -> Result<ResponseType, String> {
    if keys.len() == 0 {
        let err_msg = ERR_WRONG_NUM_ARGS.replace("_", "del");
        return Err(err_msg);
    };
    let mut deleted_keys = 0;
    for key in keys {
        if let Some(_) = store.string_db.remove(key) {
            deleted_keys += 1;
        }
        if let Some(_) = store.list_db.remove(key) {
            deleted_keys += 1;
        }
        if let Some(_) = store.set_db.remove(key) {
            deleted_keys += 1;
        }
    }
    Ok(ResponseType::Int(deleted_keys))
}

pub fn list_pop(
    store: &mut DataStore,
    key: &String,
    amount: &i64,
    op: &Command,
) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, LIST_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }

    let mut counter = 0;
    let mut res = vec![];
    if let Some(list) = store.list_db.get_mut(key) {
        let original_len = list.len();
        while counter < *amount && (counter as usize) < original_len {
            let index_to_rmv = match op {
                Command::Lpop(_, _) => 0,
                Command::Rpop(_, _) => list.len() - 1,
                _ => return Err(ERR_WRONG_TYPE.to_string()),
            };

            let aux = list.remove(index_to_rmv);
            res.push(aux);
            counter += 1
        }
        return Ok(ResponseType::List(res));
    }
    Ok(ResponseType::Null(None))
}

pub fn set_pop(store: &mut DataStore, key: &String, amount: &i64) -> Result<ResponseType, String> {
    if wrong_type_error(store, key, SET_CODE) {
        return Err(ERR_WRONG_TYPE.to_string());
    }
    let mut res = vec![];
    if let Some(set) = store.set_db.get_mut(key) {
        let mut counter: usize = 0;
        let mut aux_vec: Vec<String> = set.iter().cloned().collect();
        let set_size = set.len();
        while counter < (*amount) as usize && counter < set_size {
            let aux_val = aux_vec.remove(0);
            res.push(aux_val.clone());
            set.remove(&aux_val);
            counter += 1;
        }
        return Ok(ResponseType::List(res));
    }
    Ok(ResponseType::Null(None))
}

pub fn backup_ds(
    store: &DataStore,
    logger: Arc<AofLogger>,
    settings: Arc<NodeSettings>,
    bg_task: bool,
) -> Result<ResponseType, String> {
    if !bg_task {
        return match create_dump(store, &settings.get_snapshot_dst()) {
            Ok(_) => {
                logger.log_notice("DB saved on disk".to_string());
                Ok(ResponseType::Str("OK".to_string()))
            }
            Err(_) => Err("ERROR when saving the database".to_string()),
        };
    }
    let store_aux = store.clone();
    let logger_aux = logger.clone();
    logger.log_notice("DB background thread started".to_string());
    let _ = thread::Builder::new()
        .name("Background save".to_string())
        .spawn(
            move || match create_dump(&store_aux, &settings.get_snapshot_dst()) {
                Ok(_) => {
                    logger_aux.log_notice("DB saved on disk".to_string());
                }
                Err(_) => {
                    logger_aux.log_event("ERROR when saving the database".to_string());
                }
            },
        );
    Ok(ResponseType::Str("Background saving started".to_string()))
}

pub fn subscribe(
    client_id: String,
    channel_id: String,
    pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
    client_sender: &Sender<RespMessage>,
) -> Result<ResponseType, String> {
    let (response_sender, response_receiver) = mpsc::channel::<String>();
    let command = Command::Subscribe(channel_id);

    pubsub_sender
        .send((client_id, command, response_sender, client_sender.clone()))
        .map_err(|e| format!("Failed to send subscribe instruction: {}", e))?;

    let response = response_receiver
        .recv()
        .map_err(|e| format!("Failed to receive subscribe response: {}", e))?;

    if response.is_empty() {
        Ok(ResponseType::Str("Successfully subscribed.".to_string()))
    } else {
        Err(response)
    }
}

pub fn unsubscribe(
    client_id: String,
    channel_id: String,
    pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
) -> Result<ResponseType, String> {
    let (response_sender, response_receiver) = mpsc::channel::<String>();
    let command = Command::Unsubscribe(channel_id);

    let (_dummy_sender, _dummy_receiver) = std::sync::mpsc::channel();
    pubsub_sender
        .send((client_id, command, response_sender, _dummy_sender))
        .map_err(|e| format!("Failed to send unsubscribe instruction: {}", e))?;

    let response = response_receiver
        .recv()
        .map_err(|e| format!("Failed to receive unsubscribe response: {}", e))?;

    if response.is_empty() {
        Ok(ResponseType::Str("Successfully unsubscribed".to_string()))
    } else {
        Err(response)
    }
}

pub fn publish(
    client_id: String,
    channel_id: String,
    pubsub_sender: &Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
    message: &RespMessage,
) -> Result<ResponseType, String> {
    let (response_sender, response_receiver) = mpsc::channel::<String>();
    let command = Command::Publish(channel_id, message.clone());

    let (_dummy_sender, _dummy_receiver) = std::sync::mpsc::channel();
    pubsub_sender
        .send((client_id, command, response_sender, _dummy_sender))
        .map_err(|e| format!("Failed to send publish instruction: {}", e))?;

    let response = response_receiver
        .recv()
        .map_err(|e| format!("Failed to receive publish response: {}", e))?;

    if response.is_empty() {
        Ok(ResponseType::Str("Successfully published".to_string()))
    } else {
        Err(response)
    }
}

pub fn send_first_ping(ip: &String, settings: Arc<NodeSettings>) -> Result<ResponseType, String> {
    match TcpStream::connect(ip) {
        Ok(mut stream) => {
            // 1. Enviar JoinMessage
            let join_msg = JoinMessage::new(
                settings.get_id(),
                settings.get_addr().ip().to_string(),
                settings.get_addr().port().to_string(),
            );
            let join_bytes = join_msg.to_bytes();
            let join_msg_serialized =
                NodeMessage::new(JOIN_TYPE, join_bytes.len() as u16, join_bytes);
            stream
                .write_all(&join_msg_serialized.serialize())
                .map_err(|_| "Error sending JoinMessage".to_string())?;

            // 2. Enviar GossipMessage
            let addr = settings.get_addr();
            let entry = vec![GossipEntry::new(
                settings.get_id(),
                addr.ip().to_string(),
                addr.port().to_string(),
            )];
            let gossip_msg =
                GossipMessage::new(settings.get_id(), 0, [0, 0], addr.port().to_string(), entry);
            let aux = gossip_msg.serialize();
            let message = NodeMessage::new(GOSSIP_TYPE, aux.len() as u16, aux);

            stream
                .write_all(&message.serialize())
                .map_err(|_| "Error sending GossipMessage".to_string())?;

            Ok(ResponseType::Str("Ok".to_string()))
        }
        Err(e) => {
            println!("Failed to connect: {}", e);
            Err("Failed to connect to server".to_string())
        }
    }
}
