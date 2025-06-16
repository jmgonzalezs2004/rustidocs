//! Tipos asociados al manejo de estructuras de datos
//! y operaciones sobre la base de datos.

// IMPORTS
use crate::logs::aof_logger::AofLogger;
use crate::network::RespMessage;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::mpsc::Sender;

// TIPOS

/// Tipos de respuestas posibles a una operación sobre la base
/// de datos:
/// * `String`;
/// * Int, `i64`;
/// * Array, `Vec<String>`;
/// * Set, `HashSet<String>`;
/// * Null (Objeto nulo), `None`;
#[derive(Clone, Debug, PartialEq)]
pub enum ResponseType {
    Str(String),
    Int(i64),
    List(Vec<String>),
    Set(HashSet<String>),
    Null(Option<()>),
}

/// Lista de comandos contemplados por la base de datos.
#[derive(Clone,PartialEq,Debug)]
pub enum Command {
    // STRING COMMANDS
    Append(String, String),     // int, len total valor final
    Echo(String),               // Devuelve el string que recibe
    Get(String),                // Devuelve un string
    Getdel(String),             // str o nil si no está
    Getrange(String, i64, i64), // Devuelve un substring de un string, devuelve un string
    Set(String, String),        // Devuelvo "Ok" string
    Strlen(String),             // int
    Substr(String, i64, i64),   // Devuelve un substring de un string, devuelve un string

    // LIST COMMANDS
    Del(Vec<String>),           // cantidad eliminada
    Llen(String),               // int, 0 si no existe, wrongtype si es otro tipo
    Lpop(String, i64),          // Vec<eliminados>, sin valor asumo 1
    Lpush(String, Vec<String>), // Devuelve un int, pos. El elemento se agrega al principio de la lista siempre
    Lrange(String, i64, i64),   // Devuelve una lista
    Rpop(String, i64),          // Vec<eliminados>, sin valor asumo 1
    Rpush(String, Vec<String>), // Devuelve un int, pos

    // SET COMMANDS
    Sadd(String, Vec<String>),     // Devuelve int, cantidad agregadas
    Scard(String),                 // Devuelve int, len del set
    Sismember(String, String),     // Devuelve int, pos del item en el set
    Smembers(String),              // Devuelve un HashSet
    SMove(String, String, String), // Cambia un item de un set a otro, devuelve int, 1 si se movió, 0 si no
    Spop(String, i64), // Vec<Elem eliminado>, son random xq no hay orden, sin valor asumo 1

    // DB COMMANDS
    BgSave,
    Save,

    // PUBSUB COMMANDS
    Subscribe(String),            // Subscribe a un canal
    Unsubscribe(String),          // Unsubscribe a un canal
    Publish(String, RespMessage), // Publica un mensaje en un canal

    // CLUSTER COMMANDS
    Meet(String),

    // LOG COMMAND
    Auth(String,crate::security::types::Password),
}

pub struct Context {
    logger: Arc<AofLogger>,
    // TODO: Acá también irían los datos extra que recibe por parámetro el pub/sub.
}

impl Context {
    pub fn new(logger: Arc<AofLogger>) -> Self {
        Self { logger }
    }

    pub fn log_warning(&self, msg: String) {
        self.logger.log_warning(msg);
    }

    pub fn log_notice(&self, msg: String) {
        self.logger.log_notice(msg);
    }

    pub fn log_error(&self, msg: String) {
        self.logger.log_error(msg);
    }

    pub fn log_debug(&self, msg: String) {
        self.logger.log_debug(msg);
    }
}

pub struct PubSubContext<'a> {
    client_id: String,
    sender: &'a Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
    res_sender: &'a Sender<RespMessage>,
}

impl<'a> PubSubContext<'a> {
    pub(crate) fn new(
        client_id: String,
        sender: &'a Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
        res_sender: &'a Sender<RespMessage>,
    ) -> Self {
        Self {
            client_id,
            sender,
            res_sender,
        }
    }

    pub(crate) fn get_cid(&self) -> String {
        self.client_id.clone()
    }

    pub(crate) fn get_sender(
        &self,
    ) -> &'a Sender<(String, Command, Sender<String>, Sender<RespMessage>)> {
        self.sender
    }

    pub(crate) fn get_res_sender(&self) -> &'a Sender<RespMessage> {
        self.res_sender
    }
}
