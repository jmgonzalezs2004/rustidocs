use std::collections::HashSet;


#[derive(Clone, Debug, PartialEq)]
pub enum ResponseType {
    Str(String),
    Int(i32),
    List(Vec<String>),
    Set(HashSet<String>),
}

pub enum Command {
    Set(String, String),           // Devuelvo "Ok" string
    Get(String),                   // Devuelve un string
    Lrange(String, i32, i32),      // Devuelve una lista
    Rpush(String, Vec<String>),    // Devuelve un int, pos
    Sadd(String, Vec<String>),     // Devuelve int, cantidad agregadas
    Smembers(String),              // Devuelve un HashSet
    Scard(String),                 // Devuelve int, len del set
    Sismember(String, String),     // Devuelve int, pos del item en el set
    SMove(String, String, String), // Cambia un item de un set a otro, devuelve int, 1 si se movió, 0 si no
    Subscribe(usize),              // Subscribe a un canal
    Unsubscribe(usize),            // Unsubscribe a un canal 
    Publish(usize, String),        // Publica un mensaje en un canal
}