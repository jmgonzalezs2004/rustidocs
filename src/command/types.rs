use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq)]
pub enum ResponseType {
    Str(String),
    Int(i64),
    List(Vec<String>),
    Set(HashSet<String>),
    Null(Option<()>),
}

pub enum Command {
    Set(String, String),           // Devuelvo "Ok" string
    Get(String),                   // Devuelve un string
    Lrange(String, i64, i64),      //Devuelve una lista
    Rpush(String, Vec<String>),    // Devuelve un int, pos
    Sadd(String, Vec<String>),     // Devuelve int, cantidad agregadas
    Smembers(String),              // Devuelve un HashSet
    Scard(String),                 // Devuelve int, len del set
    Sismember(String, String),     // Devuelve int, pos del item en el set
    SMove(String, String, String), // Cambia un item de un set a otro, devuelve int, 1 si se movió, 0 si no
    Echo(String),                  // Devuelve el string que recibe
    Substr(String, i64, i64),      // Devuelve un substring de un string, devuelve un string
    Getrange(String, i64, i64),    // Devuelve un substring de un string, devuelve un string
    Lpush(String, Vec<String>), // Devuelve un int, pos. El elemento se agrega al principio de la lista siempre
    Strlen(String),             // int
    Append(String, String),     // int, len total valor final
    Getdel(String),             // str o nil si no esta
    Llen(String),               //int, 0 if not there, wrongtype else
    Del(Vec<String>),           // cantidad eliminada
    Spop(String, i64), // Vec<Elem eliminado>, son random xq no hay orden, sin valor asumo 1
    Lpop(String, i64), //vec<eliminados>, sin valor asumo 1
    Rpop(String, i64), // Vec<eliminados>, sin vlaor asumo 1
}
