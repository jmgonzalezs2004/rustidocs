use std::collections::HashSet;

#[derive(Clone, Debug)]
pub enum DataType {
    Str(String),
    List(Vec<String>),
    Set(HashSet<String>),
}

impl DataType {
    pub fn get(&self) -> Result<&String, ()> {
        match self {
            DataType::Str(str) => return Ok(str),
            _ => Err(()),
        }
    }

    /// Given a data structure and a value, the function allows
    /// you to put the value at the end of the data structure.
    pub fn append(&mut self, vec: Vec<String>, command: &Command) -> Result<usize, ()> {
        match (self, command) {
            (DataType::List(list), Command::Rpush(_, _)) => {
                for str in vec {
                    list.push(str);
                }
                Ok(list.len())
            }
            (DataType::Set(set), Command::Sadd(_, _)) => {
                for str in vec {
                    set.insert(str);
                }
                Ok(set.len())
            }
            _ => Err(()),
        }
    }
}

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
    Lrange(String, i32, i32),      //Devuelve una lista
    Rpush(String, Vec<String>),    // Devuelve un int, pos
    Sadd(String, Vec<String>),     // Devuelve int, cantidad agregadas
    Smembers(String),              // Devuelve un HashSet
    Scard(String),                 // Devuelve int, len del set
    Sismember(String, String),     // Devuelve int, pos del item en el set
    SMove(String, String, String), // Cambia un item de un set a otro, devuelve int, 1 si se movió, 0 si no
}