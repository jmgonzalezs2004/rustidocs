use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// DataStore contiene los HashMap por tipo (String, List, Set, etc.)
pub struct DataStore {
    // La idea es usar distintas estructuras segun tipo de dato. 
    // Por simplicidad, uso un HashMap para almacenar
    // valores de tipo String.
    pub string_db: HashMap<String, String>,
    // Acá podríamos tener list_db, set_db, etc.
}

impl DataStore {
    pub fn new() -> Self {
        DataStore {
            string_db: HashMap::new(),
        }
    }

    // Métodos para manipular la base de datos
    pub fn set(&mut self, key: String, value: String) {
        self.string_db.insert(key, value);
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.string_db.get(key)
    }
}
