use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct DataStore {
    pub string_db: HashMap<String, String>,
    pub list_db: HashMap<String, Vec<String>>,
    pub set_db: HashMap<String, HashSet<String>>,
}

impl DataStore {
    pub fn new() -> Self {
        DataStore {
            string_db: HashMap::new(),
            list_db: HashMap::new(),
            set_db: HashMap::new(),
        }
    }

    // Métodos para manipular la base de datos
    pub fn set(&mut self, key: String, value: String) {
        self.string_db.insert(key, value);
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.string_db.get(key)
    }

    pub fn len(&self) -> usize {
        self.string_db.len() + self.list_db.len() + self.set_db.len()
    }
}
