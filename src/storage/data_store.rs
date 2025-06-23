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

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        let mut offset = 0;

        // Leer el tamaño de la base de datos de strings
        let db_size = usize::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        offset += 8;

        let mut string_db = HashMap::new();
        for _ in 0..db_size {
            let key_len = usize::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
            offset += 4;
            let key = String::from_utf8(bytes[offset..offset + key_len].to_vec())
                .map_err(|e| e.to_string())?;
            offset += key_len;

            let value_len = usize::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
            offset += 4;
            let value = String::from_utf8(bytes[offset..offset + value_len].to_vec())
                .map_err(|e| e.to_string())?;
            offset += value_len;

            string_db.insert(key, value);
        }

        // Leer la base de datos de listas
        let list_db_size = usize::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        offset += 8;
        let mut list_db = HashMap::new();
        for _ in 0..list_db_size {
            let key_len = usize::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
            offset += 4;
            let key = String::from_utf8(bytes[offset..offset + key_len].to_vec())
                .map_err(|e| e.to_string())?;
            offset += key_len;

            let list_size = usize::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
            offset += 8;
            let mut list_value = Vec::new();
            for _ in 0..list_size {
                let item_len = usize::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
                offset += 4;
                let item = String::from_utf8(bytes[offset..offset + item_len].to_vec())
                    .map_err(|e| e.to_string())?;
                offset += item_len;
                list_value.push(item);
            }
            list_db.insert(key, list_value);
        }

        // Leer la base de datos de conjuntos
        let set_db_size = usize::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        offset += 8;
        let mut set_db = HashMap::new();
        for _ in 0..set_db_size {
            let key_len = usize::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
            offset += 4;
            let key = String::from_utf8(bytes[offset..offset + key_len].to_vec())
                .map_err(|e| e.to_string())?;
            offset += key_len;

            let set_size = usize::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
            offset += 8;
            let mut set_value = HashSet::new();
            for _ in 0..set_size {
                let item_len = usize::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
                offset += 4;
                let item = String::from_utf8(bytes[offset..offset + item_len].to_vec())
                    .map_err(|e| e.to_string())?;
                offset += item_len;
                set_value.insert(item);
            }
            set_db.insert(key, set_value);
        }

        Ok(DataStore {
            string_db,
            list_db,
            set_db,
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();

        // Guardar la base de datos de strings
        bytes.extend_from_slice(&(self.string_db.len() as usize).to_be_bytes());
        for (key, value) in &self.string_db {
            // Guardar la clave
            bytes.extend_from_slice(&(key.len() as u32).to_be_bytes());
            bytes.extend_from_slice(key.as_bytes());

            // Guardar el valor
            bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
            bytes.extend_from_slice(value.as_bytes());
        }

        // Guardar la base de datos de listas
        bytes.extend_from_slice(&(self.list_db.len() as usize).to_be_bytes());
        for (key, list) in &self.list_db {
            // Guardar la clave
            bytes.extend_from_slice(&(key.len() as u32).to_be_bytes());
            bytes.extend_from_slice(key.as_bytes());

            // Guardar la lista
            bytes.extend_from_slice(&(list.len() as usize).to_be_bytes());
            for item in list {
                bytes.extend_from_slice(&(item.len() as u32).to_be_bytes());
                bytes.extend_from_slice(item.as_bytes());
            }
        }

        // Guardar la base de datos de conjuntos
        bytes.extend_from_slice(&(self.set_db.len() as usize).to_be_bytes());
        for (key, set) in &self.set_db {
            // Guardar la clave
            bytes.extend_from_slice(&(key.len() as u32).to_be_bytes());
            bytes.extend_from_slice(key.as_bytes());

            // Guardar el conjunto
            bytes.extend_from_slice(&(set.len() as usize).to_be_bytes());
            for item in set {
                bytes.extend_from_slice(&(item.len() as u32).to_be_bytes());
                bytes.extend_from_slice(item.as_bytes());
            }
        }

        bytes
    }
}
