use crate::storage::DataStore;
use crate::storage::deserializer::deserialize_db;
use std::io;
use std::sync::{Arc, RwLock};

/// DiskLoader carga estado inicial al arrancar.
pub struct DiskLoader {
    // Path del archivo del cual cargar.
    pub source: String,
}

impl DiskLoader {
    pub fn new(source: &str) -> Self {
        DiskLoader {
            source: source.to_string(),
        }
    }

    /// Método para cargar el estado inicial.
    /// En este esqueleto solo se simula la carga.
    pub fn load(&self) -> Result<Arc<RwLock<DataStore>>, io::Error> {
        println!("Cargando datos desde '{}'", self.source);

        let _ = if let Ok(metadata) = std::fs::metadata(&self.source) {
            if metadata.len() == 0 {
                return Ok(Arc::new(RwLock::new(DataStore::new())));
            }
            let ds = Arc::new(RwLock::new(deserialize_db()?));
            return Ok(ds);
        };
        Ok(Arc::new(RwLock::new(DataStore::new())))
    }
}
