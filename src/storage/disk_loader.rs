use crate::storage::DataStore;

/// DiskLoader carga estado inicial al arrancar.
pub struct DiskLoader {
    // Path del archivo del cual cargar.
    pub source: String,
}

impl DiskLoader {
    pub fn new(source: String) -> Self {
        DiskLoader { source }
    }

    /// Método para cargar el estado inicial.
    /// En este esqueleto solo se simula la carga.
    pub fn load(&self) -> DataStore {
        println!("Cargando datos desde '{}'", self.source);
        // Acá se implementaría la lógica real de carga: parsear el archivo y reconstruir el DataStore.
        DataStore::new()
    }
}
