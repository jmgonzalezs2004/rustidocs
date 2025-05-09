use crate::storage::DataStore;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

/// SnapshotManager escribe/lee dumps periódicos.
/// La idea es que, por cada intervalo de tiempo, se guarde el estado actual del DataStore.
pub struct SnapshotManager {
    pub interval: Duration,
    pub datastore: Arc<Mutex<DataStore>>,
}

impl SnapshotManager {
    pub fn new(interval: Duration, datastore: Arc<Mutex<DataStore>>) -> Self {
        SnapshotManager {
            interval,
            datastore,
        }
    }

    /// Función que inicia el proceso de snapshot en un nuevo hilo.
    /// Por ahora el “snapshot” solo se imprime en consola.
    pub fn start(&self) {
        // Clono el Arc para moverlo al hilo.
        let datastore = Arc::clone(&self.datastore);
        let interval = self.interval;

        thread::spawn(move || {
            loop {
                // Duermo el hilo por el intervalo especificado
                thread::sleep(interval);

                // Bloqueamos el datastore y tomamos una “foto” de su estado.
                if let Ok(ds) = datastore.lock() {
                    // Acá en el futuro escribiríamos el contenido en un dump/snapshot.
                    println!("Snapshot: estado actual del DataStore: {:#?}", ds.string_db);
                } else {
                    eprintln!("Error al bloquear el DataStore para el snapshot");
                }
            }
        });
    }
}
