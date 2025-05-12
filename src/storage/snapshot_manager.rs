use crate::logs::aof_logger::AofLogger;
use crate::storage::DataStore;
use crate::storage::serializer::serialize_db;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;

/// SnapshotManager escribe/lee dumps periódicos.
/// La idea es que, por cada intervalo de tiempo, se guarde el estado actual del DataStore.
pub struct SnapshotManager {
    pub interval: Duration,
    pub datastore: Arc<RwLock<DataStore>>,
    logger: Arc<AofLogger>,
}

impl SnapshotManager {
    pub fn new(
        interval: Duration,
        datastore: Arc<RwLock<DataStore>>,
        logger: Arc<AofLogger>,
    ) -> Self {
        SnapshotManager {
            interval,
            datastore,
            logger,
        }
    }

    /// Función que inicia el proceso de snapshot en un nuevo hilo.
    /// Por ahora el “snapshot” solo se imprime en consola.
    pub fn start(&mut self) {
        // Clono el Arc para moverlo al hilo.
        let interval = self.interval;
        let aux = self.datastore.clone();
        let logger = self.logger.clone();
        thread::spawn(move || {
            loop {
                // Duermo el hilo por el intervalo especificado
                thread::sleep(interval);
                let guard = aux
                    .read()
                    .map_err(|e| {
                        logger.log_error(format!("ERROR when trying to read for dumping {}", e))
                    })
                    .unwrap();
                create_dump(&guard).unwrap();
                logger.log_notice("DB saved on disk".to_string())
            }
        });
    }
}

pub(crate) fn create_dump(ds: &DataStore) -> Result<(), std::io::Error> {
    // TODO: Esta ddebería ser la función que cree/sobreescriba el file, las otra solo sacar todos los bytes.
    serialize_db(&ds)
}
