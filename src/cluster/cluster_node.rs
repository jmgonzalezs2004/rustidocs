use std::{
    error::Error,
    sync::{Arc, RwLock, mpsc},
    thread,
};

use crate::{
    command::command_executor::CommandExecutor,
    config::node_settings::NodeSettings,
    logs::aof_logger::AofLogger,
    network::{RespMessage, connection_handler::Handler},
    pubsub::channel_manager::ChannelManager,
    storage::{DataStore, DiskLoader, SnapshotManager},
};

pub struct ClusterNode {
    settings: Arc<NodeSettings>,
    logger: Arc<AofLogger>,
}

impl ClusterNode {
    pub fn new(settings: Arc<NodeSettings>) -> Self {
        let logger = Arc::new(AofLogger::new(settings.clone()));
        ClusterNode { settings, logger }
    }

    pub fn start(&mut self, known_node: Option<String>) -> Result<(), Box<dyn Error>> {
        let ds = self.load_ds()?;

        self.start_snapshot(ds.clone());

        let (instruction_sender, instruction_receiver) = mpsc::channel::<(String, Instruction, Sender<RespMessage>)>();
        let (pubsub_sender, pubsub_receiver) = mpsc::channel();

        let logger_clone = self.logger.clone();
        let ds_clone = ds.clone();
        let settings_clone = self.settings.clone();

        // Executor
        thread::spawn(move || {
            let mut executor = CommandExecutor::new(
                ds_clone,
                instruction_receiver,
                settings_clone,
                logger_clone,
                pubsub_sender,
            );
            executor.run();
        });

        // PubSub
        thread::spawn(move || {
            let mut channel_manager = ChannelManager::new(pubsub_receiver);
            channel_manager.run();
        });

        // Handler
        let connection_handler = Handler::new(instruction_sender.clone(), self.settings.get_addr(), self.logger.clone());
        thread::spawn(move || {
            connection_handler.init();
        });

        // Inicializar conexión con otro nodo si se pasa
        if let Some(addr) = known_node {
            println!("Intentando conectar con nodo conocido: {}", addr);
            // TODO: enviar mensaje de join via TCP a ese nodo
        }

        println!(
            "Nodo iniciado en {} con ID {}",
            self.settings.get_addr(),
            self.settings.get_node_id()
        );

        loop {
            thread::park(); // o usar otra estrategia para mantener el hilo principal vivo
        }
    }

    fn load_ds(&self) -> Result<Arc<RwLock<DataStore>>, Box<dyn Error>> {
        let loader = DiskLoader::new(self.settings.clone(), self.logger.clone());
        loader.load().map_err(|e| e.into())
    }

    fn start_snapshot(&self, ds: Arc<RwLock<DataStore>>) {
        let snap_settings = self.settings.clone();
        let snap_logger = self.logger.clone();
        let mut snapshotter = SnapshotManager::new(ds, snap_settings, snap_logger);
        snapshotter.start();
    }
}
