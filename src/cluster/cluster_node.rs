use crate::cluster::join_message::JoinMessage;
use crate::cluster::node_data::NodeData;
use crate::cluster::node_input::start_listening;
use crate::command::Instruction;
use crate::{
    command::command_executor::CommandExecutor,
    config::node_settings::NodeSettings,
    logs::aof_logger::AofLogger,
    network::{RespMessage, connection_handler::Handler},
    pubsub::channel_manager::ChannelManager,
    storage::{DataStore, DiskLoader, SnapshotManager},
};
use std::io::Write;
use std::sync::mpsc::Sender;
use std::{
    error::Error,
    sync::{Arc, RwLock, mpsc},
    thread,
};
use std::collections::HashMap;
use std::net::{SocketAddr, TcpStream};
use crate::cluster::gossip_sender::GossipSender;
use crate::cluster::node_output::NodeOutput;
use crate::cluster::types::{KnownNode, NodeId};

// TODO: sacar esto de acá y ponerlo en un archivo de constantes
// o en el archivo de types.rs
const GOSSIPTYPE: u8 = 0; // Tipo de mensaje para gossip
const JOINTYPE: u8 = 1;
pub(crate) const REHASHTYPE: u8 = 2;

pub struct ClusterNode {
    settings: Arc<NodeSettings>, // TODO: ya no necesita más el arc!!
    node_data: Arc<RwLock<NodeData>>,
    logger: Arc<AofLogger>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
}

impl ClusterNode {
    pub fn new(settings: Arc<NodeSettings>) -> Self {
        let logger = AofLogger::new(settings.clone());
        let node_data = Arc::new(RwLock::new(NodeData::new(settings.clone(), settings.get_node_id())));
        let known_nodes = Arc::new(RwLock::new(HashMap::<NodeId, KnownNode>::new()));
        ClusterNode {
            settings,
            node_data,
            logger,
            known_nodes,
        }
    }

    pub fn start(&mut self, known_node: Option<String>) -> Result<(), Box<dyn Error>> {
        let ds = self.load_ds()?;

        self.start_snapshot(ds.clone());

        let (instruction_sender, instruction_receiver) =
            mpsc::channel::<(String, Instruction, Sender<RespMessage>)>();
        let (pubsub_sender, pubsub_receiver) = mpsc::channel();

        let logger_clone = self.logger.clone();
        let ds_clone = ds.clone();
        let settings_clone = self.settings.clone();
        let known_nodes_clone = self.known_nodes.clone();

        // Executor
        thread::spawn(move || {
            let mut executor = CommandExecutor::new(
                ds_clone,
                instruction_receiver,
                settings_clone,
                logger_clone,
                pubsub_sender,
                known_nodes_clone,
            );
            executor.run();
        });

        // PubSub
        thread::spawn(move || {
            let mut channel_manager = ChannelManager::new(pubsub_receiver);
            channel_manager.run();
        });

        // Handler
        let connection_handler = Handler::new(
            instruction_sender.clone(),
            self.settings.clone(),
            self.logger.clone(),
        );
        thread::spawn(move || {
            connection_handler.init();
        });

        // Inicializar conexión con otro nodo si se pasa
        if let Some(addr) = known_node {
            println!("Intentando conectar con nodo conocido: {}", addr);
            let addr_clone = addr.clone();
            if let Ok(mut stream) = TcpStream::connect(addr) {
                let join_msg = JoinMessage::new(
                    self.settings.get_node_id(),
                    self.settings.get_node_ip().to_string(),
                    self.settings.get_node_port().to_string(),
                );
                let data = join_msg.to_bytes();
                let length = data.len() as u16;

                // Armamos el paquete completo: tipo (1 byte), largo (2 bytes), data
                let mut msg = vec![JOINTYPE];
                msg.extend_from_slice(&length.to_be_bytes());
                msg.extend_from_slice(&data);

                stream.write_all(&msg).unwrap();
                println!("JoinMessage enviado a {}", addr_clone);
            } else {
                println!("No se pudo conectar con {}", addr_clone);
            }
        } else {
            // por default el nodo se inicia con todos los slots disponibles
            println!("Soy el primer nodo, me quedo con todos los slots disponibles");
        }

        println!(
            "Nodo iniciado en {} con ID {}",
            self.settings.get_addr(),
            self.settings.get_node_id()
        );

        //Listener - nodo a nodo
        let (output_sender, output_receiver) = mpsc::channel::<(NodeId, SocketAddr)>();
        let settings_listener_clone = Arc::new(RwLock::new((*self.settings).clone()));
        let nodes_ref_clone = self.known_nodes.clone();
        let _ = thread::Builder::new()
            .name("node_listener".to_string())
            .spawn(move || {
                start_listening(settings_listener_clone, output_sender, nodes_ref_clone);
            });
        
        let node_output = NodeOutput::new(output_receiver, );
        
        let mut gossip_sender = GossipSender::new(node_output);
        gossip_sender.ping(self.node_data.clone(), self.known_nodes.clone(), 3);

        loop {
            thread::park();  // o usar otra estrategia para mantener el hilo principal vivo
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

