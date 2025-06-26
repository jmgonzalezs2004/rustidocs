//! Módulo encargado de manejar el ciclo de vida del nodo dentro del cluster.

use eframe::egui::output;

use crate::cluster::comms::psync_sender::psync_sender;
// IMPORTS
use crate::cluster::time_tracker::TimeTracker;
use crate::cluster::types::{NodeMessage, SlotRange};
use crate::storage::data_store;
use crate::{
    cluster::{
        comms::{
            gossip_sender::GossipSender, join_message::JoinMessage, node_input::start_listening,
            node_output::NodeOutput,
        },
        state::node_data::NodeData,
        types::{JOIN_TYPE, KnownNode, NodeId},
    },
    command::{Instruction, command_executor::CommandExecutor, types::Command},
    config::node_configs::NodeConfigs,
    logs::aof_logger::AofLogger,
    network::{RespMessage, connection_handler::Handler},
    pubsub::{
        cluster_communication::ClusterCommunicationManager,
        distributed_manager::{DistributedPubSubManager, PubSubMessage},
    },
    storage::{DataStore, DiskLoader, SnapshotManager},
};
use std::{
    collections::HashMap,
    error::Error,
    io::Write,
    net::{SocketAddr, TcpStream},
    sync::{
        Arc, RwLock,
        mpsc::{Receiver, Sender, channel},
    },
    thread,
};

pub static NODE_TIMEOUT: u64 = 10000; // Tiempo en ms hasta timeout para ping/pong.
pub static PING_INTERVAL: u64 = 1500; // Tiempo en ms hasta el próximo ping.
pub static GOSSIP_SECTION_ENTRIES: u64 = 3;
pub static SLOTS_RANGE: SlotRange = (0, 16383);

pub struct ClusterNode {
    configs: NodeConfigs,
    node_data: Arc<RwLock<NodeData>>,
    logger: Arc<AofLogger>,
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
}

impl ClusterNode {
    pub fn new(configs: NodeConfigs) -> Self {
        let logger = AofLogger::new(configs.clone());
        let node_data = Arc::new(RwLock::new(NodeData::new(
            configs.clone(),
            configs.get_id(),
        )));
        let known_nodes = Arc::new(RwLock::new(HashMap::<NodeId, KnownNode>::new()));
        ClusterNode {
            configs,
            node_data,
            logger,
            known_nodes,
        }
    }

    pub fn start(&mut self, known_node: Option<String>) -> Result<(), Box<dyn Error>> {
        let ds = self.load_ds()?;
        self.start_snapshot(ds.clone());

        let (instruction_sender, instruction_receiver) =
            channel::<(String, Instruction, Sender<RespMessage>)>();
        let (pubsub_sender, pubsub_receiver) = channel();

        self.start_command_executor(ds.clone(), instruction_receiver, pubsub_sender);
        self.start_client_connections_handler(instruction_sender.clone());

        ClusterNode::connect_to_cluster(
            self.configs.clone(),
            known_node,
            Some(self.node_data.clone()),
        );
        println!(
            "[NODE] Node started, addr {} with ID {}",
            self.configs.get_addr(),
            self.configs.get_id()
        );

        let (output_sender, output_receiver) = channel::<(NodeId, SocketAddr, Option<Vec<u8>>)>();
        let tracker = Arc::new(RwLock::new(TimeTracker::new(NODE_TIMEOUT)));

        // Crear un NodeOutput compartido
        let node_output = Arc::new(RwLock::new(NodeOutput::new(
            output_receiver,
            tracker.clone(),
        )));
        
        // Iniciar el pubsub manager con el NodeOutput compartido
        let cluster_pubsub_sender = self.start_pubsub_manager(pubsub_receiver, node_output.clone());

        // Iniciar la comunicación entre nodos
        self.start_node_port_comms(
            output_sender,
            cluster_pubsub_sender,
            tracker,
            node_output,
            ds,
        );

        loop {
            thread::park(); // TODO: Agregar consola y mantener vivo con eso
        }
    }

    fn load_ds(&self) -> Result<Arc<RwLock<DataStore>>, Box<dyn Error>> {
        let loader = DiskLoader::new(self.configs.clone(), self.logger.clone());
        loader.load().map_err(|e| e.into())
    }

    fn start_snapshot(&self, ds: Arc<RwLock<DataStore>>) {
        let snap_configs = self.configs.clone();
        let snap_logger = self.logger.clone();
        let mut snapshotter = SnapshotManager::new(ds, snap_configs, snap_logger);
        snapshotter.start();
    }

    fn start_command_executor(
        &self,
        ds: Arc<RwLock<DataStore>>,
        instruction_receiver: Receiver<(String, Instruction, Sender<RespMessage>)>,
        pubsub_sender: Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
    ) {
        let logger_clone = self.logger.clone();
        let ds_clone = ds.clone();
        let configs_clone = self.configs.clone();
        let known_nodes_clone = self.known_nodes.clone();
        let data_clone = self.node_data.clone();
        thread::spawn(move || {
            let mut executor = CommandExecutor::new(
                ds_clone,
                instruction_receiver,
                configs_clone,
                logger_clone,
                pubsub_sender,
                known_nodes_clone,
                data_clone,
            );
            executor.run();
        });
    }

    fn start_pubsub_manager(
        &self,
        pubsub_receiver: Receiver<(String, Command, Sender<String>, Sender<RespMessage>)>,
        node_output: Arc<RwLock<NodeOutput>>,
    ) -> Sender<PubSubMessage> {
        // Crear canales para comunicación distribuida
        let (cluster_pubsub_sender, cluster_pubsub_receiver) = channel::<PubSubMessage>();
        let (cluster_outgoing_sender, cluster_outgoing_receiver) =
            channel::<(NodeId, PubSubMessage)>();

        // Clonar referencias necesarias
        let known_nodes_clone = self.known_nodes.clone();
        let local_node_id = self.configs.get_id();

        let mut cluster_comm_manager = ClusterCommunicationManager::new(
            cluster_outgoing_receiver,
            node_output,
            known_nodes_clone.clone(),
            cluster_pubsub_sender.clone(),
        );

        // Iniciar el gestor de comunicación en un hilo separado
        thread::spawn(move || {
            if let Err(e) = cluster_comm_manager.run() {
                eprintln!("Error en ClusterCommunicationManager: {}", e);
            }
        });

        // Iniciar el gestor de pub/sub distribuido
        thread::spawn(move || {
            let mut distributed_manager = DistributedPubSubManager::new(
                pubsub_receiver,
                cluster_pubsub_receiver,
                local_node_id,
                known_nodes_clone,
                cluster_outgoing_sender,
            );

            if let Err(e) = distributed_manager.run() {
                eprintln!("Error en DistributedPubSubManager: {}", e);
            }
        });
        cluster_pubsub_sender
    }

    fn start_client_connections_handler(
        &self,
        instruction_sender: Sender<(String, Instruction, Sender<RespMessage>)>,
    ) {
        // Handler
        let connection_handler = Handler::new(
            instruction_sender.clone(),
            self.configs.clone(),
            self.logger.clone(),
        );
        thread::spawn(move || {
            let _ = connection_handler.init();
        });
    }

    pub fn connect_to_cluster(
        configs: NodeConfigs,
        known_node: Option<String>,
        node_data_lock: Option<Arc<RwLock<NodeData>>>,
    ) {
        // Inicializar conexión con otro nodo si se pasa
        if let Some(addr) = known_node {
            println!("[CLUSTER] Trying to connect with {}", addr);
            let addr_clone = addr.clone();

            // Parsear la dirección para obtener IP y puerto
            let cluster_addr = if let Ok(socket_addr) = addr.parse::<SocketAddr>() {
                // Si es una dirección completa, convertir al puerto de comunicación entre nodos
                format!("{}:{}", socket_addr.ip(), socket_addr.port() + 10000)
            } else {
                // Si es solo un puerto, asumir localhost
                format!("127.0.0.1:{}", addr.parse::<u16>().unwrap_or(7001) + 10000)
            };

            println!("[CLUSTER] Connecting to cluster port: {}", cluster_addr);

            if let Ok(mut stream) = TcpStream::connect(&cluster_addr) {
                let join_msg = JoinMessage::new(
                    configs.get_id(),
                    configs.get_node_ip(),
                    configs.get_node_port(),
                );
                let data = join_msg.to_bytes();
                let length = data.len() as u16;
                let aux = NodeMessage::new(
                    configs.get_id(),
                    configs.get_node_ip(),
                    configs.get_node_port(),
                    JOIN_TYPE,
                    length,
                    data,
                );
                stream.write_all(&aux.serialize()).unwrap();
                stream.flush().unwrap();
                println!("[CLUSTER] JoinMessage sent to {}", addr_clone);
            } else {
                println!("[CLUSTER] couldn't connect with {}", addr_clone);
            }
        } else {
            // Por default el nodo se inicia como master con todos los slots disponibles
            println!("[CLUSTER] First node of the cluster, taking every slot");
            if let Some(node_data) = node_data_lock {
                node_data.write().unwrap().set_slots(SLOTS_RANGE);
                node_data.write().unwrap().set_as_master();
            }
        }
    }

    fn start_node_port_comms(
        &self,
        output_sender: Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
        pubsub_sender: Sender<PubSubMessage>,
        tracker: Arc<RwLock<TimeTracker>>,
        node_output: Arc<RwLock<NodeOutput>>,
        data_store: Arc<RwLock<DataStore>>,
    ) {
        let settings_listener_clone = self.node_data.clone();
        let nodes_ref_clone = self.known_nodes.clone();
        let tracker_clone = tracker.clone();
        let data_store_clone = data_store.clone();
        let output_sender_clone = output_sender.clone();
        let _ = thread::Builder::new()
            .name("node_listener".to_string())
            .spawn(move || {
                start_listening(
                    settings_listener_clone,
                    output_sender_clone,
                    nodes_ref_clone,
                    tracker_clone,
                    pubsub_sender,
                    data_store_clone,
                );
            });

        //seccion psync
        let psync_node_data = self.node_data.clone();
        let psync_data_store = data_store.clone();
        let psync_output = output_sender.clone();
        let psync_known_nodes = self.known_nodes.clone();
        let _ = thread::Builder::new()
            .name("node_listener".to_string())
            .spawn(move || {
                psync_sender(
                    psync_node_data,
                    psync_data_store,
                    psync_output,
                    psync_known_nodes,
                )
            });

        // Usar el NodeOutput compartido para el GossipSender
        let mut gossip_sender = GossipSender::new(node_output, tracker);
        gossip_sender.ping(
            self.node_data.clone(),
            self.known_nodes.clone(),
            GOSSIP_SECTION_ENTRIES,
            PING_INTERVAL,
        );
    }
}
