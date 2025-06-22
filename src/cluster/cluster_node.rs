//! Módulo encargado de manejar el ciclo de vida completo del nodo dentro del cluster.
//!
//! Este módulo implementa la estructura `ClusterNode` que representa un nodo individual
//! en el cluster distribuido. Se encarga de coordinar todos los componentes del nodo:
//! comunicación internodal, manejo de clientes, persistencia de datos, replicación,
//! y participación en el protocolo de consenso del cluster.

// IMPORTS
use crate::cluster::types::NodeMessage;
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
    pubsub::{ClusterCommunicationManager, DistributedPubSubManager, PubSubMessage},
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

/// Errores específicos del manejo del nodo del cluster.
#[derive(Debug, PartialEq)]
pub enum ClusterNodeError {
    /// Error de inicialización del nodo
    InitializationError(String),
    /// Error de configuración
    ConfigurationError(String),
    /// Error de conexión con otros nodos
    ConnectionError(String),
    /// Error de carga de datos desde disco
    DataLoadError(String),
    /// Error en componentes internos del nodo
    ComponentError(String),
    /// Error de validación de parámetros
    ValidationError(String),
}

impl std::fmt::Display for ClusterNodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClusterNodeError::InitializationError(msg) => {
                write!(f, "Error de inicialización: {}", msg)
            }
            ClusterNodeError::ConfigurationError(msg) => {
                write!(f, "Error de configuración: {}", msg)
            }
            ClusterNodeError::ConnectionError(msg) => write!(f, "Error de conexión: {}", msg),
            ClusterNodeError::DataLoadError(msg) => write!(f, "Error cargando datos: {}", msg),
            ClusterNodeError::ComponentError(msg) => write!(f, "Error de componente: {}", msg),
            ClusterNodeError::ValidationError(msg) => write!(f, "Error de validación: {}", msg),
        }
    }
}

impl std::error::Error for ClusterNodeError {}

impl From<Box<dyn Error>> for ClusterNodeError {
    fn from(error: Box<dyn Error>) -> Self {
        ClusterNodeError::InitializationError(error.to_string())
    }
}

/// Estructura principal que representa un nodo individual en el cluster.
///
/// `ClusterNode` es el componente central que coordina todas las funcionalidades
/// de un nodo en el cluster distribuido. Maneja la comunicación con otros nodos,
/// el procesamiento de comandos de clientes, la persistencia de datos, y la
/// participación en protocolos de consenso y replicación.
///
/// # Componentes Principales
///
/// - **Configuración**: Configuración del nodo y parámetros del cluster
/// - **Estado del Nodo**: Información sobre slots, rol (master/slave), epoch
/// - **Logger**: Sistema de logging para persistencia (AOF)
/// - **Nodos Conocidos**: Registro de otros nodos en el cluster
///
/// # Arquitectura
///
/// El nodo opera usando múltiples hilos para diferentes responsabilidades:
/// - Hilo principal: Coordinación y ciclo de vida
/// - Hilo de comunicación internodal: Protocolo gossip y mensajes de cluster
/// - Hilo de manejo de clientes: Procesamiento de comandos Redis
/// - Hilo de persistencia: Snapshots y logging AOF
/// - Hilo de pub/sub: Manejo de canales de publicación/suscripción
pub struct ClusterNode {
    /// Configuración del nodo
    configs: NodeConfigs,
    /// Estado compartido del nodo (slots, rol, epoch, etc.)
    node_data: Arc<RwLock<NodeData>>,
    /// Logger para persistencia AOF
    logger: Arc<AofLogger>,
    /// Mapa de nodos conocidos en el cluster
    known_nodes: Arc<RwLock<HashMap<NodeId, KnownNode>>>,
    /// Canal para notificar nuevas conexiones salientes (compartido)
    output_sender: Option<Sender<(NodeId, SocketAddr)>>,
    /// NodeOutput compartido
    node_output: Option<NodeOutput>,
}

impl ClusterNode {
    /// Crea una nueva instancia de `ClusterNode`.
    ///
    /// # Argumentos
    ///
    /// * `settings` - Configuración del nodo
    ///
    /// # Retorna
    ///
    /// * `Ok(ClusterNode)` - Nodo creado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - La configuración es inválida
    /// - No se puede inicializar el logger AOF
    /// - Falla la creación del estado del nodo
    pub fn new(settings: NodeConfigs) -> Result<Self, ClusterNodeError> {
        // Validar configuración
        Self::validate_config(&settings)?;

        // Inicializar logger AOF
        let logger = AofLogger::new(settings.clone());

        // Crear estado del nodo
        let node_data = Arc::new(RwLock::new(
            NodeData::new(settings.clone(), settings.get_id()).map_err(|e| {
                ClusterNodeError::InitializationError(format!("Error al crear NodeData: {}", e))
            })?,
        ));

        // Inicializar mapa de nodos conocidos
        let known_nodes = Arc::new(RwLock::new(HashMap::<NodeId, KnownNode>::new()));

        Ok(ClusterNode {
            configs: settings,
            node_data,
            logger,
            known_nodes,
            output_sender: None,
            node_output: None,
        })
    }

    /// Crea una nueva instancia sin validaciones (para compatibilidad).
    ///
    /// # Argumentos
    ///
    /// * `settings` - Configuración del nodo
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `ClusterNode`.
    pub fn new_unchecked(settings: NodeConfigs) -> Self {
        let logger = AofLogger::new(settings.clone());
        let node_data = Arc::new(RwLock::new(
            NodeData::new(settings.clone(), settings.get_id()).expect("Error al crear NodeData"),
        ));
        let known_nodes = Arc::new(RwLock::new(HashMap::<NodeId, KnownNode>::new()));

        ClusterNode {
            configs: settings,
            node_data,
            logger,
            known_nodes,
            output_sender: None,
            node_output: None,
        }
    }

    /// Valida la configuración del nodo.
    ///
    /// # Argumentos
    ///
    /// * `settings` - Configuración a validar
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Configuración válida
    /// * `Err(ClusterNodeError)` - Error de validación
    fn validate_config(settings: &NodeConfigs) -> Result<(), ClusterNodeError> {
        // Validar ID del nodo
        if settings.get_id().trim().is_empty() {
            return Err(ClusterNodeError::ConfigurationError(
                "ID del nodo no puede estar vacío".to_string(),
            ));
        }

        // Validar dirección
        if settings.get_addr().port() == 0 {
            return Err(ClusterNodeError::ConfigurationError(
                "Puerto del nodo no puede ser 0".to_string(),
            ));
        }

        // Validar puerto del nodo
        if settings.get_node_port() == 0 {
            return Err(ClusterNodeError::ConfigurationError(
                "Puerto internodal no puede ser 0".to_string(),
            ));
        }

        Ok(())
    }

    /// Inicia el nodo y todos sus componentes.
    ///
    /// Esta función es el punto de entrada principal para inicializar y ejecutar
    /// un nodo del cluster. Configura todos los componentes necesarios y entra
    /// en el bucle principal de ejecución.
    ///
    /// # Argumentos
    ///
    /// * `known_node` - Dirección opcional de un nodo conocido para unirse al cluster
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Nodo iniciado exitosamente (nunca retorna en condiciones normales)
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    ///
    /// # Comportamiento
    ///
    /// 1. Carga datos desde disco (snapshots y AOF)
    /// 2. Inicia el sistema de snapshots
    /// 3. Configura canales de comunicación internos
    /// 4. Inicia el executor de comandos
    /// 5. Inicia el manager de pub/sub
    /// 6. Inicia el handler de conexiones de clientes
    /// 7. Se conecta al cluster (si se especifica un nodo conocido)
    /// 8. Inicia comunicación internodal
    /// 9. Inicia protocolo gossip para diseminación de información del cluster
    /// 10. Entra en bucle principal
    pub fn start(&mut self, known_node: Option<String>) -> Result<(), ClusterNodeError> {
        println!(
            "[CLUSTER_NODE] Iniciando nodo {} en {}",
            self.configs.get_id(),
            self.configs.get_addr()
        );

        // Cargar datos desde disco
        let ds = self.load_ds()?;

        // Iniciar sistema de snapshots
        self.start_snapshot(ds.clone())?;

        // Configurar canales de comunicación internos
        let (instruction_sender, instruction_receiver) =
            channel::<(String, Instruction, Sender<RespMessage>)>();
        let (pubsub_sender, pubsub_receiver) = channel();

        // Canales para pub/sub distribuido
        let (cluster_pubsub_sender, cluster_pubsub_receiver) = channel::<(NodeId, PubSubMessage)>();
        let (node_pubsub_sender, node_pubsub_receiver) = channel::<PubSubMessage>();

        // Crear canal único para conexiones salientes
        let (output_sender, output_receiver) = channel::<(NodeId, SocketAddr)>();
        let node_output = NodeOutput::new(output_receiver);
        self.output_sender = Some(output_sender.clone());
        self.node_output = Some(node_output.clone());

        // Iniciar componentes del nodo
        self.start_command_executor(ds.clone(), instruction_receiver, pubsub_sender)?;
        self.start_pubsub_manager(
            pubsub_receiver,
            cluster_pubsub_sender.clone(),
            node_pubsub_receiver,
        )?;
        self.start_cluster_communication_manager(
            cluster_pubsub_receiver,
            node_pubsub_sender.clone(),
            output_sender.clone(),
            node_output.clone(),
        )?;
        self.start_client_connections_handler(instruction_sender.clone())?;

        // Conectar al cluster
        Self::connect_to_cluster(
            self.configs.clone(),
            known_node,
            Some(self.node_data.clone()),
        )?;

        println!(
            "[CLUSTER_NODE] Nodo iniciado exitosamente en {} con ID: {}",
            self.configs.get_addr(),
            self.configs.get_id()
        );

        // Iniciar comunicación internodal
        self.start_node_port_comms(node_pubsub_sender, output_sender.clone())?;

        // Iniciar protocolo gossip para diseminación de información del cluster
        self.start_gossip_protocol(output_sender.clone())?;

        // Bucle principal del nodo
        println!("[CLUSTER_NODE] Entrando en bucle principal del nodo");
        loop {
            thread::park(); // TODO: Agregar consola y mantener vivo con eso
        }
    }

    /// Carga el almacén de datos desde disco.
    ///
    /// Esta función inicializa el `DataStore` cargando datos desde snapshots
    /// y archivos AOF existentes en disco.
    ///
    /// # Retorna
    ///
    /// * `Ok(Arc<RwLock<DataStore>>)` - DataStore cargado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la carga
    fn load_ds(&self) -> Result<Arc<RwLock<DataStore>>, ClusterNodeError> {
        println!("[CLUSTER_NODE] Cargando datos desde disco...");

        let loader = DiskLoader::new(self.configs.clone(), self.logger.clone());
        loader
            .load()
            .map_err(|e| ClusterNodeError::DataLoadError(format!("Error cargando datos: {}", e)))
    }

    /// Inicia el sistema de snapshots en segundo plano.
    ///
    /// # Argumentos
    ///
    /// * `ds` - DataStore para crear snapshots
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Sistema de snapshots iniciado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn start_snapshot(&self, ds: Arc<RwLock<DataStore>>) -> Result<(), ClusterNodeError> {
        println!("[CLUSTER_NODE] Iniciando sistema de snapshots...");

        let snap_configs = self.configs.clone();
        let snap_logger = self.logger.clone();

        let mut snapshotter = SnapshotManager::new(ds, snap_configs, snap_logger);
        snapshotter.start();

        Ok(())
    }

    /// Inicia el executor de comandos en un hilo separado.
    ///
    /// El executor se encarga de procesar comandos Redis recibidos de los clientes.
    ///
    /// # Argumentos
    ///
    /// * `ds` - DataStore para ejecutar comandos
    /// * `instruction_receiver` - Canal para recibir instrucciones
    /// * `pubsub_sender` - Canal para enviar comandos pub/sub
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Executor iniciado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn start_command_executor(
        &self,
        ds: Arc<RwLock<DataStore>>,
        instruction_receiver: Receiver<(String, Instruction, Sender<RespMessage>)>,
        pubsub_sender: Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
    ) -> Result<(), ClusterNodeError> {
        println!("[CLUSTER_NODE] Iniciando executor de comandos...");

        let logger_clone = self.logger.clone();
        let ds_clone = ds.clone();
        let configs_clone = self.configs.clone();
        let known_nodes_clone = self.known_nodes.clone();
        let data_clone = self.node_data.clone();

        thread::Builder::new()
            .name("command_executor".to_string())
            .spawn(move || {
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
            })
            .map_err(|e| {
                ClusterNodeError::ComponentError(format!(
                    "Error iniciando hilo del executor de comandos: {}",
                    e
                ))
            })?;

        Ok(())
    }

    /// Inicia el manager de pub/sub en un hilo separado.
    ///
    /// # Argumentos
    ///
    /// * `pubsub_receiver` - Canal para recibir comandos pub/sub
    /// * `cluster_pubsub_sender` - Canal para enviar mensajes a otros nodos
    /// * `node_pubsub_receiver` - Canal para recibir mensajes de otros nodos
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Manager iniciado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn start_pubsub_manager(
        &self,
        pubsub_receiver: Receiver<(String, Command, Sender<String>, Sender<RespMessage>)>,
        cluster_pubsub_sender: Sender<(NodeId, PubSubMessage)>,
        node_pubsub_receiver: Receiver<PubSubMessage>,
    ) -> Result<(), ClusterNodeError> {
        println!("[CLUSTER_NODE] Iniciando manager de pub/sub distribuido...");

        let local_node_id = self.configs.get_id();
        let known_nodes_clone = self.known_nodes.clone();

        thread::Builder::new()
            .name("pubsub_manager".to_string())
            .spawn(move || {
                let mut distributed_manager = DistributedPubSubManager::new(
                    pubsub_receiver,
                    node_pubsub_receiver,
                    local_node_id,
                    known_nodes_clone,
                    cluster_pubsub_sender,
                );
                if let Err(e) = distributed_manager.run() {
                    eprintln!("Error en DistributedPubSubManager: {}", e);
                }
            })
            .map_err(|e| {
                ClusterNodeError::ComponentError(format!(
                    "Error iniciando hilo del manager de pub/sub: {}",
                    e
                ))
            })?;

        Ok(())
    }

    /// Inicia el manager de comunicación de cluster en un hilo separado.
    ///
    /// # Argumentos
    ///
    /// * `cluster_pubsub_receiver` - Canal para recibir mensajes de otros nodos
    /// * `node_pubsub_sender` - Canal para enviar mensajes al manager local
    /// * `output_sender` - Canal para notificar nuevas conexiones salientes
    /// * `node_output` - NodeOutput para enviar mensajes a otros nodos
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Manager iniciado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn start_cluster_communication_manager(
        &self,
        cluster_pubsub_receiver: Receiver<(NodeId, PubSubMessage)>,
        node_pubsub_sender: Sender<PubSubMessage>,
        _output_sender: Sender<(NodeId, SocketAddr)>,
        node_output: NodeOutput,
    ) -> Result<(), ClusterNodeError> {
        self.logger
            .log_notice("Iniciando manager de comunicación de cluster...".to_string());
        let known_nodes_clone = self.known_nodes.clone();
        thread::Builder::new()
            .name("cluster_communication_manager".to_string())
            .spawn(move || {
                let mut cluster_manager = ClusterCommunicationManager::new(
                    cluster_pubsub_receiver,
                    node_output,
                    known_nodes_clone,
                    node_pubsub_sender,
                );
                if let Err(e) = cluster_manager.run() {
                    eprintln!("Error en ClusterCommunicationManager: {}", e);
                }
            })
            .map_err(|e| {
                ClusterNodeError::ComponentError(format!(
                    "Error iniciando hilo del manager de comunicación de cluster: {}",
                    e
                ))
            })?;
        Ok(())
    }

    /// Inicia el handler de conexiones de clientes en un hilo separado.
    ///
    /// # Argumentos
    ///
    /// * `instruction_sender` - Canal para enviar instrucciones procesadas
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Handler iniciado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn start_client_connections_handler(
        &self,
        instruction_sender: Sender<(String, Instruction, Sender<RespMessage>)>,
    ) -> Result<(), ClusterNodeError> {
        println!("[CLUSTER_NODE] Iniciando handler de conexiones de clientes...");

        let connection_handler = Handler::new(
            instruction_sender.clone(),
            self.configs.clone(),
            self.logger.clone(),
        );

        thread::Builder::new()
            .name("client_handler".to_string())
            .spawn(move || {
                let _ = connection_handler.init();
            })
            .map_err(|e| {
                ClusterNodeError::ComponentError(format!(
                    "Error iniciando hilo del handler de clientes: {}",
                    e
                ))
            })?;

        Ok(())
    }

    /// Conecta el nodo a un cluster existente o lo inicializa como primer nodo.
    ///
    /// Esta función maneja la lógica de bootstrap del cluster:
    /// - Si se proporciona un nodo conocido, intenta unirse al cluster existente
    /// - Si no, se configura como el primer nodo master con todos los slots
    ///
    /// # Argumentos
    ///
    /// * `settings` - Configuración del nodo local
    /// * `known_node` - Dirección opcional de un nodo conocido
    /// * `node_data` - Estado del nodo local
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Conexión exitosa al cluster
    /// * `Err(ClusterNodeError)` - Error durante la conexión
    ///
    /// # Comportamiento
    ///
    /// **Unirse a cluster existente:**
    /// 1. Conecta via TCP al nodo conocido
    /// 2. Envía `JoinMessage` con información del nodo local
    /// 3. Espera asignación de rol y slots por parte del cluster
    ///
    /// **Primer nodo del cluster:**
    /// 1. Se configura como master
    /// 2. Toma todos los slots disponibles (0-16383)
    /// 3. Inicializa el cluster
    pub fn connect_to_cluster(
        settings: NodeConfigs,
        known_node: Option<String>,
        node_data: Option<Arc<RwLock<NodeData>>>,
    ) -> Result<(), ClusterNodeError> {
        match known_node {
            Some(addr) => {
                println!(
                    "[CLUSTER_NODE] Intentando conectar con nodo conocido: {}",
                    addr
                );
                Self::join_existing_cluster(&settings, &addr)?;
            }
            None => {
                println!("[CLUSTER_NODE] Primer nodo del cluster, inicializando...");
                Self::initialize_new_cluster(node_data)?;
            }
        }
        Ok(())
    }

    /// Se une a un cluster existente enviando un JoinMessage.
    ///
    /// # Argumentos
    ///
    /// * `settings` - Configuración del nodo local
    /// * `addr` - Dirección del nodo conocido
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Mensaje de unión enviado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la conexión o envío
    fn join_existing_cluster(settings: &NodeConfigs, addr: &str) -> Result<(), ClusterNodeError> {
        // Parsear la dirección del nodo conocido
        let known_addr: SocketAddr = addr.parse().map_err(|e| {
            ClusterNodeError::ConnectionError(format!("Dirección inválida '{}': {}", addr, e))
        })?;

        // Construir la dirección de comunicación internodal (puerto + 10000)
        let cluster_addr = format!("{}:{}", known_addr.ip(), known_addr.port() + 10000);

        // Conectar al nodo conocido en el puerto de comunicación internodal
        let mut stream = TcpStream::connect(&cluster_addr).map_err(|e| {
            ClusterNodeError::ConnectionError(format!(
                "No se pudo conectar con {}: {}",
                cluster_addr, e
            ))
        })?;

        // Crear mensaje de unión
        let join_msg = JoinMessage::new(
            settings.get_id(),
            settings.get_node_ip().to_string(),
            settings.get_node_port(),
        );

        // Serializar mensaje
        let data = join_msg.to_bytes();
        let length = data.len() as u16;
        let node_message =
            NodeMessage::new_unchecked(settings.get_node_port(), JOIN_TYPE, length, data);

        // Enviar mensaje
        stream.write_all(&node_message.serialize()).map_err(|e| {
            ClusterNodeError::ConnectionError(format!(
                "Error enviando JoinMessage a {}: {}",
                cluster_addr, e
            ))
        })?;

        println!(
            "[CLUSTER_NODE] JoinMessage enviado exitosamente a {} (puerto de comunicación internodal)",
            cluster_addr
        );
        Ok(())
    }

    /// Inicializa un nuevo cluster configurando el nodo como master principal.
    ///
    /// # Argumentos
    ///
    /// * `node_data` - Estado del nodo a configurar
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Cluster inicializado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn initialize_new_cluster(
        node_data: Option<Arc<RwLock<NodeData>>>,
    ) -> Result<(), ClusterNodeError> {
        if let Some(node_data) = node_data {
            // Configurar como master con todos los slots
            let mut data = node_data.write().map_err(|e| {
                ClusterNodeError::InitializationError(format!("Error obteniendo write lock: {}", e))
            })?;

            data.set_slots((0, 16383)).map_err(|e| {
                ClusterNodeError::InitializationError(format!("Error configurando slots: {}", e))
            })?;

            data.set_as_master().map_err(|e| {
                ClusterNodeError::InitializationError(format!(
                    "Error configurando como master: {}",
                    e
                ))
            })?;

            println!("[CLUSTER_NODE] Nodo configurado como master principal con slots 0-16383");
        } else {
            return Err(ClusterNodeError::InitializationError(
                "NodeData no disponible para inicializar cluster".to_string(),
            ));
        }

        Ok(())
    }

    /// Inicia la comunicación internodal (protocolo gossip y mensajes de cluster).
    ///
    /// Esta función configura los componentes necesarios para la comunicación
    /// entre nodos del cluster:
    /// - Listener para mensajes entrantes de otros nodos
    /// - Sistema de output para enviar mensajes a otros nodos
    /// - Protocolo gossip para diseminación de estado
    ///
    /// # Argumentos
    ///
    /// * `node_pubsub_sender` - Canal para enviar mensajes pub/sub al manager local
    /// * `output_sender` - Canal para notificar nuevas conexiones salientes
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Comunicación iniciada exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn start_node_port_comms(
        &self,
        node_pubsub_sender: Sender<PubSubMessage>,
        output_sender: Sender<(NodeId, SocketAddr)>,
    ) -> Result<(), ClusterNodeError> {
        self.logger
            .log_notice("Iniciando comunicación internodal...".to_string());
        let node_data_clone = self.node_data.clone();
        let known_nodes_clone = self.known_nodes.clone();
        let configs_clone = self.configs.clone();
        thread::Builder::new()
            .name("node_listener".to_string())
            .spawn(move || {
                start_listening(
                    configs_clone,
                    node_data_clone,
                    output_sender,
                    known_nodes_clone,
                    node_pubsub_sender,
                );
            })
            .map_err(|e| {
                ClusterNodeError::ComponentError(format!(
                    "Error iniciando hilo del listener internodal: {}",
                    e
                ))
            })?;
        Ok(())
    }

    /// Inicia el protocolo gossip para diseminación de información del cluster.
    ///
    /// Esta función inicia el `GossipSender` que se encarga de enviar periódicamente
    /// información sobre el estado del cluster a otros nodos, permitiendo que todos
    /// los nodos conozcan a todos los demás nodos del cluster.
    ///
    /// # Argumentos
    ///
    /// * `output_sender` - Canal para notificar nuevas conexiones salientes
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Protocolo gossip iniciado exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la inicialización
    fn start_gossip_protocol(
        &self,
        _output_sender: Sender<(NodeId, SocketAddr)>,
    ) -> Result<(), ClusterNodeError> {
        self.logger
            .log_notice("Iniciando protocolo gossip...".to_string());

        let node_data_clone = self.node_data.clone();
        let known_nodes_clone = self.known_nodes.clone();
        let logger_clone = self.logger.clone();

        // Usar el node_output existente si está disponible
        if let Some(node_output) = &self.node_output {
            let node_output_clone = node_output.clone();

            // Iniciar GossipSender
            thread::Builder::new()
                .name("gossip_sender".to_string())
                .spawn(move || {
                    let mut gossip_sender = GossipSender::new(node_output_clone, logger_clone);
                    // Configuración del gossip: k=3 nodos por mensaje, t=5 segundos entre envíos
                    gossip_sender.ping(node_data_clone, known_nodes_clone, 3, 5);
                })
                .map_err(|e| {
                    ClusterNodeError::ComponentError(format!(
                        "Error iniciando hilo del gossip sender: {}",
                        e
                    ))
                })?;
        } else {
            return Err(ClusterNodeError::ComponentError(
                "NodeOutput no disponible para iniciar gossip".to_string(),
            ));
        }

        Ok(())
    }

    /// Obtiene la configuración del nodo.
    ///
    /// # Retorna
    ///
    /// Referencia a la configuración del nodo.
    pub fn get_configs(&self) -> &NodeConfigs {
        &self.configs
    }

    /// Obtiene el estado del nodo.
    ///
    /// # Retorna
    ///
    /// Referencia compartida al estado del nodo.
    pub fn get_node_data(&self) -> &Arc<RwLock<NodeData>> {
        &self.node_data
    }

    /// Obtiene el logger AOF.
    ///
    /// # Retorna
    ///
    /// Referencia compartida al logger.
    pub fn get_logger(&self) -> &Arc<AofLogger> {
        &self.logger
    }

    /// Obtiene el mapa de nodos conocidos.
    ///
    /// # Retorna
    ///
    /// Referencia compartida al mapa de nodos conocidos.
    pub fn get_known_nodes(&self) -> &Arc<RwLock<HashMap<NodeId, KnownNode>>> {
        &self.known_nodes
    }

    /// Obtiene el ID del nodo.
    ///
    /// # Retorna
    ///
    /// ID del nodo como string.
    pub fn get_node_id(&self) -> String {
        self.configs.get_id()
    }

    /// Obtiene la dirección del nodo.
    ///
    /// # Retorna
    ///
    /// Dirección socket del nodo.
    pub fn get_node_address(&self) -> SocketAddr {
        self.configs.get_addr()
    }

    /// Verifica si el nodo está configurado como master.
    ///
    /// # Retorna
    ///
    /// * `Ok(bool)` - `true` si es master, `false` si es slave
    /// * `Err(ClusterNodeError)` - Error accediendo al estado del nodo
    pub fn is_master(&self) -> Result<bool, ClusterNodeError> {
        let node_data = self.node_data.read().map_err(|e| {
            ClusterNodeError::ComponentError(format!("Error obteniendo read lock: {}", e))
        })?;

        Ok(node_data.is_master())
    }

    /// Obtiene los slots asignados al nodo.
    ///
    /// # Retorna
    ///
    /// * `Ok((u16, u16))` - Rango de slots (inicio, fin)
    /// * `Err(ClusterNodeError)` - Error accediendo al estado del nodo
    pub fn get_assigned_slots(&self) -> Result<(u16, u16), ClusterNodeError> {
        let node_data = self.node_data.read().map_err(|e| {
            ClusterNodeError::ComponentError(format!("Error obteniendo read lock: {}", e))
        })?;

        Ok(node_data.get_slots())
    }

    /// Obtiene el número de nodos conocidos en el cluster.
    ///
    /// # Retorna
    ///
    /// * `Ok(usize)` - Número de nodos conocidos
    /// * `Err(ClusterNodeError)` - Error accediendo a los nodos conocidos
    pub fn get_known_nodes_count(&self) -> Result<usize, ClusterNodeError> {
        let known_nodes = self.known_nodes.read().map_err(|e| {
            ClusterNodeError::ComponentError(format!("Error obteniendo read lock: {}", e))
        })?;

        Ok(known_nodes.len())
    }

    /// Detiene el nodo de forma ordenada.
    ///
    /// Esta función realiza una parada ordenada del nodo, asegurando que:
    /// - Se completen las operaciones en curso
    /// - Se persistan los datos pendientes
    /// - Se notifique a otros nodos del cluster
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Nodo detenido exitosamente
    /// * `Err(ClusterNodeError)` - Error durante la parada
    ///
    /// # Nota
    ///
    /// Esta función está diseñada para uso futuro cuando se implemente
    /// un mecanismo de parada ordenada del nodo.
    pub fn shutdown(&self) -> Result<(), ClusterNodeError> {
        println!("[CLUSTER_NODE] Iniciando parada ordenada del nodo...");

        // TODO: Implementar lógica de shutdown ordenado
        // - Completar operaciones en curso
        // - Flush de datos pendientes
        // - Notificar a otros nodos
        // - Cerrar conexiones

        println!("[CLUSTER_NODE] Nodo detenido exitosamente");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Crea una configuración de prueba
    fn create_test_config() -> NodeConfigs {
        NodeConfigs::new(&"./test/test_utils/test.conf".to_string())
            .expect("No se pudo cargar la configuración de prueba")
    }

    /// Crea una configuración de prueba con parámetros específicos
    #[allow(dead_code)]
    fn create_custom_test_config(_id: &str, _port: u16, _node_port: u16) -> NodeConfigs {
        let config = create_test_config();
        // Note: Estas funciones pueden no existir, pero son para demostrar el patrón
        // En un caso real, se usarían los métodos disponibles en NodeConfigs
        config
    }

    // Tests para ClusterNodeError
    #[test]
    fn test_cluster_node_error_display() {
        let init_error = ClusterNodeError::InitializationError("init failed".to_string());
        let config_error = ClusterNodeError::ConfigurationError("bad config".to_string());
        let connection_error = ClusterNodeError::ConnectionError("connection failed".to_string());
        let data_error = ClusterNodeError::DataLoadError("data load failed".to_string());
        let component_error = ClusterNodeError::ComponentError("component failed".to_string());
        let validation_error = ClusterNodeError::ValidationError("validation failed".to_string());

        assert!(init_error.to_string().contains("Error de inicialización"));
        assert!(config_error.to_string().contains("Error de configuración"));
        assert!(connection_error.to_string().contains("Error de conexión"));
        assert!(data_error.to_string().contains("Error cargando datos"));
        assert!(component_error.to_string().contains("Error de componente"));
        assert!(validation_error.to_string().contains("Error de validación"));
    }

    #[test]
    fn test_cluster_node_error_from_box_error() {
        let box_error: Box<dyn Error> = Box::new(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "File not found",
        ));
        let cluster_error: ClusterNodeError = box_error.into();

        assert!(matches!(
            cluster_error,
            ClusterNodeError::InitializationError(_)
        ));
    }

    // Tests para validate_config
    #[test]
    fn test_validate_config_valid() {
        let config = create_test_config();
        let result = ClusterNode::validate_config(&config);
        assert!(result.is_ok());
    }

    // Tests para ClusterNode::new
    #[test]
    fn test_new_valid_config() {
        let config = create_test_config();
        let result = ClusterNode::new(config);
        assert!(result.is_ok());

        let cluster_node = result.unwrap();
        assert_eq!(cluster_node.get_node_id(), cluster_node.configs.get_id());
    }

    #[test]
    fn test_new_unchecked() {
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config);
        assert_eq!(cluster_node.get_node_id(), cluster_node.configs.get_id());
    }

    // Tests para métodos de acceso
    #[test]
    fn test_getters() {
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config.clone());

        assert_eq!(cluster_node.get_node_id(), config.get_id());
        assert_eq!(cluster_node.get_node_address(), config.get_addr());

        // Verificar que las referencias son válidas
        assert!(!cluster_node.get_configs().get_id().is_empty());
        assert!(cluster_node.get_node_data().read().is_ok());
        assert!(cluster_node.get_known_nodes().read().is_ok());
    }

    #[test]
    fn test_is_master() {
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config);

        // Por defecto, un nodo nuevo no debería ser master
        let result = cluster_node.is_master();
        assert!(result.is_ok());
        // El valor específico depende de la implementación de NodeData
    }

    #[test]
    fn test_get_assigned_slots() {
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config);

        let result = cluster_node.get_assigned_slots();
        assert!(result.is_ok());

        let (start, end) = result.unwrap();
        assert!(start <= end);
    }

    #[test]
    fn test_get_known_nodes_count() {
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config);

        let result = cluster_node.get_known_nodes_count();
        assert!(result.is_ok());

        // Un nodo nuevo debería tener 0 nodos conocidos
        assert_eq!(result.unwrap(), 0);
    }

    // Tests para initialize_new_cluster
    #[test]
    fn test_initialize_new_cluster_success() {
        let config = create_test_config();
        let node_data = Arc::new(RwLock::new(
            NodeData::new(config.clone(), config.get_id()).unwrap(),
        ));

        let result = ClusterNode::initialize_new_cluster(Some(node_data.clone()));
        assert!(result.is_ok());

        // Verificar que se configuró como master
        let data = node_data.read().unwrap();
        assert!(data.is_master());

        // Verificar que tiene todos los slots
        let (start, end) = data.get_slots();
        assert_eq!(start, 0);
        assert_eq!(end, 16383);
    }

    #[test]
    fn test_initialize_new_cluster_no_node_data() {
        let result = ClusterNode::initialize_new_cluster(None);
        assert!(result.is_err());

        match result.unwrap_err() {
            ClusterNodeError::InitializationError(_) => (),
            _ => panic!("Se esperaba InitializationError"),
        }
    }

    // Tests para join_existing_cluster
    #[test]
    fn test_join_existing_cluster_invalid_address() {
        let config = create_test_config();
        let result = ClusterNode::join_existing_cluster(&config, "invalid_address");

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterNodeError::ConnectionError(_) => (),
            _ => panic!("Se esperaba ConnectionError"),
        }
    }

    // Tests para connect_to_cluster
    #[test]
    fn test_connect_to_cluster_new_cluster() {
        let config = create_test_config();
        let node_data = Arc::new(RwLock::new(
            NodeData::new(config.clone(), config.get_id()).unwrap(),
        ));

        let result = ClusterNode::connect_to_cluster(config, None, Some(node_data.clone()));

        assert!(result.is_ok());

        // Verificar que se inicializó como master
        let data = node_data.read().unwrap();
        assert!(data.is_master());
    }

    #[test]
    fn test_connect_to_cluster_join_existing_invalid() {
        let config = create_test_config();

        let result =
            ClusterNode::connect_to_cluster(config, Some("invalid_address".to_string()), None);

        assert!(result.is_err());
    }

    // Tests para shutdown
    #[test]
    fn test_shutdown() {
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config);

        let result = cluster_node.shutdown();
        assert!(result.is_ok());
    }

    // Test de integración básico
    #[test]
    fn test_integration_node_creation_and_basic_operations() {
        // Crear nodo
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config.clone());

        // Verificar estado inicial
        assert_eq!(cluster_node.get_node_id(), config.get_id());
        assert_eq!(cluster_node.get_node_address(), config.get_addr());

        // Verificar nodos conocidos vacío
        let known_count = cluster_node.get_known_nodes_count().unwrap();
        assert_eq!(known_count, 0);

        // Verificar que se puede obtener información de slots
        let slots_result = cluster_node.get_assigned_slots();
        assert!(slots_result.is_ok());

        // Verificar que se puede verificar rol master/slave
        let is_master_result = cluster_node.is_master();
        assert!(is_master_result.is_ok());

        // Verificar que se puede hacer shutdown
        let shutdown_result = cluster_node.shutdown();
        assert!(shutdown_result.is_ok());
    }

    // Test para verificar que las referencias compartidas funcionan correctamente
    #[test]
    fn test_shared_references_consistency() {
        let config = create_test_config();
        let cluster_node = ClusterNode::new_unchecked(config);

        // Obtener múltiples referencias y verificar que son consistentes
        let node_data1 = cluster_node.get_node_data();
        let node_data2 = cluster_node.get_node_data();

        // Verificar que apuntan al mismo objeto
        assert!(Arc::ptr_eq(node_data1, node_data2));

        let known_nodes1 = cluster_node.get_known_nodes();
        let known_nodes2 = cluster_node.get_known_nodes();

        assert!(Arc::ptr_eq(known_nodes1, known_nodes2));

        let logger1 = cluster_node.get_logger();
        let logger2 = cluster_node.get_logger();

        assert!(Arc::ptr_eq(logger1, logger2));
    }
}
