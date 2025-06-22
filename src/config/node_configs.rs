//! Configuración de nodos para el sistema de clustering
//!
//! Este módulo maneja la configuración de nodos del cluster, incluyendo
//! el parsing de archivos de configuración, gestión de slots de hash,
//! y configuración de snapshots y logging.
//!
//! # Características principales
//!
//! - Parsing de archivos de configuración .conf
//! - Gestión de slots de hash para sharding
//! - Configuración de snapshots automáticos
//! - Configuración de logging
//! - Generación automática de IDs de nodo
//! - Manejo robusto de errores con enums específicos

use crate::cluster::types::SlotRange;
use rand::RngCore;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;

/// Errores específicos de configuración de nodos
#[derive(Debug, Clone, PartialEq)]
pub enum NodeConfigsError {
    /// Error cuando faltan campos obligatorios en la configuración
    MissingRequiredFields(String),
    /// Error al parsear valores numéricos
    ParseError(String),
    /// Error al abrir o leer el archivo de configuración
    IoError(String),
    /// Error cuando el archivo de configuración tiene formato inválido
    InvalidFormat(String),
    /// Error cuando los slots de hash son inválidos
    InvalidHashSlots(String),
    /// Error genérico de configuración
    ConfigurationError(String),
}

impl std::fmt::Display for NodeConfigsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeConfigsError::MissingRequiredFields(fields) => {
                write!(f, "Missing required fields: {}", fields)
            }
            NodeConfigsError::ParseError(context) => {
                write!(f, "Parse error in {}", context)
            }
            NodeConfigsError::IoError(msg) => {
                write!(f, "IO error: {}", msg)
            }
            NodeConfigsError::InvalidFormat(msg) => {
                write!(f, "Invalid format: {}", msg)
            }
            NodeConfigsError::InvalidHashSlots(msg) => {
                write!(f, "Invalid hash slots: {}", msg)
            }
            NodeConfigsError::ConfigurationError(msg) => {
                write!(f, "Configuration error: {}", msg)
            }
        }
    }
}

impl std::error::Error for NodeConfigsError {}

impl From<std::io::Error> for NodeConfigsError {
    fn from(err: std::io::Error) -> Self {
        NodeConfigsError::IoError(err.to_string())
    }
}

/// Configuración de un nodo del cluster.
///
/// Esta estructura contiene toda la configuración necesaria para
/// un nodo del cluster, incluyendo dirección, puerto, rol, límites
/// de clientes, configuración de snapshots y logging.
///
/// # Campos principales
///
/// - `ip` - Dirección IP del nodo
/// - `port` - Puerto del nodo
/// - `initial_role` - Rol inicial (M para master, S para slave)
/// - `clients_limit` - Límite de clientes concurrentes
/// - `snapshot_*` - Configuración de snapshots automáticos
/// - `log_*` - Configuración de logging
/// - `node_id` - ID único del nodo
/// - `initial_slots_range` - Rango de slots de hash asignados
#[derive(Clone, Debug, PartialEq)]
pub struct NodeConfigs {
    /// Dirección IP del nodo
    ip: String,
    /// Puerto del nodo
    port: String,
    /// Rol inicial del nodo (M para master, S para slave)
    initial_role: String,
    /// Límite de clientes concurrentes
    clients_limit: i64,
    /// Intervalo de snapshots en segundos
    snapshot_interval: i64,
    /// Número de cambios antes de snapshot
    snapshot_k_changes: i64,
    /// Nombre del archivo de snapshot
    snapshot_file: String,
    /// Directorio de snapshots
    snapshot_path: String,
    /// Archivo de log
    log_file: String,
    /// Nivel de logging
    log_level: String,
    /// ID único del nodo
    node_id: String,
    /// Rango de slots de hash asignados
    initial_slots_range: SlotRange,
}

impl NodeConfigs {
    /// Crea una nueva instancia de NodeConfigs desde un archivo de configuración.
    ///
    /// Parsea el archivo .conf y vuelca las propiedades iniciales del nodo
    /// en la instancia de NodeConfigs.
    ///
    /// # Arguments
    ///
    /// * `file_path` - Ruta al archivo de configuración
    ///
    /// # Returns
    ///
    /// `Result<NodeConfigs, NodeConfigsError>` - Configuración del nodo o error
    ///
    /// # Errors
    ///
    /// * `MissingRequiredFields` - Si faltan campos obligatorios (bind, port)
    /// * `IoError` - Si no se puede abrir o leer el archivo
    /// * `ParseError` - Si hay errores al parsear valores numéricos
    /// * `InvalidFormat` - Si el formato del archivo es inválido
    pub fn new(file_path: &str) -> Result<Self, NodeConfigsError> {
        let config_file = File::open(file_path)
            .map_err(|e| NodeConfigsError::IoError(format!("Cannot open config file: {}", e)))?;
        let reader = BufReader::new(config_file);

        // Default values
        let mut ip = String::new();
        let mut port = String::new();
        let mut role = "M".to_string();
        let mut clients_limit = 1000;
        let mut snapshot_interval = 900;
        let mut snapshot_k_changes = 15;
        let mut snapshot_file = "dump.rdb".to_string();
        let mut snapshot_path = "./".to_string();
        let mut log_file = "redis.log".to_string();
        let mut log_level = "notice".to_string();
        let mut node_id: Option<String> = None;
        let mut slots_range: SlotRange = (0, 0);

        let mut lines: Vec<String> = vec![];
        for (line_num, line) in reader.lines().enumerate() {
            let line = line.map_err(|e| {
                NodeConfigsError::IoError(format!("Error reading line {}: {}", line_num + 1, e))
            })?;
            let trimmed = line.trim().to_string();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                lines.push(trimmed.clone());
                continue;
            }

            let parts: Vec<&str> = trimmed.split_whitespace().collect();
            if parts.len() < 2 {
                lines.push(trimmed.clone());
                continue;
            }

            match parts[0] {
                "bind" => ip = parts[1].to_string(),
                "port" => port = parts[1].to_string(),
                "role" => role = parts[1].to_string(),
                "maxclients" => {
                    clients_limit = parts[1].parse().map_err(|_| {
                        NodeConfigsError::ParseError(format!("maxclients at line {}", line_num + 1))
                    })?;
                }
                "save" => {
                    if parts.len() >= 3 {
                        snapshot_interval = parts[1].parse().map_err(|_| {
                            NodeConfigsError::ParseError(format!(
                                "save interval at line {}",
                                line_num + 1
                            ))
                        })?;
                        snapshot_k_changes = parts[2].parse().map_err(|_| {
                            NodeConfigsError::ParseError(format!(
                                "save k_changes at line {}",
                                line_num + 1
                            ))
                        })?;
                    }
                }
                "dbfilename" => snapshot_file = parts[1].to_string(),
                "dir" => snapshot_path = parts[1].to_string(),
                "logfile" => log_file = parts[1].to_string(),
                "loglevel" => log_level = parts[1].to_string(),
                "node-id" => node_id = Some(parts[1].to_string()),
                "hash-slots" => {
                    let ranges: Vec<&str> = parts[1..].to_vec();
                    for range in ranges {
                        if let Some((start, end)) = range.split_once('-') {
                            let start: u16 = start.trim().parse().map_err(|_| {
                                NodeConfigsError::InvalidHashSlots(format!(
                                    "start slot at line {}",
                                    line_num + 1
                                ))
                            })?;
                            let end: u16 = end.trim().parse().map_err(|_| {
                                NodeConfigsError::InvalidHashSlots(format!(
                                    "end slot at line {}",
                                    line_num + 1
                                ))
                            })?;
                            slots_range = (start, end);
                        } else if let Ok(slot) = range.trim().parse() {
                            slots_range = (slot, slot);
                        } else {
                            return Err(NodeConfigsError::InvalidHashSlots(format!(
                                "invalid slot format at line {}",
                                line_num + 1
                            )));
                        }
                    }
                }
                _ => {}
            }

            lines.push(trimmed);
        }

        if node_id.is_none() {
            let new_id = random_32bit_id();
            lines.push(format!("node-id {}", new_id));
            node_id = Some(new_id);

            let mut file = OpenOptions::new()
                .write(true)
                .append(false)
                .truncate(true)
                .open(file_path)
                .map_err(|e| {
                    NodeConfigsError::IoError(format!("Cannot write to config file: {}", e))
                })?;
            for line in lines {
                writeln!(file, "{}", line)
                    .map_err(|e| NodeConfigsError::IoError(format!("Cannot write line: {}", e)))?;
            }
        }

        if ip.is_empty() || port.is_empty() {
            return Err(NodeConfigsError::MissingRequiredFields(
                "bind and port are required".to_string(),
            ));
        }

        Ok(Self {
            ip,
            port,
            initial_role: role,
            clients_limit,
            snapshot_interval,
            snapshot_k_changes,
            snapshot_file,
            snapshot_path,
            log_file,
            log_level,
            node_id: node_id.unwrap(),
            initial_slots_range: slots_range,
        })
    }

    /// Obtiene la dirección completa del nodo como SocketAddr.
    ///
    /// # Returns
    ///
    /// `SocketAddr` - Dirección IP y puerto del nodo
    ///
    /// # Examples
    ///
    /// ```
    /// use rustidocs::config::node_configs::NodeConfigs;
    /// # use std::io::Write;
    /// # let mut temp_file = tempfile::NamedTempFile::new().unwrap();
    /// # writeln!(temp_file, "bind 127.0.0.1\nport 6379\nrole M\nmaxclients 1000\nsave 900 15\ndbfilename dump.rdb\ndir ./\nlogfile test.log\nloglevel notice\nnode-id test123\nhash-slots 0-16383").unwrap();
    /// # let config = NodeConfigs::new(temp_file.path().to_string_lossy().as_ref()).unwrap();
    /// let addr = config.get_addr();
    /// println!("Node address: {:?}", addr);
    /// ```
    pub fn get_addr(&self) -> SocketAddr {
        let addr_str = format!("{}:{}", self.ip, self.port);
        addr_str.parse().unwrap_or_else(|_| {
            // Fallback a localhost si hay error de parsing
            "127.0.0.1:6379".parse().unwrap()
        })
    }

    /// Obtiene el ID único del nodo.
    ///
    /// # Returns
    ///
    /// `String` - ID único del nodo
    pub fn get_id(&self) -> String {
        self.node_id.clone()
    }

    /// Obtiene el rol inicial del nodo.
    ///
    /// # Returns
    ///
    /// `String` - Rol del nodo (M para master, S para slave)
    pub fn get_role(&self) -> String {
        self.initial_role.clone()
    }

    /// Obtiene el límite de clientes concurrentes.
    ///
    /// # Returns
    ///
    /// `i64` - Límite de clientes
    pub fn get_clients_limit(&self) -> i64 {
        self.clients_limit
    }

    /// Obtiene la configuración de snapshots.
    ///
    /// # Returns
    ///
    /// `SnapshotData` - Configuración de snapshots
    pub fn get_snapshot_data(&self) -> SnapshotData {
        let path = self.snapshot_path.clone() + &self.snapshot_file.clone();
        SnapshotData::new(
            path,
            self.snapshot_interval as u64,
            self.snapshot_k_changes as u64,
        )
    }

    /// Obtiene la ruta completa del archivo de snapshot.
    ///
    /// # Returns
    ///
    /// `String` - Ruta completa del archivo de snapshot
    pub fn get_snapshot_dst(&self) -> String {
        self.snapshot_path.clone() + &self.snapshot_file.clone()
    }

    /// Obtiene el intervalo de snapshots en segundos.
    ///
    /// # Returns
    ///
    /// `u64` - Intervalo en segundos
    pub fn get_snapshot_interval(&self) -> u64 {
        self.snapshot_interval as u64
    }

    /// Obtiene el número de cambios antes de snapshot.
    ///
    /// # Returns
    ///
    /// `u64` - Número de cambios
    pub fn get_snapshot_k_changes(&self) -> u64 {
        self.snapshot_k_changes as u64
    }

    /// Obtiene la ruta del archivo de log.
    ///
    /// # Returns
    ///
    /// `String` - Ruta del archivo de log
    pub fn get_log_dst(&self) -> String {
        self.log_file.clone()
    }

    /// Obtiene el nivel de logging.
    ///
    /// # Returns
    ///
    /// `String` - Nivel de logging
    pub fn get_log_level(&self) -> String {
        self.log_level.clone()
    }

    /// Obtiene el puerto del nodo para comunicación interna.
    ///
    /// # Returns
    ///
    /// `u16` - Puerto del nodo (puerto base + 10000)
    pub fn get_node_port(&self) -> u16 {
        let base_port: usize = self.port.parse().unwrap_or(6379);
        (base_port + 10000) as u16
    }

    /// Obtiene la dirección IP del nodo.
    ///
    /// # Returns
    ///
    /// `String` - Dirección IP
    pub fn get_node_ip(&self) -> String {
        self.ip.clone()
    }

    /// Obtiene el rango de slots de hash asignados.
    ///
    /// # Returns
    ///
    /// `SlotRange` - Rango de slots (inicio, fin)
    pub fn get_hash_slots(&self) -> SlotRange {
        self.initial_slots_range.clone()
    }

    /// Establece el rango de slots de hash.
    ///
    /// # Arguments
    ///
    /// * `slots` - Nuevo rango de slots
    pub fn set_hash_slots(&mut self, slots: SlotRange) {
        self.initial_slots_range = slots;
    }

    /// Verifica si el nodo posee un slot específico.
    ///
    /// # Arguments
    ///
    /// * `slot` - Número de slot a verificar
    ///
    /// # Returns
    ///
    /// `bool` - True si el nodo posee el slot, False en caso contrario
    pub fn owns_slot(&self, slot: u16) -> bool {
        slot >= self.initial_slots_range.0 && slot <= self.initial_slots_range.1
    }

    /// Verifica si la configuración es válida.
    ///
    /// # Returns
    ///
    /// `Result<(), NodeConfigsError>` - Ok si es válida, error en caso contrario
    pub fn validate(&self) -> Result<(), NodeConfigsError> {
        if self.ip.is_empty() {
            return Err(NodeConfigsError::MissingRequiredFields(
                "IP address is empty".to_string(),
            ));
        }
        if self.port.is_empty() {
            return Err(NodeConfigsError::MissingRequiredFields(
                "Port is empty".to_string(),
            ));
        }
        if self.node_id.is_empty() {
            return Err(NodeConfigsError::MissingRequiredFields(
                "Node ID is empty".to_string(),
            ));
        }
        if self.clients_limit <= 0 {
            return Err(NodeConfigsError::ConfigurationError(
                "Clients limit must be positive".to_string(),
            ));
        }
        if self.snapshot_interval <= 0 {
            return Err(NodeConfigsError::ConfigurationError(
                "Snapshot interval must be positive".to_string(),
            ));
        }
        if self.snapshot_k_changes <= 0 {
            return Err(NodeConfigsError::ConfigurationError(
                "Snapshot k_changes must be positive".to_string(),
            ));
        }
        Ok(())
    }
}

/// Datos de configuración para snapshots automáticos.
///
/// Esta estructura contiene la configuración necesaria para
/// realizar snapshots automáticos de la base de datos.
///
/// # Fields
///
/// * `path` - Ruta completa del archivo de snapshot
/// * `interval` - Intervalo en segundos entre snapshots
/// * `k_changes` - Número de cambios antes de snapshot
#[derive(Clone, Debug, PartialEq)]
pub struct SnapshotData {
    /// Ruta completa del archivo de snapshot
    pub path: String,
    /// Intervalo en segundos entre snapshots
    pub interval: u64,
    /// Número de cambios antes de snapshot
    pub k_changes: u64,
}

impl SnapshotData {
    /// Crea una nueva instancia de SnapshotData.
    ///
    /// # Arguments
    ///
    /// * `path` - Ruta del archivo de snapshot
    /// * `interval` - Intervalo en segundos
    /// * `k_changes` - Número de cambios
    ///
    /// # Returns
    ///
    /// Nueva instancia de `SnapshotData`
    fn new(path: String, interval: u64, k_changes: u64) -> Self {
        Self {
            path,
            interval,
            k_changes,
        }
    }

    /// Verifica si es momento de hacer un snapshot basado en el número de cambios.
    ///
    /// # Arguments
    ///
    /// * `changes_count` - Número actual de cambios
    ///
    /// # Returns
    ///
    /// `bool` - True si se debe hacer snapshot, False en caso contrario
    pub fn should_snapshot(&self, changes_count: u64) -> bool {
        changes_count >= self.k_changes
    }

    /// Obtiene la ruta del archivo de snapshot.
    ///
    /// # Returns
    ///
    /// `&String` - Referencia a la ruta del archivo
    pub fn get_path(&self) -> &String {
        &self.path
    }
}

/// Genera un ID aleatorio de 32 bits para el nodo.
///
/// # Returns
///
/// `String` - ID aleatorio en formato hexadecimal
pub fn random_32bit_id() -> String {
    let mut rng = rand::thread_rng();
    let id: u32 = rng.next_u32();
    format!("{:08x}", id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_configs_error_display() {
        let error = NodeConfigsError::MissingRequiredFields("test".to_string());
        assert_eq!(error.to_string(), "Missing required fields: test");
    }

    #[test]
    fn test_node_configs_error_debug() {
        let error = NodeConfigsError::ParseError("test".to_string());
        assert_eq!(format!("{:?}", error), "ParseError(\"test\")");
    }

    #[test]
    fn test_node_configs_error_from_io_error() {
        let io_error = std::io::Error::new(std::io::ErrorKind::NotFound, "File not found");
        let config_error: NodeConfigsError = io_error.into();
        assert!(matches!(config_error, NodeConfigsError::IoError(_)));
    }

    #[test]
    fn test_random_32bit_id() {
        let id1 = random_32bit_id();
        let id2 = random_32bit_id();

        assert_eq!(id1.len(), 8);
        assert_eq!(id2.len(), 8);
        assert!(id1 != id2); // Should be different (very unlikely to be same)

        // Should be valid hex
        assert!(id1.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(id2.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn test_snapshot_data_new() {
        let snapshot = SnapshotData::new("test.rdb".to_string(), 900, 15);
        assert_eq!(snapshot.path, "test.rdb");
        assert_eq!(snapshot.interval, 900);
        assert_eq!(snapshot.k_changes, 15);
    }

    #[test]
    fn test_snapshot_data_should_snapshot() {
        let snapshot = SnapshotData::new("test.rdb".to_string(), 900, 15);

        assert!(!snapshot.should_snapshot(10));
        assert!(snapshot.should_snapshot(15));
        assert!(snapshot.should_snapshot(20));
    }

    #[test]
    fn test_snapshot_data_get_path() {
        let snapshot = SnapshotData::new("test.rdb".to_string(), 900, 15);
        assert_eq!(snapshot.get_path(), "test.rdb");
    }

    #[test]
    fn test_node_configs_validate_success() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        assert!(_config.validate().is_ok());
    }

    #[test]
    fn test_node_configs_validate_empty_ip() {
        let mut _config = NodeConfigs {
            ip: "".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        assert!(_config.validate().is_err());
    }

    #[test]
    fn test_node_configs_validate_invalid_clients_limit() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 0,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        assert!(_config.validate().is_err());
    }

    #[test]
    fn test_node_configs_owns_slot() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (1000, 2000),
        };

        assert!(!_config.owns_slot(999));
        assert!(_config.owns_slot(1000));
        assert!(_config.owns_slot(1500));
        assert!(_config.owns_slot(2000));
        assert!(!_config.owns_slot(2001));
    }

    #[test]
    fn test_node_configs_getters() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        assert_eq!(_config.get_id(), "test123");
        assert_eq!(_config.get_role(), "M");
        assert_eq!(_config.get_clients_limit(), 1000);
        assert_eq!(_config.get_node_ip(), "127.0.0.1");
        assert_eq!(_config.get_log_dst(), "redis.log");
        assert_eq!(_config.get_log_level(), "notice");
        assert_eq!(_config.get_snapshot_interval(), 900);
        assert_eq!(_config.get_snapshot_k_changes(), 15);
        assert_eq!(_config.get_snapshot_dst(), "./dump.rdb");
        assert_eq!(_config.get_hash_slots(), (0, 16383));
    }

    #[test]
    fn test_node_configs_get_addr() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        let addr = _config.get_addr();
        assert_eq!(addr.to_string(), "127.0.0.1:6379");
    }

    #[test]
    fn test_node_configs_get_node_port() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        assert_eq!(_config.get_node_port(), 16379);
    }

    #[test]
    fn test_node_configs_set_hash_slots() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        _config.set_hash_slots((1000, 2000));
        assert_eq!(_config.get_hash_slots(), (1000, 2000));
    }

    #[test]
    fn test_node_configs_get_snapshot_data() {
        let mut _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        let snapshot_data = _config.get_snapshot_data();
        assert_eq!(snapshot_data.path, "./dump.rdb");
        assert_eq!(snapshot_data.interval, 900);
        assert_eq!(snapshot_data.k_changes, 15);
    }

    #[test]
    fn test_node_configs_clone() {
        let _config = NodeConfigs {
            ip: "127.0.0.1".to_string(),
            port: "6379".to_string(),
            initial_role: "M".to_string(),
            clients_limit: 1000,
            snapshot_interval: 900,
            snapshot_k_changes: 15,
            snapshot_file: "dump.rdb".to_string(),
            snapshot_path: "./".to_string(),
            log_file: "redis.log".to_string(),
            log_level: "notice".to_string(),
            node_id: "test123".to_string(),
            initial_slots_range: (0, 16383),
        };

        let cloned = _config.clone();
        assert_eq!(_config, cloned);
    }

    #[test]
    fn test_snapshot_data_clone() {
        let snapshot = SnapshotData::new("test.rdb".to_string(), 900, 15);
        let cloned = snapshot.clone();
        assert_eq!(snapshot, cloned);
    }
}
