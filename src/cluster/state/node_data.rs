//! Módulo encargado de mantener el estado dinámico de un nodo en el cluster.
//!
//! Este módulo implementa la estructura `NodeData` que mantiene toda la información
//! de estado de un nodo durante su ciclo de vida en el cluster Redis. A diferencia
//! de `NodeConfig`, esta información cambia dinámicamente durante la operación
//! del cluster (epochs, flags, slots asignados, etc.).
//!
//! # Responsabilidades
//!
//! - Mantener el estado actual del nodo (master, slave, flags)
//! - Gestionar la asignación de slots de hash
//! - Controlar epochs de configuración y cluster
//! - Manejar información de conectividad y ping/pong
//! - Generar entradas de gossip para comunicación internodal

use crate::cluster::state::flags::*;
use crate::cluster::types::NodeId;
use crate::cluster::types::SlotRange;
use crate::cluster::types::TimeStamp;
use crate::cluster::types::{Epoch, GossipEntry};
use crate::config::node_configs::NodeConfigs;
use std::net::SocketAddr;

/// Errores específicos del manejo de datos de nodo.
#[derive(Debug, PartialEq)]
pub enum NodeDataError {
    /// Error de configuración inválida
    InvalidConfiguration(String),
    /// Error de estado inválido
    InvalidState(String),
    /// Error de slots inválidos
    InvalidSlots(String),
    /// Error de epoch inválido
    InvalidEpoch(String),
    /// Error de flags del nodo
    FlagsError(String),
}

impl std::fmt::Display for NodeDataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeDataError::InvalidConfiguration(msg) => {
                write!(f, "Configuración inválida: {}", msg)
            }
            NodeDataError::InvalidState(msg) => write!(f, "Estado inválido: {}", msg),
            NodeDataError::InvalidSlots(msg) => write!(f, "Slots inválidos: {}", msg),
            NodeDataError::InvalidEpoch(msg) => write!(f, "Epoch inválido: {}", msg),
            NodeDataError::FlagsError(msg) => write!(f, "Error de flags: {}", msg),
        }
    }
}

impl std::error::Error for NodeDataError {}

/// Estados posibles de un nodo en el cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    /// Nodo activo y disponible
    Active = 0,
    /// Nodo inactivo o desconectado
    Inactive = 1,
    /// Nodo en proceso de unión al cluster
    Joining = 2,
    /// Nodo en proceso de salida del cluster
    Leaving = 3,
}

impl NodeState {
    /// Convierte un u8 a NodeState.
    pub fn from_u8(value: u8) -> Result<Self, NodeDataError> {
        match value {
            0 => Ok(NodeState::Active),
            1 => Ok(NodeState::Inactive),
            2 => Ok(NodeState::Joining),
            3 => Ok(NodeState::Leaving),
            _ => Err(NodeDataError::InvalidState(format!(
                "Estado de nodo inválido: {}",
                value
            ))),
        }
    }

    /// Convierte el NodeState a u8.
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Roles posibles de un nodo en el cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    /// Nodo master (maneja lecturas y escrituras)
    Master = 0,
    /// Nodo slave (replica de un master)
    Slave = 1,
}

impl NodeRole {
    /// Convierte un u8 a NodeRole.
    pub fn from_u8(value: u8) -> Result<Self, NodeDataError> {
        match value {
            0 => Ok(NodeRole::Master),
            1 => Ok(NodeRole::Slave),
            _ => Err(NodeDataError::InvalidState(format!(
                "Rol de nodo inválido: {}",
                value
            ))),
        }
    }

    /// Convierte el NodeRole a u8.
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Datos de estado dinámico de un nodo en el cluster.
///
/// Esta estructura mantiene toda la información que puede cambiar durante
/// el ciclo de vida de un nodo en el cluster, incluyendo su rol, slots
/// asignados, epochs, y estado de conectividad.
///
/// # Campos Principales
///
/// - `node_id`: Identificador único del nodo
/// - `slot_range`: Rango de hash slots asignados al nodo
/// - `node_flags`: Flags de estado (master, slave, falla, etc.)
/// - `current_epoch`: Epoch global del cluster
/// - `config_epoch`: Epoch de configuración del nodo
/// - `state`: Estado actual del nodo (activo, inactivo, etc.)
/// - `master_id`: ID del nodo master (si es slave)
///
/// # Invariantes
///
/// - Un nodo master no puede tener `master_id` definido
/// - Un nodo slave debe tener `master_id` definido
/// - Los slots deben estar en el rango válido (0-16383)
/// - Los epochs deben ser no negativos
#[derive(Debug, Clone, PartialEq)]
pub struct NodeData {
    /// Identificador único del nodo
    node_id: NodeId,
    /// Puerto de comunicación del nodo
    port: u16,
    /// Dirección de red del nodo
    addr: SocketAddr,
    /// Rango de slots de hash asignados al nodo
    slot_range: SlotRange,
    /// Epoch global del cluster
    current_epoch: Epoch,
    /// Epoch de configuración del nodo
    config_epoch: Epoch,
    /// Flags de estado del nodo
    node_flags: NodeFlags,
    /// Estado actual del nodo
    state: NodeState,
    /// Rol del nodo (para compatibilidad con protocolo gossip)
    role: NodeRole,
    /// ID del nodo master (si este nodo es slave)
    master_id: Option<NodeId>,
    /// Timestamp del último ping enviado
    ping_send: Option<TimeStamp>,
    /// Timestamp del último pong recibido
    pong_received: Option<TimeStamp>,
    /// Timestamp de detección de falla
    fail_time: Option<TimeStamp>,
}

impl NodeData {
    /// Crea un nuevo NodeData desde la configuración del nodo.
    ///
    /// # Argumentos
    ///
    /// * `configs` - Configuración del nodo
    /// * `node_id` - Identificador único del nodo
    ///
    /// # Retorna
    ///
    /// * `Ok(NodeData)` - Datos del nodo creados exitosamente
    /// * `Err(NodeDataError)` - Error en la configuración
    ///
    /// # Comportamiento
    ///
    /// - Inicializa el nodo con estado Active
    /// - Establece la flag ME para identificar este nodo
    /// - Asigna los slots configurados inicialmente
    /// - Inicializa epochs en 0
    pub fn new(configs: NodeConfigs, node_id: NodeId) -> Result<Self, NodeDataError> {
        let addr = configs.get_addr();
        let port = configs.get_node_port();
        let slot_range = configs.get_hash_slots();

        // Validar que el slot range sea válido
        if slot_range.1 > 16383 {
            return Err(NodeDataError::InvalidSlots(format!(
                "Slot range inválido: {}-{} (máximo: 16383)",
                slot_range.0, slot_range.1
            )));
        }

        if slot_range.0 > slot_range.1 {
            return Err(NodeDataError::InvalidSlots(format!(
                "Slot range inválido: start ({}) > end ({})",
                slot_range.0, slot_range.1
            )));
        }

        let mut node_flags = NodeFlags::new();
        node_flags.set(ME).map_err(|e| {
            NodeDataError::FlagsError(format!("Error al establecer flag ME: {}", e))
        })?;

        Ok(NodeData {
            node_id,
            port,
            addr,
            slot_range,
            current_epoch: 0,
            config_epoch: 0,
            node_flags,
            state: NodeState::Active,
            role: NodeRole::Master, // Por defecto master, puede cambiar
            master_id: None,
            ping_send: None,
            pong_received: None,
            fail_time: None,
        })
    }

    /// Configura el nodo como slave de un master específico.
    ///
    /// # Argumentos
    ///
    /// * `master_id` - ID del nodo master al cual replicar
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Configuración exitosa
    /// * `Err(NodeDataError)` - Error al configurar como slave
    ///
    /// # Comportamiento
    ///
    /// - Establece la flag SLAVE y desactiva MASTER
    /// - Asigna el master_id proporcionado
    /// - Cambia el rol a Slave
    pub fn set_as_slave(&mut self, master_id: NodeId) -> Result<(), NodeDataError> {
        // Validar que el master_id no sea el mismo que este nodo
        if master_id == self.node_id {
            return Err(NodeDataError::InvalidConfiguration(
                "Un nodo no puede ser slave de sí mismo".to_string(),
            ));
        }

        self.node_flags.set(SLAVE).map_err(|e| {
            NodeDataError::FlagsError(format!("Error al establecer flag SLAVE: {}", e))
        })?;

        self.node_flags.unset(MASTER).map_err(|e| {
            NodeDataError::FlagsError(format!("Error al desactivar flag MASTER: {}", e))
        })?;

        self.master_id = Some(master_id);
        self.role = NodeRole::Slave;
        Ok(())
    }

    /// Configura el nodo como master.
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Configuración exitosa
    /// * `Err(NodeDataError)` - Error al configurar como master
    ///
    /// # Comportamiento
    ///
    /// - Establece la flag MASTER y desactiva SLAVE
    /// - Elimina cualquier master_id asignado
    /// - Cambia el rol a Master
    pub fn set_as_master(&mut self) -> Result<(), NodeDataError> {
        // Primero desactivar SLAVE si está activo
        self.node_flags.unset(SLAVE).map_err(|e| {
            NodeDataError::FlagsError(format!("Error al desactivar flag SLAVE: {}", e))
        })?;

        // Luego activar MASTER
        self.node_flags.set(MASTER).map_err(|e| {
            NodeDataError::FlagsError(format!("Error al establecer flag MASTER: {}", e))
        })?;

        self.master_id = None;
        self.role = NodeRole::Master;
        Ok(())
    }

    /// Obtiene el rol actual del nodo como u8 (para compatibilidad).
    ///
    /// # Retorna
    ///
    /// - `0` si es master
    /// - `1` si es slave
    pub fn get_role(&self) -> u8 {
        self.role.as_u8()
    }

    /// Obtiene el rol actual del nodo como enum.
    ///
    /// # Retorna
    ///
    /// Rol actual del nodo.
    pub fn get_role_enum(&self) -> NodeRole {
        self.role
    }

    /// Verifica si el nodo es un master.
    ///
    /// # Retorna
    ///
    /// `true` si el nodo es master, `false` en caso contrario.
    pub fn is_master(&self) -> bool {
        self.node_flags.is_master()
    }

    /// Verifica si el nodo es un slave.
    ///
    /// # Retorna
    ///
    /// `true` si el nodo es slave, `false` en caso contrario.
    pub fn is_slave(&self) -> bool {
        self.node_flags.is_slave()
    }

    /// Obtiene el estado actual del nodo como u8 (para compatibilidad).
    ///
    /// # Retorna
    ///
    /// Estado del nodo como valor numérico.
    pub fn get_state(&self) -> u8 {
        self.state.as_u8()
    }

    /// Obtiene el estado actual del nodo como enum.
    ///
    /// # Retorna
    ///
    /// Estado actual del nodo.
    pub fn get_state_enum(&self) -> NodeState {
        self.state
    }

    /// Establece el estado del nodo.
    ///
    /// # Argumentos
    ///
    /// * `state` - Nuevo estado del nodo
    pub fn set_state(&mut self, state: NodeState) {
        self.state = state;
    }

    /// Obtiene el identificador del nodo.
    ///
    /// # Retorna
    ///
    /// Copia del identificador del nodo.
    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    /// Obtiene el rango de slots asignados al nodo.
    ///
    /// # Retorna
    ///
    /// Copia del rango de slots asignados.
    pub fn get_slots(&self) -> SlotRange {
        self.slot_range
    }

    /// Obtiene el número de slots asignados al nodo.
    ///
    /// # Retorna
    ///
    /// Número de slots en el rango asignado.
    pub fn get_slots_len(&self) -> u16 {
        if self.slot_range.1 >= self.slot_range.0 {
            self.slot_range.1 - self.slot_range.0 + 1
        } else {
            0
        }
    }

    /// Establece el rango de slots asignados al nodo.
    ///
    /// # Argumentos
    ///
    /// * `range` - Nuevo rango de slots
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Slots asignados exitosamente
    /// * `Err(NodeDataError)` - Error en el rango de slots
    pub fn set_slots(&mut self, range: SlotRange) -> Result<(), NodeDataError> {
        // Validar que el rango sea válido
        if range.1 > 16383 {
            return Err(NodeDataError::InvalidSlots(format!(
                "Slot range inválido: {}-{} (máximo: 16383)",
                range.0, range.1
            )));
        }

        if range.0 > range.1 {
            return Err(NodeDataError::InvalidSlots(format!(
                "Slot range inválido: start ({}) > end ({})",
                range.0, range.1
            )));
        }

        self.slot_range = range;
        Ok(())
    }

    /// Reinicia el epoch actual a 0 (usado cuando se crea un nuevo nodo).
    pub fn reset_epoch(&mut self) {
        self.current_epoch = 0;
    }

    /// Obtiene el epoch de configuración actual.
    ///
    /// # Retorna
    ///
    /// Epoch de configuración del nodo.
    pub fn get_cepoch(&self) -> Epoch {
        self.config_epoch
    }

    /// Incrementa el epoch de configuración en 1.
    pub fn add_cepoch(&mut self) {
        self.config_epoch = self.config_epoch.saturating_add(1);
    }

    /// Establece el epoch de configuración.
    ///
    /// # Argumentos
    ///
    /// * `epoch` - Nuevo valor del epoch de configuración
    pub fn set_cepoch(&mut self, epoch: Epoch) {
        self.config_epoch = epoch;
    }

    /// Obtiene el epoch actual del cluster.
    ///
    /// # Retorna
    ///
    /// Epoch actual del cluster.
    pub fn get_current_epoch(&self) -> Epoch {
        self.current_epoch
    }

    /// Establece el epoch actual del cluster.
    ///
    /// # Argumentos
    ///
    /// * `epoch` - Nuevo valor del epoch del cluster
    pub fn set_current_epoch(&mut self, epoch: Epoch) {
        self.current_epoch = epoch;
    }

    /// Obtiene la dirección de red del nodo.
    ///
    /// # Retorna
    ///
    /// Dirección de red del nodo.
    pub fn get_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Obtiene el puerto del nodo como string (para compatibilidad).
    ///
    /// # Retorna
    ///
    /// Puerto del nodo como string.
    pub fn get_port(&self) -> String {
        self.port.to_string()
    }

    /// Obtiene el puerto del nodo como u16.
    ///
    /// # Retorna
    ///
    /// Puerto del nodo.
    pub fn get_port_u16(&self) -> u16 {
        self.port
    }

    /// Obtiene el ID del master (si este nodo es slave).
    ///
    /// # Retorna
    ///
    /// - `Some(NodeId)` si es slave
    /// - `None` si es master
    pub fn get_master_id(&self) -> Option<NodeId> {
        self.master_id.clone()
    }

    /// Obtiene una referencia a las flags del nodo.
    ///
    /// # Retorna
    ///
    /// Referencia a las flags del nodo.
    pub fn get_flags(&self) -> &NodeFlags {
        &self.node_flags
    }

    /// Obtiene una referencia mutable a las flags del nodo.
    ///
    /// # Retorna
    ///
    /// Referencia mutable a las flags del nodo.
    pub fn get_flags_mut(&mut self) -> &mut NodeFlags {
        &mut self.node_flags
    }

    /// Crea una entrada de gossip para este nodo.
    ///
    /// # Retorna
    ///
    /// Entrada de gossip con la información actual del nodo.
    pub fn get_own_gossip_entry(&self) -> GossipEntry {
        GossipEntry::new_unchecked(
            self.node_id.clone(),
            self.addr.ip().to_string(),
            self.port,
            self.slot_range,
            self.config_epoch,
            self.state.as_u8(),
            self.role.as_u8(),
        )
    }

    /// Verifica si este nodo posee un slot específico.
    ///
    /// # Argumentos
    ///
    /// * `slot` - Número de slot a verificar
    ///
    /// # Retorna
    ///
    /// `true` si el nodo posee el slot, `false` en caso contrario.
    pub fn owns_slot(&self, slot: u16) -> bool {
        slot >= self.slot_range.0 && slot <= self.slot_range.1
    }

    /// Verifica si este nodo posee algún slot.
    ///
    /// # Retorna
    ///
    /// `true` si el nodo tiene slots asignados, `false` en caso contrario.
    pub fn has_slots(&self) -> bool {
        self.slot_range.0 <= self.slot_range.1
    }

    /// Obtiene el número total de slots en el cluster (16384).
    ///
    /// # Retorna
    ///
    /// Número total de slots disponibles.
    pub fn total_slots() -> u16 {
        16384
    }

    /// Actualiza el timestamp del último ping enviado.
    ///
    /// # Argumentos
    ///
    /// * `timestamp` - Timestamp del ping enviado
    pub fn set_ping_sent(&mut self, timestamp: TimeStamp) {
        self.ping_send = Some(timestamp);
    }

    /// Actualiza el timestamp del último pong recibido.
    ///
    /// # Argumentos
    ///
    /// * `timestamp` - Timestamp del pong recibido
    pub fn set_pong_received(&mut self, timestamp: TimeStamp) {
        self.pong_received = Some(timestamp);
    }

    /// Actualiza el timestamp de detección de falla.
    ///
    /// # Argumentos
    ///
    /// * `timestamp` - Timestamp de la falla detectada
    pub fn set_fail_time(&mut self, timestamp: TimeStamp) {
        self.fail_time = Some(timestamp);
    }

    /// Obtiene el timestamp del último ping enviado.
    ///
    /// # Retorna
    ///
    /// Timestamp del último ping enviado, si existe.
    pub fn get_ping_sent(&self) -> Option<TimeStamp> {
        self.ping_send
    }

    /// Obtiene el timestamp del último pong recibido.
    ///
    /// # Retorna
    ///
    /// Timestamp del último pong recibido, si existe.
    pub fn get_pong_received(&self) -> Option<TimeStamp> {
        self.pong_received
    }

    /// Obtiene el timestamp de detección de falla.
    ///
    /// # Retorna
    ///
    /// Timestamp de la falla detectada, si existe.
    pub fn get_fail_time(&self) -> Option<TimeStamp> {
        self.fail_time
    }

    /// Valida la consistencia interna del estado del nodo.
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Estado consistente
    /// * `Err(NodeDataError)` - Estado inconsistente
    pub fn validate(&self) -> Result<(), NodeDataError> {
        // Validar que un master no tenga master_id
        if self.is_master() && self.master_id.is_some() {
            return Err(NodeDataError::InvalidState(
                "Un nodo master no puede tener master_id definido".to_string(),
            ));
        }

        // Validar que un slave tenga master_id
        if self.is_slave() && self.master_id.is_none() {
            return Err(NodeDataError::InvalidState(
                "Un nodo slave debe tener master_id definido".to_string(),
            ));
        }

        // Validar coherencia entre flags y rol
        if self.is_master() && self.role != NodeRole::Master {
            return Err(NodeDataError::InvalidState(
                "Inconsistencia: flags indican master pero rol es slave".to_string(),
            ));
        }

        if self.is_slave() && self.role != NodeRole::Slave {
            return Err(NodeDataError::InvalidState(
                "Inconsistencia: flags indican slave pero rol es master".to_string(),
            ));
        }

        // Validar slots
        if self.slot_range.0 > self.slot_range.1 {
            return Err(NodeDataError::InvalidSlots(format!(
                "Rango de slots inválido: {}-{}",
                self.slot_range.0, self.slot_range.1
            )));
        }

        if self.slot_range.1 > 16383 {
            return Err(NodeDataError::InvalidSlots(format!(
                "Slot máximo excede límite: {} > 16383",
                self.slot_range.1
            )));
        }

        Ok(())
    }
}

impl std::fmt::Display for NodeData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "NodeData[id: {}, role: {:?}, state: {:?}, slots: {}-{}, epoch: {}/{}]",
            self.node_id,
            self.role,
            self.state,
            self.slot_range.0,
            self.slot_range.1,
            self.current_epoch,
            self.config_epoch
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::node_configs::NodeConfigs;

    /// Crea una configuración de prueba
    fn create_test_config() -> NodeConfigs {
        NodeConfigs::new(&"./test/test_utils/test.conf".to_string())
            .expect("No se pudo cargar configuración de prueba")
    }

    /// Crea un NodeData de prueba
    fn create_test_node_data(node_id: &str) -> NodeData {
        let config = create_test_config();
        NodeData::new(config, node_id.to_string()).unwrap()
    }

    #[test]
    fn test_new_node_data() {
        let config = create_test_config();
        let node_data = NodeData::new(config, "test_node".to_string()).unwrap();

        assert_eq!(node_data.get_id(), "test_node");
        assert_eq!(node_data.get_current_epoch(), 0);
        assert_eq!(node_data.get_cepoch(), 0);
        assert_eq!(node_data.get_state_enum(), NodeState::Active);
        assert_eq!(node_data.get_role_enum(), NodeRole::Master);
        assert!(node_data.get_flags().is_myself());
        assert!(node_data.validate().is_ok());
    }

    #[test]
    fn test_set_as_master() {
        let mut node_data = create_test_node_data("test_master");

        // Primero configurar como slave
        node_data.set_as_slave("master_node".to_string()).unwrap();
        assert!(node_data.is_slave());
        assert_eq!(node_data.get_master_id(), Some("master_node".to_string()));

        // Luego cambiar a master
        node_data.set_as_master().unwrap();
        assert!(node_data.is_master());
        assert!(!node_data.is_slave());
        assert_eq!(node_data.get_master_id(), None);
        assert_eq!(node_data.get_role_enum(), NodeRole::Master);
        assert!(node_data.validate().is_ok());
    }

    #[test]
    fn test_set_as_slave() {
        let mut node_data = create_test_node_data("test_slave");

        node_data.set_as_slave("master_123".to_string()).unwrap();
        assert!(node_data.is_slave());
        assert!(!node_data.is_master());
        assert_eq!(node_data.get_master_id(), Some("master_123".to_string()));
        assert_eq!(node_data.get_role_enum(), NodeRole::Slave);
        assert!(node_data.validate().is_ok());
    }

    #[test]
    fn test_set_as_slave_self_reference() {
        let mut node_data = create_test_node_data("self_node");

        let result = node_data.set_as_slave("self_node".to_string());
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeDataError::InvalidConfiguration(_) => (),
            _ => panic!("Se esperaba error InvalidConfiguration"),
        }
    }

    #[test]
    fn test_slots_management() {
        let mut node_data = create_test_node_data("slot_test");

        // Establecer slots válidos
        node_data.set_slots((1000, 2000)).unwrap();
        assert_eq!(node_data.get_slots(), (1000, 2000));
        assert_eq!(node_data.get_slots_len(), 1001); // 2000 - 1000 + 1

        // Verificar ownership de slots
        assert!(node_data.owns_slot(1000));
        assert!(node_data.owns_slot(1500));
        assert!(node_data.owns_slot(2000));
        assert!(!node_data.owns_slot(999));
        assert!(!node_data.owns_slot(2001));

        assert!(node_data.has_slots());
    }

    #[test]
    fn test_invalid_slots() {
        let mut node_data = create_test_node_data("invalid_slots");

        // Slot range inválido (start > end)
        let result = node_data.set_slots((2000, 1000));
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeDataError::InvalidSlots(_) => (),
            _ => panic!("Se esperaba error InvalidSlots"),
        }

        // Slot máximo excedido
        let result = node_data.set_slots((0, 20000));
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeDataError::InvalidSlots(_) => (),
            _ => panic!("Se esperaba error InvalidSlots"),
        }
    }

    #[test]
    fn test_epoch_management() {
        let mut node_data = create_test_node_data("epoch_test");

        // Test config epoch
        assert_eq!(node_data.get_cepoch(), 0);
        node_data.add_cepoch();
        assert_eq!(node_data.get_cepoch(), 1);
        node_data.add_cepoch();
        assert_eq!(node_data.get_cepoch(), 2);

        node_data.set_cepoch(100);
        assert_eq!(node_data.get_cepoch(), 100);

        // Test current epoch
        assert_eq!(node_data.get_current_epoch(), 0);
        node_data.set_current_epoch(50);
        assert_eq!(node_data.get_current_epoch(), 50);

        node_data.reset_epoch();
        assert_eq!(node_data.get_current_epoch(), 0);
    }

    #[test]
    fn test_state_management() {
        let mut node_data = create_test_node_data("state_test");

        assert_eq!(node_data.get_state_enum(), NodeState::Active);
        assert_eq!(node_data.get_state(), 0);

        node_data.set_state(NodeState::Inactive);
        assert_eq!(node_data.get_state_enum(), NodeState::Inactive);
        assert_eq!(node_data.get_state(), 1);

        node_data.set_state(NodeState::Joining);
        assert_eq!(node_data.get_state_enum(), NodeState::Joining);
        assert_eq!(node_data.get_state(), 2);
    }

    #[test]
    fn test_ping_pong_timestamps() {
        let mut node_data = create_test_node_data("ping_test");

        assert_eq!(node_data.get_ping_sent(), None);
        assert_eq!(node_data.get_pong_received(), None);
        assert_eq!(node_data.get_fail_time(), None);

        node_data.set_ping_sent(12345);
        node_data.set_pong_received(12350);
        node_data.set_fail_time(12400);

        assert_eq!(node_data.get_ping_sent(), Some(12345));
        assert_eq!(node_data.get_pong_received(), Some(12350));
        assert_eq!(node_data.get_fail_time(), Some(12400));
    }

    #[test]
    fn test_gossip_entry() {
        let node_data = create_test_node_data("gossip_test");
        let gossip_entry = node_data.get_own_gossip_entry();

        assert_eq!(gossip_entry.get_id(), "gossip_test");
        assert_eq!(gossip_entry.get_cepoch(), 0);
    }

    #[test]
    fn test_node_state_conversions() {
        assert_eq!(NodeState::from_u8(0).unwrap(), NodeState::Active);
        assert_eq!(NodeState::from_u8(1).unwrap(), NodeState::Inactive);
        assert_eq!(NodeState::from_u8(2).unwrap(), NodeState::Joining);
        assert_eq!(NodeState::from_u8(3).unwrap(), NodeState::Leaving);

        assert!(NodeState::from_u8(99).is_err());

        assert_eq!(NodeState::Active.as_u8(), 0);
        assert_eq!(NodeState::Inactive.as_u8(), 1);
        assert_eq!(NodeState::Joining.as_u8(), 2);
        assert_eq!(NodeState::Leaving.as_u8(), 3);
    }

    #[test]
    fn test_node_role_conversions() {
        assert_eq!(NodeRole::from_u8(0).unwrap(), NodeRole::Master);
        assert_eq!(NodeRole::from_u8(1).unwrap(), NodeRole::Slave);

        assert!(NodeRole::from_u8(99).is_err());

        assert_eq!(NodeRole::Master.as_u8(), 0);
        assert_eq!(NodeRole::Slave.as_u8(), 1);
    }

    #[test]
    fn test_validation_master_with_master_id() {
        let mut node_data = create_test_node_data("invalid_master");

        // Forzar estado inconsistente (master con master_id)
        node_data.set_as_master().unwrap();
        node_data.master_id = Some("some_master".to_string());

        let result = node_data.validate();
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeDataError::InvalidState(_) => (),
            _ => panic!("Se esperaba error InvalidState"),
        }
    }

    #[test]
    fn test_validation_slave_without_master_id() {
        let mut node_data = create_test_node_data("invalid_slave");

        // Configurar como slave pero quitar master_id
        node_data.set_as_slave("master".to_string()).unwrap();
        node_data.master_id = None;

        let result = node_data.validate();
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeDataError::InvalidState(_) => (),
            _ => panic!("Se esperaba error InvalidState"),
        }
    }

    #[test]
    fn test_validation_inconsistent_role_flags() {
        let mut node_data = create_test_node_data("inconsistent");

        // Establecer flags como master pero rol como slave
        node_data.set_as_master().unwrap();
        node_data.role = NodeRole::Slave;

        let result = node_data.validate();
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeDataError::InvalidState(_) => (),
            _ => panic!("Se esperaba error InvalidState"),
        }
    }

    #[test]
    fn test_display_trait() {
        let node_data = create_test_node_data("display_test");
        let display_str = format!("{}", node_data);

        assert!(display_str.contains("display_test"));
        assert!(display_str.contains("Master"));
        assert!(display_str.contains("Active"));
    }

    #[test]
    fn test_error_display() {
        let config_error = NodeDataError::InvalidConfiguration("test".to_string());
        let state_error = NodeDataError::InvalidState("test".to_string());
        let slots_error = NodeDataError::InvalidSlots("test".to_string());
        let epoch_error = NodeDataError::InvalidEpoch("test".to_string());
        let flags_error = NodeDataError::FlagsError("test".to_string());

        assert!(config_error.to_string().contains("Configuración inválida"));
        assert!(state_error.to_string().contains("Estado inválido"));
        assert!(slots_error.to_string().contains("Slots inválidos"));
        assert!(epoch_error.to_string().contains("Epoch inválido"));
        assert!(flags_error.to_string().contains("Error de flags"));
    }

    #[test]
    fn test_error_traits() {
        let error = NodeDataError::InvalidConfiguration("test".to_string());

        // Verificar que implementa Debug
        let debug_str = format!("{:?}", error);
        assert!(debug_str.contains("InvalidConfiguration"));

        // Verificar que implementa Display
        let display_str = error.to_string();
        assert!(display_str.contains("Configuración inválida"));

        // Verificar que implementa Error trait
        let _: &dyn std::error::Error = &error;
    }

    #[test]
    fn test_clone_and_equality() {
        let original = create_test_node_data("clone_test");
        let cloned = original.clone();

        assert_eq!(original, cloned);
        assert_eq!(original.get_id(), cloned.get_id());
        assert_eq!(original.get_slots(), cloned.get_slots());
        assert_eq!(original.get_cepoch(), cloned.get_cepoch());
    }

    #[test]
    fn test_total_slots() {
        assert_eq!(NodeData::total_slots(), 16384);
    }

    #[test]
    fn test_empty_slots() {
        let mut node_data = create_test_node_data("empty_slots");

        // Configurar sin slots
        node_data.set_slots((100, 99)).unwrap_err(); // Debe fallar

        // Configurar rango válido pero verificar has_slots
        node_data.set_slots((100, 100)).unwrap();
        assert!(node_data.has_slots());
        assert_eq!(node_data.get_slots_len(), 1);
    }

    #[test]
    fn test_accessors() {
        let node_data = create_test_node_data("accessor_test");

        // Test port accessors
        assert_eq!(node_data.get_port(), node_data.get_port_u16().to_string());

        // Test flags accessors
        let flags = node_data.get_flags();
        assert!(flags.is_myself());

        // Test addr accessor - el puerto de addr es el puerto base,
        // mientras que get_port_u16() es el puerto internodal (puerto base + 10000)
        let addr = node_data.get_addr();
        let base_port = addr.port();
        let node_port = node_data.get_port_u16();
        assert_eq!(node_port, base_port + 10000);
    }
}
