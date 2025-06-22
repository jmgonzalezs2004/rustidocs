//! Módulo de tipos y estructuras fundamentales para la comunicación internodal del cluster.
//!
//! Este módulo define las estructuras de datos principales utilizadas en el protocolo
//! de comunicación entre nodos del cluster Redis. Incluye mensajes de gossip, entradas
//! de gossip, nodos conocidos y utilidades de serialización binaria.
//!
//! # Protocolo de Comunicación
//!
//! El cluster utiliza un protocolo binario propio (no RESP) para la comunicación
//! internodal, optimizado para el intercambio eficiente de información de estado
//! y metadatos del cluster.
//!
//! # Tipos de Mensaje
//!
//! - `GOSSIP_TYPE` (0) - Mensajes de protocolo gossip para diseminación de estado
//! - `JOIN_TYPE` (1) - Mensajes de solicitud de unión al cluster  
//! - `REHASH_TYPE` (2) - Mensajes de redistribución de slots de hash
//! - `PUBSUB_TYPE` (3) - Mensajes de comunicación de pub/sub entre nodos
//! - `CLUSTER_INFO_TYPE` (4) - Mensajes de información del cluster

use crate::cluster::state::flags::NodeFlags;
use std::collections::HashMap;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};

/// Identificador único de nodo en el cluster.
pub type NodeId = String;

/// Rango de slots de hash asignados a un nodo (inicio, fin) inclusivo.
pub type SlotRange = (u16, u16);

/// Timestamp Unix en milisegundos.
pub type TimeStamp = i64;

/// Número de época de configuración del cluster.
pub type Epoch = u64;

/// Tipo de mensaje para protocolo gossip.
pub const GOSSIP_TYPE: u8 = 0;

/// Tipo de mensaje para solicitudes de unión al cluster.
pub const JOIN_TYPE: u8 = 1;

/// Tipo de mensaje para redistribución de slots de hash.
pub const REHASH_TYPE: u8 = 2;

/// Tipo de mensaje para comunicación de pub/sub entre nodos.
pub const PUBSUB_TYPE: u8 = 3;

/// Tipo de mensaje para información del cluster.
pub const CLUSTER_INFO_TYPE: u8 = 4;

/// Errores específicos del procesamiento de tipos del cluster.
#[derive(Debug, PartialEq)]
pub enum ClusterTypesError {
    /// Error de serialización/deserialización
    SerializationError(String),
    /// Datos insuficientes para deserialización
    InsufficientData(String),
    /// Formato de datos inválido
    InvalidFormat(String),
    /// Dirección de red inválida
    InvalidAddress(String),
    /// Rango de slots inválido
    InvalidSlotRange(String),
    /// Identificador de nodo inválido
    InvalidNodeId(String),
}

impl std::fmt::Display for ClusterTypesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClusterTypesError::SerializationError(msg) => {
                write!(f, "Error de serialización: {}", msg)
            }
            ClusterTypesError::InsufficientData(msg) => write!(f, "Datos insuficientes: {}", msg),
            ClusterTypesError::InvalidFormat(msg) => write!(f, "Formato inválido: {}", msg),
            ClusterTypesError::InvalidAddress(msg) => write!(f, "Dirección inválida: {}", msg),
            ClusterTypesError::InvalidSlotRange(msg) => {
                write!(f, "Rango de slots inválido: {}", msg)
            }
            ClusterTypesError::InvalidNodeId(msg) => write!(f, "ID de nodo inválido: {}", msg),
        }
    }
}

impl std::error::Error for ClusterTypesError {}

/// Mensaje de comunicación internodal con header y datos.
///
/// Esta estructura implementa el protocolo binario utilizado para la comunicación
/// entre nodos del cluster. Incluye información de routing y el payload de datos.
///
/// # Formato Binario
///
/// ```text
/// [puerto_origen: 2 bytes][tipo_mensaje: 1 byte][longitud_datos: 2 bytes][datos: N bytes]
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct NodeMessage {
    /// Puerto de origen del nodo que envía el mensaje
    pub src_port: u16,
    /// Tipo de mensaje (GOSSIP_TYPE, JOIN_TYPE, REHASH_TYPE)
    pub request_type: u8,
    /// Longitud de los datos en bytes
    pub long_data: u16,
    /// Datos del mensaje (payload)
    pub data: Vec<u8>,
}

impl NodeMessage {
    /// Crea un nuevo mensaje de nodo.
    ///
    /// # Argumentos
    ///
    /// * `src_port` - Puerto de origen del nodo emisor
    /// * `request_type` - Tipo de mensaje (debe ser un tipo válido)
    /// * `long_data` - Longitud de los datos
    /// * `data` - Datos del mensaje
    ///
    /// # Retorna
    ///
    /// * `Ok(NodeMessage)` - Mensaje creado exitosamente
    /// * `Err(ClusterTypesError)` - Error de validación
    pub fn new(
        src_port: u16,
        request_type: u8,
        long_data: u16,
        data: Vec<u8>,
    ) -> Result<Self, ClusterTypesError> {
        // Validar tipo de mensaje
        if !Self::is_valid_message_type(request_type) {
            return Err(ClusterTypesError::InvalidFormat(format!(
                "Tipo de mensaje inválido: {}. Debe ser {}, {} o {}",
                request_type, GOSSIP_TYPE, JOIN_TYPE, REHASH_TYPE
            )));
        }

        // Validar consistencia de longitud
        if long_data as usize != data.len() {
            return Err(ClusterTypesError::InvalidFormat(format!(
                "Longitud inconsistente: especificada {}, actual {}",
                long_data,
                data.len()
            )));
        }

        Ok(NodeMessage {
            src_port,
            request_type,
            long_data,
            data,
        })
    }

    /// Crea un mensaje sin validaciones (para compatibilidad).
    ///
    /// # Argumentos
    ///
    /// * `src_port` - Puerto de origen
    /// * `request_type` - Tipo de mensaje
    /// * `long_data` - Longitud de datos
    /// * `data` - Datos del mensaje
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `NodeMessage` sin validar.
    pub fn new_unchecked(src_port: u16, request_type: u8, long_data: u16, data: Vec<u8>) -> Self {
        NodeMessage {
            src_port,
            request_type,
            long_data,
            data,
        }
    }

    /// Verifica si un tipo de mensaje es válido.
    ///
    /// # Argumentos
    ///
    /// * `msg_type` - Tipo de mensaje a verificar
    ///
    /// # Retorna
    ///
    /// `true` si el tipo es válido, `false` en caso contrario.
    pub fn is_valid_message_type(msg_type: u8) -> bool {
        matches!(
            msg_type,
            GOSSIP_TYPE | JOIN_TYPE | REHASH_TYPE | PUBSUB_TYPE
        )
    }

    /// Serializa el mensaje a formato binario.
    ///
    /// # Retorna
    ///
    /// Vector de bytes que representa el mensaje serializado.
    ///
    /// # Formato
    ///
    /// `[src_port: 2 bytes][request_type: 1 byte][long_data: 2 bytes][data: N bytes]`
    pub fn serialize(&self) -> Vec<u8> {
        let mut result = Vec::with_capacity(5 + self.data.len());
        result.extend_from_slice(&self.src_port.to_be_bytes());
        result.push(self.request_type);
        result.extend_from_slice(&self.long_data.to_be_bytes());
        result.extend_from_slice(&self.data);
        result
    }

    /// Deserializa un mensaje desde formato binario.
    ///
    /// # Argumentos
    ///
    /// * `data` - Datos binarios a deserializar
    ///
    /// # Retorna
    ///
    /// * `Ok(NodeMessage)` - Mensaje deserializado exitosamente
    /// * `Err(ClusterTypesError)` - Error de deserialización
    pub fn from_bytes(data: &[u8]) -> Result<Self, ClusterTypesError> {
        if data.len() < 5 {
            return Err(ClusterTypesError::InsufficientData(
                "Se requieren al menos 5 bytes para el header".to_string(),
            ));
        }

        let src_port = u16::from_be_bytes([data[0], data[1]]);
        let request_type = data[2];
        let long_data = u16::from_be_bytes([data[3], data[4]]);

        let expected_total_len = 5 + long_data as usize;
        if data.len() != expected_total_len {
            return Err(ClusterTypesError::InsufficientData(format!(
                "Longitud de datos incorrecta: esperada {}, encontrada {}",
                expected_total_len,
                data.len()
            )));
        }

        let message_data = data[5..].to_vec();

        Self::new(src_port, request_type, long_data, message_data)
    }

    /// Obtiene el tamaño total del mensaje serializado.
    ///
    /// # Retorna
    ///
    /// Tamaño en bytes del mensaje completo.
    pub fn total_size(&self) -> usize {
        5 + self.data.len() // Header (5 bytes) + datos
    }

    /// Verifica si el mensaje está vacío (sin datos).
    ///
    /// # Retorna
    ///
    /// `true` si el mensaje no tiene datos, `false` en caso contrario.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

/// Mensaje de protocolo gossip para diseminación de estado del cluster.
///
/// Esta estructura contiene información sobre el estado de un nodo y una lista
/// de entradas gossip sobre otros nodos conocidos en el cluster.
#[derive(Debug, Clone, PartialEq)]
pub struct GossipMessage {
    /// ID del nodo que envía el mensaje
    sender_id: NodeId,
    /// Dirección IP del nodo emisor
    sender_ip: String,
    /// Puerto del nodo emisor
    sender_port: u16,
    /// Rango de slots asignados al nodo emisor
    sender_slots: SlotRange,
    /// Época de configuración del nodo emisor
    cepoch: Epoch,
    /// Flags de estado [master/slave, suspect/alive/failed]
    flags: [u8; 2],
    /// Lista de entradas gossip sobre otros nodos
    entries: Vec<GossipEntry>,
}

impl GossipMessage {
    /// Crea un nuevo mensaje de gossip.
    ///
    /// # Argumentos
    ///
    /// * `sender_id` - ID del nodo emisor
    /// * `sender_ip` - IP del nodo emisor
    /// * `sender_port` - Puerto del nodo emisor
    /// * `sender_slots` - Slots asignados al nodo emisor
    /// * `cepoch` - Época de configuración
    /// * `flags` - Flags de estado del nodo
    /// * `entries` - Lista de entradas gossip
    ///
    /// # Retorna
    ///
    /// * `Ok(GossipMessage)` - Mensaje creado exitosamente
    /// * `Err(ClusterTypesError)` - Error de validación
    pub fn new(
        sender_id: NodeId,
        sender_ip: String,
        sender_port: u16,
        sender_slots: SlotRange,
        cepoch: Epoch,
        flags: [u8; 2],
        entries: Vec<GossipEntry>,
    ) -> Result<Self, ClusterTypesError> {
        // Validar ID del nodo
        if sender_id.trim().is_empty() {
            return Err(ClusterTypesError::InvalidNodeId(
                "ID del nodo no puede estar vacío".to_string(),
            ));
        }

        // Validar IP
        if sender_ip.trim().is_empty() {
            return Err(ClusterTypesError::InvalidAddress(
                "Dirección IP no puede estar vacía".to_string(),
            ));
        }

        // Validar rango de slots
        if !Self::is_valid_slot_range(sender_slots) {
            return Err(ClusterTypesError::InvalidSlotRange(format!(
                "Rango de slots inválido: ({}, {})",
                sender_slots.0, sender_slots.1
            )));
        }

        Ok(GossipMessage {
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            cepoch,
            flags,
            entries,
        })
    }

    /// Crea un mensaje sin validaciones (para compatibilidad).
    pub fn new_unchecked(
        sender_id: NodeId,
        sender_ip: String,
        sender_port: u16,
        sender_slots: SlotRange,
        cepoch: Epoch,
        flags: [u8; 2],
        entries: Vec<GossipEntry>,
    ) -> Self {
        GossipMessage {
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            cepoch,
            flags,
            entries,
        }
    }

    /// Verifica si un rango de slots es válido.
    fn is_valid_slot_range(range: SlotRange) -> bool {
        range.0 <= range.1 && range.1 < 16384
    }

    /// Obtiene las entradas gossip del mensaje.
    ///
    /// # Retorna
    ///
    /// Vector clonado de las entradas gossip.
    pub fn get_entries(&self) -> Vec<GossipEntry> {
        self.entries.clone()
    }

    /// Obtiene el ID del nodo emisor.
    ///
    /// # Retorna
    ///
    /// Copia del ID del nodo emisor.
    pub fn get_sender_id(&self) -> String {
        self.sender_id.clone()
    }

    /// Obtiene la IP del nodo emisor.
    ///
    /// # Retorna
    ///
    /// Copia de la IP del nodo emisor.
    pub fn get_sender_ip(&self) -> String {
        self.sender_ip.clone()
    }

    /// Obtiene el puerto del nodo emisor.
    ///
    /// # Retorna
    ///
    /// Puerto del nodo emisor.
    pub fn get_sender_port(&self) -> u16 {
        self.sender_port
    }

    /// Obtiene los slots del nodo emisor.
    ///
    /// # Retorna
    ///
    /// Rango de slots del nodo emisor.
    pub fn get_sender_slots(&self) -> SlotRange {
        self.sender_slots
    }

    /// Obtiene la época de configuración del nodo emisor.
    ///
    /// # Retorna
    ///
    /// Época de configuración del nodo emisor.
    pub fn get_cepoch(&self) -> Epoch {
        self.cepoch
    }

    /// Obtiene los flags de estado del nodo emisor.
    ///
    /// # Retorna
    ///
    /// Array de flags de estado.
    pub fn get_flags(&self) -> [u8; 2] {
        self.flags
    }

    /// Obtiene el número de entradas gossip.
    ///
    /// # Retorna
    ///
    /// Número de entradas en el mensaje.
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    /// Agrega una entrada gossip al mensaje.
    ///
    /// # Argumentos
    ///
    /// * `entry` - Entrada gossip a agregar
    pub fn add_entry(&mut self, entry: GossipEntry) {
        self.entries.push(entry);
    }

    /// Serializa el mensaje a formato binario.
    ///
    /// # Retorna
    ///
    /// Vector de bytes que representa el mensaje serializado.
    pub fn serialize(&self) -> Vec<u8> {
        let mut result = Vec::new();

        // Serializar sender_id
        let sender_id_bytes = self.sender_id.as_bytes();
        let sender_id_len = sender_id_bytes.len() as u16;
        result.extend_from_slice(&sender_id_len.to_be_bytes());
        result.extend_from_slice(sender_id_bytes);

        // Serializar sender_ip
        let sender_ip_bytes = self.sender_ip.as_bytes();
        let sender_ip_len = sender_ip_bytes.len() as u16;
        result.extend_from_slice(&sender_ip_len.to_be_bytes());
        result.extend_from_slice(sender_ip_bytes);

        // Serializar campos fijos
        result.extend_from_slice(&self.sender_port.to_be_bytes());
        result.extend_from_slice(&self.sender_slots.0.to_be_bytes());
        result.extend_from_slice(&self.sender_slots.1.to_be_bytes());
        result.extend_from_slice(&self.cepoch.to_be_bytes());
        result.extend_from_slice(&self.flags);

        // Serializar entradas
        let entries_len = self.entries.len() as u16;
        result.extend_from_slice(&entries_len.to_be_bytes());
        for entry in &self.entries {
            result.extend(entry.serialize());
        }

        result
    }

    /// Deserializa un mensaje desde formato binario.
    ///
    /// # Argumentos
    ///
    /// * `data` - Datos binarios a deserializar
    ///
    /// # Retorna
    ///
    /// * `Ok(GossipMessage)` - Mensaje deserializado exitosamente
    /// * `Err(ClusterTypesError)` - Error de deserialización
    pub fn from_bytes(data: &[u8]) -> Result<Self, ClusterTypesError> {
        use std::io::Cursor;

        let mut cursor = Cursor::new(data);

        // Leer sender_id
        let mut len_id_buf = [0u8; 2];
        cursor.read_exact(&mut len_id_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo longitud sender_id: {}", e))
        })?;
        let sender_id_len = u16::from_be_bytes(len_id_buf) as usize;
        let mut sender_id_bytes = vec![0u8; sender_id_len];
        cursor.read_exact(&mut sender_id_bytes).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo sender_id: {}", e))
        })?;
        let sender_id = String::from_utf8(sender_id_bytes).map_err(|e| {
            ClusterTypesError::InvalidFormat(format!("sender_id no es UTF-8 válido: {}", e))
        })?;

        // Leer sender_ip
        let mut len_ip_buf = [0u8; 2];
        cursor.read_exact(&mut len_ip_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo longitud sender_ip: {}", e))
        })?;
        let sender_ip_len = u16::from_be_bytes(len_ip_buf) as usize;
        let mut sender_ip_bytes = vec![0u8; sender_ip_len];
        cursor.read_exact(&mut sender_ip_bytes).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo sender_ip: {}", e))
        })?;
        let sender_ip = String::from_utf8(sender_ip_bytes).map_err(|e| {
            ClusterTypesError::InvalidFormat(format!("sender_ip no es UTF-8 válido: {}", e))
        })?;

        // Leer campos fijos
        let mut port_buf = [0u8; 2];
        cursor.read_exact(&mut port_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo sender_port: {}", e))
        })?;
        let sender_port = u16::from_be_bytes(port_buf);

        let mut slot_start_buf = [0u8; 2];
        cursor.read_exact(&mut slot_start_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo slot_start: {}", e))
        })?;
        let slot_start = u16::from_be_bytes(slot_start_buf);

        let mut slot_end_buf = [0u8; 2];
        cursor.read_exact(&mut slot_end_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo slot_end: {}", e))
        })?;
        let slot_end = u16::from_be_bytes(slot_end_buf);

        let sender_slots = (slot_start, slot_end);

        let mut epoch_buf = [0u8; 8];
        cursor.read_exact(&mut epoch_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo epoch: {}", e))
        })?;
        let epoch = u64::from_be_bytes(epoch_buf);

        let mut flags_buf = [0u8; 2];
        cursor.read_exact(&mut flags_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo flags: {}", e))
        })?;
        let flags = flags_buf;

        // Leer entradas
        let mut entries_len_buf = [0u8; 2];
        cursor.read_exact(&mut entries_len_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!(
                "Error leyendo cantidad de entradas: {}",
                e
            ))
        })?;
        let entries_len = u16::from_be_bytes(entries_len_buf) as usize;

        let mut entries = Vec::with_capacity(entries_len);
        for i in 0..entries_len {
            let entry = GossipEntry::from_bytes(&mut cursor).map_err(|e| {
                ClusterTypesError::SerializationError(format!(
                    "Error deserializando entrada {}: {}",
                    i, e
                ))
            })?;
            entries.push(entry);
        }

        Self::new(
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            epoch,
            flags,
            entries,
        )
    }
}

/// Entrada de gossip que contiene información sobre un nodo específico.
///
/// Esta estructura representa la información que se intercambia sobre cada nodo
/// en los mensajes de gossip del protocolo de diseminación de estado del cluster.
#[derive(Debug, Clone, PartialEq)]
pub struct GossipEntry {
    /// ID único del nodo
    node_id: NodeId,
    /// Dirección IP del nodo
    node_ip: String,
    /// Puerto de comunicación del nodo
    node_port: u16,
    /// Época de configuración del nodo
    pub config_epoch: Epoch,
    /// Estado del nodo (alive, suspect, failed)
    pub state: u8,
    /// Rol del nodo (master, slave)
    pub role: u8,
    /// Rango de slots asignados al nodo
    pub slots: SlotRange,
}

impl GossipEntry {
    /// Crea una nueva entrada de gossip.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID único del nodo
    /// * `node_ip` - Dirección IP del nodo
    /// * `node_port` - Puerto de comunicación del nodo
    /// * `slots` - Rango de slots asignados
    /// * `config_epoch` - Época de configuración
    /// * `state` - Estado del nodo
    /// * `role` - Rol del nodo
    ///
    /// # Retorna
    ///
    /// * `Ok(GossipEntry)` - Entrada creada exitosamente
    /// * `Err(ClusterTypesError)` - Error de validación
    pub fn new(
        node_id: String,
        node_ip: String,
        node_port: u16,
        slots: SlotRange,
        config_epoch: Epoch,
        state: u8,
        role: u8,
    ) -> Result<Self, ClusterTypesError> {
        // Validar ID del nodo
        if node_id.trim().is_empty() {
            return Err(ClusterTypesError::InvalidNodeId(
                "ID del nodo no puede estar vacío".to_string(),
            ));
        }

        // Validar IP
        if node_ip.trim().is_empty() {
            return Err(ClusterTypesError::InvalidAddress(
                "Dirección IP no puede estar vacía".to_string(),
            ));
        }

        // Validar rango de slots
        if slots.0 > slots.1 || slots.1 >= 16384 {
            return Err(ClusterTypesError::InvalidSlotRange(format!(
                "Rango de slots inválido: ({}, {})",
                slots.0, slots.1
            )));
        }

        Ok(GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            state,
            role,
        })
    }

    /// Crea una entrada sin validaciones (para compatibilidad).
    pub fn new_unchecked(
        node_id: String,
        node_ip: String,
        node_port: u16,
        slots: SlotRange,
        config_epoch: Epoch,
        state: u8,
        role: u8,
    ) -> Self {
        GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            state,
            role,
        }
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn get_ip(&self) -> String {
        self.node_ip.clone()
    }

    pub fn get_port(&self) -> u16 {
        self.node_port
    }

    pub fn set_slots(&mut self, slots: SlotRange) {
        self.slots = slots;
    }

    pub fn get_slots(&self) -> SlotRange {
        self.slots
    }

    pub fn set_role(&mut self, role: u8) {
        self.role = role;
    }

    pub fn set_state(&mut self, state: u8) {
        self.state = state;
    }

    pub fn set_cepoch(&mut self, cepoch: Epoch) {
        self.config_epoch = cepoch;
    }

    pub fn get_role(&self) -> u8 {
        self.role
    }

    pub fn get_state(&self) -> u8 {
        self.state
    }

    pub fn get_cepoch(&self) -> Epoch {
        self.config_epoch
    }

    /// Serializa la entrada a formato binario.
    ///
    /// # Retorna
    ///
    /// Vector de bytes que representa la entrada serializada.
    pub fn serialize(&self) -> Vec<u8> {
        let mut result = Vec::new();

        // Serializar node_id
        let node_id_bytes = self.node_id.as_bytes();
        let node_id_len = node_id_bytes.len() as u16;
        result.extend_from_slice(&node_id_len.to_be_bytes());
        result.extend_from_slice(node_id_bytes);

        // Serializar node_ip
        let node_ip_bytes = self.node_ip.as_bytes();
        let node_ip_len = node_ip_bytes.len() as u16;
        result.extend_from_slice(&node_ip_len.to_be_bytes());
        result.extend_from_slice(node_ip_bytes);

        // Serializar campos fijos
        result.extend_from_slice(&self.node_port.to_be_bytes());
        result.extend_from_slice(&self.slots.0.to_be_bytes());
        result.extend_from_slice(&self.slots.1.to_be_bytes());
        result.extend_from_slice(&self.config_epoch.to_be_bytes());
        result.extend_from_slice(&self.state.to_be_bytes());
        result.extend_from_slice(&self.role.to_be_bytes());

        result
    }

    /// Deserializa una entrada desde formato binario.
    ///
    /// # Argumentos
    ///
    /// * `reader` - Reader desde el cual leer los datos
    ///
    /// # Retorna
    ///
    /// * `Ok(GossipEntry)` - Entrada deserializada exitosamente
    /// * `Err(ClusterTypesError)` - Error de deserialización
    pub fn from_bytes<R: Read>(reader: &mut R) -> Result<Self, ClusterTypesError> {
        let mut len_id_buf = [0u8; 2];
        reader.read_exact(&mut len_id_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo longitud node_id: {}", e))
        })?;
        let node_id_len = u16::from_be_bytes(len_id_buf);
        let mut node_id_bytes = vec![0u8; node_id_len as usize];
        reader.read_exact(&mut node_id_bytes).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo node_id: {}", e))
        })?;
        let node_id = String::from_utf8(node_id_bytes).map_err(|e| {
            ClusterTypesError::InvalidFormat(format!("node_id no es UTF-8 válido: {}", e))
        })?;

        let mut ip_buf = [0u8; 2];
        reader.read_exact(&mut ip_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo longitud node_ip: {}", e))
        })?;
        let node_ip_len = u16::from_be_bytes(ip_buf);
        let mut node_ip_bytes = vec![0u8; node_ip_len as usize];
        reader.read_exact(&mut node_ip_bytes).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo node_ip: {}", e))
        })?;
        let node_ip = String::from_utf8(node_ip_bytes).map_err(|e| {
            ClusterTypesError::InvalidFormat(format!("node_ip no es UTF-8 válido: {}", e))
        })?;
        let mut port_buf = [0u8; 2];
        reader.read_exact(&mut port_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo node_port: {}", e))
        })?;
        let node_port = u16::from_be_bytes(port_buf);

        let mut slots_start_buf = [0u8; 2];
        reader.read_exact(&mut slots_start_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo slot_start: {}", e))
        })?;
        let slot_start_range = u16::from_be_bytes(slots_start_buf);

        let mut slots_end_buf = [0u8; 2];
        reader.read_exact(&mut slots_end_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo slot_end: {}", e))
        })?;
        let slot_end_range = u16::from_be_bytes(slots_end_buf);

        let slots: SlotRange = (slot_start_range, slot_end_range);

        let mut cepoch_buf = [0u8; 8];
        reader.read_exact(&mut cepoch_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo config_epoch: {}", e))
        })?;
        let config_epoch = u64::from_be_bytes(cepoch_buf);

        let mut state_buf = [0u8; 1];
        reader.read_exact(&mut state_buf).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo state: {}", e))
        })?;
        let state = u8::from_be_bytes(state_buf);

        let mut role_bytes = [0u8; 1];
        reader.read_exact(&mut role_bytes).map_err(|e| {
            ClusterTypesError::InsufficientData(format!("Error leyendo role: {}", e))
        })?;
        let role = u8::from_be_bytes(role_bytes);

        Ok(Self::new_unchecked(
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            state,
            role,
        ))
    }
}

/// Representación de un nodo conocido en el cluster.
///
/// Esta estructura mantiene toda la información conocida sobre un nodo específico
/// del cluster, incluyendo su estado, rol, slots asignados y relaciones master-slave.
#[derive(Clone, Debug, PartialEq)]
pub struct KnownNode {
    /// ID único del nodo
    pub node_id: NodeId,
    /// Dirección IP del nodo
    pub node_ip: String,
    /// Puerto de comunicación del nodo
    pub node_port: u16,
    /// Rango de slots asignados al nodo
    pub slots: SlotRange,
    /// Rol del nodo (raw value)
    pub role: u8,
    /// Estado del nodo (raw value)
    pub state: u8,
    /// Época de configuración del nodo
    pub config_epoch: u64,
    /// Flags de estado del nodo
    pub flags: NodeFlags,
    /// ID del nodo master (si este nodo es slave)
    pub master_id: Option<NodeId>,
    /// IDs de las réplicas (si este nodo es master)
    pub replicas_ids: Vec<NodeId>,
}

impl KnownNode {
    /// Crea un nuevo nodo conocido con valores por defecto.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID único del nodo
    /// * `node_ip` - Dirección IP del nodo
    /// * `node_port` - Puerto de comunicación del nodo
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `KnownNode` con valores por defecto.
    pub fn new(node_id: String, node_ip: String, node_port: u16) -> Self {
        KnownNode {
            node_id,
            node_ip,
            node_port,
            slots: (0, 0),
            role: 0,
            state: 0,
            config_epoch: 0,
            flags: NodeFlags::new(),
            master_id: None,
            replicas_ids: Vec::new(),
        }
    }

    pub fn owns_slot(&self, slot: u16) -> bool {
        if self.slots.0 < slot && self.slots.1 > slot {
            return true;
        };
        false
    }

    pub fn update(&mut self, latest: GossipEntry) {
        if self.config_epoch > latest.get_cepoch() {
            return;
        }
        self.slots = latest.get_slots();
        self.role = latest.get_role();
        self.state = latest.get_state();
        self.config_epoch = latest.get_cepoch();
    }

    pub fn get_gossip_entry(&self) -> GossipEntry {
        GossipEntry::new_unchecked(
            self.node_id.clone(),
            self.node_ip.clone(),
            self.node_port,
            self.slots.clone(),
            self.config_epoch,
            self.state,
            self.role,
        )
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn get_slots(&self) -> SlotRange {
        self.slots.clone()
    }

    pub fn get_slots_len(&self) -> u16 {
        self.slots.1 - self.slots.0
    }

    pub fn contains(&self, slot: &u16) -> bool {
        if self.slots.0 < *slot && self.slots.1 > *slot {
            return true;
        };
        false
    }

    pub fn get_addr(&self) -> SocketAddr {
        let aux = format!("{}:{}", self.node_ip, self.node_port);
        aux.parse().unwrap()
    }

    pub fn set_hash_slots(&mut self, slots: SlotRange) {
        self.slots = slots;
    }

    pub fn flags(&self) -> &NodeFlags {
        &self.flags
    }

    pub fn flags_mut(&mut self) -> &mut NodeFlags {
        &mut self.flags
    }

    pub fn set_master(&mut self, master_id: Option<NodeId>) {
        self.master_id = master_id;
    }

    pub fn get_master(&self) -> Option<&NodeId> {
        self.master_id.as_ref()
    }

    pub fn add_replica(&mut self, replica_id: NodeId) {
        self.replicas_ids.push(replica_id);
    }

    pub fn get_replicas(&self) -> &Vec<NodeId> {
        &self.replicas_ids
    }

    pub fn replica_count(&self) -> usize {
        self.replicas_ids.len()
    }
}

/// Busca la dirección del nodo responsable de un slot específico.
///
/// Esta función examina todos los nodos conocidos para encontrar cuál
/// es responsable del slot dado y retorna su dirección de red.
///
/// # Argumentos
///
/// * `slot` - Número de slot a buscar (0-16383)
/// * `known_nodes` - Mapa compartido de nodos conocidos
///
/// # Retorna
///
/// * `Some(SocketAddr)` - Dirección del nodo responsable del slot
/// * `None` - No se encontró ningún nodo responsable del slot
///
/// # Comportamiento
///
/// La función itera sobre todos los nodos conocidos y verifica si alguno
/// contiene el slot especificado en su rango asignado.
pub fn get_node_ip_for_slot(
    slot: u16,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Option<SocketAddr> {
    let known_nodes_aux = known_nodes.read().ok()?;
    for (_node_id, neighbor) in known_nodes_aux.iter() {
        println!("Neighbour {:?}, slot {:?}", neighbor, slot);
        if neighbor.contains(&slot) {
            let addr_str = format!("{}:{}", neighbor.node_ip, neighbor.node_port);
            if let Ok(addr) = addr_str.parse() {
                return Some(addr);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Crea un NodeMessage de prueba
    fn create_test_node_message() -> NodeMessage {
        NodeMessage::new_unchecked(8080, GOSSIP_TYPE, 5, vec![1, 2, 3, 4, 5])
    }

    /// Crea un GossipEntry de prueba
    fn create_test_gossip_entry() -> GossipEntry {
        GossipEntry::new_unchecked(
            "test_node".to_string(),
            "127.0.0.1".to_string(),
            8080,
            (0, 100),
            123,
            0,
            1,
        )
    }

    /// Crea un GossipMessage de prueba
    fn create_test_gossip_message() -> GossipMessage {
        let entries = vec![create_test_gossip_entry()];
        GossipMessage::new_unchecked(
            "sender".to_string(),
            "192.168.1.1".to_string(),
            8080,
            (0, 1000),
            456,
            [1, 0],
            entries,
        )
    }

    /// Crea un KnownNode de prueba
    fn create_test_known_node() -> KnownNode {
        KnownNode::new("test_node".to_string(), "127.0.0.1".to_string(), 8080)
    }

    // Tests para ClusterTypesError
    #[test]
    fn test_cluster_types_error_display() {
        let serialization_error = ClusterTypesError::SerializationError("test".to_string());
        let insufficient_data_error = ClusterTypesError::InsufficientData("not enough".to_string());
        let invalid_format_error = ClusterTypesError::InvalidFormat("bad format".to_string());
        let invalid_address_error = ClusterTypesError::InvalidAddress("bad ip".to_string());
        let invalid_slot_range_error = ClusterTypesError::InvalidSlotRange("bad range".to_string());
        let invalid_node_id_error = ClusterTypesError::InvalidNodeId("bad id".to_string());

        assert!(
            serialization_error
                .to_string()
                .contains("Error de serialización")
        );
        assert!(
            insufficient_data_error
                .to_string()
                .contains("Datos insuficientes")
        );
        assert!(
            invalid_format_error
                .to_string()
                .contains("Formato inválido")
        );
        assert!(
            invalid_address_error
                .to_string()
                .contains("Dirección inválida")
        );
        assert!(
            invalid_slot_range_error
                .to_string()
                .contains("Rango de slots inválido")
        );
        assert!(
            invalid_node_id_error
                .to_string()
                .contains("ID de nodo inválido")
        );
    }

    // Tests para NodeMessage
    #[test]
    fn test_node_message_new_valid() {
        let data = vec![1, 2, 3];
        let message = NodeMessage::new(8080, GOSSIP_TYPE, 3, data.clone()).unwrap();

        assert_eq!(message.src_port, 8080);
        assert_eq!(message.request_type, GOSSIP_TYPE);
        assert_eq!(message.long_data, 3);
        assert_eq!(message.data, data);
    }

    #[test]
    fn test_node_message_new_invalid_type() {
        let data = vec![1, 2, 3];
        let result = NodeMessage::new(8080, 99, 3, data); // Tipo inválido

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InvalidFormat(_) => (),
            _ => panic!("Se esperaba error InvalidFormat"),
        }
    }

    #[test]
    fn test_node_message_new_inconsistent_length() {
        let data = vec![1, 2, 3];
        let result = NodeMessage::new(8080, GOSSIP_TYPE, 5, data); // Longitud inconsistente

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InvalidFormat(_) => (),
            _ => panic!("Se esperaba error InvalidFormat"),
        }
    }

    #[test]
    fn test_node_message_is_valid_message_type() {
        assert!(NodeMessage::is_valid_message_type(GOSSIP_TYPE));
        assert!(NodeMessage::is_valid_message_type(JOIN_TYPE));
        assert!(NodeMessage::is_valid_message_type(REHASH_TYPE));
        assert!(NodeMessage::is_valid_message_type(PUBSUB_TYPE));
        assert!(!NodeMessage::is_valid_message_type(99));
    }

    #[test]
    fn test_node_message_serialize_deserialize() {
        let original = create_test_node_message();
        let serialized = original.serialize();
        let deserialized = NodeMessage::from_bytes(&serialized).unwrap();

        assert_eq!(original, deserialized);
    }

    #[test]
    fn test_node_message_from_bytes_insufficient_data() {
        let data = vec![1, 2]; // Menos de 5 bytes
        let result = NodeMessage::from_bytes(&data);

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InsufficientData(_) => (),
            _ => panic!("Se esperaba error InsufficientData"),
        }
    }

    #[test]
    fn test_node_message_total_size() {
        let message = create_test_node_message();
        assert_eq!(message.total_size(), 10); // 5 bytes header + 5 bytes data
    }

    #[test]
    fn test_node_message_is_empty() {
        let empty_message = NodeMessage::new_unchecked(8080, GOSSIP_TYPE, 0, vec![]);
        let non_empty_message = create_test_node_message();

        assert!(empty_message.is_empty());
        assert!(!non_empty_message.is_empty());
    }

    // Tests para GossipMessage
    #[test]
    fn test_gossip_message_new_valid() {
        let entries = vec![create_test_gossip_entry()];
        let message = GossipMessage::new(
            "sender".to_string(),
            "192.168.1.1".to_string(),
            8080,
            (0, 1000),
            456,
            [1, 0],
            entries.clone(),
        )
        .unwrap();

        assert_eq!(message.get_sender_id(), "sender");
        assert_eq!(message.get_sender_ip(), "192.168.1.1");
        assert_eq!(message.get_sender_port(), 8080);
        assert_eq!(message.get_sender_slots(), (0, 1000));
        assert_eq!(message.get_cepoch(), 456);
        assert_eq!(message.get_flags(), [1, 0]);
        assert_eq!(message.get_entries(), entries);
    }

    #[test]
    fn test_gossip_message_new_empty_id() {
        let entries = vec![create_test_gossip_entry()];
        let result = GossipMessage::new(
            "".to_string(), // ID vacío
            "192.168.1.1".to_string(),
            8080,
            (0, 1000),
            456,
            [1, 0],
            entries,
        );

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InvalidNodeId(_) => (),
            _ => panic!("Se esperaba error InvalidNodeId"),
        }
    }

    #[test]
    fn test_gossip_message_new_empty_ip() {
        let entries = vec![create_test_gossip_entry()];
        let result = GossipMessage::new(
            "sender".to_string(),
            "".to_string(), // IP vacía
            8080,
            (0, 1000),
            456,
            [1, 0],
            entries,
        );

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InvalidAddress(_) => (),
            _ => panic!("Se esperaba error InvalidAddress"),
        }
    }

    #[test]
    fn test_gossip_message_new_invalid_slot_range() {
        let entries = vec![create_test_gossip_entry()];
        let result = GossipMessage::new(
            "sender".to_string(),
            "192.168.1.1".to_string(),
            8080,
            (1000, 500), // Rango inválido (start > end)
            456,
            [1, 0],
            entries,
        );

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InvalidSlotRange(_) => (),
            _ => panic!("Se esperaba error InvalidSlotRange"),
        }
    }

    #[test]
    fn test_gossip_message_entry_management() {
        let mut message = create_test_gossip_message();
        let initial_count = message.entry_count();

        let new_entry = create_test_gossip_entry();
        message.add_entry(new_entry);

        assert_eq!(message.entry_count(), initial_count + 1);
    }

    #[test]
    fn test_gossip_message_serialize_deserialize() {
        let original = create_test_gossip_message();
        let serialized = original.serialize();
        let deserialized = GossipMessage::from_bytes(&serialized).unwrap();

        assert_eq!(original, deserialized);
    }

    // Tests para GossipEntry
    #[test]
    fn test_gossip_entry_new_valid() {
        let entry = GossipEntry::new(
            "test_node".to_string(),
            "127.0.0.1".to_string(),
            8080,
            (0, 100),
            123,
            0,
            1,
        )
        .unwrap();

        assert_eq!(entry.get_id(), "test_node");
        assert_eq!(entry.get_ip(), "127.0.0.1");
        assert_eq!(entry.get_port(), 8080);
        assert_eq!(entry.get_slots(), (0, 100));
        assert_eq!(entry.get_cepoch(), 123);
        assert_eq!(entry.get_state(), 0);
        assert_eq!(entry.get_role(), 1);
    }

    #[test]
    fn test_gossip_entry_new_empty_id() {
        let result = GossipEntry::new(
            "".to_string(), // ID vacío
            "127.0.0.1".to_string(),
            8080,
            (0, 100),
            123,
            0,
            1,
        );

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InvalidNodeId(_) => (),
            _ => panic!("Se esperaba error InvalidNodeId"),
        }
    }

    #[test]
    fn test_gossip_entry_new_invalid_slot_range() {
        let result = GossipEntry::new(
            "test_node".to_string(),
            "127.0.0.1".to_string(),
            8080,
            (100, 50), // Rango inválido
            123,
            0,
            1,
        );

        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterTypesError::InvalidSlotRange(_) => (),
            _ => panic!("Se esperaba error InvalidSlotRange"),
        }
    }

    #[test]
    fn test_gossip_entry_setters() {
        let mut entry = create_test_gossip_entry();

        entry.set_slots((200, 300));
        assert_eq!(entry.get_slots(), (200, 300));

        entry.set_role(2);
        assert_eq!(entry.get_role(), 2);

        entry.set_state(1);
        assert_eq!(entry.get_state(), 1);

        entry.set_cepoch(999);
        assert_eq!(entry.get_cepoch(), 999);
    }

    #[test]
    fn test_gossip_entry_serialize_deserialize() {
        let original = create_test_gossip_entry();
        let serialized = original.serialize();
        let mut cursor = Cursor::new(&serialized);
        let deserialized = GossipEntry::from_bytes(&mut cursor).unwrap();

        assert_eq!(original, deserialized);
    }

    // Tests para KnownNode
    #[test]
    fn test_known_node_new() {
        let node = create_test_known_node();

        assert_eq!(node.get_id(), "test_node");
        assert_eq!(node.node_ip, "127.0.0.1");
        assert_eq!(node.node_port, 8080);
        assert_eq!(node.get_slots(), (0, 0));
        assert_eq!(node.config_epoch, 0);
    }

    #[test]
    fn test_known_node_owns_slot() {
        let mut node = create_test_known_node();
        node.set_hash_slots((100, 200));

        assert!(!node.owns_slot(50)); // Antes del rango
        assert!(node.owns_slot(150)); // Dentro del rango
        assert!(!node.owns_slot(250)); // Después del rango
        assert!(!node.owns_slot(100)); // En el límite inferior (exclusivo)
        assert!(!node.owns_slot(200)); // En el límite superior (exclusivo)
    }

    #[test]
    fn test_known_node_contains() {
        let mut node = create_test_known_node();
        node.set_hash_slots((100, 200));

        assert!(!node.contains(&50)); // Antes del rango
        assert!(node.contains(&150)); // Dentro del rango
        assert!(!node.contains(&250)); // Después del rango
    }

    #[test]
    fn test_known_node_update() {
        let mut node = create_test_known_node();
        let entry = GossipEntry::new_unchecked(
            "test_node".to_string(),
            "127.0.0.1".to_string(),
            8080,
            (100, 200),
            456,
            1,
            2,
        );

        node.update(entry);

        assert_eq!(node.get_slots(), (100, 200));
        assert_eq!(node.config_epoch, 456);
        assert_eq!(node.state, 1);
        assert_eq!(node.role, 2);
    }

    #[test]
    fn test_known_node_update_older_epoch() {
        let mut node = create_test_known_node();
        node.config_epoch = 1000; // Época más nueva

        let entry = GossipEntry::new_unchecked(
            "test_node".to_string(),
            "127.0.0.1".to_string(),
            8080,
            (100, 200),
            456, // Época más antigua
            1,
            2,
        );

        node.update(entry);

        // No debe actualizarse porque la época es más antigua
        assert_eq!(node.get_slots(), (0, 0));
        assert_eq!(node.config_epoch, 1000);
    }

    #[test]
    fn test_known_node_gossip_entry() {
        let mut node = create_test_known_node();
        node.set_hash_slots((100, 200));
        node.config_epoch = 456;
        node.state = 1;
        node.role = 2;

        let entry = node.get_gossip_entry();

        assert_eq!(entry.get_id(), node.get_id());
        assert_eq!(entry.get_ip(), node.node_ip);
        assert_eq!(entry.get_port(), node.node_port);
        assert_eq!(entry.get_slots(), node.get_slots());
        assert_eq!(entry.get_cepoch(), node.config_epoch);
        assert_eq!(entry.get_state(), node.state);
        assert_eq!(entry.get_role(), node.role);
    }

    #[test]
    fn test_known_node_get_addr() {
        let node = create_test_known_node();
        let addr = node.get_addr();

        assert_eq!(addr.ip().to_string(), "127.0.0.1");
        assert_eq!(addr.port(), 8080);
    }

    #[test]
    fn test_known_node_get_slots_len() {
        let mut node = create_test_known_node();
        node.set_hash_slots((100, 200));

        assert_eq!(node.get_slots_len(), 100); // 200 - 100
    }

    #[test]
    fn test_known_node_master_slave_relationship() {
        let mut master = create_test_known_node();
        let mut slave = create_test_known_node();

        // Configurar relación master-slave
        slave.set_master(Some("master_id".to_string()));
        master.add_replica("slave_id".to_string());

        assert_eq!(slave.get_master(), Some(&"master_id".to_string()));
        assert_eq!(master.get_replicas(), &vec!["slave_id".to_string()]);
        assert_eq!(master.replica_count(), 1);
    }

    #[test]
    fn test_known_node_flags() {
        let mut node = create_test_known_node();
        let flags = node.flags();

        assert_eq!(flags.as_u16(), 0); // Flags por defecto (sin flags activas)
        assert!(!flags.is_myself()); // ME no está activo por defecto

        // Test flags_mut - agregar flag ME
        let flags_mut = node.flags_mut();
        flags_mut.set(crate::cluster::state::flags::ME).unwrap();
        assert!(flags_mut.is_myself());
    }

    // Tests para get_node_ip_for_slot
    #[test]
    fn test_get_node_ip_for_slot() {
        let mut nodes = HashMap::new();
        let mut node = create_test_known_node();
        node.set_hash_slots((100, 200));
        nodes.insert("test_node".to_string(), node);

        let known_nodes = Arc::new(RwLock::new(nodes));

        // Slot dentro del rango
        let result = get_node_ip_for_slot(150, &known_nodes);
        assert!(result.is_some());
        assert_eq!(result.unwrap().ip().to_string(), "127.0.0.1");
        assert_eq!(result.unwrap().port(), 8080);

        // Slot fuera del rango
        let result = get_node_ip_for_slot(50, &known_nodes);
        assert!(result.is_none());
    }

    // Tests de integración
    #[test]
    fn test_roundtrip_node_message() {
        let original = NodeMessage::new(9000, JOIN_TYPE, 3, vec![10, 20, 30]).unwrap();
        let serialized = original.serialize();
        let deserialized = NodeMessage::from_bytes(&serialized).unwrap();

        assert_eq!(original.src_port, deserialized.src_port);
        assert_eq!(original.request_type, deserialized.request_type);
        assert_eq!(original.long_data, deserialized.long_data);
        assert_eq!(original.data, deserialized.data);
    }

    #[test]
    fn test_roundtrip_gossip_message_with_multiple_entries() {
        let entries = vec![
            create_test_gossip_entry(),
            GossipEntry::new_unchecked(
                "node2".to_string(),
                "192.168.1.2".to_string(),
                8081,
                (1000, 2000),
                789,
                1,
                0,
            ),
        ];

        let original = GossipMessage::new_unchecked(
            "complex_sender".to_string(),
            "10.0.0.1".to_string(),
            9090,
            (0, 5000),
            999,
            [0, 1],
            entries,
        );

        let serialized = original.serialize();
        let deserialized = GossipMessage::from_bytes(&serialized).unwrap();

        assert_eq!(original, deserialized);
    }

    #[test]
    fn test_constants() {
        assert_eq!(GOSSIP_TYPE, 0);
        assert_eq!(JOIN_TYPE, 1);
        assert_eq!(REHASH_TYPE, 2);
        assert_eq!(PUBSUB_TYPE, 3);
        assert_eq!(CLUSTER_INFO_TYPE, 4);
    }
}
