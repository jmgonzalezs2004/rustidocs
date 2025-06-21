//! Módulo encargado de la gestión centralizada de datos del cluster.
//!
//! Este módulo implementa la estructura `ClusterData` que mantiene un registro
//! centralizado de todos los nodos en el cluster, incluyendo información sobre
//! el nodo local y nodos remotos. Proporciona funcionalidades para consultar,
//! actualizar y gestionar la información de los nodos del cluster.

use super::types::NodeId;
use super::types::SlotRange;
use crate::cluster::state::node_data::NodeData;
use std::collections::HashMap;

/// Errores específicos de la gestión de datos del cluster.
#[derive(Debug, PartialEq)]
pub enum ClusterDataError {
    /// Error cuando se intenta acceder a un nodo que no existe
    NodeNotFound(String),
    /// Error de validación de datos del nodo
    InvalidNodeData(String),
    /// Error cuando el nodo local no está inicializado
    LocalNodeNotInitialized(String),
    /// Error de consistencia en los datos del cluster
    InconsistentState(String),
}

impl std::fmt::Display for ClusterDataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClusterDataError::NodeNotFound(msg) => write!(f, "Nodo no encontrado: {}", msg),
            ClusterDataError::InvalidNodeData(msg) => write!(f, "Datos de nodo inválidos: {}", msg),
            ClusterDataError::LocalNodeNotInitialized(msg) => {
                write!(f, "Nodo local no inicializado: {}", msg)
            }
            ClusterDataError::InconsistentState(msg) => {
                write!(f, "Estado inconsistente del cluster: {}", msg)
            }
        }
    }
}

impl std::error::Error for ClusterDataError {}

/// Estructura para gestionar datos centralizados del cluster.
///
/// `ClusterData` mantiene un registro de todos los nodos conocidos en el cluster,
/// incluyendo el nodo local. Proporciona funcionalidades para consultar información
/// sobre nodos específicos, gestionar rangos de hash slots, y mantener la consistencia
/// de los datos del cluster.
///
/// # Características
///
/// - **Gestión centralizada**: Mantiene información de todos los nodos del cluster
/// - **Nodo local**: Referencia especial al nodo local para acceso rápido
/// - **Hash slots**: Gestión de rangos de slots asignados a cada nodo
/// - **Thread-safe**: Diseñado para uso en entornos multi-hilo
#[derive(Debug)]
pub struct ClusterData {
    /// ID del nodo local
    local_node: NodeId,
    /// Mapa de datos de todos los nodos en el cluster
    cluster_data: HashMap<NodeId, NodeData>,
}

impl ClusterData {
    /// Crea una nueva instancia de `ClusterData`.
    ///
    /// # Argumentos
    ///
    /// * `local_node` - ID del nodo local
    ///
    /// # Retorna
    ///
    /// * `Ok(ClusterData)` - Nueva instancia creada exitosamente
    /// * `Err(ClusterDataError)` - Error de validación
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - El ID del nodo local está vacío
    /// - El ID contiene caracteres inválidos
    pub fn new(local_node: NodeId) -> Result<Self, ClusterDataError> {
        // Validar ID del nodo local
        if local_node.trim().is_empty() {
            return Err(ClusterDataError::InvalidNodeData(
                "ID del nodo local no puede estar vacío".to_string(),
            ));
        }

        // Validar caracteres del ID
        if !Self::is_valid_node_id(&local_node) {
            return Err(ClusterDataError::InvalidNodeData(format!(
                "ID del nodo local contiene caracteres inválidos: {}",
                local_node
            )));
        }

        Ok(ClusterData {
            local_node,
            cluster_data: HashMap::new(),
        })
    }

    /// Crea una nueva instancia sin validaciones (para compatibilidad).
    ///
    /// # Argumentos
    ///
    /// * `local_node` - ID del nodo local
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `ClusterData`.
    pub fn new_unchecked(local_node: NodeId) -> Self {
        ClusterData {
            local_node,
            cluster_data: HashMap::new(),
        }
    }

    /// Valida si un ID de nodo es válido.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID del nodo a validar
    ///
    /// # Retorna
    ///
    /// `true` si el ID es válido, `false` en caso contrario.
    ///
    /// # Criterios de Validación
    ///
    /// - No debe estar vacío
    /// - Solo caracteres alfanuméricos, guiones y guiones bajos
    /// - Longitud entre 1 y 64 caracteres
    fn is_valid_node_id(node_id: &str) -> bool {
        if node_id.is_empty() || node_id.len() > 64 {
            return false;
        }

        node_id
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-' || c == '_')
    }

    /// Busca un nodo en el cluster por su ID.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID del nodo a buscar
    ///
    /// # Retorna
    ///
    /// * `Some(&NodeData)` - Referencia a los datos del nodo si existe
    /// * `None` - Si el nodo no se encuentra en el cluster

    pub fn get_node_data(&self, node_id: &NodeId) -> Option<&NodeData> {
        self.cluster_data.get(node_id)
    }

    /// Busca un nodo en el cluster por su ID con manejo de errores.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID del nodo a buscar
    ///
    /// # Retorna
    ///
    /// * `Ok(&NodeData)` - Referencia a los datos del nodo
    /// * `Err(ClusterDataError)` - Error si el nodo no existe
    pub fn get_node_data_checked(&self, node_id: &NodeId) -> Result<&NodeData, ClusterDataError> {
        self.cluster_data.get(node_id).ok_or_else(|| {
            ClusterDataError::NodeNotFound(format!(
                "Nodo '{}' no encontrado en el cluster",
                node_id
            ))
        })
    }

    /// Establece la información de un nodo en el cluster.
    ///
    /// Si el nodo ya existe, actualiza su información. Si no existe, lo agrega.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID del nodo
    /// * `data` - Datos del nodo a establecer
    ///
    /// # Retorna
    ///
    /// * `Ok(Option<NodeData>)` - Datos anteriores del nodo si existía
    /// * `Err(ClusterDataError)` - Error de validación
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - El ID del nodo es inválido
    /// - Los datos del nodo son inconsistentes
    pub fn set_node_data(
        &mut self,
        node_id: NodeId,
        data: NodeData,
    ) -> Result<Option<NodeData>, ClusterDataError> {
        // Validar ID del nodo
        if !Self::is_valid_node_id(&node_id) {
            return Err(ClusterDataError::InvalidNodeData(format!(
                "ID de nodo inválido: {}",
                node_id
            )));
        }

        // Validar consistencia entre ID del nodo y datos
        if data.get_id() != node_id {
            return Err(ClusterDataError::InconsistentState(format!(
                "ID del nodo ({}) no coincide con ID en los datos ({})",
                node_id,
                data.get_id()
            )));
        }

        Ok(self.cluster_data.insert(node_id, data))
    }

    /// Establece la información de un nodo sin validaciones (para compatibilidad).
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID del nodo
    /// * `data` - Datos del nodo a establecer
    pub fn set_node_data_unchecked(&mut self, node_id: NodeId, data: NodeData) {
        self.cluster_data.insert(node_id, data);
    }

    /// Elimina un nodo del cluster.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID del nodo a eliminar
    ///
    /// # Retorna
    ///
    /// * `Ok(Some(NodeData))` - Datos del nodo eliminado
    /// * `Ok(None)` - Si el nodo no existía
    /// * `Err(ClusterDataError)` - Error si se intenta eliminar el nodo local
    pub fn remove_node(&mut self, node_id: &NodeId) -> Result<Option<NodeData>, ClusterDataError> {
        // No permitir eliminar el nodo local
        if node_id == &self.local_node {
            return Err(ClusterDataError::InvalidNodeData(
                "No se puede eliminar el nodo local del cluster".to_string(),
            ));
        }

        Ok(self.cluster_data.remove(node_id))
    }

    /// Devuelve el rango del hash slot de un nodo.
    /// Devuelve None si no se encuentra el nodo.
    pub fn get_hashslot_range(&self, node_id: &NodeId) -> Option<SlotRange> {
        let node_data = self.cluster_data.get(node_id)?;
        Some(node_data.get_slots())
    }

    /// Devuelve el rango de hash slot del nodo actual.
    pub fn get_local_hashslot_range(&self) -> Result<SlotRange, ClusterDataError> {
        self.cluster_data
            .get(&self.local_node)
            .map(|node_data| node_data.get_slots())
            .ok_or_else(|| {
                ClusterDataError::LocalNodeNotInitialized(
                    "Nodo local no está registrado en cluster_data".to_string(),
                )
            })
    }

    /// Obtiene el ID del nodo local.
    ///
    /// # Retorna
    ///
    /// Referencia al ID del nodo local.
    pub fn get_local_node_id(&self) -> &NodeId {
        &self.local_node
    }

    /// Obtiene una referencia a los datos del nodo local.
    ///
    /// # Retorna
    ///
    /// * `Ok(&NodeData)` - Referencia a los datos del nodo local
    /// * `Err(ClusterDataError)` - Error si el nodo local no está inicializado
    pub fn get_local_node_data(&self) -> Result<&NodeData, ClusterDataError> {
        self.get_node_data_checked(&self.local_node)
    }

    /// Verifica si un nodo existe en el cluster.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - ID del nodo a verificar
    ///
    /// # Retorna
    ///
    /// `true` si el nodo existe, `false` en caso contrario.
    pub fn contains_node(&self, node_id: &NodeId) -> bool {
        self.cluster_data.contains_key(node_id)
    }

    /// Obtiene el número total de nodos en el cluster.
    ///
    /// # Retorna
    ///
    /// Número de nodos registrados en el cluster.
    pub fn node_count(&self) -> usize {
        self.cluster_data.len()
    }

    /// Obtiene una lista de todos los IDs de nodos en el cluster.
    ///
    /// # Retorna
    ///
    /// Vector con los IDs de todos los nodos.
    pub fn get_all_node_ids(&self) -> Vec<NodeId> {
        self.cluster_data.keys().cloned().collect()
    }

    /// Obtiene una lista de IDs de nodos remotos (excluyendo el nodo local).
    ///
    /// # Retorna
    ///
    /// Vector con los IDs de todos los nodos remotos.
    pub fn get_remote_node_ids(&self) -> Vec<NodeId> {
        self.cluster_data
            .keys()
            .filter(|&id| id != &self.local_node)
            .cloned()
            .collect()
    }

    /// Busca el nodo responsable de un slot específico.
    ///
    /// # Argumentos
    ///
    /// * `slot` - Número de slot a buscar
    ///
    /// # Retorna
    ///
    /// * `Some(NodeId)` - ID del nodo responsable del slot
    /// * `None` - Si ningún nodo maneja el slot
    pub fn find_node_for_slot(&self, slot: u16) -> Option<NodeId> {
        for (node_id, node_data) in &self.cluster_data {
            let (start, end) = node_data.get_slots();
            if slot >= start && slot <= end {
                return Some(node_id.clone());
            }
        }
        None
    }

    /// Verifica la consistencia de los datos del cluster.
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Cluster en estado consistente
    /// * `Err(ClusterDataError)` - Error describiendo la inconsistencia
    ///
    /// # Verificaciones
    ///
    /// - El nodo local debe estar registrado
    /// - No debe haber slots duplicados
    /// - Los rangos de slots deben ser válidos
    pub fn validate_consistency(&self) -> Result<(), ClusterDataError> {
        // Verificar que el nodo local esté registrado
        if !self.cluster_data.contains_key(&self.local_node) {
            return Err(ClusterDataError::LocalNodeNotInitialized(
                "Nodo local no está registrado en cluster_data".to_string(),
            ));
        }

        // Verificar que no haya slots duplicados
        let mut used_slots = std::collections::HashSet::new();
        for (node_id, node_data) in &self.cluster_data {
            let (start, end) = node_data.get_slots();

            // Verificar que el rango sea válido
            if start > end {
                return Err(ClusterDataError::InconsistentState(format!(
                    "Nodo '{}' tiene rango de slots inválido: {}-{}",
                    node_id, start, end
                )));
            }

            // Verificar que no haya solapamiento de slots
            for slot in start..=end {
                if used_slots.contains(&slot) {
                    return Err(ClusterDataError::InconsistentState(format!(
                        "Slot {} está asignado a múltiples nodos",
                        slot
                    )));
                }
                used_slots.insert(slot);
            }
        }

        Ok(())
    }

    /// Limpia todos los datos del cluster excepto el nodo local.
    ///
    /// # Retorna
    ///
    /// * `Ok(usize)` - Número de nodos remotos eliminados
    /// * `Err(ClusterDataError)` - Error si el nodo local no está inicializado
    pub fn clear_remote_nodes(&mut self) -> Result<usize, ClusterDataError> {
        // Verificar que el nodo local exista
        let local_data = self
            .cluster_data
            .get(&self.local_node)
            .cloned()
            .ok_or_else(|| {
                ClusterDataError::LocalNodeNotInitialized(
                    "Nodo local no encontrado antes de limpiar nodos remotos".to_string(),
                )
            })?;

        let initial_count = self.cluster_data.len();
        self.cluster_data.clear();
        self.cluster_data
            .insert(self.local_node.clone(), local_data);

        Ok(initial_count - 1) // -1 porque mantenemos el nodo local
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::state::node_data::NodeData;
    use crate::config::node_configs::NodeConfigs;

    /// Crea un NodeData de prueba
    fn create_test_node_data(node_id: &str) -> NodeData {
        let configs = NodeConfigs::new(&"./test/test_utils/test.conf".to_string())
            .expect("No se pudo cargar la configuración de prueba");
        NodeData::new(configs, node_id.to_string()).unwrap()
    }

    /// Crea un ClusterData de prueba
    fn create_test_cluster_data() -> ClusterData {
        ClusterData::new_unchecked("local_node".to_string())
    }

    // Tests para ClusterDataError
    #[test]
    fn test_cluster_data_error_display() {
        let node_not_found = ClusterDataError::NodeNotFound("test_node".to_string());
        let invalid_data = ClusterDataError::InvalidNodeData("bad data".to_string());
        let not_initialized = ClusterDataError::LocalNodeNotInitialized("not init".to_string());
        let inconsistent = ClusterDataError::InconsistentState("inconsistent".to_string());

        assert!(node_not_found.to_string().contains("Nodo no encontrado"));
        assert!(invalid_data.to_string().contains("Datos de nodo inválidos"));
        assert!(
            not_initialized
                .to_string()
                .contains("Nodo local no inicializado")
        );
        assert!(inconsistent.to_string().contains("Estado inconsistente"));
    }

    // Tests para ClusterData::new
    #[test]
    fn test_new_valid() {
        let cluster_data = ClusterData::new("valid_node_123".to_string()).unwrap();
        assert_eq!(cluster_data.get_local_node_id(), "valid_node_123");
        assert_eq!(cluster_data.node_count(), 0);
    }

    #[test]
    fn test_new_empty_id() {
        let result = ClusterData::new("".to_string());
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::InvalidNodeData(_) => (),
            _ => panic!("Se esperaba error InvalidNodeData"),
        }
    }

    #[test]
    fn test_new_invalid_characters() {
        let result = ClusterData::new("node@invalid!".to_string());
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::InvalidNodeData(_) => (),
            _ => panic!("Se esperaba error InvalidNodeData"),
        }
    }

    #[test]
    fn test_new_unchecked() {
        let cluster_data = ClusterData::new_unchecked("".to_string());
        assert_eq!(cluster_data.get_local_node_id(), "");
    }

    // Tests para is_valid_node_id
    #[test]
    fn test_is_valid_node_id() {
        assert!(ClusterData::is_valid_node_id("valid_node_123"));
        assert!(ClusterData::is_valid_node_id("node-with-dashes"));
        assert!(ClusterData::is_valid_node_id("node_with_underscores"));
        assert!(ClusterData::is_valid_node_id("123456"));

        assert!(!ClusterData::is_valid_node_id(""));
        assert!(!ClusterData::is_valid_node_id("node@invalid"));
        assert!(!ClusterData::is_valid_node_id("node with spaces"));
        assert!(!ClusterData::is_valid_node_id(&"a".repeat(65))); // Muy largo
    }

    // Tests para gestión de nodos
    #[test]
    fn test_set_and_get_node_data() {
        let mut cluster_data = create_test_cluster_data();
        let node_data = create_test_node_data("test_node");

        let _previous = cluster_data.set_node_data_unchecked("test_node".to_string(), node_data);
        assert!(
            cluster_data
                .get_node_data(&"test_node".to_string())
                .is_some()
        );

        let retrieved = cluster_data
            .get_node_data(&"test_node".to_string())
            .unwrap();
        assert_eq!(retrieved.get_id(), "test_node");
    }

    #[test]
    fn test_set_node_data_checked_valid() {
        let mut cluster_data = create_test_cluster_data();
        let node_data = create_test_node_data("test_node");

        let result = cluster_data.set_node_data("test_node".to_string(), node_data);
        assert!(result.is_ok());
        assert!(cluster_data.contains_node(&"test_node".to_string()));
    }

    #[test]
    fn test_set_node_data_checked_invalid_id() {
        let mut cluster_data = create_test_cluster_data();
        let node_data = create_test_node_data("test_node");

        let result = cluster_data.set_node_data("invalid@id".to_string(), node_data);
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::InvalidNodeData(_) => (),
            _ => panic!("Se esperaba error InvalidNodeData"),
        }
    }

    #[test]
    fn test_set_node_data_inconsistent_id() {
        let mut cluster_data = create_test_cluster_data();
        let node_data = create_test_node_data("test_node");

        let result = cluster_data.set_node_data("different_id".to_string(), node_data);
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::InconsistentState(_) => (),
            _ => panic!("Se esperaba error InconsistentState"),
        }
    }

    #[test]
    fn test_get_node_data_checked() {
        let mut cluster_data = create_test_cluster_data();
        let node_data = create_test_node_data("test_node");
        cluster_data.set_node_data_unchecked("test_node".to_string(), node_data);

        let result = cluster_data.get_node_data_checked(&"test_node".to_string());
        assert!(result.is_ok());
        assert_eq!(result.unwrap().get_id(), "test_node");

        let result = cluster_data.get_node_data_checked(&"nonexistent".to_string());
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::NodeNotFound(_) => (),
            _ => panic!("Se esperaba error NodeNotFound"),
        }
    }

    #[test]
    fn test_remove_node() {
        let mut cluster_data = create_test_cluster_data();
        let node_data = create_test_node_data("test_node");
        cluster_data.set_node_data_unchecked("test_node".to_string(), node_data);

        let result = cluster_data.remove_node(&"test_node".to_string());
        assert!(result.is_ok());
        assert!(result.unwrap().is_some());
        assert!(!cluster_data.contains_node(&"test_node".to_string()));

        // Intentar eliminar nodo que no existe
        let result = cluster_data.remove_node(&"nonexistent".to_string());
        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn test_remove_local_node() {
        let mut cluster_data = create_test_cluster_data();

        let result = cluster_data.remove_node(&"local_node".to_string());
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::InvalidNodeData(_) => (),
            _ => panic!("Se esperaba error InvalidNodeData"),
        }
    }

    // Tests para hash slots
    #[test]
    fn test_get_hashslot_range() {
        let mut cluster_data = create_test_cluster_data();
        let mut node_data = create_test_node_data("test_node");
        node_data.set_slots((100, 200)).unwrap();
        cluster_data.set_node_data_unchecked("test_node".to_string(), node_data);

        let range = cluster_data.get_hashslot_range(&"test_node".to_string());
        assert_eq!(range, Some((100, 200)));

        let range = cluster_data.get_hashslot_range(&"nonexistent".to_string());
        assert_eq!(range, None);
    }

    #[test]
    fn test_get_local_hashslot_range() {
        let mut cluster_data = create_test_cluster_data();

        // Sin nodo local inicializado
        let result = cluster_data.get_local_hashslot_range();
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::LocalNodeNotInitialized(_) => (),
            _ => panic!("Se esperaba error LocalNodeNotInitialized"),
        }

        // Con nodo local inicializado
        let mut local_data = create_test_node_data("local_node");
        local_data.set_slots((0, 5000)).unwrap();
        cluster_data.set_node_data_unchecked("local_node".to_string(), local_data);

        let result = cluster_data.get_local_hashslot_range();
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), (0, 5000));
    }

    // Tests para funciones de consulta
    #[test]
    fn test_contains_node() {
        let mut cluster_data = create_test_cluster_data();
        let node_data = create_test_node_data("test_node");

        assert!(!cluster_data.contains_node(&"test_node".to_string()));

        cluster_data.set_node_data_unchecked("test_node".to_string(), node_data);
        assert!(cluster_data.contains_node(&"test_node".to_string()));
    }

    #[test]
    fn test_node_count() {
        let mut cluster_data = create_test_cluster_data();
        assert_eq!(cluster_data.node_count(), 0);

        let node_data1 = create_test_node_data("node1");
        let node_data2 = create_test_node_data("node2");

        cluster_data.set_node_data_unchecked("node1".to_string(), node_data1);
        assert_eq!(cluster_data.node_count(), 1);

        cluster_data.set_node_data_unchecked("node2".to_string(), node_data2);
        assert_eq!(cluster_data.node_count(), 2);
    }

    #[test]
    fn test_get_all_node_ids() {
        let mut cluster_data = create_test_cluster_data();
        let node_data1 = create_test_node_data("node1");
        let node_data2 = create_test_node_data("node2");

        cluster_data.set_node_data_unchecked("node1".to_string(), node_data1);
        cluster_data.set_node_data_unchecked("node2".to_string(), node_data2);

        let all_ids = cluster_data.get_all_node_ids();
        assert_eq!(all_ids.len(), 2);
        assert!(all_ids.contains(&"node1".to_string()));
        assert!(all_ids.contains(&"node2".to_string()));
    }

    #[test]
    fn test_get_remote_node_ids() {
        let mut cluster_data = create_test_cluster_data();
        let local_data = create_test_node_data("local_node");
        let remote_data = create_test_node_data("remote_node");

        cluster_data.set_node_data_unchecked("local_node".to_string(), local_data);
        cluster_data.set_node_data_unchecked("remote_node".to_string(), remote_data);

        let remote_ids = cluster_data.get_remote_node_ids();
        assert_eq!(remote_ids.len(), 1);
        assert!(remote_ids.contains(&"remote_node".to_string()));
        assert!(!remote_ids.contains(&"local_node".to_string()));
    }

    #[test]
    fn test_get_local_node_data() {
        let mut cluster_data = create_test_cluster_data();

        // Sin nodo local
        let result = cluster_data.get_local_node_data();
        assert!(result.is_err());

        // Con nodo local
        let local_data = create_test_node_data("local_node");
        cluster_data.set_node_data_unchecked("local_node".to_string(), local_data);

        let result = cluster_data.get_local_node_data();
        assert!(result.is_ok());
        assert_eq!(result.unwrap().get_id(), "local_node");
    }

    #[test]
    fn test_find_node_for_slot() {
        let mut cluster_data = create_test_cluster_data();

        let mut node1_data = create_test_node_data("node1");
        node1_data.set_slots((0, 5000)).unwrap();

        let mut node2_data = create_test_node_data("node2");
        node2_data.set_slots((5001, 10000)).unwrap();

        cluster_data.set_node_data_unchecked("node1".to_string(), node1_data);
        cluster_data.set_node_data_unchecked("node2".to_string(), node2_data);

        assert_eq!(
            cluster_data.find_node_for_slot(2500),
            Some("node1".to_string())
        );
        assert_eq!(
            cluster_data.find_node_for_slot(7500),
            Some("node2".to_string())
        );
        assert_eq!(cluster_data.find_node_for_slot(15000), None);
    }

    #[test]
    fn test_validate_consistency_valid() {
        let mut cluster_data = create_test_cluster_data();

        let mut local_data = create_test_node_data("local_node");
        local_data.set_slots((0, 5000)).unwrap();

        let mut remote_data = create_test_node_data("remote_node");
        remote_data.set_slots((5001, 10000)).unwrap();

        cluster_data.set_node_data_unchecked("local_node".to_string(), local_data);
        cluster_data.set_node_data_unchecked("remote_node".to_string(), remote_data);

        let result = cluster_data.validate_consistency();
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_consistency_no_local_node() {
        let cluster_data = create_test_cluster_data();

        let result = cluster_data.validate_consistency();
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::LocalNodeNotInitialized(_) => (),
            _ => panic!("Se esperaba error LocalNodeNotInitialized"),
        }
    }

    #[test]
    fn test_validate_consistency_valid_range() {
        let mut cluster_data = create_test_cluster_data();

        // Crear nodo con rango válido
        let mut local_data = create_test_node_data("local_node");
        local_data.set_slots((0, 1000)).unwrap();
        cluster_data.set_node_data_unchecked("local_node".to_string(), local_data);

        // La validación debería pasar con rangos válidos
        let result = cluster_data.validate_consistency();
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_consistency_overlapping_slots() {
        let mut cluster_data = create_test_cluster_data();

        let mut local_data = create_test_node_data("local_node");
        local_data.set_slots((0, 5000)).unwrap();

        let mut remote_data = create_test_node_data("remote_node");
        remote_data.set_slots((4000, 8000)).unwrap(); // Solapamiento con local

        cluster_data.set_node_data_unchecked("local_node".to_string(), local_data);
        cluster_data.set_node_data_unchecked("remote_node".to_string(), remote_data);

        let result = cluster_data.validate_consistency();
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::InconsistentState(_) => (),
            _ => panic!("Se esperaba error InconsistentState"),
        }
    }

    #[test]
    fn test_clear_remote_nodes() {
        let mut cluster_data = create_test_cluster_data();

        let local_data = create_test_node_data("local_node");
        let remote_data1 = create_test_node_data("remote1");
        let remote_data2 = create_test_node_data("remote2");

        cluster_data.set_node_data_unchecked("local_node".to_string(), local_data);
        cluster_data.set_node_data_unchecked("remote1".to_string(), remote_data1);
        cluster_data.set_node_data_unchecked("remote2".to_string(), remote_data2);

        assert_eq!(cluster_data.node_count(), 3);

        let result = cluster_data.clear_remote_nodes();
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 2); // 2 nodos remotos eliminados

        assert_eq!(cluster_data.node_count(), 1);
        assert!(cluster_data.contains_node(&"local_node".to_string()));
        assert!(!cluster_data.contains_node(&"remote1".to_string()));
        assert!(!cluster_data.contains_node(&"remote2".to_string()));
    }

    #[test]
    fn test_clear_remote_nodes_no_local() {
        let mut cluster_data = create_test_cluster_data();

        let result = cluster_data.clear_remote_nodes();
        assert!(result.is_err());
        match result.unwrap_err() {
            ClusterDataError::LocalNodeNotInitialized(_) => (),
            _ => panic!("Se esperaba error LocalNodeNotInitialized"),
        }
    }

    // Tests de integración
    #[test]
    fn test_integration_scenario() {
        // Escenario completo de uso
        let mut cluster_data = ClusterData::new("master_node".to_string()).unwrap();

        // Agregar nodo local
        let mut local_data = create_test_node_data("master_node");
        local_data.set_slots((0, 8191)).unwrap();
        cluster_data
            .set_node_data("master_node".to_string(), local_data)
            .unwrap();

        // Agregar nodos remotos
        let mut slave1_data = create_test_node_data("slave1");
        slave1_data.set_slots((8192, 12287)).unwrap();
        cluster_data
            .set_node_data("slave1".to_string(), slave1_data)
            .unwrap();

        let mut slave2_data = create_test_node_data("slave2");
        slave2_data.set_slots((12288, 16383)).unwrap();
        cluster_data
            .set_node_data("slave2".to_string(), slave2_data)
            .unwrap();

        // Verificar estado
        assert_eq!(cluster_data.node_count(), 3);
        assert!(cluster_data.validate_consistency().is_ok());

        // Buscar nodos por slots
        assert_eq!(
            cluster_data.find_node_for_slot(4000),
            Some("master_node".to_string())
        );
        assert_eq!(
            cluster_data.find_node_for_slot(10000),
            Some("slave1".to_string())
        );
        assert_eq!(
            cluster_data.find_node_for_slot(14000),
            Some("slave2".to_string())
        );

        // Obtener información del nodo local
        let local_range = cluster_data.get_local_hashslot_range().unwrap();
        assert_eq!(local_range, (0, 8191));

        // Limpiar nodos remotos
        let removed_count = cluster_data.clear_remote_nodes().unwrap();
        assert_eq!(removed_count, 2);
        assert_eq!(cluster_data.node_count(), 1);
    }
}
