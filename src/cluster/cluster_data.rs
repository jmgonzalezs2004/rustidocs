use super::types::NodeId;
use super::types::SlotRange;
use crate::cluster::state::node_data::NodeData;
use std::collections::HashMap;

/// Mapa de nodos en el cluster, guarda informacion de cada nodo
pub struct ClusterData {
    local_node: NodeId, // Id del nodo actual
    cluster_data: HashMap<NodeId, NodeData>,
}

impl ClusterData {
    pub fn new(local_node: NodeId) -> Self {
        ClusterData {
            local_node,
            cluster_data: HashMap::new(),
        }
    }

    /// Busca un nodo en el cluster por su id.
    pub fn get_node_data(&self, node_id: &NodeId) -> Option<&NodeData> {
        self.cluster_data.get(node_id)
    }

    /// Setea la información de un nodo en el cluster.
    /// Si el nodo ya existe, lo actualiza.
    pub fn set_node_data(&mut self, node_id: NodeId, data: NodeData) {
        self.cluster_data.insert(node_id, data);
    }

    /// Devuelve el rango del hash slot de un nodo.
    /// Devuelve None si no se encuentra el nodo.
    pub fn get_hashslot_range(&self, node_id: &NodeId) -> Option<SlotRange> {
        let node_data = self.cluster_data.get(node_id)?;
        Some(node_data.slot_range)
    }

    /// Devuelve el rango de hash slot del nodo actual.
    pub fn get_local_hashslot_range(&self) -> SlotRange {
        self.cluster_data.get(&self.local_node).unwrap().slot_range // siempre existe nodo local por definicion
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::state::node_data::NodeData;
    use crate::config::node_settings::NodeSettings;

    #[test]
    fn test_set() {
        let mut cluster_data = ClusterData::new("node1".to_string());
        let settings = NodeSettings::new(&"./redis.conf".to_string()).unwrap();
        let node_data = NodeData::new(settings, "node2".to_string());
        cluster_data.set_node_data("node2".to_string(), node_data);

        assert!(cluster_data.get_node_data(&"node2".to_string()).is_some());
    }

    #[test]
    fn test_get() {
        let mut cluster_data = ClusterData::new("node1".to_string());
        let settings = NodeSettings::new(&"./redis.conf".to_string()).unwrap();
        let node_data = NodeData::new(settings, "node2".to_string());
        cluster_data.set_node_data("node2".to_string(), node_data);

        let retrieved_data = cluster_data.get_node_data(&"node2".to_string());
        assert!(retrieved_data.is_some());
        assert_eq!(retrieved_data.unwrap().node_id, "node2");
    }
}
