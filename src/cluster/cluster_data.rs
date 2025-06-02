
use super::node_data::NodeData;
use super::types::NodeId;
use super::types::SlotRange;
use std::collections::HashMap;

/// Mapa de nodos en el cluster, guarda informacion de cada nodo
pub struct ClusterData{
    me: NodeId, // Id del nodo actual
    cluster_data: HashMap<String, NodeData>, 
}


impl ClusterData {
    pub fn new(me: NodeId) -> Self {
        ClusterData {
            me,
            cluster_data: HashMap::new(),
        }
    }

    /// Busca un nodo en el cluster por su id.
    fn get(&self, node_id: &NodeId) -> Option<&NodeData> {
        if self.cluster_data.contains_key(node_id) {
            return self.cluster_data.get(node_id);
        }
        None
    }
   
    /// Devuelve el rango del hash slot de un nodo.
    /// Devuelve None si no se encuentra el nodo.
    pub fn get_hashslot_range(&self, node_id: &NodeId) -> Option<SlotRange> {
        let node_data = self.cluster_data.get(node_id)?;
        Some(node_data.get_hash_slot())
    }

    /// Devuelve el rango de hash slot del nodo actual.
    pub fn get_local_hashslot_range(&self) -> SlotRange {
        self.cluster_data.get(&self.me).unwrap().get_hash_slot() // siempre existe nodo local por definicion
    }

    
}