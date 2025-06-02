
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
        Some(node_data.get_hash_slot())
    }

    /// Devuelve el rango de hash slot del nodo actual.
    pub fn get_local_hashslot_range(&self) -> SlotRange {
        self.cluster_data.get(&self.me).unwrap().get_hash_slot() // siempre existe nodo local por definicion
    }


}


#[cfg(test)]
mod tests {
    use super::*;

}