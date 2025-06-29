use std::collections::HashMap;
use crate::cluster::types::SlotRange;

/// Parsea el resultado de CLUSTER SLOTS a un HashMap `{ Slots: [ [Node_1_data], ... ] }`
pub fn parse_flat_cluster_slots(flat: &[String]) -> HashMap<SlotRange, Vec<Vec<String>>> {
    let mut map = HashMap::new();
    let mut i = 0;
    while i + 1 < flat.len() {
        // Parsear el SlotRange
        let start = flat[i].parse::<u16>().unwrap_or(0);
        let end = flat[i + 1].parse::<u16>().unwrap_or(0);
        i += 2;
        let mut nodes = Vec::new();
        // Cada nodo tiene 4 campos: ip, port, id, role
        while i + 3 < flat.len() {
            // Si el siguiente elemento parece un slot, cortamos
            if flat[i].parse::<u16>().is_ok() && flat[i + 1].parse::<u16>().is_ok() {
                break;
            }
            let node = vec![
                flat[i].clone(),
                flat[i + 1].clone(),
                flat[i + 2].clone(),
                flat[i + 3].clone(),
            ];
            nodes.push(node);
            i += 4;
        }
        map.insert((start, end), nodes);
    }
    map
}