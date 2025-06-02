use std::io::Write;
use std::sync::Arc;
use crate::cluster::node_data::NodeData;
use crate::config::node_settings::NodeSettings;

pub fn send_ev_known_node(settings: Arc<NodeSettings>, neighbour_nodes: Arc<Vec<NodeData>>, data: &[u8]) {
    // La idea es usar esta funcion para enviar a cada nodo conocido el array de bytes
    // Todo: El ensaje tiene que estar serializado antes -> Redis no usa serialización estándar entre nodos -> Propia
    for neighbour in neighbour_nodes.iter() {
        let neighbor_addr = neighbour.get_addr();
        if let Ok(mut stream) = std::net::TcpStream::connect(neighbor_addr) {
            let _ = stream.write_all(data);
        } else {
            // TODO: implementar algo más para la l+ogica del nodo desconectado
            println!("Un nodo está desconectado!");
        }
    }
}

// TODO: Función para enviar datos a un único nodo