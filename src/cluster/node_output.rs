use crate::cluster::node_data::NodeData;
use crate::config::node_settings::NodeSettings;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;

pub fn send_ev_known_node(_: Arc<NodeSettings>, neighbour_nodes: Arc<Vec<NodeData>>, data: &[u8]) {
    // La idea es usar esta función para enviar a cada nodo conocido el array de bytes
    // Todo: El mensaje tiene que estar serializado antes -> Redis no usa serialización estándar entre nodos -> Propia
    for neighbour in neighbour_nodes.iter() {
        let neighbor_addr = neighbour.get_addr();
        if let Ok(mut stream) = std::net::TcpStream::connect(neighbor_addr) {
            let _ = stream.write_all(data);
        } else {
            // TODO: implementar algo más para la lógica del nodo desconectado
            println!("Un nodo está desconectado!");
        }
    }
}

// TODO: Función para enviar datos a un único nodo
// Idealmente mando todo a un nodo a un nodo que conozco
//pub fn send_data(settings: Arc<NodeSettings>, node_data: Arc<NodeData>, data: &[u8]) {
pub fn send_data(settings: &Arc<NodeSettings>, node_addr: String, data: &[u8]) {
    //let addr = node_data.get_addr();
    let addr: SocketAddr = node_addr.parse().unwrap();
    if let Ok(mut stream) = std::net::TcpStream::connect(addr) {
        let _ = stream.write_all(data);
        println!("Data sent to {:?}", addr);
        //largo del data en bytes
        println!("Data length: {}", data.len());
    } else {
        // TODO: implementar algo más para la lógica del nodo desconectado
        println!("Un nodo está desconectado!");
    }
}
