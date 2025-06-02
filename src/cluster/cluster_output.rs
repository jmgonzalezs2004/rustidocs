
use std::collections::HashMap;
use super::types::NodeId;
use super::types::GossipMessage;


/// Recibe un paquete de datos y a que nodo enviarselo
/// a diferencia de ClientOutput que cada instancia contenia la salida de un solo cliente.
/// node output contiene el socket de todos los nodos del cluster.
pub struct NodeOutput{
    nodes_sockets: HashMap<NodeId,TcpStream>,
}

impl NodeOutput {
    pub fn new() -> Self {
        NodeOutput {
            nodes_sockets: HashMap::new(),
        }
    }

    pub fn run(&mut self) {
       // Aca va el loop del actor y los llamados especificos a funciones.
    }


    /// Agrega un socket para un nodo específico.
    fn add_node_socket(&mut self, node_id: NodeId, socket: TcpStream) {
        self.nodes_sockets.insert(node_id, socket);
    }

    /// Envía un mensaje a un nodo específico.
    fn send_to_node(&mut self, node_id: &NodeId,data: GossipMessage) {
        //data.to_binary();
        if let Some(socket) = self.nodes_sockets.get_mut(node_id) {
            //socket.write(data.to_binary());
            Ok(())
       
        } 
    }
}