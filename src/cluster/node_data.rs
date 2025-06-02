use super::flags::*;


pub struct NodeData{
    node_id:String, // Id del nodo
    current_epoch:u64, // Epoch global del cluster
    config_epoch:u64, // Epoch de la configuración del nodo
    node_flags: NodeFlags, // Bitmap de flags del nodo (ej: replica, master, etc)
    //Hashslots asociados (Utilizando un bitmap)
    //Sender Tcp(Puerto para recibir info del cluster)
    cluster_state:bool, // Estado del nodo en el cluster (activo/inactivo)
    master_id:Option<String>, // Id del nodo master, si es que existe
}


impl NodeData {
    pub fn new(node_id: String) -> Self {
        let mut data = NodeData {
            node_id,
            current_epoch: 0,
            config_epoch: 0,
            node_flags: NodeFlags::new(),
            cluster_state: false,
            master_id: None,
        };

        data.node_flags.set(ME); // Marca este nodo como "ME"

        data
    }

    pub fn set_as_slave(&mut self, master_id: String) {
        self.node_flags.set(SLAVE); // Marca este nodo como master
        self.node_flags.unset(MASTER); 
        self.master_id = Some(master_id);
    }

    pub fn set_as_master(&mut self) {
        self.node_flags.set(MASTER); // Marca este nodo como master
        self.node_flags.unset(SLAVE); 
        self.master_id = None;
    }


}