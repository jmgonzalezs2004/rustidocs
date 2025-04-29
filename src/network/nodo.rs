use std::{collections::HashMap, net::SocketAddr};

pub struct Nodo {
    id: String,
    pub direccion: SocketAddr,        //esto seria el IP + el Puerto
    valores: HashMap<String, String>, //aca van los mensajes seguido de los parametros.
}

impl Nodo {
    // el constructor recibe la direccion del puerto
    pub fn new(puerto: SocketAddr) -> Self {
        Self {
            id: "01".to_string(),
            direccion: puerto,
            valores: HashMap::new(),
        }
    }

    pub fn tiene_slot(&self) -> Result<SocketAddr, String> {
        // devuelvomos la direccion del nodo
        Ok(self.direccion)
    }
}
