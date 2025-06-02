use std::net::SocketAddr;
use std::sync::Arc;
use crate::config::node_settings::NodeSettings;

pub struct NodeData {
    slots: Vec<u16>,
    addr: SocketAddr,
    //epoch_config: u16,
    //epoch_current: u16,
}

impl NodeData {
    
    pub fn new(configs: Arc<NodeSettings>) -> Self {
        let addr = configs.get_addr();
        let slots = vec![];
        //let epoch_config = 0u16;
        //let epoch_current = 0u16;
        
        Self {
            slots,
            addr,
            //epoch_config,
            //epoch_current,
        }
    }
    
    pub fn get_slots(&self) -> Vec<u16> {
        self.slots.clone()
    }
    
    pub fn get_addr(&self) -> SocketAddr {
        self.addr.clone()
    }
}
