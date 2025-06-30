use std::sync::mpsc::Receiver;

use crate::cluster::node_data::NodeData;

pub struct PingSender{
    reciever: Receiver<NodeData>,
    
}