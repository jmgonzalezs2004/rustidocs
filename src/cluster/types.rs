pub type NodeId = String;

pub type SlotRange = (u16, u16);

pub type TimeStamp = i64;
pub type Epoch = u64;

// PARA ESTOS DOS STRUCTS HAY QUE IMPLEMENTAR UN PARSEO A BINARIO
// QUE ES EL PROTOCOLO DE ENVIO DE INFORMACION INTER NODAL
// NO SE USA EL PROTOCOLO RESP, SE USA PROTOCOLO BINARIO PROPIO
pub struct GossipMessage {
    // Aca irian los atributos del gossip message
    pub sender_id: NodeId,
    pub entries: Vec<GossipEntry>,
    pub timestamp: TimeStamp,
    pub epoch: Epoch,
}

pub struct GossipEntry {
    // Aca irian los gossip Entry
    pub node_id: NodeId,
    pub epoch: Epoch,
    // pub state: u8,
    pub last_ping_sent: Option<TimeStamp>,
    pub last_pong_received: Option<TimeStamp>,
}
