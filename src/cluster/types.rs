pub type NodeId = String;

pub type SlotRange = (u16, u16);

pub type TimeStamp = i64;
pub type Epoch = u64;



// PARA ESTOS DOS STRUCTS HAY QUE IMPLEMENTAR UN PARSEO A BINARIO 
// QUE ES EL PROTOCOLO DE ENVIO DE INFORMACION INTER NODAL
// NO SE USA EL PROTOCOLO RESP, SE USA PROTOCOLO BINARIO PROPIO
pub struct GossipMessage {
    // Aca irian los atributos del gossip message
}

pub struct GossipEntry{
    // Aca irian los gossip Entry
}