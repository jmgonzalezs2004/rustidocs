use crate::cluster::state::flags::NodeFlags;
use std::io::Read;
use std::net::SocketAddr;

pub type NodeId = String;
pub type SlotRange = (u16, u16);
pub type TimeStamp = i64;
pub type Epoch = u64;
pub const GOSSIP_TYPE: u8 = 0; // Tipo de mensaje para gossip
pub const JOIN_TYPE: u8 = 1;
pub const REHASH_TYPE: u8 = 2;

// PARA ESTOS DOS STRUCTS HAY QUE IMPLEMENTAR UN PARSEO A BINARIO
// QUE ES EL PROTOCOLO DE ENVIO DE INFORMACION INTER NODAL
// NO SE USA EL PROTOCOLO RESP, SE USA PROTOCOLO BINARIO PROPIO
pub struct NodeMessage {
    // Aca irian los atributos del gossip message
    pub request_type: u8, // 0 = ping, 1 = pong, 2 = gossip
    //pub sender_id: NodeId,
    //pub entries: Vec<GossipEntry>,
    //pub timestamp: TimeStamp,
    //pub epoch: Epoch,
    pub long_data: u16, // Opcional, para enviar datos adicionales, son bits
    pub data: Vec<u8>,  // Opcional, para enviar datos adicionales, son bits
}

#[derive(Debug)]
pub struct GossipMessage {
    // Aca irian los atributos del gossip message
    sender_id: NodeId,
    epoch: Epoch,
    flags: [u8; 2], // [master/rep, suspect/alive/failed]
    own_port: String,
    entries: Vec<GossipEntry>,
}

impl GossipMessage {
    pub fn get_entries(&self) -> Vec<GossipEntry> {
        self.entries.clone()
    }
}

#[derive(Debug, Clone)]
pub struct GossipEntry {
    // Aca irian los gossip Entry
    node_id: NodeId,
    node_ip: String,
    node_port: String,
    // TODO: Incluir el resto despues
    //pub epoch: Epoch,
    //pub state: u8,
    //pub last_ping_sent: Option<TimeStamp>,
    //pub last_pong_received: Option<TimeStamp>,
}

impl NodeMessage {
    pub fn new(request_type: u8, long_data: u16, data: Vec<u8>) -> Self {
        NodeMessage {
            request_type: request_type,
            long_data,
            data,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut res = Vec::new();

        res.push(self.request_type);
        res.extend_from_slice(&self.long_data.to_be_bytes());
        res.extend_from_slice(&self.data);

        res
    }
}

impl GossipMessage {
    pub fn new(
        sender_id: NodeId,
        epoch: Epoch,
        flags: [u8; 2],
        own_port: String,
        entries: Vec<GossipEntry>,
    ) -> Self {
        GossipMessage {
            sender_id,
            epoch,
            flags,
            own_port,
            entries,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut res = Vec::new();

        let sender_id_bytes = self.sender_id.as_bytes();
        let sender_id_len = sender_id_bytes.len() as u16;
        res.extend_from_slice(&sender_id_len.to_be_bytes());
        res.extend_from_slice(sender_id_bytes);

        res.extend_from_slice(&self.epoch.to_be_bytes());

        res.extend_from_slice(&self.flags);

        let own_port_bytes = self.own_port.as_bytes();
        let own_port_len = own_port_bytes.len() as u8;
        res.push(own_port_len);
        res.extend_from_slice(own_port_bytes);

        let entries_len = self.entries.len() as u16;
        res.extend_from_slice(&entries_len.to_be_bytes());
        for entry in &self.entries {
            res.extend(entry.serialize());
        }

        res
    }

    /// Crea un GossipMessage a partir de un buffer serializado
    pub fn from_bytes(mut data: &[u8]) -> Result<Self, String> {
        use std::io::{Cursor, Read};
        println!("{:?}", data);
        let mut cursor = Cursor::new(&mut data);

        // Leer sender_id (u16 len + bytes)
        let mut len_id_buf = [0u8; 2];
        cursor
            .read_exact(&mut len_id_buf)
            .map_err(|_| "sender_id len")?;
        let sender_id_len = u16::from_be_bytes(len_id_buf) as usize;
        println!("Len id: {}", sender_id_len);
        let mut sender_id_bytes = vec![0u8; sender_id_len];
        cursor
            .read_exact(&mut sender_id_bytes)
            .map_err(|_| "sender_id bytes")?;
        let sender_id = String::from_utf8(sender_id_bytes).map_err(|_| "sender_id utf8")?;
        println!("id: {}", sender_id);
        // Leer timestamp (i64)
        /*let mut ts_buf = [0u8; 8];
        cursor.read_exact(&mut ts_buf).map_err(|_| "timestamp")?;
        let timestamp = i64::from_be_bytes(ts_buf);
        */
        // Leer epoch (u64)
        let mut epoch_buf = [0u8; 8];
        cursor.read_exact(&mut epoch_buf).map_err(|_| "epoch")?;
        let epoch = u64::from_be_bytes(epoch_buf);
        println!("epoch: {}", epoch);

        let mut node_buf = [0u8; 1];
        let mut role_buf = [0u8; 1];
        cursor.read_exact(&mut node_buf).map_err(|_| "node")?;
        cursor.read_exact(&mut role_buf).map_err(|_| "role")?;
        let flags = [u8::from_be_bytes(node_buf), u8::from_be_bytes(role_buf)];
        println!("flags: {:?}", flags);

        // Leer own_port (u8 len + bytes)
        let mut len_buf = [0u8; 1];
        cursor
            .read_exact(&mut len_buf)
            .map_err(|_| "own_port len")?;
        let own_port_len = u8::from_be_bytes(len_buf) as usize;
        let mut own_port_buf = vec![0u8; own_port_len];
        cursor
            .read_exact(&mut own_port_buf)
            .map_err(|_| "own_port bytes")?;
        let own_port = String::from_utf8(own_port_buf).map_err(|_| "own_port utf8")?;

        // Leer cantidad de entries (u16)
        let mut entries_len_buf = [0u8; 2];
        cursor
            .read_exact(&mut entries_len_buf)
            .map_err(|_| "entries_len")?;
        let entries_len = u16::from_be_bytes(entries_len_buf) as usize;

        // Leer cada entry (debes tener un método GossipEntry::from_bytes)
        let mut entries = Vec::with_capacity(entries_len);
        for _ in 0..entries_len {
            println!("Entre entries");
            let entry = GossipEntry::from_bytes(&mut cursor).map_err(|e| e)?;
            entries.push(entry);
        }

        Ok(GossipMessage {
            sender_id,
            epoch,
            flags,
            own_port,
            entries,
        })
    }
}

impl GossipEntry {
    pub fn new(node_id: String, node_ip: String, node_port: String) -> Self {
        GossipEntry {
            node_id,
            node_ip,
            node_port,
        }
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn get_ip(&self) -> String {
        self.node_ip.clone()
    }

    pub fn get_port(&self) -> String {
        self.node_port.clone()
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut res = Vec::new();

        let node_id_bytes = self.node_id.as_bytes();
        let node_id_len = node_id_bytes.len() as u16;
        res.extend_from_slice(&node_id_len.to_be_bytes());
        res.extend_from_slice(node_id_bytes);

        let node_ip_bytes = self.node_ip.as_bytes();
        let node_ip_len = node_ip_bytes.len() as u16;
        res.extend_from_slice(&node_ip_len.to_be_bytes());
        res.extend_from_slice(node_ip_bytes);

        let node_port_bytes = self.node_port.as_bytes();
        let node_port_len = node_port_bytes.len() as u16;
        res.extend_from_slice(&node_port_len.to_be_bytes());
        res.extend_from_slice(node_port_bytes);

        res
    }

    pub fn from_bytes<R: Read>(reader: &mut R) -> Result<Self, String> {
        // node_id
        /*let mut len_buf = [0u8; 2];
        reader.read_exact(&mut len_buf).map_err(|_| "node_id len")?;
        println!("len_buf: {:?}", len_buf);*/

        let mut len_id_buf = [0u8; 2];
        reader
            .read_exact(&mut len_id_buf)
            .map_err(|_| "node_id len")?;
        let node_id_len = u16::from_be_bytes(len_id_buf);
        let mut node_id_bytes = vec![0u8; node_id_len as usize];
        reader
            .read_exact(&mut node_id_bytes)
            .map_err(|_| "node_id bytes1")?;
        let node_id = String::from_utf8(node_id_bytes).map_err(|_| "node_id utf8")?;
        println!("node_id: {}", node_id);

        let mut ip_buf = [0u8; 2];
        reader.read_exact(&mut ip_buf).map_err(|_| "node_id len")?;
        let node_ip_len = u16::from_be_bytes(ip_buf);
        println!("node_ip_len: {}", node_ip_len);
        let mut node_ip_bytes = vec![0u8; node_ip_len as usize];
        reader
            .read_exact(&mut node_ip_bytes)
            .map_err(|_| "node_id bytes2")?;
        let node_ip = String::from_utf8(node_ip_bytes).map_err(|_| "node_id utf8")?;
        println!("ip: {}", node_ip);

        let mut port_buf = [0u8; 2];
        reader
            .read_exact(&mut port_buf)
            .map_err(|_| "node_id len")?;
        let node_port_len = u16::from_be_bytes(port_buf);
        println!("Node port len: {}", node_port_len);
        let mut node_port_bytes = vec![0u8; node_port_len as usize];
        reader
            .read_exact(&mut node_port_bytes)
            .map_err(|_| "node_id bytes3")?;
        let node_port = String::from_utf8(node_port_bytes).map_err(|_| "node_id utf8")?;
        println!("port: {}", node_port);

        // epoch
        /*let mut epoch_buf = [0u8; 8];
        reader.read_exact(&mut epoch_buf).map_err(|_| "epoch")?;
        let epoch = u64::from_be_bytes(epoch_buf);*/

        // last_ping_sent
        /*let mut flag = [0u8; 1];
        reader
            .read_exact(&mut flag)
            .map_err(|_| "last_ping_sent flag")?;
        let last_ping_sent = if flag[0] == 1 {
            let mut ts_buf = [0u8; 8];
            reader
                .read_exact(&mut ts_buf)
                .map_err(|_| "last_ping_sent value")?;
            Some(i64::from_be_bytes(ts_buf))
        } else {
            None
        };*/

        // last_pong_received
        /*reader
            .read_exact(&mut flag)
            .map_err(|_| "last_pong_received flag")?;
        let last_pong_received = if flag[0] == 1 {
            let mut ts_buf = [0u8; 8];
            reader
                .read_exact(&mut ts_buf)
                .map_err(|_| "last_pong_received value")?;
            Some(i64::from_be_bytes(ts_buf))
        } else {
            None
        };*/

        Ok(GossipEntry {
            node_id,
            node_ip,
            node_port,
            //epoch,
            //last_ping_sent,
            //last_pong_received,
        })
    }
}

#[derive(Clone, Debug)]
pub struct KnownNode {
    pub node_id: NodeId,
    pub node_ip: String,
    pub node_port: String,
    pub slots: Vec<u16>,
    pub role: u8,
    pub state: u8,
    pub config_epoch: u64,
    // Otros campos como
    // slots
    // role
    // epoch
    pub flags: NodeFlags,
    pub master_id: Option<NodeId>,
    pub replicas_ids: Vec<NodeId>,
}

impl KnownNode {
    pub fn new(node_id: String, node_ip: String, node_port: String) -> Self {
        // defaults, auxs
        KnownNode {
            node_id,
            node_ip,
            node_port,
            slots: vec![],
            role: 0,
            state: 0,
            config_epoch: 0,
            flags: NodeFlags::new(),
            master_id: None,
            replicas_ids: vec![],
        }
    }

    pub fn owns_slot(&self, slot: u16) -> bool {
        self.slots.contains(&slot)
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn get_slots(&self) -> Vec<u16> {
        self.slots.clone()
    }

    pub fn get_addr(&self) -> SocketAddr {
        let aux = format!("{}:{}", self.node_ip, self.node_port);
        aux.parse().unwrap()
    }

    pub fn set_hash_slots(&mut self, slots: Vec<u16>) {
        self.slots = slots;
    }

    pub fn flags(&self) -> &NodeFlags {
        &self.flags
    }

    pub fn flags_mut(&mut self) -> &mut NodeFlags {
        &mut self.flags
    }

    pub fn set_master(&mut self, master_id: Option<NodeId>) {
        self.master_id = master_id;
    }

    pub fn get_master(&self) -> Option<&NodeId> {
        self.master_id.as_ref()
    }

    pub fn add_replica(&mut self, replica_id: NodeId) {
        self.replicas_ids.push(replica_id);
    }

    pub fn get_replicas(&self) -> &Vec<NodeId> {
        &self.replicas_ids
    }

    pub fn replica_count(&self) -> usize {
        self.replicas_ids.len()
    }
}
