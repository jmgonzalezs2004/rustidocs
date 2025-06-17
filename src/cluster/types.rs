use eframe::egui::accesskit::Role;
use eframe::egui::scroll_area::State;
use std::collections::HashMap;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};

pub type NodeId = String;

pub type SlotRange = (u16, u16);

pub type TimeStamp = i64;
pub type Epoch = u64;

// PARA ESTOS DOS STRUCTS HAY QUE IMPLEMENTAR UN PARSEO A BINARIO
// QUE ES EL PROTOCOLO DE ENVIO DE INFORMACION INTER NODAL
// NO SE USA EL PROTOCOLO RESP, SE USA PROTOCOLO BINARIO PROPIO
pub struct NodeMessage {
    // Aca irian los atributos del gossip message
    pub src_port: u16,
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
    sender_ip: String,
    sender_port: u16,
    sender_slots: SlotRange,
    cepoch: Epoch,
    flags: [u8; 2], // [master/rep, suspect/alive/failed]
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
    node_port: u16,
    // TODO: Incluir el resto despues
    pub config_epoch: Epoch, // TODO falta epoch normal
    pub state: u8,
    pub role: u8,
    pub slots: SlotRange,
    //pub last_ping_sent: Option<TimeStamp>,
    //pub last_pong_received: Option<TimeStamp>,
}

impl NodeMessage {
    pub fn new(src_port: u16, request_type: u8, long_data: u16, data: Vec<u8>) -> Self {
        NodeMessage {
            src_port,
            request_type: request_type,
            long_data,
            data,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut res = Vec::new();
        res.extend_from_slice(&self.src_port.to_be_bytes());
        res.push(self.request_type);
        res.extend_from_slice(&self.long_data.to_be_bytes());
        res.extend_from_slice(&self.data);

        res
    }
}

impl GossipMessage {
    pub fn new(
        sender_id: NodeId,
        sender_ip: String,
        sender_port: u16,
        sender_slots: SlotRange,
        cepoch: Epoch,
        flags: [u8; 2],
        entries: Vec<GossipEntry>,
    ) -> Self {
        GossipMessage {
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            cepoch,
            flags,
            entries,
        }
    }
    
    pub fn get_sender_id(&self) -> String {
        self.sender_id.to_string()
    }
    
    pub fn get_sender_ip(&self) -> String {
        self.sender_ip.to_string()
    }
    
    pub fn get_sender_port(&self) -> u16 {
        self.sender_port
    }
    
    pub fn get_sender_slots(&self) -> SlotRange {
        self.sender_slots
    }
    
    pub fn get_cepoch(&self) -> Epoch {
        self.cepoch
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut res = Vec::new();

        let sender_id_bytes = self.sender_id.as_bytes();
        let sender_id_len = sender_id_bytes.len() as u16;
        res.extend_from_slice(&sender_id_len.to_be_bytes());
        res.extend_from_slice(sender_id_bytes);

        let sender_ip_bytes = self.sender_ip.as_bytes();
        let sender_ip_len = sender_ip_bytes.len() as u16;
        res.extend_from_slice(&sender_ip_len.to_be_bytes());
        res.extend_from_slice(sender_ip_bytes);

        res.extend_from_slice(&self.sender_port.to_be_bytes());

        res.extend_from_slice(&self.sender_slots.0.to_be_bytes());
        res.extend_from_slice(&self.sender_slots.1.to_be_bytes());

        res.extend_from_slice(&self.cepoch.to_be_bytes());

        res.extend_from_slice(&self.flags);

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
        let mut cursor = Cursor::new(&mut data);

        // Leer sender_id (u16 len + bytes)
        let mut len_id_buf = [0u8; 2];
        cursor
            .read_exact(&mut len_id_buf)
            .map_err(|_| "sender_id len")?;
        let sender_id_len = u16::from_be_bytes(len_id_buf) as usize;
        let mut sender_id_bytes = vec![0u8; sender_id_len];
        cursor
            .read_exact(&mut sender_id_bytes)
            .map_err(|_| "sender_id bytes")?;
        let sender_id = String::from_utf8(sender_id_bytes).map_err(|_| "sender_id utf8")?;

        let mut len_ip_buf = [0u8; 2];
        cursor
            .read_exact(&mut len_ip_buf)
            .map_err(|_| "sender_ip len")?;
        let sender_ip_len = u16::from_be_bytes(len_ip_buf) as usize;
        let mut sender_ip_bytes = vec![0u8; sender_ip_len];
        cursor
            .read_exact(&mut sender_ip_bytes)
            .map_err(|_| "sender_ip len")?;
        let sender_ip = String::from_utf8(sender_ip_bytes).map_err(|_| "sender ip utf8")?;

        let mut port_buf = [0u8; 2];
        cursor
            .read_exact(&mut port_buf)
            .map_err(|_| "sender_port")?;
        let sender_port = u16::from_be_bytes(port_buf);

        let mut slot_start_buf = [0u8, 2];
        cursor
            .read_exact(&mut slot_start_buf)
            .map_err(|_| "slot start buf")?;
        let slot_start = u16::from_be_bytes(slot_start_buf);

        let mut slot_end_buf = [0u8, 2];
        cursor
            .read_exact(&mut slot_end_buf)
            .map_err(|_| "slot end buf")?;
        let slot_end = u16::from_be_bytes(slot_end_buf);

        let sender_slots = (slot_start, slot_end);

        // Leer timestamp (i64)
        /*let mut ts_buf = [0u8; 8];
        cursor.read_exact(&mut ts_buf).map_err(|_| "timestamp")?;
        let timestamp = i64::from_be_bytes(ts_buf);
        */
        // Leer epoch (u64)
        let mut epoch_buf = [0u8; 8];
        cursor.read_exact(&mut epoch_buf).map_err(|_| "epoch")?;
        let epoch = u64::from_be_bytes(epoch_buf);

        let mut node_buf = [0u8; 1];
        let mut role_buf = [0u8; 1];
        cursor.read_exact(&mut node_buf).map_err(|_| "node")?;
        cursor.read_exact(&mut role_buf).map_err(|_| "role")?;
        let flags = [u8::from_be_bytes(node_buf), u8::from_be_bytes(role_buf)];

        // Leer cantidad de entries (u16)
        let mut entries_len_buf = [0u8; 2];
        cursor
            .read_exact(&mut entries_len_buf)
            .map_err(|_| "entries_len")?;
        let entries_len = u16::from_be_bytes(entries_len_buf) as usize;

        // Leer cada entry (debes tener un método GossipEntry::from_bytes)
        let mut entries = Vec::with_capacity(entries_len);
        for _ in 0..entries_len {
            let entry = GossipEntry::from_bytes(&mut cursor).map_err(|e| e)?;
            entries.push(entry);
        }

        Ok(GossipMessage {
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            cepoch: epoch,
            flags,
            entries,
        })
    }
}

impl GossipEntry {
    pub fn new(
        node_id: String,
        node_ip: String,
        node_port: u16,
        slots: SlotRange,
        config_epoch: Epoch,
        state: u8,
        role: u8,
    ) -> Self {
        GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            state,
            role,
        }
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn get_ip(&self) -> String {
        self.node_ip.clone()
    }

    pub fn get_port(&self) -> u16 {
        self.node_port
    }

    pub fn set_slots(&mut self, slots: SlotRange) {
        self.slots = slots;
    }
    
    pub fn get_slots(&self) -> SlotRange {
        self.slots
    }

    pub fn set_role(&mut self, role: u8) {
        self.role = role;
    }

    pub fn set_state(&mut self, state: u8) {
        self.state = state;
    }

    pub fn set_cepoch(&mut self, cepoch: Epoch) {
        self.config_epoch = cepoch;
    }
    
    pub fn get_role(&self) -> u8 {
        self.role
    }
    
    pub fn get_state(&self) -> u8 {
        self.state
    }
    
    pub fn get_cepoch(&self) -> Epoch {
        self.config_epoch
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

        res.extend_from_slice(&self.node_port.to_be_bytes());

        res.extend_from_slice(&self.slots.0.to_be_bytes());
        res.extend_from_slice(&self.slots.1.to_be_bytes());

        res.extend_from_slice(&self.config_epoch.to_be_bytes());

        res.extend_from_slice(&self.state.to_be_bytes());
        res.extend_from_slice(&self.role.to_be_bytes());
        res
    }

    pub fn from_bytes<R: Read>(reader: &mut R) -> Result<Self, String> {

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

        let mut ip_buf = [0u8; 2];
        reader
            .read_exact(&mut ip_buf)
            .map_err(|_| "node_id len")?;
        let node_ip_len = u16::from_be_bytes(ip_buf);
        let mut node_ip_bytes = vec![0u8; node_ip_len as usize];
        reader
            .read_exact(&mut node_ip_bytes)
            .map_err(|_| "node_id bytes2")?;
        let node_ip = String::from_utf8(node_ip_bytes).map_err(|_| "node_ip utf8")?;
        let mut port_buf = [0u8; 2];
        reader
            .read_exact(&mut port_buf)
            .map_err(|_| "node_port")?;
        let node_port = u16::from_be_bytes(port_buf);

        let mut slots_start_buf = [0u8; 2];
        reader
            .read_exact(&mut slots_start_buf)
            .map_err(|_| "slots_start_buf")?;
        let slot_start_range = u16::from_be_bytes(slots_start_buf);

        let mut slots_end_buf = [0u8; 2];
        reader
            .read_exact(&mut slots_end_buf)
            .map_err(|_| "slots_end_buf")?;
        let slot_end_range = u16::from_be_bytes(slots_end_buf);

        let slots: SlotRange = (slot_start_range, slot_end_range);

        let mut cepoch_buf = [0u8; 8];
        reader
            .read_exact(&mut cepoch_buf)
            .map_err(|_| "cepoch buf")?;
        let cepoch = u64::from_be_bytes(cepoch_buf);

        let mut state_buf = [0u8; 1];
        reader.read_exact(&mut state_buf).map_err(|_| "state buf")?;
        let state = u8::from_be_bytes(state_buf);

        let mut role_bytes = [0u8; 1];
        reader
            .read_exact(&mut role_bytes)
            .map_err(|_| "role bytes")?;
        let role = u8::from_be_bytes(role_bytes);

        Ok(GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch: cepoch,
            state,
            role,
        })
    }
}

#[derive(Clone, Debug)]
pub struct KnownNode {
    pub node_id: NodeId,
    pub node_ip: String,
    pub node_port: u16,
    pub slots: SlotRange,
    pub role: u8,
    pub state: u8,
    pub config_epoch: u64,
    // Otros campos como
    // slots
    // role
    // epoch
}

impl KnownNode {
    pub fn new(node_id: String, node_ip: String, node_port: u16) -> Self {
        // defaults, auxs
        KnownNode {
            node_id,
            node_ip,
            node_port,
            slots: (0 as u16, 0 as u16),
            role: 0,
            state: 0,
            config_epoch: 0,
        }
    }

    pub fn update(&mut self, latest: GossipEntry) {
        if self.config_epoch > latest.get_cepoch() {
            return
        }
        self.slots = latest.get_slots();
        self.role = latest.get_role();
        self.state = latest.get_state();
        self.config_epoch = latest.get_cepoch();
    }

    pub fn get_gossip_entry(&self) -> GossipEntry {
        let mut res = GossipEntry::new(
            self.node_id.clone(),
            self.node_ip.clone(),
            self.node_port,
            self.slots.clone(),
            self.config_epoch,
            self.state,
            self.role,
        );
        res
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn get_slots(&self) -> SlotRange {
        self.slots.clone()
    }

    pub fn get_slots_len(&self) -> u16 {
        self.slots.1 - self.slots.0
    }

    pub fn contains(&self, slot: &u16) -> bool {
        if self.slots.0 < *slot && self.slots.1 > *slot {
            return true;
        };
        false
    }

    pub fn get_addr(&self) -> SocketAddr {
        let aux = format!("{}:{}", self.node_ip, self.node_port);
        println!("{}", aux);
        aux.parse().unwrap()
    }

    pub fn set_hash_slots(&mut self, slots: SlotRange) {
        self.slots = slots;
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut buffer = Vec::new();

        // Helper para strings: primero longitud (u16), luego contenido
        fn write_string(s: &String, buffer: &mut Vec<u8>) {
            let len = s.len() as u16;
            buffer.extend_from_slice(&len.to_be_bytes());
            buffer.extend_from_slice(s.as_bytes());
        }

        write_string(&self.node_id, &mut buffer);
        write_string(&self.node_ip, &mut buffer);
        buffer.extend_from_slice(&self.node_port.to_be_bytes());
        buffer.extend_from_slice(&self.slots.0.to_be_bytes());
        buffer.extend_from_slice(&self.slots.1.to_be_bytes());
        buffer.push(self.role);
        buffer.push(self.state);
        buffer.extend_from_slice(&self.config_epoch.to_be_bytes());

        buffer
    }

    pub fn deserialize(data: &[u8]) -> Self {
        let mut index = 0;

        // Helper para strings
        fn read_string(data: &[u8], index: &mut usize) -> String {
            let len = u16::from_be_bytes([data[*index], data[*index + 1]]) as usize;
            *index += 2;
            let s = String::from_utf8(data[*index..*index + len].to_vec()).unwrap();
            *index += len;
            s
        }

        let node_id = read_string(data, &mut index);
        let node_ip = read_string(data, &mut index);
        let node_port = u16::from_be_bytes([data[index], data[index + 1]]);
        let slots_0 = u16::from_be_bytes([data[index], data[index + 1]]);
        index += 2;
        let slots_1 = u16::from_be_bytes([data[index], data[index + 1]]);
        index += 2;
        let role = data[index];
        index += 1;
        let state = data[index];
        index += 1;
        let config_epoch = u64::from_be_bytes([
            data[index],
            data[index + 1],
            data[index + 2],
            data[index + 3],
            data[index + 4],
            data[index + 5],
            data[index + 6],
            data[index + 7],
        ]);
        index += 8;

        KnownNode {
            node_id,
            node_ip,
            node_port,
            slots: (slots_0, slots_1),
            role,
            state,
            config_epoch,
        }
    }
}

pub fn get_node_ip_for_slot(
    slot: u16,
    known_nodes: &Arc<RwLock<HashMap<NodeId, KnownNode>>>,
) -> Option<SocketAddr> {
    let known_nodes_aux = known_nodes.read().unwrap();
    for (_node_id, neighbor) in known_nodes_aux.iter() {
        println!("Neigbour {:?}, slot {:?}", neighbor, slot);
        if neighbor.contains(&slot) {
            // Assuming KnownNode has `ip` and `port` fields similar to NodeSettings
            let addr_str = format!("{}:{}", neighbor.node_ip, neighbor.node_port);
            if let Ok(addr) = addr_str.parse() {
                return Some(addr);
            }
        }
    }
    None
}
