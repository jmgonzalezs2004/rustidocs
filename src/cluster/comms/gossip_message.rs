use std::io::Read;
use crate::cluster::state::flags::NodeFlags;
use crate::cluster::types::{Epoch, NodeId, SlotRange};

#[derive(Debug)]
pub struct GossipMessage {
    // Aca irian los atributos del gossip message
    ping_id: u64,
    pong_id: u64,
    sender_id: NodeId,
    sender_ip: String,
    sender_port: u16,
    sender_slots: SlotRange,
    cepoch: Epoch,
    flags: [u8; 2], // [master/rep, suspect/alive/failed]
    entries: Vec<GossipEntry>,
}

impl GossipMessage {
    pub fn new(
        ping_id: u64,
        pong_id: u64,
        sender_id: NodeId,
        sender_ip: String,
        sender_port: u16,
        sender_slots: SlotRange,
        cepoch: Epoch,
        flags: [u8; 2],
        entries: Vec<GossipEntry>,
    ) -> Self {
        GossipMessage {
            ping_id,
            pong_id,
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            cepoch,
            flags,
            entries,
        }
    }
    
    pub fn get_ping_id(&self) -> u64 {
        self.ping_id
    }

    pub fn get_pong_id(&self) -> u64 {
        self.pong_id
    }
    
    pub fn get_entries(&self) -> Vec<GossipEntry> {
        self.entries.clone()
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
        
        res.extend_from_slice(&self.ping_id.to_be_bytes());
        res.extend_from_slice(&self.pong_id.to_be_bytes());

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
        
        let mut ping_id_buf = [0u8; 8];
        cursor.read_exact(&mut ping_id_buf).map_err(|_| "ping_id err")?;
        let ping_id = u64::from_be_bytes(ping_id_buf);

        let mut pong_id_buf = [0u8; 8];
        cursor.read_exact(&mut pong_id_buf).map_err(|_| "ping_id err")?;
        let pong_id = u64::from_be_bytes(pong_id_buf);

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
            ping_id,
            pong_id,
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
    flag: NodeFlags,
    //pub last_ping_sent: Option<TimeStamp>,
    //pub last_pong_received: Option<TimeStamp>,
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
        flag: NodeFlags,
    ) -> Self {
        GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            state,
            role,
            flag,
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
        
        res.extend_from_slice(&self.flag.to_be_bytes());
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
        reader.read_exact(&mut ip_buf).map_err(|_| "node_id len")?;
        let node_ip_len = u16::from_be_bytes(ip_buf);
        let mut node_ip_bytes = vec![0u8; node_ip_len as usize];
        reader
            .read_exact(&mut node_ip_bytes)
            .map_err(|_| "node_id bytes2")?;
        let node_ip = String::from_utf8(node_ip_bytes).map_err(|_| "node_ip utf8")?;
        let mut port_buf = [0u8; 2];
        reader.read_exact(&mut port_buf).map_err(|_| "node_port")?;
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
        let config_epoch = u64::from_be_bytes(cepoch_buf);

        let mut state_buf = [0u8; 1];
        reader.read_exact(&mut state_buf).map_err(|_| "state buf")?;
        let state = u8::from_be_bytes(state_buf);

        let mut role_bytes = [0u8; 1];
        reader
            .read_exact(&mut role_bytes)
            .map_err(|_| "role bytes")?;
        let role = u8::from_be_bytes(role_bytes);
        
        let mut flag_buf = [0u8; 2];
        reader.read_exact(&mut flag_buf).map_err(|_| "flag buf")?;
        let aux = u16::from_be_bytes(flag_buf);
        let mut flag = NodeFlags::new();
        flag.set(aux);

        Ok(GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            state,
            role,
            flag,
        })
    }
}