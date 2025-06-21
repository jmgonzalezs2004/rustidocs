use crate::cluster::state::flags::NodeFlags;
use crate::cluster::types::{Epoch, NodeId, SlotRange, TimeStamp};
use crate::cluster::utils::system_time_to_i64;
use std::io::{Cursor, Read};
use std::net::SocketAddr;
use std::time::SystemTime;

#[derive(Debug)]
pub struct GossipMessage {
    ping_id: String, // TODO MANEJAR SERIALIZER
    pong_id: String, // TODO IDEM
    sender_id: NodeId,
    sender_ip: String,
    sender_port: u16,
    sender_slots: SlotRange,
    config_epoch: Epoch,
    flags: NodeFlags,
    sender_entry: GossipEntry,
    entries: Vec<GossipEntry>,
}

impl GossipMessage {
    pub fn new(
        ping_id: String,
        pong_id: String,
        sender_id: NodeId,
        sender_ip: String,
        sender_port: u16,
        sender_slots: SlotRange,
        config_epoch: Epoch,
        flags: NodeFlags,
        entries: Vec<GossipEntry>,
    ) -> Self {
        let sender_entry = GossipEntry::new(
            sender_id.clone(),
            sender_ip.clone(),
            sender_port,
            sender_slots,
            config_epoch,
            flags.clone(),
            system_time_to_i64(SystemTime::now()),
        );
        GossipMessage {
            ping_id,
            pong_id,
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            config_epoch,
            flags,
            sender_entry,
            entries,
        }
    }

    pub fn get_ping_id(&self) -> String {
        self.ping_id.clone()
    }

    pub fn get_pong_id(&self) -> String {
        self.pong_id.clone()
    }

    pub fn get_entries(&self) -> Vec<GossipEntry> {
        self.entries.clone()
    }

    pub fn get_sender_id(&self) -> String {
        self.sender_id.to_string()
    }

    pub fn get_sender_entry(&self) -> GossipEntry {
        self.sender_entry.clone()
    }

    // TODO: Eliminar si no hacen falta
    /*pub fn get_sender_ip(&self) -> String {
        self.sender_ip.to_string()
    }*/

    pub fn get_sender_addr(&self) -> SocketAddr {
        format!("{}:{}", self.sender_ip, self.sender_port+10000).parse().unwrap() // Ver de donde seteo ese sender_port
    }

    /*pub fn get_sender_slots(&self) -> SlotRange {
        self.sender_slots
    }

    pub fn get_config_epoch(&self) -> Epoch {
        self.config_epoch
    }*/

    pub fn serialize(&self) -> Vec<u8> {
        let mut res = Vec::new();

        let ping_id_bytes = self.ping_id.as_bytes();
        let ping_id_len = ping_id_bytes.len() as u16;
        res.extend_from_slice(&ping_id_len.to_be_bytes());
        res.extend_from_slice(ping_id_bytes);

        let pong_id_bytes = self.pong_id.as_bytes();
        let pong_id_len = pong_id_bytes.len() as u16;
        res.extend_from_slice(&pong_id_len.to_be_bytes());
        res.extend_from_slice(pong_id_bytes);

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

        res.extend_from_slice(&self.config_epoch.to_be_bytes());

        res.extend_from_slice(&self.flags.to_be_bytes());

        res.extend(&self.sender_entry.serialize());

        let entries_len = self.entries.len() as u16;
        res.extend_from_slice(&entries_len.to_be_bytes());
        for entry in &self.entries {
            res.extend(entry.serialize());
        }

        res
    }

    /// Crea un GossipMessage a partir de un buffer serializado
    pub fn from_bytes(mut data: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor::new(&mut data);

        let mut len_ping_id_buf = [0u8; 2];
        cursor
            .read_exact(&mut len_ping_id_buf)
            .map_err(|_| "ping_id len err")?;
        let ping_id_len = u16::from_be_bytes(len_ping_id_buf) as usize;

        let mut ping_id_bytes = vec![0u8; ping_id_len];
        cursor
            .read_exact(&mut ping_id_bytes)
            .map_err(|_| "ping_id len err")?;
        let ping_id = String::from_utf8(ping_id_bytes).map_err(|_| "ping_id len str err")?;

        let mut len_pong_id_buf = [0u8; 2];
        cursor
            .read_exact(&mut len_pong_id_buf)
            .map_err(|_| "pong_id len err")?;
        let pong_id_len = u16::from_be_bytes(len_pong_id_buf) as usize;

        let mut pong_id_bytes = vec![0u8; pong_id_len];
        cursor
            .read_exact(&mut pong_id_bytes)
            .map_err(|_| "pong_id len err")?;
        let pong_id = String::from_utf8(pong_id_bytes).map_err(|_| "pong_id len str err")?;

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

        let mut config_epoch_buf = [0u8; 8];
        cursor
            .read_exact(&mut config_epoch_buf)
            .map_err(|_| "epoch")?;
        let config_epoch = u64::from_be_bytes(config_epoch_buf);

        let mut flag_buf = [0u8; 1];
        cursor.read_exact(&mut flag_buf).map_err(|_| "role")?;
        let flag = u8::from_be_bytes(flag_buf);
        let mut flags = NodeFlags::new();
        flags.set(flag);

        let sender_entry = GossipEntry::from_bytes(&mut cursor).map_err(|_| "sender entry")?;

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
            config_epoch,
            flags,
            sender_entry,
            entries,
        })
    }
}

#[derive(Debug, Clone)]
pub struct GossipEntry {
    // TODO: Incluir el resto después
    // TODO: falta epoch normal
    node_id: NodeId,
    node_ip: String,
    node_port: u16,
    config_epoch: Epoch,
    slots: SlotRange,
    flags: NodeFlags,
    //last_ping_sent: TimeStamp, // TODO: Revisar si al final deja de importar.
    last_pong_received: TimeStamp,
}

impl GossipEntry {
    pub fn new(
        node_id: String,
        node_ip: String,
        node_port: u16,
        slots: SlotRange,
        config_epoch: Epoch,
        flags: NodeFlags,
        last_pong_received: TimeStamp,
    ) -> Self {
        GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            flags,
            last_pong_received,
        }
    }

    pub fn get_id(&self) -> NodeId {
        self.node_id.clone()
    }

    pub fn set_id(&mut self, node_id: NodeId) {
        self.node_id = node_id;
    }

    pub fn get_ip(&self) -> String {
        self.node_ip.clone()
    }

    pub fn set_ip(&mut self, ip: String) {
        self.node_ip = ip;
    }

    pub fn get_port(&self) -> u16 {
        self.node_port
    }

    pub fn set_port(&mut self, port: u16) {
        self.node_port = port;
    }

    pub fn set_slots(&mut self, slots: SlotRange) {
        self.slots = slots;
    }

    pub fn get_slots(&self) -> SlotRange {
        self.slots
    }

    pub fn set_flags(&mut self, role: u8) {
        self.flags.set(role);
    }

    pub fn set_config_epoch(&mut self, cepoch: Epoch) {
        self.config_epoch = cepoch;
    }

    pub fn get_config_epoch(&self) -> Epoch {
        self.config_epoch
    }

    pub fn get_state(&self) -> u8 {
        self.flags.get_state()
    }

    pub fn get_last_pong_time(&self) -> TimeStamp {
        self.last_pong_received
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

        res.extend_from_slice(&self.flags.to_be_bytes()); // Agrega 2 de u8

        res.extend_from_slice(&self.last_pong_received.to_be_bytes()); // 8 de u8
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

        let mut config_epoch_buf = [0u8; 8];
        reader
            .read_exact(&mut config_epoch_buf)
            .map_err(|_| "config epoch buf")?;
        let config_epoch = u64::from_be_bytes(config_epoch_buf);

        let mut flag_bytes = [0u8; 1];
        reader
            .read_exact(&mut flag_bytes)
            .map_err(|_| "role bytes")?;
        let flag = u8::from_be_bytes(flag_bytes);

        let mut flags = NodeFlags::new();
        flags.set(flag);

        let mut last_pong_buf = [0u8; 8];
        reader
            .read_exact(&mut last_pong_buf)
            .map_err(|_| "last_pong_buf")?;
        let last_pong_received = TimeStamp::from_be_bytes(last_pong_buf);

        Ok(GossipEntry {
            node_id,
            node_ip,
            node_port,
            slots,
            config_epoch,
            flags,
            last_pong_received,
        })
    }
}
