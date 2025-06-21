use crate::cluster::state::flags::NodeFlags;
use crate::cluster::types::{Epoch, NodeId, SlotRange, TimeStamp};
use crate::cluster::utils::{
    read_string_from_buffer, read_timestamp_from_buffer, read_u8_from_buffer, read_u16_from_buffer,
    read_u64_from_buffer,
};
use std::io::{Cursor, Read};
use std::net::SocketAddr;

pub static NO_PING_ID: u64 = 0;
pub static NO_PONG_ID: u64 = 0;

#[derive(Debug)]
pub struct GossipMessage {
    ping_id: u64,
    pong_id: u64,
    sender_id: NodeId,
    sender_ip: String,
    sender_port: u16,
    sender_slots: SlotRange,
    config_epoch: Epoch,
    flags: NodeFlags,
    gossip_entries: Vec<GossipEntry>,
}

impl GossipMessage {
    pub fn new(
        ping_id: u64,
        pong_id: u64,
        sender_id: NodeId,
        sender_ip: String,
        sender_port: u16,
        sender_slots: SlotRange,
        config_epoch: Epoch,
        flags: NodeFlags,
        gossip_entries: Vec<GossipEntry>,
    ) -> Self {
        GossipMessage {
            ping_id,
            pong_id,
            sender_id,
            sender_ip,
            sender_port,
            sender_slots,
            config_epoch,
            flags,
            gossip_entries,
        }
    }

    pub fn get_ping_id(&self) -> u64 {
        self.ping_id
    }

    pub fn get_pong_id(&self) -> u64 {
        self.pong_id
    }

    pub fn get_entries(&self) -> Vec<GossipEntry> {
        self.gossip_entries.clone()
    }

    pub fn get_sender_id(&self) -> String {
        self.sender_id.to_string()
    }

    // TODO: Eliminar si no hacen falta
    /*pub fn get_sender_ip(&self) -> String {
        self.sender_ip.to_string()
    }*/

    pub fn get_sender_addr(&self) -> SocketAddr {
        format!("{}:{}", self.sender_ip, self.sender_port + 10000)
            .parse()
            .unwrap() // Ver de donde seteo ese sender_port
    }

    /*pub fn get_sender_slots(&self) -> SlotRange {
        self.sender_slots
    }

    pub fn get_config_epoch(&self) -> Epoch {
        self.config_epoch
    }*/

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

        res.extend_from_slice(&self.config_epoch.to_be_bytes());

        res.extend_from_slice(&self.flags.to_be_bytes());

        res.extend(GossipEntry::serialize_vector(&self.gossip_entries));

        res
    }

    /// Crea un GossipMessage a partir de un buffer serializado
    pub fn from_bytes(mut data: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor::new(&mut data);

        let ping_id = read_u64_from_buffer(&mut cursor)?;
        let pong_id = read_u64_from_buffer(&mut cursor)?;

        let sender_id_len = read_u16_from_buffer(&mut cursor)?;
        let sender_id = read_string_from_buffer(&mut cursor, sender_id_len as usize)?;

        let sender_ip_len = read_u16_from_buffer(&mut cursor)?;
        let sender_ip = read_string_from_buffer(&mut cursor, sender_ip_len as usize)?;

        let sender_port = read_u16_from_buffer(&mut cursor)?;

        let slot_start = read_u16_from_buffer(&mut cursor)?;
        let slot_end = read_u16_from_buffer(&mut cursor)?;
        let sender_slots = (slot_start, slot_end);

        let config_epoch = read_u64_from_buffer(&mut cursor)?;

        let flag = read_u8_from_buffer(&mut cursor)?;
        let mut flags = NodeFlags::new();
        flags.set(flag);

        let entries_len = read_u16_from_buffer(&mut cursor)?;

        let mut entries = Vec::with_capacity(entries_len as usize);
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
            gossip_entries: entries,
        })
    }
}

#[derive(Debug, Clone)]
pub struct GossipEntry {
    // TODO: Incluir el resto después
    // TODO: falta epoch normal
    // TODO: Revisar si al final necesito last_ping_sent: TimeStamp.
    node_id: NodeId,
    node_ip: String,
    node_port: u16,
    config_epoch: Epoch,
    slots: SlotRange,
    flags: NodeFlags,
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

        res.extend_from_slice(&self.flags.to_be_bytes());

        res.extend_from_slice(&self.last_pong_received.to_be_bytes());
        res
    }

    pub fn serialize_vector(entries: &Vec<Self>) -> Vec<u8> {
        let entries_len = entries.len() as u16;
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&entries_len.to_be_bytes());
        for entry in entries {
            buffer.extend(entry.serialize());
        }
        buffer
    }

    pub fn from_bytes<R: Read>(reader: &mut R) -> Result<Self, String> {
        let node_id_len = read_u16_from_buffer(reader)?;
        let node_id = read_string_from_buffer(reader, node_id_len as usize)?;

        let node_ip_len = read_u16_from_buffer(reader)?;
        let node_ip = read_string_from_buffer(reader, node_ip_len as usize)?;

        let node_port = read_u16_from_buffer(reader)?;

        let slot_start_range = read_u16_from_buffer(reader)?;
        let slot_end_range = read_u16_from_buffer(reader)?;
        let slots: SlotRange = (slot_start_range, slot_end_range);

        let config_epoch = read_u64_from_buffer(reader)?;

        let flag = read_u8_from_buffer(reader)?;
        let mut flags = NodeFlags::new();
        flags.set(flag);

        let last_pong_received = read_timestamp_from_buffer(reader)? as i64;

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
