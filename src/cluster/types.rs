use eframe::egui::accesskit::Node;

pub type NodeId = String;

pub type SlotRange = (u16, u16);

pub type TimeStamp = i64;
pub type Epoch = u64;
// PARA ESTOS DOS STRUCTS HAY QUE IMPLEMENTAR UN PARSEO A BINARIO
// QUE ES EL PROTOCOLO DE ENVIO DE INFORMACION INTER NODAL
// NO SE USA EL PROTOCOLO RESP, SE USA PROTOCOLO BINARIO PROPIO
pub struct NodeMessage {
    // Aca irian los atributos del gossip message
    pub requestType: u8, // 0 = ping, 1 = pong, 2 = gossip
    //pub sender_id: NodeId,
    //pub entries: Vec<GossipEntry>,
    //pub timestamp: TimeStamp,
    //pub epoch: Epoch,
    pub data: Vec<u8>,  // Opcional, para enviar datos adicionales, son bits
    pub long_data: u16, // Opcional, para enviar datos adicionales, son bits
}

#[derive(Debug)]
pub struct GossipMessage {
    // Aca irian los atributos del gossip message
    pub sender_id: NodeId,
    pub entries: Vec<GossipEntry>,
    pub timestamp: TimeStamp,
    pub epoch: Epoch,
}

#[derive(Debug)]
pub struct GossipEntry {
    // Aca irian los gossip Entry
    pub node_id: NodeId,
    pub epoch: Epoch,
    // pub state: u8,
    pub last_ping_sent: Option<TimeStamp>,
    pub last_pong_received: Option<TimeStamp>,
}

impl NodeMessage {
    pub fn new(request_type: u8, data: Vec<u8>, long_data: u16) -> Self {
        NodeMessage {
            requestType: request_type,
            data,
            long_data,
        }
    }
}

impl GossipMessage {
    pub fn new(
        sender_id: NodeId,
        entries: Vec<GossipEntry>,
        timestamp: TimeStamp,
        epoch: Epoch,
    ) -> Self {
        GossipMessage {
            sender_id,
            entries,
            timestamp,
            epoch,
        }
    }
    /// Crea un GossipMessage a partir de un buffer serializado
    pub fn from_bytes(mut data: &[u8]) -> Result<Self, String> {
        use std::io::{Cursor, Read};

        let mut cursor = Cursor::new(&mut data);

        // Leer sender_id (u16 len + bytes)
        let mut len_buf = [0u8; 2];
        cursor
            .read_exact(&mut len_buf)
            .map_err(|_| "sender_id len")?;
        let sender_id_len = u16::from_be_bytes(len_buf) as usize;
        let mut sender_id_bytes = vec![0u8; sender_id_len];
        cursor
            .read_exact(&mut sender_id_bytes)
            .map_err(|_| "sender_id bytes")?;
        let sender_id = String::from_utf8(sender_id_bytes).map_err(|_| "sender_id utf8")?;

        // Leer timestamp (i64)
        let mut ts_buf = [0u8; 8];
        cursor.read_exact(&mut ts_buf).map_err(|_| "timestamp")?;
        let timestamp = i64::from_be_bytes(ts_buf);

        // Leer epoch (u64)
        let mut epoch_buf = [0u8; 8];
        cursor.read_exact(&mut epoch_buf).map_err(|_| "epoch")?;
        let epoch = u64::from_be_bytes(epoch_buf);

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
            entries,
            timestamp,
            epoch,
        })
    }
}

impl GossipEntry {
    pub fn from_bytes<R: std::io::Read>(reader: &mut R) -> Result<Self, String> {
        // node_id
        let mut len_buf = [0u8; 2];
        reader.read_exact(&mut len_buf).map_err(|_| "node_id len")?;
        let node_id_len = u16::from_be_bytes(len_buf) as usize;
        let mut node_id_bytes = vec![0u8; node_id_len];
        reader
            .read_exact(&mut node_id_bytes)
            .map_err(|_| "node_id bytes")?;
        let node_id = String::from_utf8(node_id_bytes).map_err(|_| "node_id utf8")?;

        // epoch
        let mut epoch_buf = [0u8; 8];
        reader.read_exact(&mut epoch_buf).map_err(|_| "epoch")?;
        let epoch = u64::from_be_bytes(epoch_buf);

        // last_ping_sent
        let mut flag = [0u8; 1];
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
        };

        // last_pong_received
        reader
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
        };

        Ok(GossipEntry {
            node_id,
            epoch,
            last_ping_sent,
            last_pong_received,
        })
    }
}
