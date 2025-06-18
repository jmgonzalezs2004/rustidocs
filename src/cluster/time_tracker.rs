use std::collections::{HashMap, LinkedList, VecDeque};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};
use crate::cluster::types::NodeId;

#[derive(Debug)]
pub struct TimeTracker {
    entries: HashMap<u64, (NodeId, Instant)>,
    aux_queue: VecDeque<u64>,
    timeout_ms: Duration,
}

impl TimeTracker {
    pub fn new(timeout_ms: u64) -> TimeTracker {
        let entries: HashMap<u64, (NodeId, Instant)> = HashMap::new();
        let aux_queue: VecDeque<u64> = VecDeque::new();
        let timeout_ms = Duration::from_millis(timeout_ms);
        
        TimeTracker {
            entries,
            aux_queue,
            timeout_ms,
        }
    }
    pub fn add_entry(&mut self, id: NodeId, ping_id: u64) {
        self.entries.insert(ping_id, (id, Instant::now()));
        self.aux_queue.push_back(ping_id);
    }
    
    pub fn verify_timeout(&mut self) -> Option<NodeId> {
        if self.entries.is_empty() {
            return None
        }
        let id_peek = self.aux_queue.front().unwrap();
        if let Some(entry) = self.entries.get(id_peek) {
            if entry.1.elapsed() > self.timeout_ms {
                let res = self.aux_queue.pop_front().unwrap();
                let aux = self.entries.remove(&res).unwrap();
                return Some(aux.0)
            }
        } else {
            self.aux_queue.pop_front(); // No encontré nada -> Ya saué antes el tracker.
        }
        None
    }
    
    pub fn remove_entry(&mut self, ping_id: u64) {
        if ping_id == 0 {
            return
        }
        self.entries.remove(&ping_id);
    }
}