use std::fs::File;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::sync::Arc;

#[derive(Clone)]
pub struct NodeSettings {
    // TODO: Add settings props
    ip: String,
    port: String,
    role: String, // Por ahora todos son masters, "M".
    clients_limit: i64,
    //size_limit: i64,
    snapshot_interval: i64,
    snapshot_k_changes: i64,
    snapshot_file: String,
    snapshot_path: String,
    log_file: String,
    log_level: String,
}

impl NodeSettings {
    pub fn new(path: &String) -> Result<Arc<Self>, std::io::Error> {
        let config_file = File::open(path)?;
        let reader = BufReader::new(config_file);

        // Default settings
        let mut ip = "127.0.0.1".to_string();
        let mut port = "6379".to_string();
        let role = "M".to_string();
        let mut clients_limit = 5; // TODO: Cambiar después de probar
        //let mut size_limit = 1024 * 1024 * 1024;
        let mut snapshot_interval = 900;
        let mut snapshot_k_changes = 15;
        let mut snapshot_file = "dump.rdb".to_string();
        let mut snapshot_path = "./".to_string();
        let mut log_file = "redis.log".to_string();
        let mut log_level = "notice".to_string();

        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let setting = line.split_whitespace().collect::<Vec<&str>>();
            match setting[0] {
                "bind" => ip = setting[1].to_string(),
                "port" => port = setting[1].to_string(),
                "maxclients" => clients_limit = setting[1].parse::<i64>().unwrap(),
                //"maxmemory" => size_limit = setting[1].parse::<i64>().unwrap(),
                "save" => {
                    snapshot_interval = setting[1].parse::<i64>().unwrap();
                    snapshot_k_changes = setting[2].parse::<i64>().unwrap();
                }
                "dbfilename" => snapshot_file = setting[1].to_string(),
                "dir" => snapshot_path = setting[1].to_string(),
                "logfile" => log_file = setting[1].to_string(),
                "loglevel" => log_level = setting[1].to_string(),
                _ => continue,
            };
        }

        Ok(Arc::new(Self {
            ip,
            port,
            role,
            clients_limit,
            //size_limit,
            snapshot_interval,
            snapshot_k_changes,
            snapshot_file,
            snapshot_path,
            log_file,
            log_level,
        }))
    }

    pub fn get_addr(&self) -> SocketAddr {
        (self.ip.clone() + ":" + &self.port.clone())
            .parse()
            .unwrap()
    }

    pub fn get_role(&self) -> String {
        self.role.clone()
    }

    pub fn get_clients_limit(&self) -> i64 {
        self.clients_limit
    }

    pub fn get_snapshot_data(&self) -> SnapshotData {
        let path = self.snapshot_path.clone() + &self.snapshot_file.clone();
        SnapshotData::new(
            path,
            self.snapshot_interval as u64,
            self.snapshot_k_changes as u64,
        )
    }

    pub fn get_snapshot_dst(&self) -> String {
        self.snapshot_path.clone() + &self.snapshot_file.clone()
    }

    pub fn get_snapshot_interval(&self) -> u64 {
        self.snapshot_interval as u64
    }

    pub fn get_snapshot_k_changes(&self) -> u64 {
        self.snapshot_k_changes as u64
    }

    pub fn get_log_dst(&self) -> String {
        self.log_file.clone()
    }

    pub fn get_log_level(&self) -> String {
        self.log_level.clone()
    }
}

#[derive(Clone)]
pub struct SnapshotData {
    pub path: String,
    pub interval: u64,
    pub k_changes: u64,
}

impl SnapshotData {
    fn new(path: String, interval: u64, k_changes: u64) -> Self {
        Self {
            path,
            interval,
            k_changes,
        }
    }
}
