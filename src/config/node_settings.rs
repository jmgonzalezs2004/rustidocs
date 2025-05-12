pub struct NodeSettings {
    // TODO: Add settings props
}

impl NodeSettings {
    // TODO: TODO
    pub fn new() -> Self {
        Self {}
    }

    pub fn get_snapshot_path() -> String {
        "./dump,rdb".to_string()
    }
}
