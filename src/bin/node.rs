use rustidocs::cluster::cluster_node::ClusterNode;
use rustidocs::config::node_configs::NodeConfigs;
use std::io::Error;
use std::{env, io};

fn main() -> Result<(), Error> {
    let args: Vec<String> = env::args().collect();
    start_node(args)
}

fn start_node(args: Vec<String>) -> Result<(), Error> {
    let known_node = if args.len() > 2 {
        Some(args[2].clone())
    } else {
        None
    };
    let initial_settings = parse_config(args);

    let mut node = ClusterNode::new(initial_settings?);
    node.start(known_node)
        .map_err(|e| Error::new(io::ErrorKind::Other, format!("{}", e)))?;
    Ok(())
}

fn parse_config(args: Vec<String>) -> Result<NodeConfigs, Error> {
    if args.len() < 1 {
        return Err(Error::new(
            io::ErrorKind::Other,
            "No config file found. Server shutting down",
        ));
    }
    let settings_res = NodeConfigs::new(&args[1]);
    if let Err(e) = settings_res {
        return Err(e);
    }
    let settings = settings_res?;
    Ok(settings)
}
