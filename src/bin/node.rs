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

    let mut node = ClusterNode::new(initial_settings?)
        .map_err(|e| Error::new(io::ErrorKind::Other, format!("{}", e)))?;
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
    // TODO: Cuando se implemente la posibilidad de cambio de role, las settings van a tener que
    // ser un ARC. lo mismo con el cambio del destino del
    let settings = NodeConfigs::new(&args[1])
        .map_err(|e| Error::new(io::ErrorKind::Other, format!("{}", e)))?;
    Ok(settings)
}
