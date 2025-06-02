use rustidocs::{
    cluster::cluster_node::ClusterNode,
    config::node_settings::NodeSettings,
};
use std::{env, error::Error, sync::Arc};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: {} <config_path> [ip:port nodo conocido]", args[0]);
        std::process::exit(1);
    }

    let settings = NodeSettings::new(&args[1])?;
    let known_node = if args.len() > 2 {
        Some(args[2].clone())
    } else {
        None
    };

    let mut cluster_node = ClusterNode::new(Arc::new(settings));
    cluster_node.start(known_node)?;

    Ok(())
}
