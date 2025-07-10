//! Este binario inicia el microservicio de indexación.
//!
//! # Uso
//! cargo run --bin microservice

use rustidocs::{app::microservice::index::Index, client_lib::cluster_manager::ClusterManager};

fn main() {
    let cluster = ClusterManager::new(
        "127.0.0.1:7001".to_string(),
        "super".to_string(),
        "1234".to_string(),
    )
    .unwrap();
    println!("Cree el cluster");
    let mut x = Index::new(cluster);
    x.run();
}
