use std::sync::mpsc::channel;

use rustidocs::{app::microservice::index::Index, client_lib::cluster_manager::ClusterManager};


fn main(){
    let cluster = ClusterManager::new("127.0.0.1:7001".to_string(),"".to_string(),"".to_string()).unwrap();
    println!("Cree el cluster");
    let mut x = Index::new(cluster);
    x.run();
}
