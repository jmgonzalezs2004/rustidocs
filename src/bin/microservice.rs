use std::sync::mpsc::channel;

use rustidocs::app::{microservice::service::Service, operation::text::TextOperation};

fn main(){
    let (x,y ) = channel();
    let mut servicio: Service<String,TextOperation> = Service::new("doc".to_string(), "doc".to_string(), "doc".to_string(), "127.0.0.1:7001".to_string(),x).unwrap();
    servicio.run();
}
