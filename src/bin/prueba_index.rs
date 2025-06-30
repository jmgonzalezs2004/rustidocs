use std::{sync::mpsc::Receiver, thread::sleep};

use rustidocs::app::client::client_index::ClientIndex;

fn main(){

    let (mut index,receiver) = ClientIndex::new("127.0.0.1:7001","","");

    index.add_doc("LOL".to_string(),rustidocs::app::index::document::DocType::Text);

    index.refresh();

    sleep(std::time::Duration::from_millis(2000));

    let doc = receiver.try_recv().unwrap();

    println!("{:?}",doc);

    
}