use std::{
    net::SocketAddr,
    sync::{Arc, RwLock, mpsc::Sender},
};
use std::io::Cursor;
use crate::{
    cluster::{
        comms::psync_message::PsyncMessage,
        state::node_data::NodeData,
        types::{NodeId, NodeMessage},
    },
    storage::DataStore,
};

//lo envia la replica(propone iniciar el psync), se lo manda al maestro y el maestro hace los cambios en la data store
pub fn process_psync_message(
    message: NodeMessage,
    node_data: &Arc<RwLock<NodeData>>,
    data_store: &Arc<RwLock<DataStore>>,
    output: &Sender<(NodeId, SocketAddr, Option<Vec<u8>>)>,
) -> Result<(), String> {
    let node_data_master = node_data.read().unwrap();

    if node_data_master.get_role() == 0 {
        // Not a master node, ignore the message
        return Ok(());
    }

    drop(node_data_master); // Release the read lock before processing the message
    let mut payload = message.get_payload();
    let mut cursor = Cursor::new(&mut payload);
    let psync_message = PsyncMessage::from_bytes(&mut cursor);

    let replica_node_id = psync_message.node_id.clone();

    let data_store_replica = psync_message.data_store;

    //comparo los data stores y si le falta algo, se lo agrego
    let mut updated_data_store = data_store_replica.clone();
    let master_data_store = data_store.read().unwrap();

    // Compare and update string database
    for (key, value) in &master_data_store.string_db {
        updated_data_store
            .string_db
            .insert(key.clone(), value.clone());
    }

    // Compare and update list database
    for (key, value) in &master_data_store.list_db {
        updated_data_store
            .list_db
            .insert(key.clone(), value.clone());
    }

    // Compare and update set database
    for (key, value) in &master_data_store.set_db {
        updated_data_store.set_db.insert(key.clone(), value.clone());
    }

    // Build response message with updated data store
    let node_addr = message.get_addr();

    // Create a PSYNC response message with updated data store
    let response = PsyncMessage::new(replica_node_id.clone(), updated_data_store);

    let serialized_response = response.serialize();

    // Send the updated data store back to the replica node
    if let Err(e) = output.send((replica_node_id, node_addr, Some(serialized_response))) {
        eprintln!("Failed to send PSYNC response: {}", e);
    }
    Ok(())
}
