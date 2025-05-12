use rustidocs::command::Instruction;
use rustidocs::command::command_executor::CommandExecutor;
use rustidocs::logs::aof_logger::AofLogger;
use rustidocs::network::RespMessage;
use rustidocs::network::connection_handler::Handler;
use rustidocs::storage::deserializer::deserialize_db;
use rustidocs::storage::{DiskLoader, SnapshotManager};
use std::sync::mpsc;
use std::sync::mpsc::Sender;
use std::thread;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // TODO: Hardcodeados -> acá debería cargarse el config file para setear cositas
    let logs_path = "./logs.aof";
    let rdb_path = "./dump.rdb";
    let loglevel = 3;
    let role = "M";

    let logger = AofLogger::new(logs_path.to_string(), loglevel, role); // Logger incia con su hilo receiver

    // Crear el canal de instrucciones
    let (instruction_sender, instruction_receiver) =
        mpsc::channel::<(Instruction, Sender<RespMessage>)>();
    let instruction_logger = logger.clone();
    // Inicializar y ejecutar el command_executor en un hilo separado
    let loader = DiskLoader::new(rdb_path);
    let db = loader.load()?;
    let exec_db = db.clone();
    thread::spawn(move || {
        //let db =DataStore::new(); // o como se inicialice tu DataStore
        let mut executor =
            CommandExecutor::new(exec_db, instruction_receiver, instruction_logger, 5);
        executor.run();
    });

    let snap_db = db.clone();
    let snap_logger = logger.clone();
    let mut snapshotter = SnapshotManager::new(Duration::from_secs(100), snap_db, snap_logger);
    snapshotter.start();

    let client_logger = logger.clone();
    // Inicializar el Handler con el sender de instrucciones
    let mut handler = Handler::new(
        instruction_sender,
        "127.0.0.1:12345".parse().unwrap(),
        client_logger,
    );
    handler.init();
    Ok(())
}
