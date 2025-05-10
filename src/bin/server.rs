use rustidocs::command::Instruction;
use rustidocs::command::command_executor::CommandExecutor;
use rustidocs::logs::aof_logger::AofLogger;
use rustidocs::network::RespMessage;
use rustidocs::network::connection_handler::Handler;
use rustidocs::storage::data_store::DataStore;
use std::sync::mpsc::Sender;
use std::sync::{mpsc};
use std::thread;

fn main() {
    // TODO: Hardcodeados -> acá debería cargarse el config file para setear cositas
    let logs_path = "./logs.aof";
    let loglevel = 3;
    let role = "M";

    let logger = AofLogger::new(logs_path.to_string(), loglevel, role); // Logger incia con su hilo receiver

    // Crear el canal de instrucciones
    let (instruction_sender, instruction_receiver) =
        mpsc::channel::<(Instruction, Sender<RespMessage>)>();
    let instruction_logger = logger.clone();
    // Inicializar y ejecutar el command_executor en un hilo separado
    thread::spawn(move || {
        let db = DataStore::new(); // o como se inicialice tu DataStore
        let mut executor = CommandExecutor::new(db, instruction_receiver, instruction_logger);
        executor.run();
    });

    let client_logger = logger.clone();
    // Inicializar el Handler con el sender de instrucciones
    let mut handler = Handler::new(
        instruction_sender,
        "127.0.0.1:12345".parse().unwrap(),
        client_logger,
    );
    handler.init();
}
