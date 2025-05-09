use rustidocs::command::Instruction;
use rustidocs::command::command_executor::CommandExecutor;
use rustidocs::network::RespMessage;
use rustidocs::network::connection_handler::Handler;
use rustidocs::storage::data_store::DataStore;
use std::sync::mpsc;
use std::sync::mpsc::Sender;
use std::thread;

fn main() {
    // Crear el canal de instrucciones
    let (instruction_sender, instruction_receiver) =
        mpsc::channel::<(Instruction, Sender<RespMessage>)>();

    // Inicializar y ejecutar el command_executor en un hilo separado
    thread::spawn(move || {
        let db = DataStore::new(); // o como se inicialice tu DataStore
        let mut executor = CommandExecutor::new(db, instruction_receiver);
        executor.run();
    });

    // Inicializar el Handler con el sender de instrucciones
    let mut handler = Handler::new(instruction_sender, "127.0.0.1:12345".parse().unwrap());
    handler.init();
}
