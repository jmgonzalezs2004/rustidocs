use rustidocs::command::Instruction;
use rustidocs::command::command_executor::CommandExecutor;
use rustidocs::network::RespMessage;
use rustidocs::network::connection_handler::Handler;
use rustidocs::storage::data_store::DataStore;
use std::sync::mpsc;
use std::sync::mpsc::Sender;
use std::thread;
use rustidocs::command::types::Command;
use rustidocs::pubsub::channel_manager::ChannelManager;
use crate::mpsc::Receiver;

fn main() {
    // Crear el canal de instrucciones
    let (instruction_sender, instruction_receiver) =
        mpsc::channel::<(String, Instruction, Sender<RespMessage>)>();

    // Crear el canal para comunicación pub/sub
    let (pubsub_sender, pubsub_receiver): (
        Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
        Receiver<(String, Command, Sender<String>, Sender<RespMessage>)>,
    ) = mpsc::channel();

    // Inicializar y ejecutar el command_executor en un hilo separado
    thread::spawn(move || {
        let db = DataStore::new();
        let mut executor = CommandExecutor::new(db, instruction_receiver, pubsub_sender);
        executor.run();
    });

    // Inicializar y ejecutar el channel_manager en un hilo separado
    thread::spawn(move || {
        let mut channel_manager = ChannelManager::new(pubsub_receiver);
        channel_manager.run();
    });

    // Inicializar el Handler con el sender de instrucciones
    let handler = Handler::new(instruction_sender, "127.0.0.1:12345".parse().unwrap());
    handler.init();
}
