use rustidocs::{
    command::{Instruction, command_executor::CommandExecutor},
    config::node_settings::NodeSettings,
    logs::aof_logger::AofLogger,
    network::{RespMessage, connection_handler::Handler},
    storage::{DataStore, DiskLoader, SnapshotManager},
    command::types::Command,
    pubsub::channel_manager::ChannelManager,
};
use std::{
    io::{self, Error, Write},
    sync::{Arc, RwLock, mpsc, mpsc::Sender, mpsc::Receiver},
    {env, thread},
};

fn main() -> Result<(), Error> {
    let args: Vec<String> = env::args().collect();
    start_server(args)
}

fn start_server(args: Vec<String>) -> Result<(), Error> {
    // TODO: Si las settings van a quedar estáticas hasta el reinicio del sv -> Sacar Arc de las settings.
    let (settings, logger) = parse_config(args)?;
    let ds = load_ds(settings.clone(), logger.clone())?;

    start_ds_snapshot_manager(ds.clone(), settings.clone(), logger.clone());
    start_server_cli(settings.clone(), logger.clone()); // TODO: debe cerrar todos los demás hilos. y client handler lo bloquea...
    let instruction_sender = start_cmd_executor(ds.clone(), settings.clone(), logger.clone());
    start_client_handler(settings.clone(), logger.clone(), instruction_sender);
    Ok(())
}

fn parse_config(args: Vec<String>) -> Result<(Arc<NodeSettings>, Arc<AofLogger>), Error> {
    if args.len() < 1 {
        return Err(Error::new(
            io::ErrorKind::Other,
            "No config file found. Server shutting down",
        ));
    }
    // TODO: Cuando se implemente la posibilidad de cambio de role, las settings van a tener que
    // ser un ARC. lo mismo con el cambio del destino del
    let settings_res = NodeSettings::new(&args[1]);
    if let Err(e) = settings_res {
        return Err(e);
    }
    let settings = settings_res?;
    let logger = AofLogger::new(settings.clone()); // Aunque se use config set, logger no cambia path hasta el próximo reinicio.
    Ok((settings, logger))
}

fn load_ds(
    settings: Arc<NodeSettings>,
    logger: Arc<AofLogger>,
) -> Result<Arc<RwLock<DataStore>>, Error> {
    let loader = DiskLoader::new(settings, logger);
    loader.load()
}

fn start_ds_snapshot_manager(
    ds: Arc<RwLock<DataStore>>,
    settings: Arc<NodeSettings>,
    logger: Arc<AofLogger>,
) {
    let snap_db = ds.clone();
    let snap_logger = logger.clone();
    let snap_settings = settings.clone();
    let mut snapshotter = SnapshotManager::new(snap_db, snap_settings, snap_logger);
    snapshotter.start();
}

fn start_cmd_executor(
    ds: Arc<RwLock<DataStore>>,
    settings: Arc<NodeSettings>,
    logger: Arc<AofLogger>,
) -> Sender<(String, Instruction, Sender<RespMessage>)> {
    let (instruction_sender, instruction_receiver) =
        mpsc::channel::<(String, Instruction, Sender<RespMessage>)>();

    let (pubsub_sender, pubsub_receiver): (
        Sender<(String, Command, Sender<String>, Sender<RespMessage>)>,
        Receiver<(String, Command, Sender<String>, Sender<RespMessage>)>,
    ) = mpsc::channel();

    let instruction_logger = logger.clone();
    let instruction_ds = ds.clone();
    let instruction_settings = settings.clone();
    let _ = thread::Builder::new()
        .name("Command executor".to_string())
        .spawn(move || {
            let mut executor = CommandExecutor::new(
                instruction_ds,
                instruction_receiver,
                instruction_settings,
                instruction_logger,
                pubsub_sender,
            );
            executor.run();
        });

    // Inicializar y ejecutar el channel_manager en un hilo separado
    thread::spawn(move || {
        let mut channel_manager = ChannelManager::new(pubsub_receiver);
        channel_manager.run();
    });
    
    instruction_sender
}

fn start_client_handler(
    settings: Arc<NodeSettings>,
    logger: Arc<AofLogger>,
    instruction_sender: Sender<(String, Instruction, Sender<RespMessage>)>,
) {
    let client_logger = logger.clone();
    let handler = Handler::new(instruction_sender, settings.get_addr(), client_logger);
    handler.init();
}

fn start_server_cli(settings: Arc<NodeSettings>, logger: Arc<AofLogger>) {
    println!("server-cli alpha");
    let _ = thread::Builder::new()
        .name("server-cli".to_string())
        .spawn(move || {
            loop {
                print!("> ");
                io::stdout().flush().unwrap();
                let mut input = String::new();
                if io::stdin().read_line(&mut input).is_ok() {
                    match process_cli_input(input, &settings, &logger) {
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
            }
        });
}

fn process_cli_input(
    input: String,
    _: &Arc<NodeSettings>,
    logger: &Arc<AofLogger>,
) -> Result<(), ()> {
    let input = input.trim();
    match input {
        "shutdown" => {
            logger.shutdown();
            Err(())
        }
        _ => {
            println!("Command {} not recognized", input);
            Ok(())
        }
    }
}
