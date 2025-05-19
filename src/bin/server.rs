use rustidocs::{
    command::{Instruction, command_executor::CommandExecutor},
    config::node_settings::NodeSettings,
    logs::aof_logger::AofLogger,
    network::{RespMessage, connection_handler::Handler},
    pubsub::channel_manager::ChannelManager,
    storage::{DataStore, DiskLoader, SnapshotManager},
};
use std::{
    env,
    io::{self, Error, Write},
    sync::{
        Arc, RwLock,
        mpsc::{self, Sender},
    },
    thread::{self},
};

struct ServerHandler {
    //creo los handler que despues voy a usar para cerrar los hilos(guardo esa conexion, el handler)
    instruction_handler: thread::JoinHandle<()>,
    instruction_sender: Sender<(String, Instruction, Sender<RespMessage>)>,
    pubsub_handler: thread::JoinHandle<()>,
}

fn main() -> Result<(), Error> {
    let args: Vec<String> = env::args().collect();
    start_server(args)
}

fn start_server(args: Vec<String>) -> Result<(), Error> {
    let (settings, logger) = parse_config(args)?;
    let ds = load_ds(settings.clone(), logger.clone())?;

    start_ds_snapshot_manager(ds.clone(), settings.clone(), logger.clone());

    let (instruction_sender, handles) =
        start_cmd_executor(ds.clone(), settings.clone(), logger.clone());

    // Lanzar el handler de clientes en un hilo
    let client_settings = settings.clone();
    let client_logger = logger.clone();
    let client_instruction_sender = instruction_sender.clone();
    thread::spawn(move || {
        start_client_handler(client_settings, client_logger, client_instruction_sender);
    });

    // Lanzar el CLI en otro hilo
    start_server_cli(settings.clone(), logger.clone(), handles);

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
) -> (
    Sender<(String, Instruction, Sender<RespMessage>)>,
    ServerHandler,
) {
    let (instruction_sender, instruction_receiver) =
        mpsc::channel::<(String, Instruction, Sender<RespMessage>)>();

    let (pubsub_sender, pubsub_receiver) = mpsc::channel();

    let instruction_logger = logger.clone();
    let instruction_ds = ds.clone();
    let instruction_settings = settings.clone();

    let instruction_handler = thread::spawn(move || {
        let mut executor = CommandExecutor::new(
            instruction_ds,
            instruction_receiver,
            instruction_settings,
            instruction_logger,
            pubsub_sender,
        );
        executor.run();
    });

    let pubsub_handler = thread::spawn(move || {
        let mut channel_manager = ChannelManager::new(pubsub_receiver);
        channel_manager.run();
    });

    (
        instruction_sender.clone(),
        ServerHandler {
            instruction_handler,
            instruction_sender: instruction_sender,
            pubsub_handler,
        },
    )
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

fn start_server_cli(_: Arc<NodeSettings>, logger: Arc<AofLogger>, handles: ServerHandler) {
    println!("server-cli alpha");

    loop {
        print!("> ");
        io::stdout().flush().unwrap();
        let mut input = String::new();
        if io::stdin().read_line(&mut input).is_ok() {
            if input.trim() == "shutdown".to_string() {
                println!("Shutting down... waiting for threads");
                
                // Genero comandos auxiliar que no se van a usar, solo para poder mandar msg.
                let ins_aux = Instruction::try_from(RespMessage::Array(vec![
                    RespMessage::SimpleString("GET".to_string()),
                    RespMessage::SimpleString("none".to_string()),
                ]))
                .unwrap();
                let (tx_aux, _) = mpsc::channel::<RespMessage>();
                handles
                    .instruction_sender
                    .send(("".to_string(), ins_aux, tx_aux))
                    .expect("TODO: panic message");
                let _ = handles.instruction_handler.join();
                println!("intento pubsub");
                let _ = handles.pubsub_handler.join();
                logger.shutdown();
                println!("All threads joined. Bye!");
                break;
            }
        }
    }
}
