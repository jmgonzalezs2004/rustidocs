use crate::app::client::client_input::ClientInput;
use crate::app::client::client_output::ClientOutput;
use crate::app::network::redis_parser::contenido_to_message;
use crate::app::network::redis_parser::read_resp_bulk_string;
use crate::app::network::redis_parser::read_resp_simple_string;
use crate::app::network::redis_parser::sub_to_channel;
use crate::app::operation::generic::Applicable;
use crate::app::operation::generic::Instruction;
use crate::app::operation::generic::ParsableBytes;
use crate::app::operation::generic::Transformable;
use crate::app::client::client_data::Client;
use crate::network::resp_parser::parse_resp_line;
use std::sync::mpsc::Sender;
use std::thread;
use std::io::BufReader;
use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc::{channel, Receiver};
use std::thread::JoinHandle;
use crate::app::network::header::Message;

pub struct ClientThread
{
    _input_join: JoinHandle<()>,
    _output_join: JoinHandle<()>,
}

impl ClientThread {
    pub fn init<D, O>(
        client_id:u64,
        redis_stream:&mut TcpStream,
        channel_name:String,
    ) -> Result<(Client<D,O>, Receiver<Instruction<O>>),String>
    where
        O: Applicable<D> + Transformable + Clone + ParsableBytes + Send + 'static,
            D: Clone + ParsableBytes,

    {   
    let _ = redis_stream.write_all( &sub_to_channel(&channel_name));
    let init_message = Message::<D, O>::Init(client_id).message_to_pub(&channel_name);
    println!("El init message es {}",init_message);
    let _ = redis_stream.write_all(&init_message.to_bytes()); 
    let (data,version) = get_state::<D, O>(client_id, redis_stream).unwrap();
    
    let (input,receiver) = init_input::<D, O>(&redis_stream, client_id);
    let (output,sender) = init_output::<D, O>(&redis_stream, channel_name, client_id);

    let client = Client::new(data,sender.clone(),version,client_id);
    
    // ACA HAY QUE MANEJAR THREADS PERO BUENO
    Self{
        _input_join: input,
        _output_join: output,
    };

    Ok((client,receiver))
    }
}


fn init_input<D,O>(socket: &TcpStream, client_id:u64, ) -> (JoinHandle<()>,Receiver<Instruction<O>>)
where
    O: Clone + ParsableBytes + Send + 'static,
    D: Clone + ParsableBytes,

{
    let (sender, receiver) = channel();
    let socket_clone = socket.try_clone().unwrap();
    let join = thread::spawn(move || {
        let mut input: ClientInput<D, O> = ClientInput::new(socket_clone, sender, client_id);
        input.run();
    });

    return (join, receiver);
}   

fn init_output<D,O>(socket: &TcpStream,channel_name:String, client_id:u64, ) -> (JoinHandle<()>,Sender<Instruction<O>>)
where
    O: Clone + ParsableBytes + Send + 'static,
    D: ParsableBytes,

{
    let (sender, receiver) = channel();
    let socket_clone = socket.try_clone().unwrap();
    let join = thread::spawn(move || {
        let mut input: ClientOutput<D, O> = ClientOutput::new(socket_clone, receiver, channel_name,client_id);
        input.run();
    });

    return (join, sender);
}   


 fn get_state<D, O>(
        client_id: u64,
        stream: &mut TcpStream,
    ) -> Result<(D, u64), String>
    where
        O: Clone + ParsableBytes,
        D: Clone + ParsableBytes,
    {
        let mut reader: BufReader<TcpStream> = BufReader::new(stream.try_clone().unwrap());
        loop {
            println!("Client: Voy a leer");
            match parse_resp_line(&mut reader) {
            Err(e) => {
                eprintln!("Error leyendo del socket: {}", e);
                println!("Client: Entró en rama Err de parse_resp_line");
                return Err("Error leyendo del socket".to_string())
            }
            Ok(contenido) => {
                println!("Client: Entró en rama Ok de parse_resp_line");
                if let Some(message) = contenido_to_message::<D,O>(contenido) {
                println!("Client: contenido_to_message devolvió Some");
                match message {
                    Message::State(data, version, id) => {
                    println!("Client: Entró en rama Message::State");
                    if id == client_id {
                        println!("Client: id coincide con client_id, retornando Ok");
                        return Ok((data, version));
                    } else {
                        println!("Client: id NO coincide con client_id, continuando");
                        continue;
                    }
                    }
                    _ => {
                    println!("Client: Message no es State, continuando");
                    continue;
                    }
                }
                } else {
                println!("Client: contenido_to_message devolvió None, continuando");
                continue;
                }
            }
            }
        }
    }


