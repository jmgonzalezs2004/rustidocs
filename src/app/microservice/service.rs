use std::{
    io::{BufReader, Write},
    net::TcpStream, sync::mpsc::Sender,
};
use std::io::BufRead;
use crate::{app::{
    index::index_instructions::IndexInstructions, microservice::{control::control_service::ControlService, control_instructions::ControlInstruction}, network::{
        header::{InstructionType, Message},
        redis_parser::{contenido_to_message, read_resp_bulk_string, read_resp_simple_string, sub_to_channel},
    }, operation::generic::{Applicable, ParsableBytes, Transformable}
}, client_lib::cluster_manager::ClusterManager, network::{resp_parser::parse_resp_line, RespMessage}};
use crate::network::resp_parser::RespParserError;

const VERSION_TO_SAVE:u64 = 1;

#[derive(Debug)]
pub struct Service<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
    D: ParsableBytes + Clone + Default + std::fmt::Debug,

{
    pub doc_name: String,
    pub doc_hash: String,
    pub doc_channel: String,
    cluster_data: ClusterManager,
    pub redis_stream: TcpStream,
    pub control_service: ControlService<D, O>,
    state_sender: Sender<ControlInstruction>,
    pub delta_version: u64,
}

impl<D, O> Service<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
    D: ParsableBytes + Clone + Default + std::fmt::Debug,

{
    pub fn new(
        doc_name: String,
        doc_hash: String,
        doc_channel: String,
        redis_address: String,
        state_sender: Sender<ControlInstruction>
    ) -> Result<Self,std::io::Error>{

        let mut cluster_data = ClusterManager::new(redis_address,"".to_string(),"".to_string()).unwrap();

        let mut data = D::default();

        if let Ok(data_get) = cluster_data.get(&doc_hash){
            (data,_) = D::from_bytes(&data_get).unwrap_or((data,0));
        }

        let sub_channel = cluster_data.subscribe(&doc_channel).unwrap();

        Ok(Service {
            doc_name,
            doc_hash,
            doc_channel,
            redis_stream: sub_channel,
            cluster_data,
            control_service: ControlService::new(data),
            delta_version: 0,
            state_sender,
        })



        /* 
        
        // Conexion inicial al address
        let mut redis_stream = TcpStream::connect(redis_address)?;

        // Modularizar de aca la parte de la data
        let data: Option<D> = get_data(&mut redis_stream, doc_name.to_string());
        let data = if data.is_none() {
            println!("No se encontro hash, se inicializa por default");
            D::default()
        } else {
            println!("Se encontro hash");
            data.unwrap()
        };
        // Aca termina la parte de la da ta

        //Aca se trata de subscribir al canal
        let mensaje = &sub_to_channel(&doc_channel);
        println!("Voy a enviar {:?} a redis",mensaje);
        redis_stream.write_all(&mensaje)?;

        // Suponemos que ya estamos subscritos y creamos la instancia
        */
    }

    pub fn run(&mut self) {
        println!("Server: Entro a run");        
        let mut reader = BufReader::new(self.redis_stream.try_clone().unwrap());
        loop {
            println!("Arranco el loop de nuevo");

            let buf = reader.fill_buf().map_err(|e| RespParserError::IoError(e.to_string())).unwrap();
            if buf.is_empty() {
                println!("Estoy Empty niggaa");
                continue;
            }
            println!("Servidor: Voy a leer");
            match parse_resp_line(&mut reader) {
                Err(e) => {
                    eprintln!("Error leyendo del socket: {}", e);
                    break;
                }
                Ok(contenido) => {
                    println!("### CONTEIDO {:?}", contenido);
                    if let Some(message) = contenido_to_message::<D, O>(contenido) {
                        match message {
                            Message::Instruction(instruction_type, instruction) => {
                                match instruction_type {
                                    InstructionType::Response => {
                                        println!("Entró en InstructionType::Response, ignorando response propia");
                                        continue;
                                    }
                                    InstructionType::Request => {
                                        println!("Entró en InstructionType::Request, aplicando instrucción recibida");
                                        let instruction = self
                                            .control_service
                                            .apply_operation(instruction)
                                            .unwrap();
                                         println!("Instruccion aplicada, estado: {:?}",self.control_service.data);
                                            println!("Instruccion aplicada,creando response");


                                        let response: Message<D, O> =
                                            Message::create_response(instruction);
                                         println!("Creo la instruccion y trato de enviarla");
                                        let pub_message =
                                            response.message_to_pub(&self.doc_channel);
                                        self.redis_stream.write_all(&pub_message).unwrap();
                                         println!("La envie ");

                                        if self.delta_version >= VERSION_TO_SAVE{
                                            println!("Trato de guardar");
                                            self.delta_version = 0;
                                            //self.save_data();
                                            println!("Ya guarde");

                                        }
                                        else{

                                            self.delta_version += 1;
                                            println!("Sumo al delta y queda {}",self.delta_version);

                                        }
                                        
                                    }
                                }
                            }
                            
                            Message::Init(client_id) => {
                                let data = self.control_service.data.clone();
                                let version = self.control_service.version;
            
                                let state: Message<D, O>= Message::State(data,version,client_id);
                                let pub_message = state.message_to_pub(&self.doc_channel);
                                self.redis_stream.write_all(&pub_message).unwrap();

                            }
                            _ => continue,
                        }
                    }
                        
                }
            }
        }
    }

 

    fn save_data(&mut self) {
        println!("SERVER PERSISTO DATA");
        let data = self.control_service.data.to_bytes();
        let mut resp: Vec<u8> = Vec::new();

        // Formato RESP para: SET <doc_name> <data>
        resp.extend_from_slice(b"*3\r\n");
        resp.extend_from_slice(b"$3\r\nSET\r\n");
        resp.extend_from_slice(format!("${}\r\n", self.doc_name.len()).as_bytes());
        resp.extend_from_slice(self.doc_name.as_bytes());
        resp.extend_from_slice(b"\r\n");
        resp.extend_from_slice(format!("${}\r\n", data.len()).as_bytes());
        resp.extend_from_slice(&data);
        resp.extend_from_slice(b"\r\n");

        println!("Se quiere enviar {:?}", resp);
       self.redis_stream.write_all(&resp).unwrap();
          
    }
}


impl<D, O> Drop for Service<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
    D: ParsableBytes + Clone + Default + std::fmt::Debug,
{
    fn drop(&mut self) {
        self.save_data();
    }
}

   fn get_data<D>(socket: &mut TcpStream,doc_name: String)->Option<D>
   where D: ParsableBytes{
        socket.write_all(&get_data_resp(doc_name)); // Se llama al get
        let mut reader = BufReader::new(socket.try_clone().unwrap());
            println!("Servidor: Voy a leer");
            match parse_resp_line(&mut reader) {
                Err(e) => {
                    eprintln!("Error leyendo del socket: {}", e);
                    return None;
                }
                Ok(contenido) => {
                    match contenido{
                        RespMessage::BulkString(Some(bytes)) => {
                            let data = D::from_bytes(&bytes)?;
                            return Some(data.0);
                        },
                        RespMessage::Null(_) => None,
                        _ => None,
                    }
                        
                    }
                }
    }

fn get_data_resp(doc_name: String) -> Vec<u8> {
        println!("PARSEO EL GET");
        let mut resp: Vec<u8> = Vec::new();

        // Formato RESP para: SET <doc_name> <data>
        resp.extend_from_slice(b"*2\r\n");
        resp.extend_from_slice(b"$3\r\nGET\r\n");
        resp.extend_from_slice(format!("${}\r\n", doc_name.len()).as_bytes());
        resp.extend_from_slice(doc_name.as_bytes());
        resp.extend_from_slice(b"\r\n");

        resp
    }