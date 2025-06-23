use std::{
    io::{BufReader, Write},
    net::TcpStream,
};

use crate::app::{
    microservice::control::control_service::ControlService,
    network::{
        header::{InstructionType, Message},
        redis_parser::{read_resp_bulk_string, read_resp_simple_string, sub_to_channel},
    },
    operation::generic::{Applicable, ParsableBytes, Transformable},
};


const version_to_save:u64 = 10;

#[derive(Debug)]
pub struct Service<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
    D: ParsableBytes + Clone,

{
    pub doc_name: String,
    pub doc_hash: String,
    pub doc_channel: String,
    pub redis_stream: TcpStream,
    pub control_service: ControlService<D, O>,
    pub delta_version: u64,
}

impl<D, O> Service<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
    D: ParsableBytes + Clone,

{
    pub fn new(
        doc_name: String,
        doc_hash: String,
        doc_channel: String,
        redis_address: String,
        data: D,
    ) -> Result<Self,std::io::Error>{
        let mut redis_stream = TcpStream::connect(redis_address)?;
        let mut mensaje = &sub_to_channel(&doc_channel);
        println!("Voy a enviar {:?} a redis",mensaje);
        redis_stream.write(&mensaje);
        Ok(Service {
            doc_name,
            doc_hash,
            doc_channel,
            redis_stream,
            control_service: ControlService::new(data),
            delta_version: 0,
        })
    }

    pub fn run(&mut self) {
        let mut reader = BufReader::new(self.redis_stream.try_clone().unwrap());
        read_resp_bulk_string(&mut reader); // Leo el succesefully

        loop {
            println!("SERVER: Voy a leer");
            match read_resp_simple_string(&mut reader) {
                Err(ref e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    println!("Socket cerrado por el servidor.");
                    break;
                }
                Err(e) => {
                    eprintln!("Error leyendo del socket: {}", e);
                    break;
                }
                Ok(contenido) => {
                    if let Some(message) = Message::<D, O>::resp_to_message(&contenido) {
                        match message {
                            Message::Instruction(instruction_type, instruction) => {
                                match instruction_type {
                                    // Ignora las responses propias
                                    InstructionType::Response => {
                                        continue;
                                    }
                                    // Aplica las instrucciones recibidas
                                    InstructionType::Request => {
                                        let instruction = self
                                            .control_service
                                            .apply_operation(instruction)
                                            .unwrap();
                                        let response: Message<D, O> =
                                            Message::create_response(instruction);
                                        let pub_message =
                                            response.message_to_pub(&self.doc_channel);
                                        self.redis_stream.write_all(&pub_message).unwrap();

                                        if self.delta_version >= version_to_save{
                                            self.delta_version = 0;
                                            self.save_data();
                                        }
                                        else{
                                            self.delta_version += 1;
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
                    } else {
                        eprintln!("No se pudo parsear la operacion: {}", String::from_utf8_lossy(&contenido));
                    }
                }
            }
        }
    }

    fn save_data(&mut self){
        let mut resp: Vec<u8> = Vec::new();
        let data = self.control_service.data.to_bytes();
        resp.extend_from_slice(b"*3\r\n");
        resp.extend_from_slice(b"$7\r\nPUBLISH\r\n");
        resp.extend_from_slice(format!("${}\r\n", self.doc_channel.len()).as_bytes());
        resp.extend_from_slice(self.doc_channel.as_bytes());
        resp.extend_from_slice(b"\r\n");
        resp.extend_from_slice(format!("${}\r\n", data.len()).as_bytes());
        resp.extend_from_slice(&data);
        resp.extend_from_slice(b"\r\n");

       self.redis_stream.write(&resp);
    }
}


impl<D, O> Drop for Service<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
    D: ParsableBytes + Clone,
{
    fn drop(&mut self) {
        self.save_data();
    }
}
