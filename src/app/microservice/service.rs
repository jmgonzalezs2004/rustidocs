use std::{
    io::{BufReader, Write, Read},
    net::TcpStream, sync::mpsc::Sender,
};
use std::io::BufRead;
use crate::{app::{
    microservice::{control::control_service::ControlService, control_instructions::ControlInstruction},
    network::{
        header::{InstructionType, Message},
        redis_parser::{contenido_to_message, sub_to_channel},
    }, operation::generic::{Applicable, ParsableBytes, Transformable}
}, network::{resp_parser::parse_resp_line, RespMessage}};
use crate::network::resp_parser::RespParserError;
use crate::security::tls_lite::TlsClientStream;
use crate::security::tls_lite::TlsClientConfig;

const VERSION_TO_SAVE:u64 = 1;

// Enum para manejar diferentes tipos de streams
#[derive(Debug)]
enum RedisStream {
    Tcp(TcpStream),
    Tls(TlsClientStream),
}

impl Read for RedisStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            RedisStream::Tcp(stream) => stream.read(buf),
            RedisStream::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for RedisStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            RedisStream::Tcp(stream) => stream.write(buf),
            RedisStream::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            RedisStream::Tcp(stream) => stream.flush(),
            RedisStream::Tls(stream) => stream.flush(),
        }
    }
}

impl RedisStream {
    fn try_clone(&self) -> std::io::Result<RedisStream> {
        match self {
            RedisStream::Tcp(stream) => {
                stream.try_clone().map(RedisStream::Tcp)
            },
            RedisStream::Tls(_) => {
                // TlsClientStream no implementa try_clone, así que devolvemos un error
                Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "TLS streams cannot be cloned"))
            }
        }
    }
}

#[derive(Debug)]
pub struct Service<D, O>
where
    O: Applicable<D> + Transformable + Clone + ParsableBytes,
    D: ParsableBytes + Clone + Default + std::fmt::Debug,

{
    pub doc_name: String,
    pub doc_hash: String,
    pub doc_channel: String,
    pub redis_stream: RedisStream,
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

        // Conexion inicial al address - CON TLS para encriptación bidireccional
        let tcp_stream = TcpStream::connect(redis_address)?;
        let client_config = TlsClientConfig::new("localhost".to_string());
        let tls_stream = TlsClientStream::new(tcp_stream, client_config)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, format!("TLS error: {}", e)))?;
        let mut redis_stream = RedisStream::Tls(tls_stream);

        // Modularizar de aca la parte de la data
        let data: Option<D> = get_data_from_stream(&mut redis_stream, doc_name.to_string());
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
        Ok(Service {
            doc_name,
            doc_hash,
            doc_channel,
            redis_stream,
            control_service: ControlService::new(data),
            delta_version: 0,
            state_sender,
        })
    }

    pub fn run(&mut self) {
        println!("Server: Entro a run");        
        // Como TlsClientStream no soporta try_clone, vamos a usar el stream directamente
        let mut reader = BufReader::new(&mut self.redis_stream);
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
                                        
                                        // Liberamos el borrow de reader antes de escribir
                                        drop(reader);
                                        self.redis_stream.write_all(&pub_message).unwrap();
                                        // Recreamos el reader
                                        reader = BufReader::new(&mut self.redis_stream);
                                         println!("La envie ");

                                        if self.delta_version >= VERSION_TO_SAVE{
                                            println!("Trato de guardar");
                                            self.delta_version = 0;
                                            // Liberamos el borrow de reader antes de llamar save_data
                                            drop(reader);
                                            self.save_data();
                                            // Recreamos el reader
                                            reader = BufReader::new(&mut self.redis_stream);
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
                                
                                // Liberamos el borrow de reader antes de escribir
                                drop(reader);
                                self.redis_stream.write_all(&pub_message).unwrap();
                                // Recreamos el reader
                                reader = BufReader::new(&mut self.redis_stream);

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

fn get_data_from_stream<D>(stream: &mut RedisStream, doc_name: String) -> Option<D>
where D: ParsableBytes {
    stream.write_all(&get_data_resp(doc_name)).ok()?; // Se llama al get
    let mut reader = BufReader::new(stream);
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

    // Formato RESP para: GET <doc_name>
    resp.extend_from_slice(b"*2\r\n");
    resp.extend_from_slice(b"$3\r\nGET\r\n");
    resp.extend_from_slice(format!("${}\r\n", doc_name.len()).as_bytes());
    resp.extend_from_slice(doc_name.as_bytes());
    resp.extend_from_slice(b"\r\n");

    resp
}