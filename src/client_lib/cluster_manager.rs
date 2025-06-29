use std::{collections::HashMap, io::{BufReader, Error, Write, Read}, net::TcpStream};

use crate::network::{resp_parser::parse_resp_line, RespMessage};
use crate::security::crypto::EncryptedStream;
use crate::security::tls_lite::{TlsClientStream, TlsClientConfig};

// Trait personalizado para streams que implementan Read y Write
trait StreamIO: Read + Write + Send {}

impl StreamIO for TcpStream {}
impl StreamIO for EncryptedStream {}
impl StreamIO for TlsClientStream {}

#[derive(Debug)]
pub enum ClusterError{
    GetKeyIsEmpty,
    GetInvalidData,
    InvalidRedisResponse,
    TcpConectionError,
    NotSubscribedToChannel,
    TlsError(String),
    CryptoError(String),
}

/// Struct encargado de la conexion con un cluster de redis
pub struct ClusterManager{
    // Place Holder de 1 solo nodo proximamente se deberian  tener mas
    active_node: Box<dyn StreamIO>,
    node_address: String,
    subscribe_channels: HashMap<String, Box<dyn StreamIO>>,
    _user: String,
    _password: String,
    encryption_enabled: bool,
    encryption_type: EncryptionType,
}

#[derive(Debug, Clone)]
pub enum EncryptionType {
    None,
    Simple,
    Tls,
}

impl ClusterManager{

    /// Se le pasa la ip a 1 nodo del cluster,
    /// Devuelve error si no se pudo conectar.
    pub fn new(address: String, user: String, password: String) -> Result<Self, Error>{
        let node_stream = TcpStream::connect(&address)?;

        Ok(Self{
            active_node: Box::new(node_stream),
            node_address: address,
            subscribe_channels: HashMap::new(),
            _user: user,
            _password: password,
            encryption_enabled: false,
            encryption_type: EncryptionType::None,
        })
    }

    /// Crea una nueva conexión con encriptación simple
    pub fn new_with_encryption(
        address: String, 
        user: String, 
        password: String,
        key: Vec<u8>,
    ) -> Result<Self, ClusterError> {
        let node_stream = TcpStream::connect(&address)
            .map_err(|_| ClusterError::TcpConectionError)?;

        let encrypted_stream = EncryptedStream::with_key(node_stream, key);

        Ok(Self{
            active_node: Box::new(encrypted_stream),
            node_address: address,
            subscribe_channels: HashMap::new(),
            _user: user,
            _password: password,
            encryption_enabled: true,
            encryption_type: EncryptionType::Simple,
        })
    }

    /// Crea una nueva conexión con encriptación simple y clave aleatoria
    pub fn new_with_random_encryption(
        address: String, 
        user: String, 
        password: String,
        key_length: usize,
    ) -> Result<Self, ClusterError> {
        let node_stream = TcpStream::connect(&address)
            .map_err(|_| ClusterError::TcpConectionError)?;

        let encrypted_stream = EncryptedStream::with_random_key(node_stream, key_length);

        Ok(Self{
            active_node: Box::new(encrypted_stream),
            node_address: address,
            subscribe_channels: HashMap::new(),
            _user: user,
            _password: password,
            encryption_enabled: true,
            encryption_type: EncryptionType::Simple,
        })
    }

    /// Crea una nueva conexión con TLS simplificado
    pub fn new_with_tls(
        address: String, 
        user: String, 
        password: String,
        server_name: String,
    ) -> Result<Self, ClusterError> {
        let node_stream = TcpStream::connect(&address)
            .map_err(|_| ClusterError::TcpConectionError)?;

        let client_config = TlsClientConfig::new(server_name);
        let tls_stream = TlsClientStream::new(node_stream, client_config)
            .map_err(|e| ClusterError::TlsError(format!("Error en handshake TLS: {}", e)))?;

        Ok(Self{
            active_node: Box::new(tls_stream),
            node_address: address,
            subscribe_channels: HashMap::new(),
            _user: user,
            _password: password,
            encryption_enabled: true,
            encryption_type: EncryptionType::Tls,
        })
    }

    pub fn get(&mut self,key: &str) -> Result<Vec<u8>,ClusterError>{
        let resp = create_get(key);
        self.active_node.write_all(&resp)
            .map_err(|_| ClusterError::TcpConectionError)?;

        self.get_response()
    }

    pub fn set(&mut self, key:&str, value: &[u8]) -> Result<(),ClusterError>{
        let resp = create_set(key,value);
        self.active_node.write_all(&resp)
            .map_err(|_| ClusterError::TcpConectionError)?;

        self.set_response()
    }

    pub fn read_channel(&mut self,_channel:&str) -> Result<Vec<u8>,ClusterError>{
        Ok(Vec::new())
    }

    pub fn publish(&mut self, channel:&str, _value: &[u8]) -> Result<(),ClusterError>{
        if self.subscribe_channels.contains_key(channel){
            Ok(())
        }
        else{
            return Err(ClusterError::NotSubscribedToChannel)
        }
    }
  
    pub fn subscribe(&mut self, channel: &str) -> Result<(),ClusterError>{
        let address = self.node_address.clone();
        let stream = self.create_stream(&address)?;
        self.subscribe_channels.insert(channel.to_string(), stream);

        Ok(())
    }

    pub fn unsubscribe(&mut self, _channel: String) -> Result<(),ClusterError>{
        Ok(())
    }

    fn create_stream(&mut self, address:&str) -> Result<Box<dyn StreamIO>, ClusterError>{
        match TcpStream::connect(address){
            Ok(stream) => {
                match self.encryption_type {
                    EncryptionType::None => Ok(Box::new(stream)),
                    EncryptionType::Simple => {
                        // Para canales suscritos, usar encriptación simple con clave aleatoria
                        let encrypted_stream = EncryptedStream::with_random_key(stream, 32);
                        Ok(Box::new(encrypted_stream))
                    },
                    EncryptionType::Tls => {
                        // Para canales suscritos, usar TLS
                        let client_config = TlsClientConfig::new("localhost".to_string());
                        let tls_stream = TlsClientStream::new(stream, client_config)
                            .map_err(|e| ClusterError::TlsError(format!("Error en handshake TLS: {}", e)))?;
                        Ok(Box::new(tls_stream))
                    }
                }
            },
            Err(_) => Err(ClusterError::TcpConectionError),
        }
    }

    fn get_response(&mut self)  -> Result<Vec<u8>,ClusterError>{
            let mut reader = BufReader::new(&mut self.active_node);
            if let Ok(message) = parse_resp_line(&mut reader) {
                match message{
                    RespMessage::Null(_) => Err(ClusterError::GetKeyIsEmpty),
                    RespMessage::BulkString(Some(data)) => Ok(data),
                    _ => Err(ClusterError::GetInvalidData),
                }
            }
            else{
                Err(ClusterError::InvalidRedisResponse)
            }
    }

    fn set_response(&mut self) -> Result<(),ClusterError> {
        Ok(())
    }

    /// Verifica si la encriptación está habilitada
    pub fn is_encryption_enabled(&self) -> bool {
        self.encryption_enabled
    }

    /// Obtiene el tipo de encriptación
    pub fn get_encryption_type(&self) -> &EncryptionType {
        &self.encryption_type
    }

    /// Cambia la clave de encriptación (solo para encriptación simple)
    pub fn change_encryption_key(&mut self, _new_key: Vec<u8>) -> Result<(), ClusterError> {
        match self.encryption_type {
            EncryptionType::Simple => {
                // Nota: Esta es una implementación simplificada
                // En una implementación real, necesitarías manejar el cambio de clave
                Err(ClusterError::CryptoError("Cambio de clave no implementado".to_string()))
            },
            _ => Err(ClusterError::CryptoError("Cambio de clave solo disponible para encriptación simple".to_string())),
        }
    }
}

    #[allow(dead_code)]
    fn create_publish(channel:&str, argument: &[u8]) -> Vec<u8>{
        let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"*3\r\n");
        resp.extend_from_slice(b"$7\r\nPUBLISH\r\n");
        resp.extend_from_slice(format!("${}\r\n", channel.len()).as_bytes());
        resp.extend_from_slice(channel.as_bytes());
        resp.extend_from_slice(b"\r\n");
        resp.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        resp.extend_from_slice(&argument);
        resp.extend_from_slice(b"\r\n");

        resp
    }
       

  fn create_set(key:&str,argument: &[u8]) -> Vec<u8>{
        let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"*3\r\n");
        resp.extend_from_slice(b"$3\r\nSET\r\n");
        resp.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
        resp.extend_from_slice(key.as_bytes());
        resp.extend_from_slice(b"\r\n");
        resp.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        resp.extend_from_slice(&argument);
        resp.extend_from_slice(b"\r\n");

        resp
    }

    fn create_get(key: &str) -> Vec<u8>{
        let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"*2\r\n");
        resp.extend_from_slice(b"$3\r\nGET\r\n");
        resp.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
        resp.extend_from_slice(key.as_bytes());
        resp.extend_from_slice(b"\r\n");

        resp
    }
