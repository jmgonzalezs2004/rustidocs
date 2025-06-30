use std::{
    io::{BufReader, Write},
    net::TcpStream,
    sync::mpsc::channel,
    thread::{self, JoinHandle},
};

use crate::app::index::document::Document;
use crate::{
    app::{
        index::{document::DocType, index_instructions::IndexInstructions},
        microservice::service::Service,
        operation::{
            csv::{SpreadOperation, SpreadSheet},
            generic::ParsableBytes,
            text::TextOperation,
        },
    },
    client_lib::cluster_manager::{self, ClusterManager},
    network::{
        RespMessage,
        resp_parser::{RespParserError, parse_resp_line},
    },
};

use crate::app::index::documents::Documents;
/// Key donde se almacenan los documentos creados
const DOC_KEY: &str = "INDEX";
// Nombre del canal donde opera Index
const INDEX_CHANNEL: &str = "INDEX";

enum IndexError {
    ChannelClosed,
}

pub struct Index {
    cluster: ClusterManager,
    docs: Documents,
}

impl Index {
    pub fn new(cluster_manager: ClusterManager) -> Self {
        Self {
            cluster: cluster_manager,
            docs: Vec::new(),
        }
    }

    pub fn run(&mut self) {
        // Empiezo seteando los documentos
        if let Some(documents) = self.get_docs() {
            self.docs = documents;
        }

        let pub_sub_stream = self.cluster.subscribe(INDEX_CHANNEL).unwrap();

        // si esto da error hay que codear cambiar de channel proximament
        let result = self.run_read_channel(pub_sub_stream);
        // PLACEHOLDER
        /*let mut resp: Vec<u8> = Vec::new();

        resp.extend_from_slice(b"23\r\n");
        resp.extend_from_slice(b"$9\r\nSUBSCRIBE\r\n");
        resp.extend_from_slice(format!("${}\r\n", "INDEX".len()).as_bytes());
        resp.extend_from_slice("INDEX".as_bytes());
        resp.extend_from_slice(b"\r\n");

        self.cluster.active_node.write_all(&resp);
        let result = self.run_read_channel(self.cluster.active_node.try_clone().unwrap()); */
    }

    fn run_read_channel(&mut self, mut channel_stream: TcpStream) -> Result<(), IndexError> {
        println!("Index: Entro a run");
        let mut reader = BufReader::new(channel_stream);

        loop {
            println!("Arranco el loop de nuevo");
            println!("Index: Voy a leer");
            let contenido = match parse_resp_line(&mut reader) {
                Ok(msg) => msg,
                Err(e) => {
                    eprintln!("Error leyendo del socket: {}", e);
                    break;
                }
            };
            println!("LEO EL CONTENIDO Y ARRANCO");
            if let RespMessage::SimpleString(bytes) = contenido {
                if let Some((instruction, _)) = IndexInstructions::from_bytes(bytes.as_bytes()) {
                    match instruction {
                        IndexInstructions::CreateDoc(name, tipo) => {
                            println!("DETECTE UN CREATE DOC");

                            self.add_doc(Document::new(name, tipo));
                        }
                        IndexInstructions::RemoveDoc(name) => {
                            println!("DETECTE UN REMOVE DOC");

                            self.remove_doc(name);
                        }
                        IndexInstructions::Refresh => {
                            println!("DTECTE UN REFRESH");

                            let instruction = IndexInstructions::Docs(self.docs.clone());
                            let bytes = instruction.to_bytes();
                            println!("TRATO DE ENVIAR LSO DATOS");

                            if let Err(_) = self.cluster.publish(INDEX_CHANNEL, &bytes) {
                                break;
                            }
                            println!("Envie lso datos");
                        }
                        _ => {
                            println!("NO DETECTE NINGNA INSTRUCCION VALIDA");
                        }
                    }
                }
            }
        }
        Err(IndexError::ChannelClosed)
    }

    fn init_service(&mut self, doc: &Document) -> JoinHandle<()> {
        let (sx, rx) = channel();
        match doc.get_type() {
            DocType::Text => {
                let mut service: Service<String, TextOperation> = Service::new(
                    doc.get_name().to_string(),
                    doc.get_name().to_string(),
                    doc.get_name().to_string(),
                    "127.0.0.1:7001".to_string(),
                    sx,
                )
                .unwrap();
                thread::spawn(move || service.run())
            }
            DocType::SpreadSheet => {
                let mut service: Service<SpreadSheet, SpreadOperation> = Service::new(
                    doc.get_name().to_string(),
                    doc.get_name().to_string(),
                    doc.get_name().to_string(),
                    "127.0.0.1:7001".to_string(),
                    sx,
                )
                .unwrap();
                thread::spawn(move || service.run())
            }
        }
    }

    fn add_doc(&mut self, doc: Document) {
        self.init_service(&doc);
        self.docs.push(doc);
    }

    fn remove_doc(&mut self, doc_name: String) {
        for i in 0..self.docs.len() {
            if self.docs[i].get_name() == doc_name {
                self.docs.remove(i);
                break;
            }
        }
    }

    fn set_docs(&mut self) {
        let docs_bytes = self.docs.to_bytes();
        self.cluster.set(DOC_KEY, &docs_bytes); // Manejar este caso
    }

    fn get_docs(&mut self) -> Option<Documents> {
        if let Ok(bytes) = self.cluster.get(DOC_KEY) {
            let doc = Documents::from_bytes(&bytes)?;
            Some(doc.0)
        } else {
            None
        }
    }
}
