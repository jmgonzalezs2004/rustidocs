use crate::{app::operation::generic::ParsableBytes, client_lib::cluster_manager::{self, ClusterManager}, network::RespMessage};
use crate::app::microservice::document::Document;

/// Key donde se almacenan los documentos creados
const DOC_KEY: &str = "INDEX";
// Nombre del canal donde opera Index
const INDEX_CHANNEL: &str = "INDEX";

type Documents = Vec<Document>;

impl ParsableBytes for Documents {
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        // Guardamos la cantidad de documentos como u32 (4 bytes, little endian)
        bytes.extend(&(self.len() as u32).to_le_bytes());
        for doc in self {
            let doc_bytes = doc.to_bytes();
            // Guardamos el tamaño del documento como u32 (4 bytes, little endian)
            bytes.extend(&(doc_bytes.len() as u32).to_le_bytes());
            bytes.extend(doc_bytes);
        }
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<(Self, usize)> {
        let mut offset = 0;
        if bytes.len() < 4 {
            return None;
        }
        let len = u32::from_le_bytes(bytes[offset..offset + 4].try_into().ok()?) as usize;
        offset += 4;
        let mut docs = Vec::with_capacity(len);
        for _ in 0..len {
            if bytes.len() < offset + 4 {
                return None;
            }
            let doc_size = u32::from_le_bytes(bytes[offset..offset + 4].try_into().ok()?) as usize;
            offset += 4;
            if bytes.len() < offset + doc_size {
                return None;
            }
            let (doc, used) = Document::from_bytes(&bytes[offset..offset + doc_size])?;
            docs.push(doc);
            offset += used;
        }
        Some((docs, offset))
    }
}


pub struct Index{
    cluster: ClusterManager,
    docs: Vec<Document>,
}

impl Index{
    pub fn new(cluster_manager:ClusterManager)-> Self{
        Self{
            cluster: cluster_manager,
            docs: Vec::new(),
        }      
    }

    pub fn run(&mut self){
        // Empiezo seteando los documentos
        if let Some(documents) = self.get_docs(){
            self.docs = documents;
        }


    }

    fn add_doc(&mut self, doc: Document){
        self.docs.push(doc);        
    }

    fn remove_doc(&mut self,doc_name: String){
        for i in 0..self.docs.len() {
            if self.docs[i].get_name() == doc_name {
                self.docs.remove(i);
                break;
            }
        }
    }

    fn set_docs(&mut self){
        let docs_bytes = self.docs.to_bytes();
        self.cluster.set(DOC_KEY, &docs_bytes); // Manejar este caso
    }

    fn get_docs(&mut self) -> Option<Documents> {
        match self.cluster.get(DOC_KEY).ok()? {
            RespMessage::BulkString(Some(content)) => {
                let (documents, _) = Documents::from_bytes(&content)?;
                Some(documents)
            }
            _ => None,
        }
    }
}
