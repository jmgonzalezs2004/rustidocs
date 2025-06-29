use crate::{app::operation::generic::ParsableBytes, client_lib::cluster_manager::{self, ClusterManager}, network::RespMessage};
use crate::app::index::document::Document;

use crate::app::index::documents::Documents;
/// Key donde se almacenan los documentos creados
const DOC_KEY: &str = "INDEX";
// Nombre del canal donde opera Index
const INDEX_CHANNEL: &str = "INDEX";

pub struct Index{
    cluster: ClusterManager,
    docs: Documents,
}

impl Index{
    pub fn new(cluster_manager:ClusterManager)-> Self{
        Self{
            cluster: cluster_manager,
            docs: Vec::new(),
        }      
    }

    pub fn run(&mut self){
        /*// Empiezo seteando los documentos
        if let Some(documents) = self.get_docs(){
            self.docs = documents;
        }*/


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

    /*fn get_docs(&mut self) -> Option<Documents> {
        match self.cluster.get(DOC_KEY).ok()? {
            RespMessage::BulkString(Some(content)) => {
                let (documents, _) = Documents::from_bytes(&content)?;
                Some(documents)
            }
            _ => None,
        }
    }*/
}
