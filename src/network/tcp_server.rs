use std::net::TcpListener;
use std::io::{BufReader, BufRead};
use crate::network::nodo::Nodo;

pub fn run_basic_server() {
    // enlazamos el listener
    let listener = TcpListener::bind("0.0.0.0:6379").unwrap();
    let nodo: Nodo = Nodo::new(listener.local_addr().unwrap());

    // aceptamos una conexión entrante
    let (client_stream, _socket_addr) = listener.accept().unwrap();

    // envolvemos el stream en un BufferedReader
    let reader = BufReader::new(client_stream);
    let mut lines = reader.lines();

    // leemos línea a línea
    loop {
        match lines.next() {
            Some(Ok(line)) => {
                println!("Recibido: {:?}", line);
                println!("Puerto del nodo en el que estas: {:?}", nodo.tiene_slot(),);
            }
            Some(Err(e)) => {
                eprintln!("Error al leer línea: {}", e);
                break;
            }
            None => {
                println!("Conexión cerrada o no hay más datos.");
                break;
            }
        }
    }
}
