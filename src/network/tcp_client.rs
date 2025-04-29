use std::io::{Write, stdin};
use std::net::TcpStream;

pub fn run_basic_client() {
    match TcpStream::connect("127.0.0.1:4444") {
        Ok(mut stream) => {
            let mut input = String::new();

            loop {
                input.clear();
                println!("Escriba un mensaje para enviar al servidor:");

                if stdin().read_line(&mut input).is_ok() {
                    let _ = stream.write(input.as_bytes());
                }
            }
        }
        Err(e) => {
            eprintln!("No se pudo conectar al servidor: {}", e);
        }
    }
}
