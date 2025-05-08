use rustidocs::network::tcp_client::TcpClient;
use std::io::{self, Write};

fn main() {
    let client = TcpClient::new("127.0.0.1:12345".to_string());  // Puerto viejo 6379
    if let Some(mut stream) = client.connect() {
        println!("Conectado al servidor.");

        loop {
            print!("> ");
            io::stdout().flush().unwrap();
            let mut input = String::new();
            io::stdin().read_line(&mut input).unwrap();

            let input = input.trim();
            if input == "salir" {
                break;
            }

            TcpClient::send_message(&mut stream, input);
            TcpClient::receive_message(&mut stream);
        }
    }
}
