use std::fs::File;
use std::io::BufRead;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::os::unix::io::FromRawFd;

fn main() {
    let mut stream = TcpStream::connect("127.0.0.1:12345").expect("Conexión fallida");
    println!("Conectado al servidor en 127.0.0.1:6379. Ingresa un comando:");

    // Reemplazo de stdin() tradicional: accedemos directamente a fd 0 -> Evitar memory still reachable
    let stdin_fd = unsafe { File::from_raw_fd(0) };
    let mut stdin = io::BufReader::new(stdin_fd);
    let mut input = String::new();

    loop {
        input.clear();
        print!("> ");
        io::stdout().flush().unwrap();

        if stdin.read_line(&mut input).is_err() {
            eprintln!("Error al leer la entrada");
            break;
        }

        let line = input.trim();
        if line.is_empty() {
            continue;
        }

        let resp_message = format_resp_message(line);
        if stream.write_all(resp_message.as_bytes()).is_err() {
            eprintln!("Error al enviar el comando");
            break;
        }

        let mut buffer = [0; 1024];
        let bytes_read = match stream.read(&mut buffer) {
            Ok(n) if n == 0 => {
                println!("El servidor cerró la conexión.");
                break;
            }
            Ok(n) => n,
            Err(_) => {
                eprintln!("Error al leer la respuesta");
                break;
            }
        };

        println!(
            "Respuesta del servidor: {}",
            String::from_utf8_lossy(&buffer[..bytes_read])
        );

        if line.eq_ignore_ascii_case("QUIT") {
            println!("Cerrando cliente...");
            break;
        }
    }
}

// Función para convertir el comando a formato RESP
fn format_resp_message(command: &str) -> String {
    let parts: Vec<&str> = command.split_whitespace().collect();
    let command_length = parts.len();

    let mut resp = format!("*{}\r\n", command_length);

    for part in parts {
        resp.push_str(&format!("${}\r\n", part.len()));
        resp.push_str(part);
        resp.push_str("\r\n");
    }

    resp
}
