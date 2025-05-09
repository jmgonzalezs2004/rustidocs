use std::io::Read;
use std::io::{self, BufRead, Write};
use std::net::TcpStream;

fn main() {
    // Conectarse al servidor
    let mut stream = TcpStream::connect("127.0.0.1:12345").expect("Conexión fallida");

    // Imprimir un mensaje para indicar que se espera una entrada
    println!("Conectado al servidor en 127.0.0.1:6379. Ingresa un comando:");

    // Crear un buffer para leer líneas del usuario
    let stdin = io::stdin();
    let handle = stdin.lock();

    // Leer el comando desde la consola
    for line in handle.lines() {
        let line = line.expect("Error al leer la línea");

        if line.trim().is_empty() {
            continue; // Si la línea está vacía, seguir leyendo
        }

        // Convertir la línea en un comando RESP
        let resp_message = format_resp_message(&line);
        stream
            .write_all(resp_message.as_bytes())
            .expect("Error al enviar el comando");

        // Leer y mostrar la respuesta del servidor
        let mut buffer = [0; 1024]; // Buffer para recibir la respuesta
        let bytes_read = stream
            .read(&mut buffer)
            .expect("Error al leer la respuesta");

        // Imprimir la respuesta del servidor
        println!(
            "Respuesta del servidor: {}",
            String::from_utf8_lossy(&buffer[..bytes_read])
        );

        // Imprimir un prompt nuevamente para esperar el siguiente comando
        println!("Ingresa un comando:");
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
