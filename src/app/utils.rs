use crate::cluster::types::DEFAULT_BUFFER_SIZE;
use crate::network::RespMessage;
use crate::network::resp_parser::parse_resp_line;
use crate::parser::response_parser::format_resp_message;
use std::io::{BufReader, Error, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

/// Conecta al usuario al nodo como cliente, retorna el stream y un booleano
/// indicando, `true` si el usuario es escritura o `false` si es de solo lectura.
pub fn connect_to_cluster(
    address: String,
    username: String,
    password: String,
) -> Result<(TcpStream, bool), Error> {
    let stream = TcpStream::connect(address);
    thread::sleep(Duration::from_millis(150)); // Espero que la conexión se inicie

    if let Ok(mut stream) = stream {
        // Autentico
        let auth_cmd = format!("AUTH {} {}", username, password);
        let cmd = format_resp_message(auth_cmd.as_str()).unwrap();
        stream.write_all(cmd.as_bytes())?;
        stream.flush()?;

        // Reviso
        let mut buffer = [0; DEFAULT_BUFFER_SIZE];
        match stream.read(&mut buffer) {
            Ok(n) => {
                let mut reader = BufReader::new(&buffer[..n]);
                let res = parse_resp_line(&mut reader).unwrap();
                match res {
                    RespMessage::SimpleString(msg) => {
                        println!("\x1b[32m[AUTH] Autenticado\x1b[0m");
                        if msg == "Usuario logeado correctamente - WRITE" {
                            Ok((stream, true))
                        } else {
                            Ok((stream, false))
                        }
                    }
                    _ => {
                        println!("\x1b[31m[AUTH] Usuario y/o contraseña incorrectos\x1b[0m");
                        Err(Error::new(ErrorKind::Other, "Error al autenticar"))
                    }
                }
            }
            Err(_) => {
                println!("[AUTH] Error al recibir respuesta");
                Err(Error::new(
                    ErrorKind::Other,
                    "Error al recibir respuesta de logueo",
                ))
            }
        }
    } else {
        println!("Error al conectar");
        Err(Error::new(ErrorKind::Other, "Error al conectar"))
    }
}
