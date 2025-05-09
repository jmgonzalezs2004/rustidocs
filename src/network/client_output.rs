use super::resp_message::*;
use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

pub struct ClientOutput {
    client_id: String,
    client_socket: TcpStream,
    responses: Receiver<RespMessage>,
    disconnect_sender: Sender<String>,
}

impl ClientOutput {
    pub fn new(client_id: String, client_socket: TcpStream, responses: Receiver<RespMessage>, disconnect_sender: Sender<String>) -> Self {
        Self {
            client_id,
            client_socket,
            responses,
            disconnect_sender,
        }
    }

    pub fn run(&mut self) {
        for response in self.responses.iter() {
            match response {
                RespMessage::Disconnect => {
                    let _ = self.client_socket.write(b"+Desconectado con exito\r\n");
                    let _ = self.disconnect_sender.send(self.client_id.clone());
                    break; // Terminar ejecución
                }
                _ => {
                    if let Err(e) = self.client_socket.write(&response.as_bytes()) {
                        eprintln!("Error al escribir al cliente {}: {}", self.client_id, e);
                        break; // Terminar ejecución
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use std::io::Read;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn test_client_output_envia_respuesta() {
        /*
           Para testear la conexion tcp uso un hilo,
           dejo los pasos para que no sean confusos
           y es bastante explicativo del flujo del actor

        */
        // Paso 1: crear el listener en puerto dinámico
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // Paso 2: conectar cliente en un hilo
        let mut cliente = TcpStream::connect(addr).unwrap();

        // Paso 3: aceptar la conexión del "servidor"
        let (servidor, _) = listener.accept().unwrap();

        // Paso 4: crear el canal y el mensaje de prueba
        let (tx, rx) = mpsc::channel();
        let mensaje = RespMessage::SimpleString("Hola!".to_string()); // asumimos que `as_bytes` está implementado

        // Paso 5: lanzar el ClientOutput en un hilo
        thread::spawn(move || {
            let mut client_output = ClientOutput::new(servidor, rx);
            client_output.run(); // bloquea hasta que se cierre el canal
        });

        // Paso 6: enviar el mensaje
        tx.send(mensaje).unwrap();

        // Paso 7: leer del socket cliente
        let mut buf = [0; 128];
        let n = cliente.read(&mut buf).unwrap();

        let recibido = std::str::from_utf8(&buf[..n]).unwrap();
        assert_eq!(recibido, "+Hola!\r\n");
    }
}
