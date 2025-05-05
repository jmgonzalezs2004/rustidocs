use std::net::TcpStream;
use std::sync::mpsc::Receiver;
use std::io::Write;
use super::resp_message::*;
pub struct ClientOutput {
    client_socket: TcpStream,
    responses: Receiver<RespMessage>,
}

impl ClientOutput {
    pub fn new(client_socket: TcpStream, responses: Receiver<RespMessage>) -> Self {
        Self {client_socket, responses }
    }

    pub fn run(&mut self) {
        loop {
            match self.responses.recv() {
                Ok(response) => {
                    self.client_socket.write(&response.as_bytes()); //Aca hace falta manejar el error
                }
                Err(e) => {
                    println!("Error en la respuesta: {}", e);
                    break;
                }
            }
        }
    } 
}

#[cfg(test)]
mod tests {

    use super::*;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::io::Read;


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