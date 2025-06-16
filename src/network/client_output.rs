use super::resp_message::*;
use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use super::connection_supervisor::SupervisorInstruction;

pub struct ClientOutput {
    client_id: String,
    client_socket: TcpStream,
    responses: Receiver<RespMessage>,
    disconnect_sender: Sender<SupervisorInstruction>,
}

impl ClientOutput {
    pub fn new(
        client_id: String,
        client_socket: TcpStream,
        responses: Receiver<RespMessage>,
        disconnect_sender: Sender<SupervisorInstruction>,
    ) -> Self {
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
                    let _ = self.disconnect_sender.send(SupervisorInstruction::Terminate(self.client_id.to_string()));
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
    use std::time::Duration;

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

        // Paso 4: crear los canales y el mensaje de prueba
        let (tx, rx) = mpsc::channel();
        let (disconnect_tx, _disconnect_rx) = mpsc::channel();
        let mensaje = RespMessage::SimpleString("Hola!".to_string()); // asumimos que `as_bytes` está implementado

        // Paso 5: lanzar el ClientOutput en un hilo
        thread::spawn(move || {
            let mut client_output =
                ClientOutput::new("AAA000".to_string(), servidor, rx, disconnect_tx);
            client_output.run(); // bloquea hasta que ses cierre el canal
        });

        // Paso 6: enviar el mensaje
        tx.send(mensaje).unwrap();

        // Paso 7: leer del socket cliente
        let mut buf = [0; 128];
        let n = cliente.read(&mut buf).unwrap();

        let recibido = std::str::from_utf8(&buf[..n]).unwrap();
        assert_eq!(recibido, "+Hola!\r\n");
    }

    #[test]
    fn test_client_output_desconecta_correctamente() {
        // Paso 1: crear el listener en puerto dinámico
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // Paso 2: conectar cliente en un hilo
        let mut cliente = TcpStream::connect(addr).unwrap();

        // Paso 3: aceptar la conexión del "servidor"
        let (servidor, _) = listener.accept().unwrap();

        // Paso 4: crear el canal y canal de desconexión
        let (tx, rx) = mpsc::channel();
        let (disconnect_tx, disconnect_rx) = mpsc::channel();

        // Paso 5: crear un id para el cliente
        let client_id = "ABC123";

        // Paso 6: lanzar el ClientOutput en un hilo
        thread::spawn(move || {
            let mut client_output =
                ClientOutput::new(client_id.to_string(), servidor, rx, disconnect_tx);
            client_output.run();
        });

        // Paso 7: enviar señal de desconexión
        tx.send(RespMessage::Disconnect).unwrap();

        // Paso 7: leer del socket cliente
        let mut buf = [0; 128];
        let n = cliente.read(&mut buf).unwrap();
        let recibido = std::str::from_utf8(&buf[..n]).unwrap();

        // Verifica que se envió la desconexión
        assert_eq!(recibido, "+Desconectado con exito\r\n");
        let desconectado = disconnect_rx.recv().unwrap();

        if let SupervisorInstruction::Terminate(id) = desconectado{
            assert_eq!(id, client_id);
        }
        else{
            panic!()
        }
    }

    #[test]
    fn test_client_output_error_al_escribir_no_envia_disconnect() {
        // Paso 1: crear el listener en puerto dinámico
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // Paso 2: conectar cliente en un hilo
        let cliente = TcpStream::connect(addr).unwrap();

        // Paso 3: aceptar la conexión del "servidor"
        let (servidor, _) = listener.accept().unwrap();

        // Paso 4: crear el canal y canal de desconexión
        let (tx, rx) = mpsc::channel::<RespMessage>();
        let (disconnect_tx, disconnect_rx) = mpsc::channel::<SupervisorInstruction>();

        // Paso 5: crear un id para el cliente
        let client_id = "ERR001".to_string();

        // Paso 6: cerrar el lado del cliente para provocar un error de escritura
        drop(cliente);

        let handle = thread::spawn(move || {
            let mut client_output =
                ClientOutput::new(client_id.clone(), servidor, rx, disconnect_tx);
            client_output.run();
        });

        // Paso 6: enviar un mensaje que fallará al intentar escribir al socket cerrado
        tx.send(RespMessage::SimpleString("Probando".to_string()))
            .unwrap();
        drop(tx); // Cerrar el canal para que .iter() termine

        // Paso 7: esperar un poco para que el thread procese
        handle.join().unwrap();

        // Si se intentó enviar un disconnect, este recv() lo capturaría, pero debería fallar por timeout
        let disconnect_result = disconnect_rx.recv_timeout(Duration::from_millis(200));
        assert!(
            disconnect_result.is_err(),
            "No debería haberse enviado Disconnect"
        );
    }
}
