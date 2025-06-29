use std::net::TcpStream;
use std::io::{Read, Write};
use std::time::Duration;

fn main() {
    println!("=== Diagnóstico del Cluster ===");
    
    // Verificar conectividad básica
    check_basic_connectivity();
    
    // Verificar formato de mensajes
    check_message_format();
    
    println!("=== Fin del diagnóstico ===");
}

fn check_basic_connectivity() {
    println!("\n1. Verificando conectividad básica...");
    
    let nodes = vec![
        ("node_1", "127.0.0.1:7001"),
        ("node_2", "127.0.0.1:7002"), 
        ("node_3", "127.0.0.1:7003"),
    ];
    
    for (name, addr) in nodes {
        match TcpStream::connect(addr) {
            Ok(mut stream) => {
                stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                println!("✓ {} ({}) - Conectado", name, addr);
                
                // Intentar leer algunos bytes para ver si hay datos
                let mut buffer = [0u8; 1024];
                match stream.read(&mut buffer) {
                    Ok(n) if n > 0 => {
                        println!("  - Datos recibidos: {} bytes", n);
                        println!("  - Primeros bytes: {:?}", &buffer[..std::cmp::min(n, 16)]);
                    }
                    Ok(0) => println!("  - Conexión cerrada por el servidor"),
                    Ok(_) => println!("  - No hay datos disponibles"),
                    Err(e) => println!("  - Error leyendo: {}", e),
                }
            }
            Err(e) => {
                println!("✗ {} ({}) - Error: {}", name, addr, e);
            }
        }
    }
}

fn check_message_format() {
    println!("\n2. Verificando formato de mensajes...");
    
    // Crear un mensaje de prueba
    let test_message = create_test_message();
    println!("Mensaje de prueba creado: {} bytes", test_message.len());
    println!("Estructura del mensaje:");
    println!("  - node_id_len: {} bytes", 2);
    println!("  - node_id: 'node_1' ({} bytes)", "node_1".len());
    println!("  - node_ip_len: {} bytes", 2);
    println!("  - node_ip: '127.0.0.1' ({} bytes)", "127.0.0.1".len());
    println!("  - src_port: {} bytes", 2);
    println!("  - request_type: {} bytes", 1);
    println!("  - payload_len: {} bytes", 2);
    println!("  - payload: {} bytes", test_message.len() - 11 - "node_1".len() - "127.0.0.1".len());
}

fn create_test_message() -> Vec<u8> {
    let mut message = Vec::new();
    
    // node_id_len (u16)
    let node_id = "node_1";
    message.extend_from_slice(&(node_id.len() as u16).to_be_bytes());
    
    // node_id
    message.extend_from_slice(node_id.as_bytes());
    
    // node_ip_len (u16)
    let node_ip = "127.0.0.1";
    message.extend_from_slice(&(node_ip.len() as u16).to_be_bytes());
    
    // node_ip
    message.extend_from_slice(node_ip.as_bytes());
    
    // src_port (u16)
    message.extend_from_slice(&7001u16.to_be_bytes());
    
    // request_type (u8)
    message.push(0); // GOSSIP_TYPE
    
    // payload_len (u16)
    let payload = b"test payload";
    message.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    
    // payload
    message.extend_from_slice(payload);
    
    message
}