//! Ejemplo simple para verificar la funcionalidad de encriptación

use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

// Importar nuestros módulos de seguridad
use rustidocs::security::crypto::{
    SimpleCipher, SimpleRng, EncryptedStream,
    encrypt_in_memory, decrypt_in_memory,
    encrypt_with_auth_in_memory, decrypt_with_auth_in_memory,
};
use rustidocs::security::certificates::{
    SimpleCertificate, generate_dev_certificate,
};

fn main() {
    println!("=== Verificación de Encriptación sin Librerías Externas ===\n");

    // Test 1: Encriptación básica en memoria
    test_basic_encryption();
    
    // Test 2: Streams encriptados
    test_encrypted_streams();
    
    // Test 3: Certificados
    test_certificates();
    
    println!("=== Todos los tests completados exitosamente ===");
}

fn test_basic_encryption() {
    println!("1. Verificando Encriptación Básica en Memoria");
    println!("=============================================");
    
    let key = b"test_key_32_bytes_long_key_here".to_vec();
    let original_data = b"Hello, this is a test message!";
    
    // Encriptación simple
    let encrypted = encrypt_in_memory(original_data, &key).unwrap();
    let decrypted = decrypt_in_memory(&encrypted, &key).unwrap();
    
    println!("Original: {}", String::from_utf8_lossy(original_data));
    println!("Encriptado: {:?}", encrypted);
    println!("Desencriptado: {}", String::from_utf8_lossy(&decrypted));
    println!("¿Coinciden?: {}\n", original_data == decrypted.as_slice());
    
    // Encriptación con autenticación
    let encrypted_auth = encrypt_with_auth_in_memory(original_data, &key).unwrap();
    let decrypted_auth = decrypt_with_auth_in_memory(&encrypted_auth, &key).unwrap();
    
    println!("Con autenticación:");
    println!("¿Coinciden?: {}\n", original_data == decrypted_auth.as_slice());
}

fn test_encrypted_streams() {
    println!("2. Verificando Streams Encriptados");
    println!("==================================");
    
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    
    let key = b"stream_key_32_bytes_long_key".to_vec();
    let test_data = b"Data encrypted through stream!";
    
    // Servidor en hilo separado
    let server_handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut encrypted_stream = EncryptedStream::with_key(stream, key);
        
        let mut buffer = [0u8; 1024];
        let bytes_read = encrypted_stream.read(&mut buffer).unwrap();
        let received_data = &buffer[..bytes_read];
        
        println!("Servidor recibió: {}", String::from_utf8_lossy(received_data));
        
        let response = b"Response from encrypted server!";
        encrypted_stream.write_all(response).unwrap();
        
        bytes_read
    });
    
    // Cliente
    thread::sleep(Duration::from_millis(100));
    let client_stream = TcpStream::connect(addr).unwrap();
    let mut client_encrypted = EncryptedStream::with_key(client_stream, key);
    
    client_encrypted.write_all(test_data).unwrap();
    
    let mut buffer = [0u8; 1024];
    let bytes_read = client_encrypted.read(&mut buffer).unwrap();
    let response = &buffer[..bytes_read];
    
    println!("Cliente envió: {}", String::from_utf8_lossy(test_data));
    println!("Cliente recibió: {}", String::from_utf8_lossy(response));
    
    let _server_bytes = server_handle.join().unwrap();
    println!("Comunicación encriptada exitosa!\n");
}

fn test_certificates() {
    println!("3. Verificando Certificados");
    println!("===========================");
    
    // Generar certificado de desarrollo
    let cert = generate_dev_certificate("test.localhost", 365).unwrap();
    
    println!("Certificado generado:");
    println!("  Subject: {}", cert.subject);
    println!("  Issuer: {}", cert.issuer);
    println!("  Válido: {}", cert.is_valid());
    println!("  Expira en: {} días", (cert.not_after - cert.not_before) / (24 * 60 * 60));
    
    // Serializar a PEM
    let pem_data = cert.to_pem();
    println!("\nFormato PEM generado correctamente");
    
    // Deserializar desde PEM
    let loaded_cert = SimpleCertificate::from_pem(&pem_data).unwrap();
    println!("Certificado cargado correctamente");
    println!("¿Coinciden?: {}\n", cert.subject == loaded_cert.subject);
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_basic_encryption() {
        let key = b"test_key_32_bytes_long_key".to_vec();
        let data = b"test data";
        
        let encrypted = encrypt_in_memory(data, &key).unwrap();
        let decrypted = decrypt_in_memory(&encrypted, &key).unwrap();
        
        assert_eq!(data, decrypted.as_slice());
    }
    
    #[test]
    fn test_encryption_with_auth() {
        let key = b"test_key_32_bytes_long_key".to_vec();
        let data = b"test data with auth";
        
        let encrypted = encrypt_with_auth_in_memory(data, &key).unwrap();
        let decrypted = decrypt_with_auth_in_memory(&encrypted, &key).unwrap();
        
        assert_eq!(data, decrypted.as_slice());
    }
    
    #[test]
    fn test_certificate_creation() {
        let cert = generate_dev_certificate("test.localhost", 365).unwrap();
        assert!(cert.is_valid());
        assert_eq!(cert.subject, "test.localhost");
    }
} 