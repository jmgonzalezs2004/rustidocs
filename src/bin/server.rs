use rustidocs::network::TcpServer;

fn main() {
    let server = TcpServer::new("127.0.0.1:12345".to_string());  // Puerto viejo 6379
    server.start();
}
