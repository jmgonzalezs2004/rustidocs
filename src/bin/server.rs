use rustidocs::network::TcpServer;

fn main() {
    let server = TcpServer::new("127.0.0.1:6379".to_string());
    server.start();
}
