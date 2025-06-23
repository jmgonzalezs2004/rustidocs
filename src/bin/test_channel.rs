use std::net::TcpStream;
use std::io::Write;

fn main(){
    let mut x = TcpStream::connect("127.0.0.1:7001").unwrap();
    x.write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$3\r\nlol\r\n").unwrap();
    x.write_all(b"*3\r\n$7\r\nPUBLISH\r\n$3\r\nlol\r\n+loool\r\n").unwrap();

}
