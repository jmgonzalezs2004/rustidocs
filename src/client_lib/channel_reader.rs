use std::{io::{BufRead, BufReader}, net::TcpStream};

use crate::network::{resp_parser::{parse_resp_line, RespParserError}, RespMessage};
/*
pub struct ChannelReader{
    channel_socket: TcpStream,
    channel_reader: BufReader<TcpStream>,
}

impl ChannelReader{
    pub fn new(channel_socket: TcpStream){
        let mut reader = BufReader::new(channel_socket);

    }

    pub fn read(&mut self) -> RespMessage{
            parse_resp_line(&mut self.channel_reader).unwrap_or_else(op)
    }
}
 */