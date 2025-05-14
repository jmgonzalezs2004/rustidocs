use crate::command::types::ResponseType;

#[derive(Clone, Debug, PartialEq)]
pub enum RespMessage {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>), // Puede ser `None` para una cadena nula
    Array(Vec<RespMessage>),
    SimpleError(String),
    Boolean(bool),
    BulkError(Option<Vec<u8>>), // Puede ser `None` para un error nulo
    Null(Option<()>),           // Puede ser `None` para un valor nulo
    Doubles(f64),
    Disconnect,
}

/* TIPOS A IMPLEMENTAR:
Array(Vec<RespValue>), ya estaria??

Doubles(f64),
BigNumber(String),
*/

impl RespMessage {
    /* (Comento porque saltaba warning no usada)
    fn generate_array_response<I>(items: I) -> RespMessage
    where
        I: IntoIterator<Item = String>,
    {
        let inner = items
            .into_iter()
            .map(|item| RespMessage::BulkString(Some(item.into_bytes())))
            .collect();
        RespMessage::Array(inner)
    }
    */
    pub fn from_response(response: ResponseType) -> Self {
        match response {
            ResponseType::Str(s) if s == "OK" || s == "PONG" => RespMessage::SimpleString(s),
            ResponseType::Str(s) => RespMessage::BulkString(Some(s.into_bytes())),

            ResponseType::Int(n) => RespMessage::Integer(n as i64),
            ResponseType::List(items) => {
                let inner = items
                    .into_iter()
                    .map(|item| RespMessage::BulkString(Some(item.into_bytes())))
                    .collect();
                RespMessage::Array(inner)
            }
            ResponseType::Set(set_items) => {
                let inner = set_items
                    .into_iter()
                    .map(|item| RespMessage::BulkString(Some(item.into_bytes())))
                    .collect();
                RespMessage::Array(inner)
            }
            ResponseType::Null(_) => RespMessage::Null(None),
        }
    }

    pub fn error(msg: String) -> Self {
        RespMessage::Error(msg)
    }

    pub fn as_bytes(&self) -> Vec<u8> {
        match self {
            RespMessage::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),
            RespMessage::Error(e) => format!("-{}\r\n", e).into_bytes(),
            RespMessage::Integer(n) => format!(":{}\r\n", n).into_bytes(),
            RespMessage::BulkString(Some(bs)) => {
                format!("${}\r\n", bs.len())
                    .into_bytes()
                    .into_iter()
                    .chain(bs.clone())
                    .chain(b"\r\n".to_vec())
                    .collect()
            }
            RespMessage::BulkString(None) => b"-1\r\n".to_vec(),
            RespMessage::Array(arr) => {
                let mut out = format!("*{}\r\n", arr.len()).into_bytes();
                for item in arr {
                    out.extend(item.as_bytes());
                }
                out
            }
            RespMessage::SimpleError(e) => format!("-{}\r\n", e).into_bytes(),
            RespMessage::Boolean(b) => {
                format!("{}{}\r\n", if *b { '+' } else { '-' }, "").into_bytes()
            }
            RespMessage::BulkError(None) => b"-1\r\n".to_vec(),
            RespMessage::BulkError(Some(bs)) => format!("{}\r\n", bs.len())
                .into_bytes()
                .into_iter()
                .chain(bs.clone())
                .chain(b"\r\n".to_vec())
                .collect(),
            RespMessage::Null(_option) => b"_\r\n".to_vec(),
            RespMessage::Doubles(d) => format!("!{}\r\n", d).into_bytes(),
            RespMessage::Disconnect => format!("DISCONNECT\r\n").into_bytes(),
        }
    }
}
