use crate::command::types::ResponseType;

pub enum RespMessage {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>), // Puede ser `None` para una cadena nula
    Array(Vec<RespMessage>),
    Null(),
}

impl RespMessage {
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

    pub fn from_response(response: ResponseType) -> Self {
        match response {
            ResponseType::Str(s) => RespMessage::BulkString(Some(s.into_bytes())),
            ResponseType::Int(n) => RespMessage::Integer(n as i64),
            ResponseType::List(items) => Self::generate_array_response(items),
            ResponseType::Set(set_items) => Self::generate_array_response(set_items),
            ResponseType::Null(_) => RespMessage::Null(),
        }
    }

    fn generate_bulk_string(bs: &Vec<u8>) -> Vec<u8> {
        format!("${}\r\n", bs.len())
            .into_bytes()
            .into_iter()
            .chain(bs.clone())
            .chain(b"\r\n".to_vec())
            .collect()
    }

    fn generate_array_string(arr: &Vec<RespMessage>) -> Vec<u8> {
        let mut out = format!("*{}\r\n", arr.len()).into_bytes();
        for item in arr {
            out.extend(item.as_bytes());
        }
        out
    }

    pub fn as_bytes(&self) -> Vec<u8> {
        match self {
            RespMessage::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),
            RespMessage::Error(e) => format!("-{}\r\n", e).into_bytes(),
            RespMessage::Integer(n) => format!(":{}\r\n", n).into_bytes(),
            RespMessage::BulkString(Some(bs)) => Self::generate_bulk_string(bs),
            RespMessage::BulkString(None) => b"$-1\r\n".to_vec(),
            RespMessage::Array(arr) => Self::generate_array_string(arr),
            RespMessage::Null() => b"$_\r\n".to_vec(),
        }
    }
}
