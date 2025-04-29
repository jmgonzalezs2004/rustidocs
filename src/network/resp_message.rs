pub enum RespMessage {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>), // Puede ser `None` para una cadena nula
    Array(Vec<RespMessage>),
}
