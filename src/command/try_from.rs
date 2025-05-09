use crate::command::Instruction;
use crate::network::resp_message::RespMessage;
pub use std::convert::TryFrom;

impl TryFrom<RespMessage> for Instruction {
    type Error = String;

    fn try_from(msg: RespMessage) -> Result<Self, Self::Error> {
        match msg {
            RespMessage::Array(mut elements) if !elements.is_empty() => {
                let first = elements.remove(0);
                let instruction_type = match first {
                    RespMessage::SimpleString(s) => s,
                    RespMessage::BulkString(Some(bytes)) => String::from_utf8(bytes)
                        .map_err(|_| "Invalid UTF-8 in instruction name".to_string())?,
                    RespMessage::BulkString(None) => {
                        return Err("Null BulkString as instruction".to_string());
                    }
                    _ => {
                        return Err("First element must be a string as instruction name".to_string());
                    }
                };

                let mut arguments = Vec::new();
                for elem in elements {
                    let arg = match elem {
                        RespMessage::SimpleString(s) => s,
                        RespMessage::BulkString(Some(bytes)) => String::from_utf8(bytes)
                            .map_err(|_| "Invalid UTF-8 in BulkString argument".to_string())?,
                        RespMessage::BulkString(None) => "null".to_string(),
                        RespMessage::Integer(i) => i.to_string(),
                        RespMessage::Boolean(b) => b.to_string(),
                        RespMessage::Doubles(d) => d.to_string(),
                        RespMessage::Null(_) => "null".to_string(),
                        RespMessage::Error(e) | RespMessage::SimpleError(e) => format!("ERR: {e}"),
                        RespMessage::BulkError(Some(e)) => {
                            let str_err = String::from_utf8(e)
                                .map_err(|_| "Invalid UTF-8 in BulkError".to_string())?;
                            format!("ERR: {str_err}")
                        }
                        RespMessage::BulkError(None) => "ERR: null".to_string(),
                        RespMessage::Array(_) => {
                            return Err("Nested arrays not supported in arguments".to_string());
                        }
                        RespMessage::Disconnect => {
                            "DISCONNECT".to_string()
                        }
                    };
                    arguments.push(arg);
                }
                Ok(Instruction::new(instruction_type, arguments))
            },
            RespMessage::Disconnect => {
                Ok(Instruction::new("DISCONNECT".to_string(), Vec::new()))
            },
            _ => Err("Expected a non-empty Array message for Instruction".to_string()),
        }
    }
}
