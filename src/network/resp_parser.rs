use crate::command::instruction::Instruction;

pub struct RespParser;

impl RespParser {
    /// Parser provisorio -> el definitivo debe contemplar todos los casos y determinar el tipo de mensaje
    pub fn parse(message: &str) -> Option<Instruction> {
        let parts: Vec<&str> = message.trim().split_whitespace().collect();
        if parts.is_empty() {
            return None;
        }
        let instruction_type = parts[0].to_string();
        let arguments = parts[1..].iter().map(|s| s.to_string()).collect();
        Some(Instruction::new(instruction_type, arguments))
    }
}
