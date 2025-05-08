use crate::command::types::Command;

pub struct Instruction {
    pub instruction_type: String,
    pub arguments: Vec<String>,
}

impl Instruction {
    pub fn new(instruction_type: String, arguments: Vec<String>) -> Self {
        Self {
            instruction_type,
            arguments,
        }
    }

    pub fn to_command(&self) -> Result<Command, String> {
        match self.instruction_type.to_uppercase().as_str() {
            "SET" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for SET".to_string());
                }
                Ok(Command::Set(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                ))
            }
            "GET" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for GET".to_string());
                }
                Ok(Command::Get(self.arguments[0].clone()))
            }
            "RPUSH" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for RPUSH".to_string());
                }
                Ok(Command::Rpush(
                    self.arguments[0].clone(),
                    vec![self.arguments[1].clone()],
                ))
            }
            "LRANGE" => {
                if self.arguments.len() != 3 {
                    return Err("Wrong number of arguments for LRANGE".to_string());
                }
                let start = self.arguments[1]
                    .parse::<i64>()
                    .map_err(|_| "Invalid start index for LRANGE".to_string())?;
                let end = self.arguments[2]
                    .parse::<i64>()
                    .map_err(|_| "Invalid end index for LRANGE".to_string())?;
                Ok(Command::Lrange(
                    self.arguments[0].clone(),
                    start.try_into().unwrap(),
                    end.try_into().unwrap(),
                ))
            }
            "SADD" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for SADD".to_string());
                }
                Ok(Command::Sadd(
                    self.arguments[0].clone(),
                    vec![self.arguments[1].clone()],
                ))
            }
            "SMEMBERS" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for SMEMBERS".to_string());
                }
                Ok(Command::Smembers(self.arguments[0].clone()))
            }
            "SCARD" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for SCARD".to_string());
                }
                Ok(Command::Scard(self.arguments[0].clone()))
            }
            _ => Err(format!("Unknown command: {}", self.instruction_type)),
        }
    }
}
