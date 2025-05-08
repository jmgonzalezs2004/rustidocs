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

    // Implementar método que pasa de respoMessage a Instruction

    pub fn to_command(&self) -> Result<Command, String> {
        match self.instruction_type.to_uppercase().as_str() {
            "APPEND" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for APPEND command".to_string());
                }
                Ok(Command::Append(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                ))
            }
            "DEL" => {
                if self.arguments.len() < 1 {
                    return Err("Wrong number of arguments for DEL command".to_string());
                }
                let mut aux = vec![];
                for arg in self.arguments.iter() {
                    aux.push(arg.clone());
                }
                Ok(Command::Del(aux))
            }
            "ECHO" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for ECHO command".to_string());
                }
                Ok(Command::Echo(self.arguments[0].clone()))
            }
            "SET" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for SET command".to_string());
                }
                Ok(Command::Set(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                ))
            }
            "GET" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for GET command".to_string());
                }
                Ok(Command::Get(self.arguments[0].clone()))
            }
            "GETDEL" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for GETDEL command".to_string());
                }
                Ok(Command::Getdel(self.arguments[0].clone()))
            }

            "STRLEN" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for STRLEN command".to_string());
                }
                Ok(Command::Strlen(self.arguments[0].clone()))
            }
            "GETRANGE" => {
                if self.arguments.len() != 3 {
                    return Err("Wrong number of arguments for SUBSTR command".to_string());
                }
                let start = self.arguments[1]
                    .parse::<i64>()
                    .map_err(|_| "Invalid start index for SUBSTR command".to_string())?;
                let end = self.arguments[2]
                    .parse::<i64>()
                    .map_err(|_| "Invalid end index for SUBSTR command".to_string())?;
                Ok(Command::Getrange(
                    self.arguments[0].clone(),
                    start.try_into().unwrap(),
                    end.try_into().unwrap(),
                ))
            }
            "SUBSTR" => {
                if self.arguments.len() != 3 {
                    return Err("Wrong number of arguments for SUBSTR command".to_string());
                }
                let start = self.arguments[1]
                    .parse::<i64>()
                    .map_err(|_| "Invalid start index for SUBSTR command".to_string())?;
                let end = self.arguments[2]
                    .parse::<i64>()
                    .map_err(|_| "Invalid end index for SUBSTR command".to_string())?;
                Ok(Command::Substr(
                    self.arguments[0].clone(),
                    start.try_into().unwrap(),
                    end.try_into().unwrap(),
                ))
            }
            "LLEN" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for LLEN command".to_string());
                }
                Ok(Command::Llen(self.arguments[0].clone()))
            }
            "LPOP" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for LPOP command".to_string());
                }
                let amount = self.arguments[1]
                    .parse::<i64>()
                    .map_err(|_| "Invalid amount for LPOP command".to_string())?;
                Ok(Command::Lpop(
                    self.arguments[0].clone(),
                    amount.try_into().unwrap(),
                ))
            }
            "RPOP" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for RPOP command".to_string());
                }
                let amount = self.arguments[1]
                    .parse::<i64>()
                    .map_err(|_| "Invalid amount for RPOP command".to_string())?;
                Ok(Command::Rpop(
                    self.arguments[0].clone(),
                    amount.try_into().unwrap(),
                ))
            }
            "LPUSH" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for LPUSH command".to_string());
                }
                Ok(Command::Lpush(
                    self.arguments[0].clone(),
                    vec![self.arguments[1].clone()],
                ))
            }
            "RPUSH" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for RPUSH command".to_string());
                }
                Ok(Command::Rpush(
                    self.arguments[0].clone(),
                    vec![self.arguments[1].clone()],
                ))
            }
            "LRANGE" => {
                if self.arguments.len() != 3 {
                    return Err("Wrong number of arguments for LRANGE command".to_string());
                }
                let start = self.arguments[1]
                    .parse::<i64>()
                    .map_err(|_| "Invalid start index for LRANGE command".to_string())?;
                let end = self.arguments[2]
                    .parse::<i64>()
                    .map_err(|_| "Invalid end index for LRANGE command".to_string())?;
                Ok(Command::Lrange(
                    self.arguments[0].clone(),
                    start.try_into().unwrap(),
                    end.try_into().unwrap(),
                ))
            }
            "SADD" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for SADD command".to_string());
                }
                Ok(Command::Sadd(
                    self.arguments[0].clone(),
                    vec![self.arguments[1].clone()],
                ))
            }
            "SMEMBERS" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for SMEMBERS command".to_string());
                }
                Ok(Command::Smembers(self.arguments[0].clone()))
            }
            "SCARD" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for SCARD command".to_string());
                }
                Ok(Command::Scard(self.arguments[0].clone()))
            }
            "SISMEMBER" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for SISMEMBER command".to_string());
                }
                Ok(Command::Sismember(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                ))
            }
            "SMOVE" => {
                if self.arguments.len() != 3 {
                    return Err("Wrong number of arguments for SMOVE command".to_string());
                }
                Ok(Command::SMove(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                    self.arguments[2].clone(),
                ))
            }
            "SPOP" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for SPOP command".to_string());
                }
                let amount = self.arguments[1]
                    .parse::<i64>()
                    .map_err(|_| "Invalid amount for SPOP command".to_string())?;
                Ok(Command::Spop(
                    self.arguments[0].clone(),
                    amount.try_into().unwrap(),
                ))
            }
            _ => Err(format!("Unknown command: {}", self.instruction_type)),
        }
    }
}
