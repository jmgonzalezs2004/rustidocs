use crate::command::types::Command;
use crate::network;

#[derive(Debug)]
pub struct Instruction {
    pub instruction_type: String,
    pub arguments: Vec<String>,
}

fn wrong_arg_count(cmd: &str) -> String {
    format!("Wrong number of arguments for {} command", cmd)
}

fn parse_int(s: &str, op_err: &str) -> Result<i64, String> {
    s.parse::<i64>()
        .map_err(|_| format!("Invalid {} command", op_err))?
        .try_into()
        .map_err(|_| "Integer out of range".to_string())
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
            "APPEND" => {
                if self.arguments.len() != 2 {
                    return Err(wrong_arg_count("APPEND"));
                }
                Ok(Command::Append(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                ))
            }
            "DEL" => {
                if self.arguments.len() < 1 {
                    return Err(wrong_arg_count("DEL"));
                }
                Ok(Command::Del(self.arguments[0..].to_vec()))
            }
            "ECHO" => {
                if self.arguments.len() != 1 {
                    return Err(wrong_arg_count("ECHO"));
                }
                Ok(Command::Echo(self.arguments[0].clone()))
            }
            "SET" => {
                if self.arguments.len() < 2 {
                    return Err(wrong_arg_count("SET"));
                }

                let key = self.arguments[0].clone();
                let value = self.arguments[1..].join(" ");

                Ok(Command::Set(key, value))
            }

            "GET" => {
                if self.arguments.len() != 1 {
                    return Err(wrong_arg_count("GET"));
                }
                Ok(Command::Get(self.arguments[0].clone()))
            }
            "GETDEL" => {
                if self.arguments.len() != 1 {
                    return Err(wrong_arg_count("GETDEL"));
                }
                Ok(Command::Getdel(self.arguments[0].clone()))
            }

            "STRLEN" => {
                if self.arguments.len() != 1 {
                    return Err(wrong_arg_count("STRLEN"));
                }
                Ok(Command::Strlen(self.arguments[0].clone()))
            }
            "GETRANGE" => {
                if self.arguments.len() != 3 {
                    return Err(wrong_arg_count("GETRANGE"));
                }
                let start = parse_int(&self.arguments[1], "start index for GETRANGE")?;
                let end = parse_int(&self.arguments[2], "end index for GETRANGE")?;
                Ok(Command::Getrange(self.arguments[0].clone(), start, end))
            }
            "SUBSTR" => {
                if self.arguments.len() != 3 {
                    return Err(wrong_arg_count("SUBSTR"));
                }
                let start = parse_int(&self.arguments[1], "start index for SUBSTR")?;
                let end = parse_int(&self.arguments[2], "end index for SUBSTR")?;
                Ok(Command::Substr(self.arguments[0].clone(), start, end))
            }
            "LLEN" => {
                if self.arguments.len() != 1 {
                    return Err(wrong_arg_count("LLEN"));
                }
                Ok(Command::Llen(self.arguments[0].clone()))
            }
            "LPOP" => {
                if self.arguments.len() != 2 {
                    return Err(wrong_arg_count("LPOP"));
                }
                let amount = parse_int(&self.arguments[1], "amount for LPOP")?;
                Ok(Command::Lpop(self.arguments[0].clone(), amount))
            }
            "RPOP" => {
                if self.arguments.len() != 2 {
                    return Err(wrong_arg_count("RPOP"));
                }
                let amount = parse_int(&self.arguments[1], "amount for RPOP")?;
                Ok(Command::Rpop(self.arguments[0].clone(), amount))
            }
            "LPUSH" => {
                if self.arguments.len() < 2 {
                    return Err(wrong_arg_count("LPUSH"));
                }
                Ok(Command::Lpush(
                    self.arguments[0].clone(),
                    self.arguments[1..].to_vec(),
                ))
            }
            "RPUSH" => {
                if self.arguments.len() < 2 {
                    return Err(wrong_arg_count("RPUSH"));
                }
                Ok(Command::Rpush(
                    self.arguments[0].clone(),
                    self.arguments[1..].to_vec(),
                ))
            }
            "LRANGE" => {
                if self.arguments.len() != 3 {
                    return Err(wrong_arg_count("LRANGE"));
                }
                let start = parse_int(&self.arguments[1], "start index for LRANGE")?;
                let end = parse_int(&self.arguments[2], "end index for LRANGE")?;
                Ok(Command::Lrange(self.arguments[0].clone(), start, end))
            }
            "SADD" => {
                if self.arguments.len() <= 2 {
                    return Err(wrong_arg_count("SADD"));
                }
                Ok(Command::Sadd(
                    self.arguments[0].clone(),
                    self.arguments[1..].to_vec(),
                ))
            }
            "SMEMBERS" => {
                if self.arguments.len() != 1 {
                    return Err(wrong_arg_count("SMEMBERS"));
                }
                Ok(Command::Smembers(self.arguments[0].clone()))
            }
            "SCARD" => {
                if self.arguments.len() != 1 {
                    return Err(wrong_arg_count("SCARD"));
                }
                Ok(Command::Scard(self.arguments[0].clone()))
            }
            "SISMEMBER" => {
                if self.arguments.len() != 2 {
                    return Err(wrong_arg_count("SISMEMBER"));
                }
                Ok(Command::Sismember(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                ))
            }
            "SMOVE" => {
                if self.arguments.len() != 3 {
                    return Err(wrong_arg_count("SMOVE"));
                }
                Ok(Command::SMove(
                    self.arguments[0].clone(),
                    self.arguments[1].clone(),
                    self.arguments[2].clone(),
                ))
            }
            "SPOP" => {
                if self.arguments.len() != 2 {
                    return Err(wrong_arg_count("SPOP"));
                }
                let amount = parse_int(&self.arguments[1], "amount for SPOP")?;
                Ok(Command::Spop(self.arguments[0].clone(), amount))
            }
            "BGSAVE" => {
                if self.arguments.len() != 0 {
                    return Err(wrong_arg_count("BGSAVE"));
                }
                Ok(Command::BgSave)
            }
            "SAVE" => {
                if self.arguments.len() != 0 {
                    return Err(wrong_arg_count("SAVE"));
                }
                Ok(Command::Save)
            }
            "SUBSCRIBE" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for SUBSCRIBE".to_string());
                }
                Ok(Command::Subscribe(self.arguments[0].clone()))
            }
            "UNSUBSCRIBE" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for UNSUBSCRIBE".to_string());
                }
                Ok(Command::Unsubscribe(self.arguments[0].clone()))
            }
            "PUBLISH" => {
                if self.arguments.len() != 2 {
                    return Err("Wrong number of arguments for PUBLISH".to_string());
                }
                Ok(Command::Publish(
                    self.arguments[0].clone(),
                    network::resp_message::RespMessage::SimpleString(self.arguments[1].clone()),
                ))
            }
            "MEET" => {
                if self.arguments.len() != 1 {
                    return Err("Wrong number of arguments for MEET".to_string());
                }
                Ok(Command::Meet(self.arguments[0].clone()))
            }
            "AUTH" =>{
                if self.arguments.len() != 2{
                    return Err("Wrong number of arguments for MEET".to_string());
                }
                Ok(Command::Auth(self.arguments[0].clone(), self.arguments[1].clone()))
            }
            _ => Err(format!("Unknown command: {}", self.instruction_type)),
        }
    }
}
