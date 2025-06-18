use crate::command::types::Command;
#[derive(Clone,PartialEq,Debug)]
pub struct Permissions{
    autorized_instructions: Vec<String>,
}

impl Permissions{
    pub fn new() -> Self{
        Self{
            autorized_instructions: Vec::new(),
        }
    }

    pub fn is_permited(&self, instruction: &str) ->bool {
        self.autorized_instructions.contains(&instruction.to_string())
    }

    pub fn add_instruction(&mut self, instruction: String){
        self.autorized_instructions.push(instruction);
    }
}

