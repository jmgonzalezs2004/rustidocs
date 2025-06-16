use crate::command::types::Command;
#[derive(Clone,PartialEq,Debug)]
pub struct Permissions{
    autorized_instructions: Vec<Command>,
}

impl Permissions{
    pub fn new() -> Self{
        Self{
            autorized_instructions: Vec::new(),
        }
    }
}

