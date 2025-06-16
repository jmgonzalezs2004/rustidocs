use crate::command::types::Command;
pub struct Permissions{
    autorized_instructions: Vec<Command>,
}

impl Permissions{
    fn new() -> Self{
        Self{
            autorized_instructions: Vec::new(),
        }
    }
}

