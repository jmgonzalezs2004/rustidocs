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
}
