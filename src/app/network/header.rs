use crate::app::operation::generic::{Instruction, ParsableBytes};

/// Define si la instrucción es una solicitud o una respuesta.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstructionType {
    Request = 0,
    Response = 1,
}

const INSTRUCTION: u8 = 0;
const STATE: u8 = 1;
const INIT: u8 = 2;

pub enum Message<D, O>
where
    O: Clone + ParsableBytes,
    D: ParsableBytes,
{
    Instruction(InstructionType, Instruction<O>),
    Init(u64),
    State(D, u64, u64),
}

impl<D, O> Message<D, O>
where
    O: Clone + ParsableBytes,
    D: ParsableBytes,
{
    pub fn create_request(instruction: Instruction<O>) -> Self {
        Message::Instruction(InstructionType::Request, instruction)
    }
    pub fn create_response(instruction: Instruction<O>) -> Self {
        Message::Instruction(InstructionType::Response, instruction)
    }

    pub fn message_to_pub(&self, channel_name: &str) -> Vec<u8> {
        match self {
            Message::Instruction(instruction_type, instruction) => {
                let mut argument: Vec<u8> = Vec::new();
                let instruction_bytes = instruction.to_bytes();
                argument.push(INSTRUCTION);
                argument.push(*instruction_type as u8);
                argument.extend_from_slice(&instruction_bytes);
                create_pub(channel_name.to_string(), &argument)
            }
            Message::State(state, version, client_id) => {
                let mut argument: Vec<u8> = Vec::new();
                argument.push(STATE);
                argument.extend_from_slice(&client_id.to_le_bytes()); // u64 como 8 bytes little endian
                argument.extend_from_slice(&version.to_le_bytes()); // u64 como 8 bytes little endian
                argument.extend_from_slice(&state.to_bytes()); // bytes del state
                create_pub(channel_name.to_string(), &argument)
            }
            Message::Init(client_id) => {
                let mut argument: Vec<u8> = Vec::new();
                argument.push(INIT);
                argument.extend_from_slice(&client_id.to_le_bytes());
                create_pub(channel_name.to_string(), &argument)
            }
        }
    }

    pub fn resp_to_message(resp: &[u8]) -> Option<Message<D, O>> {
        //let content = validate_resp(&resp)?;
        match resp.first() {
            Some(&INSTRUCTION) => {
                if resp.len() < 3 {
                    return None; // No hay suficiente contenido para procesar
                }
                let instruction_type = match resp[1] {
                    0 => InstructionType::Request,
                    1 => InstructionType::Response,
                    _ => return None, // Tipo de instrucción desconocido
                };
                let instruction_bytes = &resp[2..];
                let (instruction, _) = Instruction::<O>::from_bytes(instruction_bytes)?;
                Some(Message::Instruction(instruction_type, instruction))
            }
            Some(&STATE) => {
                // STATE | client_id (8 bytes) | version (8 bytes) | state_bytes
                if resp.len() < 1 + 8 + 8 {
                    return None;
                }
                let client_id = u64::from_le_bytes(resp[1..9].try_into().ok()?);
                let version = u64::from_le_bytes(resp[9..17].try_into().ok()?);
                let state_bytes = &resp[17..];
                let (state, _) = D::from_bytes(state_bytes)?;
                Some(Message::State(state, version, client_id))
            }
            Some(&INIT) => {
                // INIT | client_id (8 bytes)
                if resp.len() < 1 + 8 {
                    return None;
                }
                let client_id = u64::from_le_bytes(resp[1..9].try_into().ok()?);
                Some(Message::Init(client_id))
            }
            _ => None, // No es un mensaje de instrucción
        }
    }
}

fn create_pub(channel_name: String, argument_bytes: &[u8]) -> Vec<u8> {
    let mut resp = Vec::new();
    resp.extend_from_slice(b"*3\r\n");
    resp.extend_from_slice(b"$7\r\nPUBLISH\r\n");
    resp.extend_from_slice(format!("${}\r\n", channel_name.len()).as_bytes());
    resp.extend_from_slice(channel_name.as_bytes());
    resp.extend_from_slice(b"\r\n");
    resp.extend_from_slice(format!("${}\r\n", argument_bytes.len()).as_bytes());
    resp.extend_from_slice(argument_bytes);
    resp.extend_from_slice(b"\r\n");

    resp

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_pub() {
        let channel_name = "test_channel".to_string();
        let argument = vec![INSTRUCTION, 0, 1, 2, 3];
        let pub_message = create_pub(channel_name.clone(), &argument);
        let expected = format!(
            "*3\r\n$7\r\nPUBLISH\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
            channel_name.len(),
            channel_name,
            argument.len(),
            String::from_utf8_lossy(&argument)
        );
        assert_eq!(String::from_utf8_lossy(&pub_message), expected);
    }

    #[derive(Debug, Clone, PartialEq)]
    struct DummyState(u8);

    impl ParsableBytes for DummyState {
        fn to_bytes(&self) -> Vec<u8> {
            vec![self.0]
        }
        fn from_bytes(bytes: &[u8]) -> Option<(Self, usize)> {
            bytes.first().map(|b| (DummyState(*b), 1))
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    struct DummyOp(u8);

    impl ParsableBytes for DummyOp {
        fn to_bytes(&self) -> Vec<u8> {
            vec![self.0]
        }
        fn from_bytes(bytes: &[u8]) -> Option<(Self, usize)> {
            bytes.first().map(|b| (DummyOp(*b), 1))
        }
    }

    #[test]
    fn test_state_message_to_pub_and_back() {
        let state = DummyState(42);
        let version = 123u64;
        let client_id = 99u64;
        let _channel = "chan".to_string();

        let _msg = Message::<DummyState, DummyOp>::State(state.clone(), version, client_id);
        // Genera el argumento limpio (sin RESP)
        let mut argument: Vec<u8> = Vec::new();
        argument.push(1); // STATE
        argument.extend_from_slice(&client_id.to_le_bytes());
        argument.extend_from_slice(&version.to_le_bytes());
        argument.extend_from_slice(&state.to_bytes());

        let parsed = Message::<DummyState, DummyOp>::resp_to_message(&argument).unwrap();
        match parsed {
            Message::State(s, v, c) => {
                assert_eq!(s, state);
                assert_eq!(v, version);
                assert_eq!(c, client_id);
            }
            _ => panic!("No es State"),
        }
    }

    #[test]
    fn test_init_message_to_pub_and_back() {
        let client_id = 12345u64;

        let mut argument: Vec<u8> = Vec::new();
        argument.push(2); // INIT
        argument.extend_from_slice(&client_id.to_le_bytes());

        let parsed = Message::<DummyState, DummyOp>::resp_to_message(&argument).unwrap();
        match parsed {
            Message::Init(c) => assert_eq!(c, client_id),
            _ => panic!("No es Init"),
        }
    }
}
