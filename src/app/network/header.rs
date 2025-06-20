use crate::app::operation::generic::{Instruction, ParsableBytes};

/// Define si la instrucción es una solicitud o una respuesta.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstructionType {
    Request = 0,
    Response = 1,
}

const INSTRUCTION: u8 = 0;

pub enum Message<D, O>
where
    O: Clone + ParsableBytes,
{
    Instruction(InstructionType, Instruction<O>),
    State(D),
}

impl<D, O> Message<D, O>
where
    O: Clone + ParsableBytes,
{
    pub fn create_request(instruction: Instruction<O>) -> Self {
        Message::Instruction(InstructionType::Request, instruction)
    }
    pub fn create_response(instruction: Instruction<O>) -> Self {
        Message::Instruction(InstructionType::Response, instruction)
    }

    pub fn message_to_pub(&self, channel_name: String) -> Vec<u8> {
        match self {
            Message::Instruction(instruction_type, instruction) => {
                let mut argument: Vec<u8> = Vec::new();
                let instruction_bytes = instruction.to_bytes();
                argument.push(INSTRUCTION);
                argument.push(*instruction_type as u8);
                argument.extend_from_slice(&instruction_bytes);
                create_pub(channel_name, &argument)
            }
            Message::State(_) => Vec::new(),
        }
    }

    pub fn resp_to_message(resp: &[u8]) -> Option<Message<D, O>> {
        let content = validate_resp(&resp)?;
        match content.first() {
            Some(&INSTRUCTION) => {
                if content.len() < 3 {
                    return None; // No hay suficiente contenido para procesar
                }
                let instruction_type = match content[1] {
                    0 => InstructionType::Request,
                    1 => InstructionType::Response,
                    _ => return None, // Tipo de instrucción desconocido
                };
                let instruction_bytes = &content[2..];
                let (instruction, _) = Instruction::<O>::from_bytes(instruction_bytes)?;
                Some(Message::Instruction(instruction_type, instruction))
            }
            _ => None, // No es un mensaje de instrucción
        }
    }
}

fn create_pub(channel_name: String, argument_bytes: &[u8]) -> Vec<u8> {
    let mut resp = Vec::new();
    resp.extend_from_slice(b"*3\r\n");
    resp.extend_from_slice(b"$3\r\nPUB\r\n");
    resp.extend_from_slice(format!("${}\r\n", channel_name.len()).as_bytes());
    resp.extend_from_slice(channel_name.as_bytes());
    resp.extend_from_slice(b"\r\n");
    resp.extend_from_slice(format!("${}\r\n", argument_bytes.len()).as_bytes());
    resp.extend_from_slice(argument_bytes);
    resp.extend_from_slice(b"\r\n");

    resp
}

fn validate_resp(resp: &[u8]) -> Option<&[u8]> {
    // Verifica que empiece con '$'
    if resp.first() != Some(&b'$') {
        return None;
    }
    // Busca el primer "\r\n" para separar el header
    let header_end = resp.windows(2).position(|w| w == b"\r\n")?;
    let content_start = header_end + 2;
    // Busca el siguiente "\r\n" para el final del contenido
    let content_end = resp[content_start..]
        .windows(2)
        .position(|w| w == b"\r\n")?
        + content_start;
    let content = &resp[content_start..content_end];
    if content.len() >= 2 {
        Some(content)
    } else {
        None
    }
}
