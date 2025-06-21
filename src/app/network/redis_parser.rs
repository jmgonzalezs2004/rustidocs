/*use crate::app::operation::generic::Instruction;

pub fn instruction_to_resp(channel_name: String, instruction: &Instruction<>) -> Vec<u8> {
    let instruction_bytes = instruction.to_bytes();
    let mut resp = Vec::new();
    resp.extend_from_slice(b"*3\r\n");
    resp.extend_from_slice(b"$3\r\nPUB\r\n");
    resp.extend_from_slice(format!("${}\r\n", channel_name.len()).as_bytes());
    resp.extend_from_slice(channel_name.as_bytes());
    resp.extend_from_slice(b"\r\n");
    resp.extend_from_slice(format!("${}\r\n", instruction_bytes.len()).as_bytes());
    resp.extend_from_slice(&instruction_bytes);
    resp.extend_from_slice(b"\r\n");

    resp
}

pub fn extract_resp_string(resp: &str) -> Option<&str> {
    // Busca el primer salto de línea (fin del header RESP)
    let mut parts = resp.splitn(2, "\r\n");
    let _header = parts.next()?;
    let rest = parts.next()?;
    // Busca el siguiente salto de línea (fin del mensaje)
    let mut msg_parts = rest.splitn(2, "\r\n");
    let msg = msg_parts.next()?;
    Some(msg)
}*/

use std::io::BufRead;

pub fn read_resp_bulk_string<R: BufRead>(reader: &mut R) -> Result<Vec<u8>, std::io::Error> {
    let mut header = Vec::new();
    // Lee el header hasta \n (incluye \r\n)
    reader.read_until(b'\n', &mut header)?;
    // Ejemplo de header: b"$5\r\n"
    if header.len() < 4 || header[0] != b'$' {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Header RESP inválido",
        ));
    }
    // Extrae la longitud
    let len_str = std::str::from_utf8(&header[1..header.len() - 2]).unwrap();
    let len: usize = len_str.parse().unwrap();

    // Lee el contenido exacto
    let mut content = vec![0u8; len];
    reader.read_exact(&mut content)?;

    // Lee el \r\n final
    let mut crlf = [0u8; 2];
    reader.read_exact(&mut crlf)?;

    Ok(content)
}
