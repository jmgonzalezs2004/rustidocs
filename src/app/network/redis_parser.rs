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

pub fn sub_to_channel(channel_name: &str) -> String {
    format!(
        "*2\r\n$9\r\nSUBSCRIBE\r\n${}\r\n{}\r\n",
        channel_name.len(),
        channel_name
    )
}
