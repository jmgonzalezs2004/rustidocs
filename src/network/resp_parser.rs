use std::io::BufRead;
use std::str::FromStr;

use super::resp_message::RespMessage;
pub struct RespParser;

pub fn parse_resp_line<R: BufRead>(reader: &mut R) -> Option<RespMessage> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }

    let prefix = line.chars().next()?;
    let content = line[1..].trim_end_matches("\r\n");

    match prefix {
        // Arrays
        '*' => {
            let count = usize::from_str(content).ok()?;
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(parse_resp_line(reader)?);
            }

            // Verificar si es un comando QUIT
            if count == 1 {
                if let Some(RespMessage::BulkString(Some(bytes))) = items.first() {
                    if bytes.eq(b"QUIT") {
                        return Some(RespMessage::Disconnect);
                    }
                }
            }

            Some(RespMessage::Array(items))
        }

        // Integer
        ':' => Some(RespMessage::Integer(content.parse().ok()?)),

        // Simple string
        '+' => Some(RespMessage::SimpleString(content.to_string())),

        // Simple error
        '-' => Some(RespMessage::SimpleError(content.to_string())),

        // Boolean
        '#' => Some(RespMessage::Boolean(parse_boolean(content))),

        // Big number
        // '(' => Some(RespMessage::BigNumber(
        //   parse_big_numbers(line.as_bytes()).ok()?,
        //)),

        // Null
        '_' => Some(RespMessage::Null(None)),

        // Double
        ',' => Some(RespMessage::Doubles(content.parse::<f64>().ok()?)),
        '!' => {
            let len: isize = content.parse().ok()?;
            if len == -1 {
                Some(RespMessage::BulkError(None))
            } else {
                let mut buf = String::new();
                reader.read_line(&mut buf).ok()?;
                let value = buf.trim_end_matches("\r\n").to_string();
                if value.len() != len as usize {
                    return None;
                }
                Some(RespMessage::BulkError(Some(value.into())))
            }
        }
        // Bulk string
        '$' => {
            let len: isize = content.parse().ok()?;
            if len == -1 {
                Some(RespMessage::BulkString(None))
            } else {
                let mut buf = String::new();
                reader.read_line(&mut buf).ok()?;
                let value = buf.trim_end_matches("\r\n").to_string();
                if value.len() != len as usize {
                    return None;
                }
                Some(RespMessage::BulkString(Some(value.into_bytes())))
            }
        }

        // Bulk error
        _ => None,
    }
}

fn parse_boolean(content: &str) -> bool {
    match content {
        "t" => true,
        "f" => false,
        _ => panic!("Formato inválido: se esperaba 't' o 'f' después de '#'"),
    }
}
/*
fn parse_big_numbers(array: &[u8]) -> Result<String, String> {
    if !array.ends_with(b"\r\n") {
        return Err("El número grande debe terminar con \\r\\n".to_string());
    }

    let content = &array[1..array.len() - 2]; // sin '(' ni '\r\n'

    let number_str =
        std::str::from_utf8(content).map_err(|_| "Contenido no es UTF-8 válido".to_string())?;

    let is_valid = {
        let mut chars = number_str.chars();
        match chars.next() {
            Some('+') | Some('-') => chars.all(|c| c.is_ascii_digit()),
            Some(c) if c.is_ascii_digit() => number_str.chars().all(|c| c.is_ascii_digit()),
            _ => false,
        }
    };

    if !is_valid {
        return Err("Formato inválido en el número grande".to_string());
    }

    Ok(number_str.to_string())
}
*/
#[cfg(test)]
mod resp_parse_tests {
    use std::io::BufReader;

    use super::*;

    #[test]
    fn test_parse_simple_string() {
        let input = b"+OKA\r\n"; // Cambiado a un slice de bytes
        let mut reader = BufReader::new(&input[..]); // Envuelto en un BufReader

        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::SimpleString(value)) => assert_eq!(value, "OKA"),
            _ => panic!("Expected an integer"),
        }
    }

    #[test]
    fn test_parse_integer_positive() {
        let input = b":+123\r\n";
        let mut reader = BufReader::new(&input[..]); // Envuelto en un BufReader
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::Integer(value)) => assert_eq!(value, 123),
            _ => panic!("Expected a simple string"),
        }
    }

    #[test]
    fn test_parse_integer_negative() {
        let input = b":-123\r\n";
        let mut reader = BufReader::new(&input[..]); // Envuelto en un BufReader
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::Integer(value)) => assert_eq!(value, -123),
            _ => panic!("Expected a simple string"),
        }
    }

    #[test]
    fn test_bulk_error_invalid_length() {
        let input = b"!3\r\nSYNTAX invalid syntax\r\n"; // Longitud declarada (3) no coincide con el contenido real
        let mut reader = BufReader::new(&input[..]);
        let result = parse_resp_line(&mut reader);
        assert!(
            result.is_none(),
            "Expected None for invalid BulkError length"
        );
    }

    #[test]
    fn test_bulk_string_invalid_length() {
        let input = b"$5\r\nHelloWorld\r\n"; // Longitud declarada (5) no coincide con el contenido real
        let mut reader = BufReader::new(&input[..]);
        let result = parse_resp_line(&mut reader);
        assert!(
            result.is_none(),
            "Expected None for invalid BulkString length"
        );
    }

    #[test]
    fn test_simple_error() {
        let input = b"-Error message\r\n"; // Cambiado a un slice de bytes
        let mut reader = BufReader::new(&input[..]); // Envuelto en un BufReader
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::SimpleError(value)) => assert_eq!(value, "Error message"),
            _ => panic!("Expected a simple error"),
        }
    }
    // Falta integrar con Resp Message
    #[test]
    fn test_parse_bulk_string() {
        let input = b"$5\r\nHello\r\n";
        let mut reader = BufReader::new(&input[..]); // Envuelto en un BufReader
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::BulkString(value)) => {
                assert_eq!(value, Some("Hello".as_bytes().to_vec()))
            }
            _ => panic!("Expected a simple string"),
        }
    }

    #[test]
    fn test_parse_bulk_error() {
        let input = b"!21\r\nSYNTAX invalid syntax\r\n";
        let mut reader = BufReader::new(&input[..]); // Envuelto en un BufReader
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::BulkError(value)) => {
                assert_eq!(
                    value,
                    Some("SYNTAX invalid syntax".to_string().into_bytes())
                )
            }
            _ => panic!("Expected a simple string"),
        }
    }

    #[test]
    fn test_boolean_with_true() {
        let input = b"#t\r\n";
        let mut reader = BufReader::new(&input[..]);
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::Boolean(value)) => assert_eq!(value, true),
            _ => panic!("Expected a boolean"),
        }
    }

    #[test]
    fn test_boolean_with_false() {
        let input = b"#f\r\n";
        let mut reader = BufReader::new(&input[..]);
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::Boolean(value)) => assert_eq!(value, false),
            _ => panic!("Expected a boolean"),
        }
    }
    /*
        #[test]
        fn test_big_numbers() {
            let input = b"(3492890328409238509324850943850943825024385\r\n";
            let mut reader = BufReader::new(&input[..]);
            let result = parse_resp_line(&mut reader);
            match result {
                Some(RespMessage::BigNumber(value)) => {
                    assert_eq!(
                        value,
                        "3492890328409238509324850943850943825024385".to_string()
                    )
                }
                _ => panic!("Expected a big number as a string"),
            }
        }

        #[test]
        fn test_invalid_big_number_format() {
            let input = b"(3492890328409238509324850943850943825024385.123\r\n"; // Número con punto decimal
            let mut reader = BufReader::new(&input[..]);
            let result = parse_resp_line(&mut reader);
            assert!(
                result.is_none(),
                "Expected None for invalid big number format, but got: {:?}",
                result
            );
        }
    */
    #[test]
    fn test_null() {
        let input = b"_\r\n";
        let mut reader = BufReader::new(&input[..]);
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::Null(None)) => (), // Test pasa si se devuelve Null(None)
            _ => panic!("Expected a null value"),
        }
    }

    #[test]
    fn test_double() {
        let input = b",3.14\r\n";
        let mut reader = BufReader::new(&input[..]);
        let result = parse_resp_line(&mut reader);
        match result {
            Some(RespMessage::Doubles(value)) => assert_eq!(value, 3.14),
            _ => panic!("Expected a double"),
        }
    }
}
