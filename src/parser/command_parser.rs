//use std::collections::HashSet;

/*fn format_resp_message(command: &str) -> String {
    let parts: Vec<&str> = command.split_whitespace().collect();
    let mut resp = format!("*{}\r\n", parts.len());
    for part in parts {
        resp.push_str(&format!("${}\r\n", part.len()));
        resp.push_str(part);
        resp.push_str("\r\n");
    }
    resp
}

pub fn format_set(resp: &str) -> Result<HashSet<String>, String> {
    if !resp.starts_with("*") {
        return Err("Formato inválido".to_string());
    }

    let lineas: Vec<&str> = resp.split("\r\n").collect();
    let mut set = HashSet::new();

    for i in 2..lineas.len() {
        if i % 2 != 0 {
            continue;
        }
        set.insert(lineas[i].to_string());
    }
    Ok(set)
}

pub fn parse_list(resp: &str) -> Vec<String> {
    let parts: Vec<&str> = resp.split_whitespace().collect();
    let mut list = Vec::new();
    for part in parts {
        if part.starts_with("$") {
            let value = part[1..].to_string();
            list.push(value);
        }
    }
    list
}

//Quiero la palabra que esta asociada a la clave
pub fn parse_string(resp: &str) -> String {
    let parts: Vec<&str> = resp.split("\r\n").collect();
    for (i, part) in parts.iter().enumerate() {
        if part.starts_with("$") && i + 1 < parts.len() {
            return parts[i + 1].to_string();
        }
    }
    String::new()
}

pub fn parse_int(key: &str) -> i64 {
    let content = key.trim_end_matches("\r\n");
    content.split(":")
        .nth(1)
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0)
}

pub fn parse_null(resp: &str) -> Option<String> {
    if resp.starts_with("_") {
        return Some("None".to_string());
    }
    Some(resp.to_string())
}*/
