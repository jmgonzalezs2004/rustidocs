use std::collections::HashSet;

pub fn format_resp_message(command: &str) -> String {
    let parts: Vec<&str> = command.split_whitespace().collect();
    let mut resp = format!("*{}\r\n", parts.len());
    for part in parts {
        resp.push_str(&format!("${}\r\n", part.len()));
        resp.push_str(part);
        resp.push_str("\r\n");
    }
    resp
}

pub fn parse_set(resp: &str) -> HashSet<String> {
    let lineas: Vec<&str> = resp.split("\r\n").collect();
    let mut set = HashSet::new();
    for i in 2..lineas.len() {
        if i % 2 != 0 {
            continue;
        }
        set.insert(lineas[i].to_string());
    }
    set
}

fn display_set(set: HashSet<String>) -> String {
    let aux = set.iter().cloned().collect();
    display_list(aux)
}

pub fn parse_list(resp: &str) -> Vec<String> {
    let parts: Vec<&str> = resp.split_whitespace().collect();
    let mut list = Vec::new();
    for part in parts {
        if !part.starts_with("$") {
            let value = part.to_string();
            list.push(value);
        }
    }
    list
}

fn display_list(list: Vec<String>) -> String {
    let floor = 1;
    let start = 1;
    let roof = list.len();
    let mut i = floor;
    let mut buffer = Vec::new();
    for value in &list[floor..roof] {
        buffer.push(format!("{}) \"{}\"", i + 1 - start, value));
        i += 1;
    }
    buffer.join("\n")
}

pub fn parse_string(resp: &str) -> String {
    if resp.starts_with('+') {
        // Maneja SimpleString como +OK\r\n
        return resp
            .trim_start_matches('+')
            .trim_end_matches("\r\n")
            .to_string();
    }

    // Maneja BulkString como $2\r\nOK\r\n
    let parts: Vec<&str> = resp.split("\r\n").collect();
    for (i, part) in parts.iter().enumerate() {
        if part.starts_with('$') && i + 1 < parts.len() {
            return parts[i + 1].to_string();
        }
    }

    String::new()
}

pub fn parse_int(key: &str) -> i64 {
    let content = key.trim_end_matches("\r\n");
    content
        .split(":")
        .nth(1)
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0)
}

fn display_int(n: i64) -> String {
    n.to_string()
}

pub fn parse_null(resp: &str) -> Option<String> {
    if resp.starts_with("_") {
        return Some("(nil)".to_string());
    }
    Some(resp.to_string())
}

pub fn parse_client_res(res: String) -> String {
    match res.chars().next().unwrap_or_default() {
        '+' => parse_string(&res),
        ':' => display_int(parse_int(&res)),
        '*' => display_list(parse_list(&res)),
        '~' => display_set(parse_set(&res)),
        '_' => parse_null(&res).unwrap_or_else(|| "(nil)".to_string()),
        _ => res, // default: devolver la respuesta sin parsear
    }
}
