use std::collections::{HashMap, HashSet};
use super::types::{Command, DataType, ResponseType};

pub fn set_item(
    db: &mut HashMap<String, DataType>,
    key: &String,
    val: &String,
) -> Result<ResponseType, String> {
    db.insert(key.to_string(), DataType::Str(val.to_string()));
    Ok(ResponseType::Str("OK".to_string()))
}

pub fn get_item(db: &mut HashMap<String, DataType>, key: &String) -> Result<ResponseType, String> {
    if let Some(value) = db.get(key) {
        return match value.get() {
            Ok(value) => Ok(ResponseType::Str(value.to_string())),
            Err(_) => Err("WRONGTYPE".to_string()),
        };
    }
    Err("(nil)".to_string()) // TODO: Faltan implementar errores todavía.
}

pub fn append_item(
    db: &mut HashMap<String, DataType>,
    key: &String,
    vec: &Vec<String>,
    command: &Command,
) -> Result<ResponseType, String> {
    if let Some(val) = db.get_mut(key) {
        return match val.append(vec.clone(), command) {
            Ok(current_len) => Ok(ResponseType::Int(current_len as i32)),
            Err(_) => Err("WRONGTYPE".to_string()),
        };
    }
    let data = match command {
        Command::Rpush(_, _) => DataType::List(vec.clone()),
        Command::Sadd(_, _) => {
            let mut aux = HashSet::new();
            move_vec_to_set(&mut aux, vec);
            DataType::Set(aux)
        }
        _ => return Err("WRONGTYPE".to_string()),
    };
    db.insert(key.to_string(), data);
    Ok(ResponseType::Int(vec.len() as i32))
}

pub fn get_slice(
    db: &mut HashMap<String, DataType>,
    key: &String,
    start: &i32,
    end: &i32,
) -> Result<ResponseType, String> {
    match db.get(key) {
        Some(DataType::List(list)) => {
            let floor = if *start < 0 {
                ((list.len() as i32) + *start).try_into().unwrap_or(0)
            } else {
                *start as usize
            };
            let roof = if *end == -1 || *end >= (list.len() as i32) {
                list.len() - 1
            } else {
                *end as usize
            };

            if floor > roof {
                return Ok(ResponseType::List(vec![]));
            }
            return Ok(ResponseType::List(list[floor..roof + 1].to_vec()));
        }
        Some(DataType::Str(_)) => Err("WRONGTYPE".to_string()),
        _ => Ok(ResponseType::List(vec![])),
    }
}

pub fn move_vec_to_set(set: &mut HashSet<String>, vec: &Vec<String>) {
    for val in vec {
        set.insert(val.clone());
    }
}

pub fn get_set_items(db: &mut HashMap<String, DataType>, key: &String) -> Result<ResponseType, String> {
    if !db.contains_key(key) {
        return Ok(ResponseType::Set(HashSet::from_iter(vec![])));
    }
    if let Some(DataType::Set(set)) = db.get(key) {
        let aux = HashSet::from_iter(set.iter().cloned());
        return Ok(ResponseType::Set(aux));
    }
    Err("WRONGTYPE".to_string())
}

pub fn get_set_data(
    db: &mut HashMap<String, DataType>,
    key: &String,
    _val: Option<&String>,
    command: &Command,
) -> Result<ResponseType, String> {
    if let Some(value) = db.get(key) {
        return match value {
            DataType::Set(set) => {
                let res = match command {
                    Command::Scard(_key) => set.len() as i32,
                    Command::Sismember(_key, val) => {
                        if set.contains(val) {
                            1
                        } else {
                            0
                        }
                    }
                    _ => -1,
                };
                Ok(ResponseType::Int(res))
            }
            _ => Err(format!("WRONGTYPE")),
        };
    }
    Ok(ResponseType::Int(0))
}

pub fn move_data_to_other_set(
    db: &mut HashMap<String, DataType>,
    source: &String,
    destination: &String,
    value: &String,
) -> Result<ResponseType, String> {
    // Verifico si el conjunto source existe y contiene el valor
    let should_move = {
        if let Some(DataType::Set(set)) = db.get(source) {
            set.contains(value)
        } else {
            false
        }
    };

    if !should_move {
        return Ok(ResponseType::Int(0));
    }

    // Elimino el valor del source
    if let Some(DataType::Set(set)) = db.get_mut(source) {
        set.remove(value);
    }

    // Ahora veo si el destino ya contiene el valor
    let already_in_dest = {
        if let Some(DataType::Set(dest_set)) = db.get(destination) {
            dest_set.contains(value)
        } else {
            false
        }
    };

    //  Si el destino no contenía el valor, lo insertamos
    if !already_in_dest {
        if let Some(DataType::Set(dest_set)) = db.get_mut(destination) {
            dest_set.insert(value.clone()); // podria crear una funcion para agrear a un set
        } else {
            let mut aux = HashSet::new();
            aux.insert(value.clone());
            db.insert(destination.clone(), DataType::Set(aux));
        }
    }

    Ok(ResponseType::Int(1))
}