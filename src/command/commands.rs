use std::collections::{HashSet};
use super::types::ResponseType;
use crate::storage::DataStore;

pub fn set_item(store: &mut DataStore, key: String, value: String) -> Result<ResponseType, String> {
    store.list_db.remove(&key);
    store.set_db.remove(&key);
    store.string_db.insert(key, value);
    Ok(ResponseType::Str("OK".to_string()))
}

pub fn get_item(store: &mut DataStore, key: &String) -> Result<ResponseType, String> {
    if let Some(value) = store.string_db.get(key) {
        Ok(ResponseType::Str(value.clone()))
    } else if store.list_db.contains_key(key) || store.set_db.contains_key(key) {
        Err("WRONGTYPE".to_string())
    } else {
        Err("(nil)".to_string())
    }
}

pub fn append_item(store: &mut DataStore, key: String, values: Vec<String>) -> Result<ResponseType, String> {
    if store.string_db.contains_key(&key) || store.set_db.contains_key(&key) {
        return Err("WRONGTYPE".to_string());
    }
    let list = store.list_db.entry(key).or_insert(Vec::new());
    list.extend(values);
    Ok(ResponseType::Int(list.len() as i32))
}


pub fn sadd_item(
    store: &mut DataStore,
    key: String,
    values: Vec<String>,
) -> Result<ResponseType, String> {
    if store.string_db.contains_key(&key) || store.list_db.contains_key(&key) {
        return Err("WRONGTYPE".to_string());
    }
    let set = store.set_db.entry(key).or_insert_with(HashSet::new);
    let mut added = 0;
    for v in values {
        if set.insert(v) {
            added += 1;
        }
    }
    Ok(ResponseType::Int(added))
}

pub fn get_slice(store: &mut DataStore, key: &String, start: i32, end: i32) -> Result<ResponseType, String> {
    if let Some(list) = store.list_db.get(key) {
        let len = list.len() as i32;
        let s = if start < 0 { (len + start).max(0) } else { start };
        let e = if end < 0 || end >= len { len - 1 } else { end };

        if s > e {
            return Ok(ResponseType::List(vec![]));
        }
        let s_usize = s as usize;
        let e_usize = e as usize;
        Ok(ResponseType::List(list[s_usize..=e_usize].to_vec()))
    } else if store.string_db.contains_key(key) || store.set_db.contains_key(key) {
        Err("WRONGTYPE".to_string())
    } else {
        Ok(ResponseType::List(vec![]))
    }
}

pub fn move_vec_to_set(set: &mut HashSet<String>, vec: &Vec<String>) {
    for val in vec {
        set.insert(val.clone());
    }
}

pub fn get_set_items(store: &mut DataStore, key: &String) -> Result<ResponseType, String> {
    if let Some(set) = store.set_db.get(key) {
        Ok(ResponseType::Set(set.clone()))
    } else if store.string_db.contains_key(key) || store.list_db.contains_key(key) {
        Err("WRONGTYPE".to_string())
    } else {
        Ok(ResponseType::Set(HashSet::new()))
    }
}

pub fn get_set_data(
    store: &mut DataStore,
    key: &String,
    _val: Option<&String>,
    cmd: &crate::command::types::Command,
) -> Result<ResponseType, String> {
    if let Some(set) = store.set_db.get(key) {
        match cmd {
            crate::command::types::Command::Scard(_) => Ok(ResponseType::Int(set.len() as i32)),
            crate::command::types::Command::Sismember(_, v) => {
                if set.contains(v) {
                    Ok(ResponseType::Int(1))
                } else {
                    Ok(ResponseType::Int(0))
                }
            },
            _ => Err("WRONGTYPE".to_string()),
        }
    } else if store.string_db.contains_key(key) || store.list_db.contains_key(key) {
        Err("WRONGTYPE".to_string())
    } else {
        Ok(ResponseType::Int(0))
    }
}

pub fn move_data_to_other_set(
    store: &mut DataStore,
    source: &String,
    destination: &String,
    value: &String,
) -> Result<ResponseType, String> {
    if let Some(src_set) = store.set_db.get_mut(source) {
        if src_set.contains(value) {
            src_set.remove(value);
            let dest_set = store.set_db.entry(destination.clone()).or_insert_with(HashSet::new);
            dest_set.insert(value.clone());
            return Ok(ResponseType::Int(1));
        }
    }
    Ok(ResponseType::Int(0))
}