use crate::storage::DataStore;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io;
use std::io::Read;

fn read_len<R: Read>(reader: &mut R) -> io::Result<usize> {
    let mut len_bytes = [0u8; 8];
    reader.read_exact(&mut len_bytes)?;
    Ok(usize::from_be_bytes(len_bytes))
}

fn read_string<R: Read>(reader: &mut R) -> io::Result<String> {
    let len = read_len(reader)?;
    let mut str_bytes = vec![0u8; len];
    reader.read_exact(&mut str_bytes)?;
    Ok(String::from_utf8(str_bytes).unwrap())
}

/// Dado el file dump.rdb, lee el contenido y lo devuelve en un DataStore.
pub fn deserialize_db() -> Result<DataStore, io::Error> {
    let mut db_backup = File::open("./dump.rdb")?;
    let mut ds = DataStore::new();

    // 1ro leo longitudes
    // inicias iteracion
    // 2do leo valores
    // 3ro leo claves

    let mut str_db = HashMap::new();
    let str_db_len = read_len(&mut db_backup)?;
    for _ in 0..str_db_len {
        let key = read_string(&mut db_backup)?;
        let value = read_string(&mut db_backup)?;
        str_db.insert(key, value);
    }
    ds.string_db = str_db;

    let mut list_db = HashMap::new();
    let list_db_len = read_len(&mut db_backup)?;
    for _ in 0..list_db_len {
        let key = read_string(&mut db_backup)?;
        let value_len = read_len(&mut db_backup)?;
        let mut value = Vec::new();
        for _ in 0..value_len {
            value.push(read_string(&mut db_backup)?);
        }
        list_db.insert(key, value);
    }
    ds.list_db = list_db;

    let mut set_db = HashMap::new();
    let set_db_len = read_len(&mut db_backup)?;
    for _ in 0..set_db_len {
        let key = read_string(&mut db_backup)?;
        let value_len = read_len(&mut db_backup)?;
        let mut value = HashSet::new();
        for _ in 0..value_len {
            value.insert(read_string(&mut db_backup)?);
        }
        set_db.insert(key, value);
    }
    ds.set_db = set_db;
    Ok(ds)
}
