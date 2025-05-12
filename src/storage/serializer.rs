use crate::storage::DataStore;
use std::fs::File;
use std::io;
use std::io::Write;

fn write_string<W: Write>(writer: &mut W, str: &str) -> io::Result<()> {
    let len = str.len();
    writer.write_all(&len.to_be_bytes())?;
    writer.write_all(str.as_bytes())?;
    Ok(())
}

/// Devuelve lista de bytes lista para hacer write
pub fn serialize_db(ds: &DataStore) -> Result<(), io::Error> {
    // TODO: Me debería dar la lista de bytes para escribir, no escribir de una. SEPARAR RESPONSABILIDADESSSSSSS!!!!!
    // 1ro se guardan longitudes
    // inicias iteracion
    // 2do se guardan valores
    // 3ro se guardan claves
    // Cada vez que se guarda una lista o algo dinamico, primero se guarda len
    let mut db_backup = File::create("./dump.rdb")?;
    //serilize string_db
    let str_db_len = ds.string_db.len();
    db_backup.write_all(&str_db_len.to_be_bytes())?;
    for (key, value) in ds.string_db.iter() {
        write_string(&mut db_backup, key)?;
        write_string(&mut db_backup, value)?;
    }

    let list_db_len = ds.list_db.len();
    db_backup.write_all(&list_db_len.to_be_bytes())?;
    for (key, value) in ds.list_db.iter() {
        write_string(&mut db_backup, key)?;
        db_backup.write_all(&value.len().to_be_bytes())?;
        for item in value.iter() {
            write_string(&mut db_backup, item)?;
        }
    }

    let set_db_len = ds.set_db.len();
    db_backup.write_all(&set_db_len.to_be_bytes())?;
    for (key, value) in ds.set_db.iter() {
        write_string(&mut db_backup, key)?;
        db_backup.write_all(&value.len().to_be_bytes())?;
        for item in value.iter() {
            write_string(&mut db_backup, item)?;
        }
    }

    Ok(())
}
