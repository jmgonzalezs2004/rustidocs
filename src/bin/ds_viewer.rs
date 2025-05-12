use rustidocs::storage::deserializer::deserialize_db;

fn main() {
    let ds = deserialize_db().unwrap();
    println!("Datos");
    println!("{:?}", ds.string_db);
    println!("{:?}", ds.list_db);
    println!("{:?}", ds.set_db);
}
