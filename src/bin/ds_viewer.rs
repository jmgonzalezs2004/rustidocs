use rustidocs::storage::deserializer::deserialize_db;

fn main() {
    let ds = deserialize_db("./dump.rdb".to_string()).unwrap();
    println!("Datos");
    println!("{:?}", ds.string_db);
    println!("{:?}", ds.list_db);
    println!("{:?}", ds.set_db);
}
