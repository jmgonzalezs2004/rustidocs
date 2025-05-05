use crate::network::resp_message::RespMessage;
use crate::command::Instruction;
use crate::command::types::Command;
use crate::command::ResponseType;
use crate::command::commands::*;
use crate::storage::data_store::DataStore;

pub struct CommandExecutor {
    pub db: DataStore,
}

impl CommandExecutor {
    pub fn new() -> Self {
        CommandExecutor { db: DataStore::new() }
    }

    pub fn execute_instruction(&mut self, instruction: Instruction) -> RespMessage {
        match instruction.to_command() {
            Ok(command) => match self.execute(command) {
                Ok(response) => RespMessage::from_response(response),
                Err(e) => RespMessage::error(e),
            },
            Err(e) => RespMessage::error(e),
        }
    }

    pub fn execute(&mut self, command: Command) -> Result<ResponseType, String> {
        command.execute(&mut self.db)
    }
}

impl Command {
    pub fn execute(&self, store: &mut DataStore) -> Result<ResponseType, String> {
        match self {
            Command::Set(key, value) => set_item(store, key.clone(), value.clone()),
            Command::Get(key) => get_item(store, key),
            Command::Rpush(key, values) => append_item(store, key.clone(), values.clone()),
            Command::Sadd(key, values) => sadd_item(store, key.clone(), values.clone()),
            Command::Lrange(key, start, end) => get_slice(store, key, *start, *end),
            Command::Smembers(key) => get_set_items(store, key),
            Command::Scard(key) => get_set_data(store, key, None, self),
            Command::Sismember(key, val) => get_set_data(store, key, Some(val), self),
            Command::SMove(source, destination, value) => {
                move_data_to_other_set(store, source, destination, value)
            }
            // ...
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn setup_data_store_with_dps_heroes() -> DataStore {
        // Crea un DataStore con una lista en la llave "DPS"
        let mut store = DataStore::new();
        store.list_db.insert(
            "DPS".to_string(),
            vec![
                "Ashe".to_string(),
                "F.R.E.D".to_string(),
                "B.O.B".to_string(),
                "Torbjorn".to_string(),
                "Echo".to_string(),
            ],
        );
        store
    }

    fn set_up_db_with_multiple_items_set() -> DataStore {
        // Crea un DataStore con un set en la llave "Maps"
        let mut store = DataStore::new();
        let mut set = HashSet::new();
        set.insert("El Dorado".to_string());
        set.insert("Petra".to_string());
        set.insert("Busan".to_string());
        store.set_db.insert("Maps".to_string(), set);
        store
    }

    /* STRING TESTS */
    /* SET CMD */

    #[test]
    fn set_works() {
        let mut store = DataStore::new();
        let cmd = Command::Set("DPS_1".to_string(), "Junkrat".to_string());
        let result = cmd.execute(&mut store);

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), ResponseType::Str("OK".to_string()));
        assert_eq!(store.string_db.get("DPS_1").unwrap(), "Junkrat");
    }

    #[test]
    fn set_works_over_list() {
        let mut store = DataStore::new();
        store.list_db.insert("DPS".to_string(), vec!["Reaper".to_string()]);

        let set_cmd = Command::Set("DPS".to_string(), "Mei".to_string());
        let result = set_cmd.execute(&mut store);

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), ResponseType::Str("OK".to_string()));
        assert_eq!(store.string_db.get("DPS").unwrap(), "Mei");
        assert!(store.list_db.get("DPS").is_none());
    }

    #[test]
    fn set_works_over_set() {
        let mut store = DataStore::new();
        let mut set_aux = HashSet::new();
        set_aux.insert("Ana".to_string());
        set_aux.insert("Juno".to_string());
        store.set_db.insert("SUPS".to_string(), set_aux);

        let set_cmd = Command::Set("SUPS".to_string(), "Mercy".to_string());
        let result = set_cmd.execute(&mut store);

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), ResponseType::Str("OK".to_string()));
        assert_eq!(store.string_db.get("SUPS").unwrap(), "Mercy");
        assert!(store.set_db.get("SUPS").is_none());
    }


    /* GET CMD */
    #[test]
    fn get_works() {
        let mut store = DataStore::new();
        let set_cmd = Command::Set("DPS_2".to_string(), "Moira".to_string());
        let _ = set_cmd.execute(&mut store).unwrap();
 
        let get_cmd = Command::Get("DPS_2".to_string());
        let result = get_cmd.execute(&mut store);
        assert_eq!(result.unwrap(), ResponseType::Str("Moira".to_string()));
        assert_eq!(store.string_db.get("DPS_2").unwrap(), "Moira");
    }
 
    #[test]
    fn get_works_over_non_existent_key() {
        let mut store = DataStore::new();
        let get_cmd = Command::Get("DPS".to_string());
        let result = get_cmd.execute(&mut store);
 
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "(nil)".to_string());
    }
 
    #[test]
    fn get_doesnt_work_over_list() {
        let mut store = setup_data_store_with_dps_heroes();
        let get_cmd = Command::Get("DPS".to_string());
        let result = get_cmd.execute(&mut store);
 
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        let list = store.list_db.get("DPS").unwrap();
        assert_eq!(list.len(), 5);
        assert_eq!(list[0], "Ashe".to_string());
        assert_eq!(list[1], "F.R.E.D".to_string());
        assert_eq!(list[2], "B.O.B".to_string());
        assert_eq!(list[3], "Torbjorn".to_string());
        assert_eq!(list[4], "Echo".to_string());
    }
 
    #[test]
    fn get_doesnt_work_over_set() {
        let mut store = set_up_db_with_multiple_items_set();
        let get_cmd = Command::Get("Maps".to_string());
        let result = get_cmd.execute(&mut store);
 
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
             .iter()
             .map(|s| s.to_string())
             .collect();
        let set_val = store.set_db.get("Maps").unwrap();
        assert_eq!(set_val, &expected);
    }

    /* RPUSH CMD (LIST TESTS) */

    #[test]
    fn rpush_with_no_previous_items_works() {
        let mut store = DataStore::new();
        let cmd = Command::Rpush("TANKS".to_string(), vec!["DVA".to_string()]);
        let result = cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(1));
        assert!(store.string_db.is_empty());
        assert!(store.set_db.is_empty());
        let list = store.list_db.get("TANKS").expect("Debe existir la lista");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0], "DVA".to_string());
    }

    #[test]
    fn rpush_with_previous_items_works() {
        let mut store = DataStore::new();
        let first_push = Command::Rpush("TANKS".to_string(), vec!["DVA".to_string()]);
        let second_push = Command::Rpush(
            "TANKS".to_string(),
            vec!["Reinhardt".to_string(), "Orisa".to_string()],
        );
        let _ = first_push.execute(&mut store).unwrap();
        let result = second_push.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(3));
        assert_eq!(store.list_db.len(), 1);
        let list = store.list_db.get("TANKS").expect("Debe existir la lista");
        assert_eq!(list.len(), 3);
        assert_eq!(list[0], "DVA".to_string());
        assert_eq!(list[1], "Reinhardt".to_string());
        assert_eq!(list[2], "Orisa".to_string());
    }

    #[test]
    fn rpush_doesnt_work_after_using_a_set_command() {
        let mut store = DataStore::new();
        let set_cmd = Command::Set("SUPPORT".to_string(), "Kiriko".to_string());
        let _ = set_cmd.execute(&mut store);

        let push_cmd = Command::Rpush(
            "SUPPORT".to_string(),
            vec!["Ana".to_string(), "Moira".to_string()],
        );
        let result = push_cmd.execute(&mut store);
        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        assert_eq!(store.string_db.len(), 1);
        assert_eq!(store.string_db.get("SUPPORT").unwrap(), "Kiriko");
    }

    /* LRANGE CMD */
    #[test]
    fn lrange_empty_list() {
        let mut store = DataStore::new();
        let cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = cmd.execute(&mut store);

        match result.unwrap() {
            ResponseType::List(list) => assert_eq!(list.len(), 0),
            _ => assert!(false, "Se esperaba un List vacío"),
        }
    }

    #[test]
    fn lrange_only_one_element_list() {
        let mut store = DataStore::new();
        let first_push_cmd = Command::Rpush("DPS".to_string(), vec!["Ashe".to_string()]);
        let _ = first_push_cmd.execute(&mut store);

        let cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Ashe".to_string());
            }
            _ => assert!(false, "Se esperaba un List con 1 elemento"),
        }
    }

    #[test]
    fn lrange_multiple_elements_list() {
        let mut store = DataStore::new();
        let push_cmd = Command::Rpush(
            "DPS".to_string(),
            vec![
                "Ashe".to_string(),
                "F.R.E.D".to_string(),
                "B.O.B".to_string(),
            ],
        );
        let _ = push_cmd.execute(&mut store);

        let cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 3);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
            }
            _ => assert!(false, "Se esperaba un List con 3 elementos"),
        }
    }

    #[test]
    fn lrange_multiple_elements_list_only_reduced_slice() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 1, 3); 
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 3);
                assert_eq!(list[0], "F.R.E.D".to_string());
                assert_eq!(list[1], "B.O.B".to_string());
                assert_eq!(list[2], "Torbjorn".to_string());
            }
            _ => assert!(false, "Se esperaba un List de 3 elementos"),
        }
    }

    #[test]
    fn lrange_reduced_slice_from_start() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 0, 3); 
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 4);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
                assert_eq!(list[3], "Torbjorn".to_string());
            }
            _ => assert!(false, "Se esperaba un List de 4 elementos"),
        }
    }

    #[test]
    fn lrange_reduced_slice_until_end() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 3, -1);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 2);
                assert_eq!(list[0], "Torbjorn".to_string());
                assert_eq!(list[1], "Echo".to_string());
            }
            _ => assert!(false, "Se esperaba un List de 2 elementos"),
        }
    }

    #[test]
    fn lrange_out_of_bound_lower_limit() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), -1, -1);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Echo".to_string());
            }
            _ => assert!(false, "Se esperaba un List con 1 elemento"),
        }
    }

    #[test]
    fn lrange_out_of_bound_higher_upper_limit() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 100, -1);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 0);
            }
            _ => assert!(false, "Se esperaba un List vacío"),
        }
    }

    #[test]
    fn lrange_out_of_bound_upper_limit() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 1, 100);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 4);
                assert_eq!(list[0], "F.R.E.D".to_string());
                assert_eq!(list[1], "B.O.B".to_string());
                assert_eq!(list[2], "Torbjorn".to_string());
                assert_eq!(list[3], "Echo".to_string());
            }
            _ => assert!(false, "Se esperaba un List de 4 elementos"),
        }
    }

    #[test]
    fn lrange_out_of_bound_both_limits_repectively() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), -10, 100);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 5);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
                assert_eq!(list[3], "Torbjorn".to_string());
                assert_eq!(list[4], "Echo".to_string());
            }
            _ => assert!(false, "Se esperaba un List de 5 elementos"),
        }
    }

    #[test]
    fn lrange_both_are_higher_than_len() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 100, 100);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 0);
            }
            _ => assert!(false, "Se esperaba un List vacío"),
        }
    }

    #[test]
    fn lrange_lower_limit_is_higher_than_higher_limit() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 4, 3);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 0);
            }
            _ => assert!(false, "Se esperaba un List vacío"),
        }
    }

    #[test]
    fn lrange_both_limits_are_equal() {
        let mut store = setup_data_store_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 4, 4);
        let result = cmd.execute(&mut store);
        assert_eq!(store.list_db.len(), 1);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Echo".to_string());
            }
            _ => assert!(false, "Se esperaba un List con 1 elemento"),
        }
    }

    #[test]
    fn lrange_doesnt_work_for_a_set_string() {
        let mut store = DataStore::new();
        let set_cmd = Command::Set("DPS".to_string(), "Soldier:76".to_string());
        let _ = set_cmd.execute(&mut store);
        let lrange_cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = lrange_cmd.execute(&mut store);
        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
    }

    /* SET TESTS */
    /* SADD CMD */

    #[test]
    fn sadd_creates_a_set() {
        let mut store = DataStore::new();
        let set_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["King's Row".to_string(), "Gilbraltar".to_string()],
        );
        let result = set_cmd.execute(&mut store);

        // La función debe retornar la cantidad de elementos insertados.
        assert_eq!(result.unwrap(), ResponseType::Int(2));

        // Ahora se espera que "Maps" aparezca en el contenedor de sets.
        assert_eq!(store.set_db.len(), 1);
        let set = store.set_db.get("Maps").expect("Debe existir el set");
        let mut aux = HashSet::new();
        aux.insert("King's Row".to_string());
        aux.insert("Gilbraltar".to_string());
        assert_eq!(set, &aux);
    }

    #[test]
    fn sadd_adds_to_current_set() {
        let mut store = DataStore::new();
        let create_set_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["King's Row".to_string(), "Gilbraltar".to_string()],
        );
        let _ = create_set_cmd.execute(&mut store);

        let set_add_cmd = Command::Sadd("Maps".to_string(), vec!["Antartica".to_string()]);
        let result = set_add_cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(1));
        // Se espera que el set tenga 3 elementos.
        let mut aux = HashSet::new();
        aux.insert("King's Row".to_string());
        aux.insert("Gilbraltar".to_string());
        aux.insert("Antartica".to_string());

        assert_eq!(store.set_db.len(), 1);
        let set = store.set_db.get("Maps").expect("Debe existir el set");
        assert_eq!(set.len(), 3);
        for expected in aux {
            assert!(set.contains(&expected));
        }
    }

    #[test]
    fn sadd_doesnt_work_over_set_strings() {
        let mut store = DataStore::new();
        // Primero, se inserta un STRING con el comando SET en lugar de un set.
        let set_cmd = Command::Set("Ashe".to_string(), "B.O.B".to_string());
        let _ = set_cmd.execute(&mut store);

        let sadd_cmd = Command::Sadd("Ashe".to_string(), vec!["F.R.E.D".to_string()]);
        let result_sadd = sadd_cmd.execute(&mut store);

        assert_eq!(result_sadd.unwrap_err(), "WRONGTYPE".to_string());
        // La llave "Ashe" debe seguir en string_db.
        assert_eq!(store.string_db.len(), 1);
        assert_eq!(store.string_db.get("Ashe").unwrap(), "B.O.B");
    }

    #[test]
    fn sadd_doesnt_work_over_lists() {
        let mut store = DataStore::new();
        // Insertamos una lista en "Ashe" mediante RPUSH.
        let push_cmd = Command::Rpush("Ashe".to_string(), vec!["B.O.B".to_string()]);
        let _ = push_cmd.execute(&mut store);

        let sadd_cmd = Command::Sadd("Ashe".to_string(), vec!["F.R.E.D".to_string()]);
        let result_sadd = sadd_cmd.execute(&mut store);

        assert_eq!(result_sadd.unwrap_err(), "WRONGTYPE".to_string());
        // "Ashe" debe permanecer en el contenedor de listas.
        assert_eq!(store.list_db.len(), 1);
        let list = store.list_db.get("Ashe").unwrap();
        assert_eq!(list, &vec!["B.O.B".to_string()]);
    }

    /* SMEMBERS CMD */

    #[test]
    fn smembers_works_properly_over_an_empty_set() {
        let mut store = DataStore::new();
        let smem_cmd = Command::Smembers("Winton".to_string());
        let result = smem_cmd.execute(&mut store);

        // Al no existir la clave "Winton" se devuelve un set vacío.
        assert_eq!(result.unwrap(), ResponseType::Set(HashSet::new()));
    }

    #[test]
    fn smembers_works_properly_over_one_item_set() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd("Winton".to_string(), vec!["Honey".to_string()]);
        let _ = sadd_cmd.execute(&mut store);

        let smember_cmd = Command::Smembers("Winton".to_string());
        let result = smember_cmd.execute(&mut store);

        match result.unwrap() {
            ResponseType::Set(set) => {
                assert_eq!(set.len(), 1);
                assert!(set.contains("Honey"));
            }
            _ => assert!(false, "Se esperaba un ResponseType::Set"),
        }
        // Se verifica internamente
        assert_eq!(store.set_db.len(), 1);
        let set = store.set_db.get("Winton").unwrap();
        assert_eq!(set.len(), 1);
    }

    #[test]
    fn smembers_works_properly_over_multiple_items_set() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd(
            "Winton".to_string(),
            vec!["Honey".to_string(), "Glasses".to_string()],
        );
        let _ = sadd_cmd.execute(&mut store);

        let smember_cmd = Command::Smembers("Winton".to_string());
        let result = smember_cmd.execute(&mut store);

        match result.unwrap() {
            ResponseType::Set(set) => {
                assert_eq!(set.len(), 2);
                assert!(set.contains("Honey"));
                assert!(set.contains("Glasses"));
            }
            _ => assert!(false, "Se esperaba un ResponseType::Set"),
        }
        // Verificamos el estado interno.
        let set = store.set_db.get("Winton").unwrap();
        assert_eq!(set.len(), 2);
    }

    #[test]
    fn smembers_doesnt_work_over_set_strings() {
        let mut store = DataStore::new();
        let set_cmd = Command::Set("Ashe".to_string(), "B.O.B".to_string());
        let _ = set_cmd.execute(&mut store);

        let smember_cmd = Command::Smembers("Ashe".to_string());
        let result = smember_cmd.execute(&mut store);

        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        // "Ashe" debe seguir en el contenedor de strings.
        assert_eq!(store.string_db.len(), 1);
        assert_eq!(store.string_db.get("Ashe").unwrap(), "B.O.B");
    }

    #[test]
    fn smembers_doesnt_work_over_lists() {
        let mut store = DataStore::new();
        // Inserta una lista en "Maps" por medio de RPUSH.
        let push_cmd = Command::Rpush("Maps".to_string(), vec!["Oasis".to_string()]);
        let _ = push_cmd.execute(&mut store);

        let smember_cmd = Command::Smembers("Maps".to_string());
        let result = smember_cmd.execute(&mut store);

        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        // La clave "Maps" debe permanecer en list_db.
        let list = store.list_db.get("Maps").unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0], "Oasis".to_string());
    }

    /* SCARD CMD */

    #[test]
    fn scard_works_over_no_set() {
        let mut store = DataStore::new();
        let scard_cmd = Command::Scard("Maps".to_string());
        let result = scard_cmd.execute(&mut store);

        // Al no existir el set se retorna 0.
        assert_eq!(result.unwrap(), ResponseType::Int(0));
    }

    #[test]
    fn scard_works_over_one_item_set() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd("Genji".to_string(), vec!["I need healing".to_string()]);
        let _ = sadd_cmd.execute(&mut store);

        let scard_cmd = Command::Scard("Genji".to_string());
        let result = scard_cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let set = store.set_db.get("Genji").unwrap();
        assert_eq!(set.len(), 1);
        assert!(set.contains("I need healing"));
    }

    #[test]
    fn scard_works_over_multiple_items_set() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd(
            "Maps".to_string(),
            vec![
                "El Dorado".to_string(),
                "Petra".to_string(),
                "Busan".to_string(),
            ],
        );
        let _ = sadd_cmd.execute(&mut store);

        let scard_cmd = Command::Scard("Maps".to_string());
        let result = scard_cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(3));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let set = store.set_db.get("Maps").unwrap();
        assert_eq!(set, &expected);
    }

    #[test]
    fn scard_doesnt_work_over_set_strings() {
        let mut store = DataStore::new();
        let set_cmd = Command::Set("Hammond".to_string(), "Ball".to_string());
        let _ = set_cmd.execute(&mut store);

        let scard_cmd = Command::Scard("Hammond".to_string());
        let result = scard_cmd.execute(&mut store);

        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        // "Hammond" debe permanecer en string_db.
        assert_eq!(store.string_db.get("Hammond").unwrap(), "Ball");
    }

    #[test]
    fn scard_doesnt_work_over_lists() {
        let mut store = DataStore::new();
        let push_cmd = Command::Rpush("Maps".to_string(), vec!["Paris".to_string()]);
        let _ = push_cmd.execute(&mut store);

        let scard_cmd = Command::Scard("Maps".to_string());
        let result = scard_cmd.execute(&mut store);

        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        // "Maps" debe estar en list_db.
        let list = store.list_db.get("Maps").unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0], "Paris".to_string());
    }

    /* SISMEMBER CMD */

    #[test]
    fn sismember_works_for_non_existent_set() {
        let mut store = DataStore::new();
        let cmd = Command::Sismember("Game modes".to_string(), "Archives".to_string());
        let result = cmd.execute(&mut store);

        // Al no existir la clave, se retorna 0.
        assert_eq!(result.unwrap(), ResponseType::Int(0));
    }

    #[test]
    fn sismember_works_for_non_existent_value() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["El Dorado".to_string(), "Petra".to_string(), "Busan".to_string()],
        );
        let _ = sadd_cmd.execute(&mut store);

        let cmd = Command::Sismember("Maps".to_string(), "Gilbraltar".to_string());
        let result = cmd.execute(&mut store);

        // Se espera 0 ya que "Gilbraltar" no está en el set.
        assert_eq!(result.unwrap(), ResponseType::Int(0));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let set = store.set_db.get("Maps").unwrap();
        assert_eq!(set, &expected);
    }

    #[test]
    fn sismember_works_for_one_item_set() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd("Maps".to_string(), vec!["El Dorado".to_string()]);
        let _ = sadd_cmd.execute(&mut store);

        let sismember_cmd = Command::Sismember("Maps".to_string(), "El Dorado".to_string());
        let result = sismember_cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado"].iter().map(|s| s.to_string()).collect();
        let set = store.set_db.get("Maps").unwrap();
        assert_eq!(set, &expected);
    }

    #[test]
    fn sismember_works_for_multiple_items_set() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["El Dorado".to_string(), "Petra".to_string(), "Busan".to_string()],
        );
        let _ = sadd_cmd.execute(&mut store);

        let cmd = Command::Sismember("Maps".to_string(), "Petra".to_string());
        let result = cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let set = store.set_db.get("Maps").unwrap();
        assert_eq!(set, &expected);
    }

    #[test]
    fn sismember_works_for_multiple_items_set_at_beggining() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["El Dorado".to_string(), "Petra".to_string(), "Busan".to_string()],
        );
        let _ = sadd_cmd.execute(&mut store);

        let cmd = Command::Sismember("Maps".to_string(), "El Dorado".to_string());
        let result = cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let set = store.set_db.get("Maps").unwrap();
        assert_eq!(set, &expected);
    }

    #[test]
    fn sismember_works_for_multiple_items_set_at_end() {
        let mut store = DataStore::new();
        let sadd_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["El Dorado".to_string(), "Petra".to_string(), "Busan".to_string()],
        );
        let _ = sadd_cmd.execute(&mut store);

        let cmd = Command::Sismember("Maps".to_string(), "Busan".to_string());
        let result = cmd.execute(&mut store);

        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let set = store.set_db.get("Maps").unwrap();
        assert_eq!(set, &expected);
    }

    #[test]
    fn sismember_doesnt_work_for_set_strings() {
        let mut store = DataStore::new();
        let set_cmd = Command::Set("Mei".to_string(), "Iceberg".to_string());
        let _ = set_cmd.execute(&mut store);

        let sismember_cmd = Command::Sismember("Mei".to_string(), "Iceberg".to_string());
        let result = sismember_cmd.execute(&mut store);

        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        // "Mei" debe permanecer en string_db.
        assert_eq!(store.string_db.get("Mei").unwrap(), "Iceberg");
    }

    #[test]
    fn sismember_doesnt_work_for_lists() {
        let mut store = DataStore::new();
        // Insertar una lista en "DPS" por ejemplo.
        store.list_db.insert(
            "DPS".to_string(),
            vec![
                "Ashe".to_string(),
                "F.R.E.D".to_string(),
                "B.O.B".to_string(),
                "Torbjorn".to_string(),
                "Echo".to_string(),
            ],
        );

        let sismember_cmd = Command::Sismember("DPS".to_string(), "F.R.E.D".to_string());
        let result = sismember_cmd.execute(&mut store);

        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        // La clave "DPS" debe seguir en list_db y sin cambios.
        let list = store.list_db.get("DPS").unwrap();
        assert_eq!(list.len(), 5);
        assert_eq!(list[0], "Ashe".to_string());
        assert_eq!(list[1], "F.R.E.D".to_string());
        assert_eq!(list[2], "B.O.B".to_string());
        assert_eq!(list[3], "Torbjorn".to_string());
        assert_eq!(list[4], "Echo".to_string());
    }

    /* SMOVE CMD */

    #[test]
    fn smove_works_for_an_empty_set() {
        let mut store = DataStore::new();
        let smove_cmd = Command::SMove(
            "Maps".to_string(),
            "Maps2".to_string(),
            "El Dorado".to_string(),
        );
        let result = smove_cmd.execute(&mut store);

        // Al no existir el set "Maps", no se mueve nada.
        assert_eq!(store.set_db.len(), 0);
        assert_eq!(result.unwrap(), ResponseType::Int(0));
    }

    #[test]
    fn smove_works_for_an_non_empty_set() {
        let mut store = DataStore::new();

        // Crear el conjunto de origen con 3 elementos.
        let sadd_cmd = Command::Sadd(
            "SourceSet".to_string(),
            vec![
                "El Dorado".to_string(),
                "Petra".to_string(),
                "Busan".to_string(),
            ],
        );
        let _ = sadd_cmd.execute(&mut store);

        // Crear el conjunto de destino vacío.
        let sadd_cmd_empty = Command::Sadd("DestinationSet".to_string(), vec![]);
        let _ = sadd_cmd_empty.execute(&mut store);

        // Mover "Petra" de SourceSet a DestinationSet.
        let smove_cmd = Command::SMove(
            "SourceSet".to_string(),
            "DestinationSet".to_string(),
            "Petra".to_string(),
        );
        let result = smove_cmd.execute(&mut store);

        // Se espera que se mueva 1 (exitosamente).
        assert_eq!(result.unwrap(), ResponseType::Int(1));

        // Verificar que "Petra" ya no se encuentre en SourceSet.
        let source_set = store.set_db.get("SourceSet").expect("Debe existir SourceSet");
        assert_eq!(source_set.len(), 2);
        assert!(source_set.contains("El Dorado"));
        assert!(source_set.contains("Busan"));
        assert!(!source_set.contains("Petra"));

        // Verificar que "Petra" se haya insertado en DestinationSet.
        let dest_set = store
            .set_db
            .get("DestinationSet")
            .expect("Debe existir DestinationSet");
        assert_eq!(dest_set.len(), 1);
        assert!(dest_set.contains("Petra"));
    }
}