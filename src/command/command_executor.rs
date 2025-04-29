use std::collections::HashMap;
use crate::network::resp_message::RespMessage;
use super::types::DataType;
use crate::command::Instruction;
use crate::command::types::Command;
use crate::command::ResponseType;
use crate::command::commands::*;
use std::collections::HashSet;


pub struct CommandExecutor {
    pub db: HashMap<String, DataType>,
}

impl CommandExecutor {
    pub fn new() -> Self {
        CommandExecutor {
            db: HashMap::new(),
        }
    }

    pub fn execute_instruction(&mut self, instruction: Instruction) -> RespMessage {
        match instruction.to_command() {
            Ok(command) => match command.execute(&mut self.db) {
                Ok(response) => RespMessage::from_response(response),
                Err(e) => RespMessage::error(e),
            },
            Err(e) => RespMessage::error(e),
        }
    }
}

impl Command {
    pub fn execute(&self, db: &mut HashMap<String, DataType>) -> Result<ResponseType, String> {
        match self {
            Command::Set(key, val) => set_item(db, key, val),
            Command::Get(key) => get_item(db, key),
            Command::Rpush(key, val) | Command::Sadd(key, val) => append_item(db, key, val, &self),
            Command::Lrange(key, start, end) => get_slice(db, key, start, end),
            Command::Smembers(key) => get_set_items(db, key),
            Command::Scard(key) => get_set_data(db, key, None, &self),
            Command::Sismember(key, val) => get_set_data(db, key, Some(val), &self),
            Command::SMove(source, destination, value) => {
                move_data_to_other_set(db, source, destination, value)
            }
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /* STRING TESTS */
    /* SET CMD */

    #[test]
    fn set_works() {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let cmd = Command::Set("DPS_1".to_string(), "Junkrat".to_string());
        let result = cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Str("OK".to_string()));
        match db.get("DPS_1").unwrap() {
            DataType::Str(val) => {
                assert_eq!(*val, "Junkrat".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn set_works_over_list() {
        let mut db = HashMap::new();
        db.insert(
            "DPS".to_string(),
            DataType::List(vec!["Reaper".to_string()]),
        );

        let set_cmd = Command::Set("DPS".to_string(), "Mei".to_string());
        let result = set_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Str("OK".to_string()));
        match db.get("DPS").unwrap() {
            DataType::Str(val) => {
                assert_eq!(*val, "Mei".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn set_works_over_set() {
        let mut db = HashMap::new();
        let mut set_aux = HashSet::new();
        set_aux.insert("Ana".to_string());
        set_aux.insert("Juno".to_string());
        db.insert("SUPS".to_string(), DataType::Set(set_aux));

        let set_cmd = Command::Set("SUPS".to_string(), "Mercy".to_string());
        let result = set_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Str("OK".to_string()));
        match db.get("SUPS").unwrap() {
            DataType::Str(val) => {
                assert_eq!(*val, "Mercy".to_string());
            }
            _ => assert!(false),
        }
    }

    /* GET CMD */
    #[test]
    fn get_works() {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let set_cmd = Command::Set("DPS_2".to_string(), "Moira".to_string());
        let _ = set_cmd.execute(&mut db).unwrap();

        let get_cmd = Command::Get("DPS_2".to_string());
        let result = get_cmd.execute(&mut db);
        assert_eq!(result.unwrap(), ResponseType::Str("Moira".to_string()));
        assert_eq!(db.len(), 1);
    }

    #[test]
    fn get_works_over_non_existent_key() {
        let mut db = HashMap::new();
        let get_cmd = Command::Get("DPS".to_string());
        let result = get_cmd.execute(&mut db);

        assert_eq!(db.len(), 0);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "(nil)");
    }

    #[test]
    fn get_doesnt_work_over_list() {
        let mut db = setup_db_with_dps_heroes();
        let get_cmd = Command::Get("DPS".to_string());
        let result = get_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE");
        match db.get("DPS").unwrap() {
            DataType::List(list) => {
                assert_eq!(list.len(), 5);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
                assert_eq!(list[3], "Torbjorn".to_string());
                assert_eq!(list[4], "Echo".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn get_doesnt_work_over_set() {
        let mut db = set_up_db_with_multiple_items_set();
        let get_cmd = Command::Get("Maps".to_string());
        let result = get_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE");
        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .into_iter()
            .map(|s| s.to_string())
            .collect();
        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(*set, expected);
            }
            _ => assert!(false),
        }
    }

    /* LIST TESTS */
    /* RPUSH CMD */

    #[test]
    fn rpush_with_no_previous_items_works() {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let cmd = Command::Rpush("TANKS".to_string(), vec!["DVA".to_string()]);
        let result = cmd.execute(&mut db);

        assert_eq!(result.unwrap(), ResponseType::Int(1));
        assert_eq!(db.len(), 1);
        match db.get("TANKS").unwrap() {
            DataType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "DVA".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn rpush_with_previous_items_works() {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let first_push = Command::Rpush("TANKS".to_string(), vec!["DVA".to_string()]);
        let second_push = Command::Rpush(
            "TANKS".to_string(),
            vec!["Reinhardt".to_string(), "Orisa".to_string()],
        );
        let _ = first_push.execute(&mut db);
        let result = second_push.execute(&mut db);

        assert_eq!(result.unwrap(), ResponseType::Int(3));
        assert_eq!(db.len(), 1); // Solo debe haber una única clave, tanks.

        match db.get("TANKS").unwrap() {
            DataType::List(list) => {
                assert_eq!(list.len(), 3);
                assert_eq!(list[0], "DVA".to_string());
                assert_eq!(list[1], "Reinhardt".to_string());
                assert_eq!(list[2], "Orisa".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn rpush_doesnt_word_after_using_a_set_command() {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let set_cmd = Command::Set("SUPPORT".to_string(), "Kiriko".to_string());
        let _ = set_cmd.execute(&mut db);

        let push_cmd = Command::Rpush(
            "SUPPORT".to_string(),
            vec!["Ana".to_string(), "Moira".to_string()],
        );
        let result = push_cmd.execute(&mut db);
        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());
        assert_eq!(db.len(), 1); // Tamaño db no cambió
        match db.get("SUPPORT").unwrap() {
            DataType::Str(val) => {
                assert_eq!(*val, "Kiriko".to_string());
            }
            _ => assert!(false),
        }
    }

    /* LRANGE CMD */

    #[test]
    fn lrange_empty_list() {
        // Hacer LRANGE de una clave que nunca existió devuelve empty array, no error
        let mut db: HashMap<String, DataType> = HashMap::new();
        let cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = cmd.execute(&mut db);

        assert_eq!(db.len(), 0);
        //assert_eq!(result.unwrap(), "(empty array)".to_string()); pertenece al cli no al programa en sí.
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 0);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_only_one_element_list() {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let first_push_cmd = Command::Rpush("DPS".to_string(), vec!["Ashe".to_string()]);
        let _ = first_push_cmd.execute(&mut db);

        let cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(result.unwrap(), "1) \"Ashe\"".to_string());
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Ashe".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_multiple_elements_list() {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let push_cmd = Command::Rpush(
            "DPS".to_string(),
            vec![
                "Ashe".to_string(),
                "F.R.E.D".to_string(),
                "B.O.B".to_string(),
            ],
        );
        let _ = push_cmd.execute(&mut db);

        let cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(
        //    result.unwrap(),
        //    "1) \"Ashe\"\n2) \"F.R.E.D\"\n3) \"B.O.B\"".to_string()
        //);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 3);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
            }
            _ => assert!(false),
        }
    }

    fn setup_db_with_dps_heroes() -> HashMap<String, DataType> {
        let mut db: HashMap<String, DataType> = HashMap::new();
        let heroes = vec![
            "Ashe".to_string(),
            "F.R.E.D".to_string(),
            "B.O.B".to_string(),
            "Torbjorn".to_string(),
            "Echo".to_string(),
        ];

        db.insert("DPS".to_string(), DataType::List(heroes));
        db
    }

    #[test]
    fn lrange_multiple_elements_list_only_reduced_slice() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 1, 3); // [FRED, BOB, Torb]
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(
        //    result.unwrap(),
        //    "1) \"F.R.E.D\"\n2) \"B.O.B\"\n3) \"Torbjorn\"".to_string()
        //);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 3);
                assert_eq!(list[0], "F.R.E.D".to_string());
                assert_eq!(list[1], "B.O.B".to_string());
                assert_eq!(list[2], "Torbjorn".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_reduced_slice_from_start() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 0, 3); // [FRED, BOB, Torb]
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(
        //    result.unwrap(),
        //    "1) \"Ashe\"\n2) \"F.R.E.D\"\n3) \"B.O.B\"\n4) \"Torbjorn\"".to_string()
        //);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 4);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
                assert_eq!(list[3], "Torbjorn".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_reduced_slice_until_end() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 3, -1); // [FRED, BOB, Torb]
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(result.unwrap(), "1) \"Torbjorn\"\n2) \"Echo\"".to_string());
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 2);
                assert_eq!(list[0], "Torbjorn".to_string());
                assert_eq!(list[1], "Echo".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_out_of_bound_lower_limit() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), -1, -1); // [FRED, BOB, Torb]
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(result.unwrap(), "1) \"Echo\"".to_string());
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Echo".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_out_of_bound_higher_upper_limit() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 100, -1);
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(result.unwrap(), "(empty array)".to_string());
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 0);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_out_of_bound_upper_limit() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 1, 100);

        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(
        //    result.unwrap(),
        //    "1) \"F.R.E.D\"\n2) \"B.O.B\"\n3) \"Torbjorn\"\n4) \"Echo\"".to_string()
        //);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 4);
                assert_eq!(list[0], "F.R.E.D".to_string());
                assert_eq!(list[1], "B.O.B".to_string());
                assert_eq!(list[2], "Torbjorn".to_string());
                assert_eq!(list[3], "Echo".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_out_of_bound_both_limits_repectively() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), -10, 100);

        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(
        //    result.unwrap(),
        //    "1) \"Ashe\"\n2) \"F.R.E.D\"\n3) \"B.O.B\"\n4) \"Torbjorn\"\n5) \"Echo\"".to_string()
        //);
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 5);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
                assert_eq!(list[3], "Torbjorn".to_string());
                assert_eq!(list[4], "Echo".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_both_are_higher_than_len() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 100, 100);

        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(result.unwrap(), "(empty array)".to_string());
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 0);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_lower_limit_is_higher_than_higher_limit() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 4, 3);
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(result.unwrap(), "(empty array)".to_string());
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 0);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_both_limits_are_equal() {
        let mut db = setup_db_with_dps_heroes();
        let cmd = Command::Lrange("DPS".to_string(), 4, 4);
        let result = cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        //assert_eq!(result.unwrap(), "1) \"Echo\"".to_string());
        match result.unwrap() {
            ResponseType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Echo".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn lrange_doest_work_for_a_set_string() {
        let mut db = HashMap::new();
        let set_cmd = Command::Set("DPS".to_string(), "Soldier:76".to_string());
        let _ = set_cmd.execute(&mut db);

        let lrange_cmd = Command::Lrange("DPS".to_string(), 0, -1);
        let result = lrange_cmd.execute(&mut db);
        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE");
    }

    /* SET TESTS */
    /* SADD CMD */

    #[test]
    fn sadd_creates_a_set() {
        let mut db = HashMap::new();
        let set_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["King's Row".to_string(), "Gilbraltar".to_string()],
        );
        let result = set_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(2));

        let mut aux = HashSet::new();
        aux.insert("King's Row".to_string());
        aux.insert("Gilbraltar".to_string());

        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(set.len(), 2);
                assert!(set.contains("King's Row"));
                assert!(set.contains("Gilbraltar"));
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn sadd_adds_to_current_set() {
        let mut db = HashMap::new();
        let create_set_cmd = Command::Sadd(
            "Maps".to_string(),
            vec!["King's Row".to_string(), "Gilbraltar".to_string()],
        );
        let _ = create_set_cmd.execute(&mut db);

        let set_add_cmd = Command::Sadd("Maps".to_string(), vec!["Antartica".to_string()]);
        let result = set_add_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(3));

        let mut aux = HashSet::new();
        aux.insert("King's Row".to_string());
        aux.insert("Gilbraltar".to_string());
        aux.insert("Antartica".to_string());

        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(set.len(), 3);
                assert!(set.contains("King's Row"));
                assert!(set.contains("Gilbraltar"));
                assert!(set.contains("Antartica"));
            }
            _ => assert!(false),
        };
    }

    #[test]
    fn sadd_doesnt_work_over_set_strings() {
        let mut db = HashMap::new();
        let set_cmd = Command::Set("Ashe".to_string(), "B.O.B".to_string());
        let _ = set_cmd.execute(&mut db);

        let sadd_cmd = Command::Sadd("Ashe".to_string(), vec!["F.R.E.D".to_string()]);
        let result_sadd = sadd_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result_sadd.unwrap_err(), "WRONGTYPE");

        let get_cmd = Command::Get("Ashe".to_string()); // Reviso que no modifique lo que había antes
        let result_set = get_cmd.execute(&mut db);
        assert_eq!(result_set.unwrap(), ResponseType::Str("B.O.B".to_string()));
    }

    #[test]
    fn sadd_doesnt_work_over_lists() {
        let mut db = HashMap::new();
        let push_cmd = Command::Rpush("Ashe".to_string(), vec!["B.O.B".to_string()]);
        let _ = push_cmd.execute(&mut db);

        let sadd_cmd = Command::Sadd("Ashe".to_string(), vec!["F.R.E.D".to_string()]);
        let result_sadd = sadd_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result_sadd.unwrap_err(), "WRONGTYPE");
    }

    /* SMEMBERS CMD */

    #[test]
    fn smembers_works_properly_over_an_empty_set() {
        let mut db = HashMap::new();
        let smem_cmd = Command::Smembers("Winton".to_string());
        let result = smem_cmd.execute(&mut db);

        assert_eq!(db.len(), 0);
        assert_eq!(result.unwrap(), ResponseType::Set(HashSet::new()));
    }

    #[test]
    fn smembers_works_properly_over_one_item_set() {
        let mut db = HashMap::new();
        let sadd_cmd = Command::Sadd("Winton".to_string(), vec!["Honey".to_string()]);
        let _ = sadd_cmd.execute(&mut db);

        let smember_cmd = Command::Smembers("Winton".to_string());
        let result = smember_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        match result.unwrap() {
            ResponseType::Set(set) => {
                assert_eq!(set.len(), 1);
                assert!(set.contains("Honey"));
            }
            _ => assert!(false),
        }
        match db.get("Winton").unwrap() {
            DataType::Set(set) => {
                assert_eq!(set.len(), 1);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn smembers_works_properly_over_multiple_items_set() {
        let mut db = HashMap::new();
        let sadd_cmd = Command::Sadd(
            "Winton".to_string(),
            vec!["Honey".to_string(), "Glasses".to_string()],
        );
        let _ = sadd_cmd.execute(&mut db);

        let smember_cmd = Command::Smembers("Winton".to_string());
        let result = smember_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        match result.unwrap() {
            ResponseType::Set(set) => {
                assert_eq!(set.len(), 2);
                assert!(set.contains("Honey"));
                assert!(set.contains("Glasses"));
            }
            _ => assert!(false),
        }
        match db.get("Winton").unwrap() {
            DataType::Set(set) => {
                assert_eq!(set.len(), 2);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn smembers_doesnt_work_over_set_strings() {
        let mut db = HashMap::new();
        let set_cmd = Command::Set("Ashe".to_string(), "B.O.B".to_string());
        let _ = set_cmd.execute(&mut db);

        let smember_cmd = Command::Smembers("Ashe".to_string());
        let result = smember_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE");
        match db.get("Ashe").unwrap() {
            DataType::Str(val) => {
                assert_eq!(*val, "B.O.B".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn smembers_doesnt_work_over_lists() {
        let mut db = HashMap::new();
        let push_cmd = Command::Rpush("Maps".to_string(), vec!["Oasis".to_string()]);
        let _ = push_cmd.execute(&mut db);

        let smember_cmd = Command::Smembers("Maps".to_string());
        let result = smember_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE");

        match db.get("Maps").unwrap() {
            DataType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Oasis".to_string());
            }
            _ => assert!(false),
        }
    }

    /* SCARD CMD */

    #[test]
    fn scard_works_over_no_set() {
        let mut db = HashMap::new();
        let scard_cmd = Command::Scard("Maps".to_string());
        let result = scard_cmd.execute(&mut db);

        assert_eq!(db.len(), 0);
        assert_eq!(result.unwrap(), ResponseType::Int(0));
    }

    #[test]
    fn scard_works_over_one_item_set() {
        let mut db = HashMap::new();
        let sadd_cmd = Command::Sadd("Genji".to_string(), vec!["I need healing".to_string()]);
        let _ = sadd_cmd.execute(&mut db);

        let scard_cmd = Command::Scard("Genji".to_string());
        let result = scard_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(1));

        match db.get("Genji").unwrap() {
            DataType::Set(set) => {
                assert_eq!(set.len(), 1);
                assert!(set.contains("I need healing"));
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn scard_works_over_multiple_items_set() {
        let mut db = HashMap::new();
        let sadd_cmd = Command::Sadd(
            "Maps".to_string(),
            vec![
                "El Dorado".to_string(),
                "Petra".to_string(),
                "Busan".to_string(),
            ],
        );
        let _ = sadd_cmd.execute(&mut db);

        let scard_cmd = Command::Scard("Maps".to_string());
        let result = scard_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(3));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .into_iter()
            .map(|s| s.to_string())
            .collect();
        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(*set, expected);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn scard_doesnt_work_over_set_strings() {
        let mut db = HashMap::new();
        let set_cmd = Command::Set("Hammond".to_string(), "Ball".to_string());
        let _ = set_cmd.execute(&mut db);

        let scard_cmd = Command::Scard("Hammond".to_string());
        let result = scard_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE");
        match db.get("Hammond").unwrap() {
            DataType::Str(val) => {
                assert_eq!(*val, "Ball".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn scard_doesnt_works_over_lists() {
        let mut db = HashMap::new();
        let push_cmd = Command::Rpush("Maps".to_string(), vec!["Paris".to_string()]);
        let _ = push_cmd.execute(&mut db);

        let scard_cmd = Command::Scard("Maps".to_string());
        let result = scard_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE");
        match db.get("Maps").unwrap() {
            DataType::List(list) => {
                assert_eq!(list.len(), 1);
                assert_eq!(list[0], "Paris".to_string());
            }
            _ => assert!(false),
        }
    }

    fn set_up_db_with_multiple_items_set() -> HashMap<String, DataType> {
        let mut db = HashMap::new();
        let mut set = HashSet::new();
        set.insert("El Dorado".to_string());
        set.insert("Petra".to_string());
        set.insert("Busan".to_string());

        db.insert("Maps".to_string(), DataType::Set(set));
        db
    }

    /* SISMEMEBER CMD */

    #[test]
    fn sismember_works_for_non_existent_set() {
        let mut db = HashMap::new();
        let cmd = Command::Sismember("Game modes".to_string(), "Archives".to_string());
        let result = cmd.execute(&mut db);

        assert_eq!(db.len(), 0);
        assert_eq!(result.unwrap(), ResponseType::Int(0));
    }

    #[test]
    fn sismember_works_for_non_existent_value() {
        let mut db = set_up_db_with_multiple_items_set();
        let cmd = Command::Sismember("Maps".to_string(), "Gilbraltar".to_string());
        let result = cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(0));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .into_iter()
            .map(|s| s.to_string())
            .collect();

        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(*set, expected);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn sismember_works_for_one_item_set() {
        let mut db = HashMap::new();
        let sadd_cmd = Command::Sadd("Maps".to_string(), vec!["El Dorado".to_string()]);
        let _ = sadd_cmd.execute(&mut db);

        let sismember_cmd = Command::Sismember("Maps".to_string(), "El Dorado".to_string());
        let result = sismember_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado"].into_iter().map(|s| s.to_string()).collect();

        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(*set, expected);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn sismember_works_for_multiple_items_set() {
        let mut db = set_up_db_with_multiple_items_set();
        let cmd = Command::Sismember("Maps".to_string(), "Petra".to_string());
        let result = cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .into_iter()
            .map(|s| s.to_string())
            .collect();

        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(*set, expected);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn sismember_works_for_multiple_items_set_at_beggining() {
        let mut db = set_up_db_with_multiple_items_set();
        let cmd = Command::Sismember("Maps".to_string(), "El Dorado".to_string());
        let result = cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .into_iter()
            .map(|s| s.to_string())
            .collect();

        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(*set, expected);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn sismember_works_for_multiple_items_set_at_end() {
        let mut db = set_up_db_with_multiple_items_set();
        let cmd = Command::Sismember("Maps".to_string(), "Busan".to_string());
        let result = cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap(), ResponseType::Int(1));

        let expected: HashSet<String> = ["El Dorado", "Petra", "Busan"]
            .into_iter()
            .map(|s| s.to_string())
            .collect();

        match db.get("Maps").unwrap() {
            DataType::Set(set) => {
                assert_eq!(*set, expected);
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn sismember_doesnt_work_for_set_strings() {
        let mut db = HashMap::new();
        let set_cmd = Command::Set("Mei".to_string(), "Iceberg".to_string());
        let _ = set_cmd.execute(&mut db);

        let sismember_cmd = Command::Sismember("Mei".to_string(), "Iceberg".to_string());
        let result = sismember_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());

        match db.get("Mei").unwrap() {
            DataType::Str(val) => {
                assert_eq!(*val, "Iceberg".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn sismember_doesnt_work_for_lists() {
        let mut db = setup_db_with_dps_heroes();
        let sismember_cmd = Command::Sismember("DPS".to_string(), "F.R.E.D".to_string());
        let result = sismember_cmd.execute(&mut db);

        assert_eq!(db.len(), 1);
        assert_eq!(result.unwrap_err(), "WRONGTYPE".to_string());

        match db.get("DPS").unwrap() {
            DataType::List(list) => {
                assert_eq!(list.len(), 5);
                assert_eq!(list[0], "Ashe".to_string());
                assert_eq!(list[1], "F.R.E.D".to_string());
                assert_eq!(list[2], "B.O.B".to_string());
                assert_eq!(list[3], "Torbjorn".to_string());
                assert_eq!(list[4], "Echo".to_string());
            }
            _ => assert!(false),
        }
    }

    #[test]
    fn smove_works_for_an_empty_set() {
        let mut db = HashMap::new();
        let smove_cmd = Command::SMove(
            "Maps".to_string(),
            "Maps2".to_string(),
            "El Dorado".to_string(),
        );
        let result = smove_cmd.execute(&mut db);

        assert_eq!(db.len(), 0);
        assert_eq!(result.unwrap(), ResponseType::Int(0));
    }

    #[test]
    fn smove_works_for_an_non_empty_set() {
        let mut db = HashMap::new();

        // Crear el conjunto de origen con 3 elementos
        let sadd_cmd = Command::Sadd(
            "SourceSet".to_string(),
            vec![
                "El Dorado".to_string(),
                "Petra".to_string(),
                "Busan".to_string(),
            ],
        );
        let _ = sadd_cmd.execute(&mut db);

        // Crear el conjunto de destino vacío
        let sadd_cmd_empty = Command::Sadd("DestinationSet".to_string(), vec![]);
        let _ = sadd_cmd_empty.execute(&mut db);

        // Mover un elemento de SourceSet a DestinationSet
        let smove_cmd = Command::SMove(
            "SourceSet".to_string(),
            "DestinationSet".to_string(),
            "Petra".to_string(),
        );
        let result = smove_cmd.execute(&mut db);

        // Verificar que el resultado sea exitoso (1)
        assert_eq!(result.unwrap(), ResponseType::Int(1));

        // Verificar que el elemento fue eliminado de SourceSet
        match db.get("SourceSet").unwrap() {
            DataType::Set(set) => {
                assert_eq!(set.len(), 2);
                assert!(set.contains("El Dorado"));
                assert!(set.contains("Busan"));
                assert!(!set.contains("Petra"));
            }
            _ => assert!(false),
        }

        // Verificar que el elemento fue agregado a DestinationSet
        match db.get("DestinationSet").unwrap() {
            DataType::Set(set) => {
                assert_eq!(set.len(), 1);
                assert!(set.contains("Petra"));
            }
            _ => assert!(false),
        }
    }
}
