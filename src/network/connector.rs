//use std::fmt::Arguments;
use std::sync::{Arc, Mutex};
use crate::network::nodo::Nodo;
use crate::network::instruction::Instruction;
//use std::io::{BufRead, BufReader,Lines};
//use std::net::{TcpListener, TcpStream};
use std::net::TcpStream;

pub struct Connector{
    node: Arc<Mutex<Nodo>>,
    conection: TcpStream,
}

impl Connector {
    pub fn new(node: Arc<Mutex<Nodo>>, conection: TcpStream) -> Self {
        Self {
            node,
            conection,
        }
    }

    /*pub fn parse(line: &[u8])-> Result<(String), String> {

            match line[0] as char {
                '$' => {
                }
                '*' => {
                    Self::parse_array(line);
                }
                ':' => {
                    parsed_line.push_str("Es un integer");
                }
                '+' => {
                    parsed_line.push_str("Es un simple string");
                }
                '-' => {
                    parsed_line.push_str("Es un error");
                }
                _ => {
                    return Err(format!("Error: No se pudo parsear la línea: {}", line));
                }
        }        return Ok(parsed_line);
    }*/
    
    pub fn parse_integer(array:&[u8])-> i32{
            let mut sign = 1;
            let mut integer = 0;
            let mut first = 1;
            if array[1] ==  '-' as u8{
                sign = -1;
                first = 2;
            }
            else if array[1] == '+' as u8{
                sign = 1;
                first = 2;
            }
            for i in first..array.len(){
                if array[i] == '\r' as u8{
                    break;
                }
                integer = integer * 10 + (array[i] - '0' as u8) as i32;
            }

            integer*sign

    }
    
    ///Sirve para strings simples y errores simples
    pub fn parse_simple_string(array:&[u8])-> String{
        let mut simple_string = String::new();
       for i in 0..array.len(){
            if array[i] == '\r' as u8{
                break;
            }
            simple_string.push(array[i] as char);
        }
        simple_string
    }

    pub fn parse_bulk_string(array:&[u8],len: i32) -> String{
        

        //let lenght = 

        return String::new();

    }

    pub fn parse_array(array:&[u8]) -> Result<Instruction, String> {
        //let array_size = array[1] as i32;
        let instruction_type = String::new();
        let arguments: Vec<String> = Vec::new();

        
        
        
        return Ok(Instruction::new(instruction_type,arguments));
    }
}
