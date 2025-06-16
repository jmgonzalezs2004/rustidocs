
use super::permissions::Permissions;
use super::user::User;
use super::types::{Username,Password,ValidationError};
use std::collections::HashMap;



pub struct UserBase{
    users: HashMap<Username,User>,
}


impl UserBase{
    fn validate_user(username: Username, password:Password) -> Result<Permissions,ValidationError>  {
        Err(ValidationError::IncorrectPassword)
    }

    fn add_user(user:User){
        
    }
}


#[cfg(test)]
mod test{
    use super::*;

    #[test]
    fn test_add_user(){

    }

    #[test]
    fn 
}