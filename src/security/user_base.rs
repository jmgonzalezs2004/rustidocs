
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
}

