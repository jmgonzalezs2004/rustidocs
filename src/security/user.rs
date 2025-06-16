use crate::security::permissions;

use super::permissions::Permissions;
use super::types::{Password,Username};

pub struct User{
    username: Username,
    password: Password,
    allowed_instructios: Permissions,
}


impl User{
    pub fn new(username: Username, password: Password,  allowed_instructios:Permissions) -> Self{
        User{
            username,
            password,
             allowed_instructios,
        }
    }
}