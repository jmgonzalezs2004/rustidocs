use crate::security::permissions;

use super::permissions::Permissions;
use super::types::{Password,Username};

pub struct User{
    pub username: Username,
    password: Password,
    pub allowed_instructios: Permissions,
}


impl User{
    pub fn new(username: Username, password: Password,  allowed_instructios:Permissions) -> Self{
        User{
            username,
            password,
            allowed_instructios,
        }
    }

    pub fn is_password(&self, password: Password) -> bool{
        password == self.password
    }

    pub fn get_permission(&self) -> Permissions{
        return self.allowed_instructios.clone()
    }
}