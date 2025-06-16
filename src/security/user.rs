use super::permissions::Permissions;


pub struct User{
    username: Username,
    password: Password,
    allowed_instructios: Permissions,
}


