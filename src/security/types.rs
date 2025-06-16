
pub type Username = String;
pub type Password = String; // => ESTO ES PARA QUE PUEDA SER CAMBIADO POR UNA CONTRASEÑA CIFRADA SI HACE FALTA

pub enum ValidationError{
    UserNotFound,
    IncorrectPassword,
}
