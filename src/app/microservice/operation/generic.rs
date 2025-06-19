/// Instruccion generica que guarda metadatos, siendo el id de la operacion,
/// la version base y una operacion generica que idealmente deberia implementar los traits
/// de Transformable y Applicable.
pub struct GenericOperation<T> {
    pub operation_id: OperationId,
    pub base_version: u64,
    pub operation: T,
}

/// Identificador de una operacion.
/// El identificador unico se corresponde al id del cliente emisor
/// y el id local de la operacion dentro del cliente.
pub struct OperationId {
    client_id: u64,
    local_seq: u64,
}

/// Trait que transforma una operacion teniendo en cuenta otra operacion
/// y devuelve una nueva operacion.
pub trait Transformable {
    fn transform(&self, other: &Self) -> Self;
}

/// Trait que aplica una operacion a un dato.
/// Este trait es generico y puede ser implementado para cualquier tipo de dato.
/// Por ejemplo, una operacion que inserte texto en un documento de texto
/// o modifique una cuadricula en una planilla de calculo.
pub trait Applicable<D> {
    fn apply(&self, data: &mut D);
}
