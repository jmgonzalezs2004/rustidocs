use super::operation::generic::Applicable;
use super::operation::generic::GenericOperation;
use super::operation::generic::Transformable;
/// Modulo de control generico, recibe la estructura de datos
/// y las operaciones que se van a aplicar sobre ella.
/// D es la estructura de datos que se va a modificar.
/// O es la operacion que se va a aplicar sobre D.
/// O debe poder transformarse a si misma.
/// O debe poder aplicarse a D.
///
/// Ejemplos:
/// Procesador de texto: D es string y O es una operacion de texto (insertar o eliminar un caracter).
/// Planilla de calculo: D es una matriz y O es una operacion de planilla (insertar o eliminar una celda).
///
pub struct ControlService<D, O>
where
    O: Applicable<D> + Transformable + Clone,
{
    pub data: D,
    pub operations_log: Vec<GenericOperation<O>>,
    pub version: u64,
}

impl<D, O> ControlService<D, O>
where
    O: Applicable<D> + Transformable + Clone,
{
    fn new(data: D) -> Self {
        ControlService {
            data,
            operations_log: Vec::new(),
            version: 0,
        }
    }

    fn apply_operation(&mut self, operation: GenericOperation<O>) -> GenericOperation<O> {
        let offset = operation.base_version - self.version;
    }
}
