use crate::app::microservice::operation::generic::{Applicable, Transformable};

/// Operaciones de texto que pueden ser aplicadas a un documento de texto.
/// Estas operaciones incluyen insertar un caracter en una posicion especifica
/// o eliminar un caracter de una posicion especifica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextOperation {
    Insert { position: usize, character: char },
    Delete { position: usize },
    NoOperation, // Util cuando una operacion no tiene efecto
}

impl Applicable<String> for TextOperation {
    fn apply(&self, data: &mut String) {
        match self {
            TextOperation::Insert {
                position,
                character,
            } => {
                if *position <= data.len() {
                    data.insert(*position, *character);
                } else {
                    // Si la posición es mayor que la longitud del texto,
                    // simplemente se agrega el carácter al final.
                    data.push(*character);
                }
            }
            TextOperation::Delete { position } => {
                if *position < data.len() {
                    data.remove(*position);
                }
            }
            TextOperation::NoOperation => {
                // No hacemos nada, la operación no tiene efecto.
            }
        }
    }
}

impl TextOperation {
    /// Transformación cuando ambas operaciones son inserciones concurrentes.
    /// Si la otra inserción está antes o en la misma posición, desplazamos la posición actual.
    fn transform_insert_insert(&self, other: &Self) -> Self {
        match (self, other) {
            (
                TextOperation::Insert {
                    position: p1,
                    character: c1,
                },
                TextOperation::Insert { position: p2, .. },
            ) => {
                if *p1 < *p2 {
                    self.clone()
                } else if *p1 > *p2 {
                    TextOperation::Insert {
                        position: p1 + 1,
                        character: *c1,
                    }
                } else {
                    // Mismo índice: definimos que la operación "self" se desplaza hacia adelante.
                    TextOperation::Insert {
                        position: p1 + 1,
                        character: *c1,
                    }
                }
            }
            _ => self.clone(), // No debería pasar
        }
    }

    /// Transformación cuando esta operación es insert y la otra es delete.
    /// Si la otra delete está antes que esta inserción, desplazamos hacia atrás la posición.
    fn transform_insert_delete(&self, other: &Self) -> Self {
        match (self, other) {
            (
                TextOperation::Insert {
                    position: p1,
                    character: c1,
                },
                TextOperation::Delete { position: p2 },
            ) => {
                if *p1 <= *p2 {
                    self.clone()
                } else {
                    TextOperation::Insert {
                        position: p1 - 1,
                        character: *c1,
                    }
                }
            }
            _ => self.clone(),
        }
    }

    /// Transformación cuando esta operación es delete y la otra es insert.
    /// Si la otra insert está antes o igual que esta delete, desplazamos hacia adelante la posición.
    fn transform_delete_insert(&self, other: &Self) -> Self {
        match (self, other) {
            (
                TextOperation::Delete { position: p1 },
                TextOperation::Insert { position: p2, .. },
            ) => {
                if *p1 < *p2 {
                    self.clone()
                } else {
                    TextOperation::Delete { position: p1 + 1 }
                }
            }
            _ => self.clone(),
        }
    }
    // Transformación cuando ambas operaciones son deletes.
    // Si ambas deletes son en la misma posición, se convierte en NoOperation.
    fn transform_delete_delete(&self, other: &Self) -> Self {
        match (self, other) {
            (TextOperation::Delete { position: p1 }, TextOperation::Delete { position: p2 }) => {
                if p1 == p2 {
                    // Ambas deletes borran el mismo carácter -> no-op
                    TextOperation::NoOperation
                } else if p1 < p2 {
                    self.clone()
                } else {
                    TextOperation::Delete { position: p1 - 1 }
                }
            }
            _ => self.clone(),
        }
    }
}

impl Transformable for TextOperation {
    fn transform(&self, other: &Self) -> Self {
        match (self, other) {
            (TextOperation::Insert { .. }, TextOperation::Insert { .. }) => {
                self.transform_insert_insert(other)
            }
            (TextOperation::Insert { .. }, TextOperation::Delete { .. }) => {
                self.transform_insert_delete(other)
            }
            (TextOperation::Delete { .. }, TextOperation::Insert { .. }) => {
                self.transform_delete_insert(other)
            }
            (TextOperation::Delete { .. }, TextOperation::Delete { .. }) => {
                self.transform_delete_delete(other)
            }
            (TextOperation::NoOperation, _) => self.clone(),
            (_, TextOperation::NoOperation) => other.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transform_insert_insert() {
        // Caso: inserción en posición menor → sin cambio
        let op1 = TextOperation::Insert {
            position: 2,
            character: 'a',
        };
        let op2 = TextOperation::Insert {
            position: 5,
            character: 'b',
        };
        assert_eq!(op1.transform(&op2), op1);

        // Caso: inserción en posición mayor → desplazamos posición
        let op1 = TextOperation::Insert {
            position: 5,
            character: 'a',
        };
        let op2 = TextOperation::Insert {
            position: 2,
            character: 'b',
        };
        let expected = TextOperation::Insert {
            position: 6,
            character: 'a',
        };
        assert_eq!(op1.transform(&op2), expected);

        // Caso: inserción en la misma posición → desplazamos posición
        let op1 = TextOperation::Insert {
            position: 3,
            character: 'a',
        };
        let op2 = TextOperation::Insert {
            position: 3,
            character: 'b',
        };
        let expected = TextOperation::Insert {
            position: 4,
            character: 'a',
        };
        assert_eq!(op1.transform(&op2), expected);
    }

    #[test]
    fn test_transform_insert_delete() {
        // Inserción antes de delete → sin cambio
        let op1 = TextOperation::Insert {
            position: 2,
            character: 'a',
        };
        let op2 = TextOperation::Delete { position: 5 };
        assert_eq!(op1.transform(&op2), op1);

        // Inserción después de delete → desplazamos posición
        let op1 = TextOperation::Insert {
            position: 5,
            character: 'a',
        };
        let op2 = TextOperation::Delete { position: 2 };
        let expected = TextOperation::Insert {
            position: 4,
            character: 'a',
        };
        assert_eq!(op1.transform(&op2), expected);
    }

    #[test]
    fn test_transform_delete_insert() {
        // Delete antes de insert → sin cambio
        let op1 = TextOperation::Delete { position: 2 };
        let op2 = TextOperation::Insert {
            position: 5,
            character: 'b',
        };
        assert_eq!(op1.transform(&op2), op1);

        // Delete en o después de insert → desplazamos posición
        let op1 = TextOperation::Delete { position: 5 };
        let op2 = TextOperation::Insert {
            position: 2,
            character: 'b',
        };
        let expected = TextOperation::Delete { position: 6 };
        assert_eq!(op1.transform(&op2), expected);
    }

    #[test]
    fn test_transform_delete_delete() {
        // Ambas deletes en misma posición → NoOperation
        let op1 = TextOperation::Delete { position: 3 };
        let op2 = TextOperation::Delete { position: 3 };
        assert_eq!(op1.transform(&op2), TextOperation::NoOperation);

        // Delete antes de otra delete → sin cambio
        let op1 = TextOperation::Delete { position: 2 };
        let op2 = TextOperation::Delete { position: 5 };
        assert_eq!(op1.transform(&op2), op1);

        // Delete después de otra delete → desplazamos posición hacia atrás
        let op1 = TextOperation::Delete { position: 5 };
        let op2 = TextOperation::Delete { position: 2 };
        let expected = TextOperation::Delete { position: 4 };
        assert_eq!(op1.transform(&op2), expected);
    }

    #[test]
    fn test_apply_noop() {
        let mut doc = String::from("hello");
        let op = TextOperation::NoOperation;
        op.apply(&mut doc);
        assert_eq!(doc, "hello"); // no cambia nada
    }
}
