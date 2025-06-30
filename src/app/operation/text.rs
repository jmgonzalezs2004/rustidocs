use crate::app::operation::generic::{Applicable, ParsableBytes, Transformable};

const INSERT: u8 = 0;
const DELETE: u8 = 1;
const NO_OPERATION: u8 = 2;

impl ParsableBytes for String {
    fn to_bytes(&self) -> Vec<u8> {
        let bytes = self.as_bytes();
        let mut result = Vec::with_capacity(8 + bytes.len());
        let len = bytes.len() as u64;
        result.extend_from_slice(&len.to_le_bytes());
        result.extend_from_slice(bytes);
        result
    }

    fn from_bytes(bytes: &[u8]) -> Option<(Self, usize)> {
        if bytes.len() < 8 {
            return None;
        }
        let len = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
        let len = len as usize;
        if bytes.len() < 8 + len {
            return None;
        }
        let string = String::from_utf8(bytes[8..8 + len].to_vec()).ok()?;
        Some((string, 8 + len))
    }
}

/// Operaciones de texto que pueden ser aplicadas a un documento de texto.
/// Estas operaciones incluyen insertar un caracter en una posicion especifica
/// o eliminar un caracter de una posicion especifica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextOperation {
    Insert { position: usize, character: char },
    Delete { position: usize },
    NoOperation, // Util cuando una operacion no tiene efecto
}

impl Default for TextOperation {
    fn default() -> Self {
        TextOperation::NoOperation
    }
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

impl ParsableBytes for TextOperation {
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        match self {
            TextOperation::Insert {
                position,
                character,
            } => {
                bytes.push(INSERT); // discriminante para Insert
                bytes.extend(&position.to_be_bytes());
                let c = *character as u32;
                bytes.extend(&c.to_be_bytes());
            }
            TextOperation::Delete { position } => {
                bytes.push(DELETE); // discriminante para Delete
                bytes.extend(&position.to_be_bytes());
            }
            TextOperation::NoOperation => {
                bytes.push(NO_OPERATION); // discriminante para NoOperation
            }
        }
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<(Self, usize)> {
        if bytes.is_empty() {
            return None;
        }
        match bytes[0] {
            INSERT => {
                // Insert
                if bytes.len() < 1 + 8 + 4 {
                    return None;
                }
                let position = usize::from_be_bytes(bytes[1..9].try_into().ok()?);
                let c = u32::from_be_bytes(bytes[9..13].try_into().ok()?);
                let character = std::char::from_u32(c)?;
                Some((
                    TextOperation::Insert {
                        position,
                        character,
                    },
                    13,
                ))
            }
            DELETE => {
                // Delete
                if bytes.len() < 1 + 8 {
                    return None;
                }
                let position = usize::from_be_bytes(bytes[1..9].try_into().ok()?);
                Some((TextOperation::Delete { position }, 9))
            }
            NO_OPERATION => {
                // NoOperation
                Some((TextOperation::NoOperation, 1))
            }
            _ => None,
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

    // Teste de serializacion
    #[test]
    fn test_insert_serialization() {
        let op = TextOperation::Insert {
            position: 42,
            character: 'ñ',
        };
        let bytes = op.to_bytes();
        let (parsed, used) = TextOperation::from_bytes(&bytes).unwrap();
        assert_eq!(op, parsed);
        assert_eq!(used, bytes.len());
    }

    #[test]
    fn test_delete_serialization() {
        let op = TextOperation::Delete { position: 123456 };
        let bytes = op.to_bytes();
        let (parsed, used) = TextOperation::from_bytes(&bytes).unwrap();
        assert_eq!(op, parsed);
        assert_eq!(used, bytes.len());
    }

    #[test]
    fn test_noop_serialization() {
        let op = TextOperation::NoOperation;
        let bytes = op.to_bytes();
        let (parsed, used) = TextOperation::from_bytes(&bytes).unwrap();
        assert_eq!(op, parsed);
        assert_eq!(used, bytes.len());
    }

    #[test]
    fn test_invalid_bytes() {
        // Discriminante inválido
        let bytes = vec![99];
        assert!(TextOperation::from_bytes(&bytes).is_none());
        // Bytes insuficientes para Insert
        let bytes = vec![0, 0, 0];
        assert!(TextOperation::from_bytes(&bytes).is_none());
    }

    #[test]
    fn test_string_to_bytes_and_back() {
        let original = String::from("Hola mundo!");
        let bytes = original.to_bytes();
        let (parsed, used) = String::from_bytes(&bytes).unwrap();
        assert_eq!(original, parsed);
        assert_eq!(used, bytes.len());
    }

    #[test]
    fn test_empty_string() {
        let original = String::new();
        let bytes = original.to_bytes();
        let (parsed, used) = String::from_bytes(&bytes).unwrap();
        assert_eq!(original, parsed);
        assert_eq!(used, bytes.len());
    }

    #[test]
    fn test_unicode_string() {
        let original = String::from("¡Hola, 世界!");
        let bytes = original.to_bytes();
        let (parsed, used) = String::from_bytes(&bytes).unwrap();
        assert_eq!(original, parsed);
        assert_eq!(used, bytes.len());
    }

    #[test]
    fn test_string_invalid_bytes() {
        // Menos de 8 bytes (no hay longitud)
        assert!(String::from_bytes(&[1, 2, 3]).is_none());
        // Longitud mayor que los datos disponibles
        let mut bytes = 10u64.to_le_bytes().to_vec();
        bytes.extend(b"abc");
        assert!(String::from_bytes(&bytes).is_none());
    }
}
