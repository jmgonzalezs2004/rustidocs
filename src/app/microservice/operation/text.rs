use crate::app::microservice::operation::generic::{Applicable, Transformable};

/// Operaciones de texto que pueden ser aplicadas a un documento de texto.
/// Estas operaciones incluyen insertar texto en una posicion especifica
/// o eliminar texto de una posicion especifica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextOperation {
    InsertText { position: usize, text: String },
    DeleteText { position: usize },
}

impl Applicable<String> for TextOperation {
    fn apply(&self, data: &mut String) {
        match self {
            TextOperation::InsertText { position, text } => {
                if *position <= data.len() {
                    data.insert_str(*position, text);
                } else {
                    // Si la posicion es mayor que la longitud del texto,
                    // simplemente se agrega el texto al final.
                    data.push_str(text);
                }
            }
            TextOperation::DeleteText { position } => {
                if *position < data.len() {
                    data.remove(*position);
                }
            }
        }
    }
}
impl TextOperation {
    fn transform_insert_insert(&self, other: &Self) -> Self {
        return self.clone();
    }
    fn transform_insert_delete(&self, other: &Self) -> Self {
        return self.clone();
    }
    fn transform_delete_insert(&self, other: &Self) -> Self {
        return self.clone();
    }
    fn transform_delete_delete(&self, other: &Self) -> Self {
        return self.clone();
    }
}

impl Transformable for TextOperation {
    fn transform(&self, other: &Self) -> Self {
        match (self, other) {
            (TextOperation::InsertText { .. }, TextOperation::InsertText { .. }) => {
                self.transform_insert_insert(other)
            }
            (TextOperation::InsertText { .. }, TextOperation::DeleteText { .. }) => {
                self.transform_insert_delete(other)
            }
            (TextOperation::DeleteText { .. }, TextOperation::InsertText { .. }) => {
                self.transform_delete_insert(other)
            }
            (TextOperation::DeleteText { .. }, TextOperation::DeleteText { .. }) => {
                self.transform_delete_delete(other)
            }
        }
    }
}
