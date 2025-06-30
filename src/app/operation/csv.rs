use crate::app::operation::{
    generic::{Applicable, ParsableBytes, Transformable},
    text::TextOperation,
};

#[derive(Default, Debug, Clone)]
pub struct SpreadSheet {
    pub data: Vec<Vec<String>>,
}

impl SpreadSheet {
    pub fn insert_char_cell(&mut self, row: usize, column: usize, pos: usize, char: char) {
        self.data[row][column].insert(pos, char);
    }

    pub fn delete_char_cell(&mut self, row: usize, column: usize, pos: usize) {
        self.data[row][column].remove(pos);
    }
}

#[derive(Default, Debug, Clone)]
pub struct SpreadOperation {
    pub row: usize,
    pub column: usize,
    pub operation: TextOperation,
}

impl Applicable<SpreadSheet> for SpreadOperation {
    fn apply(&self, data: &mut SpreadSheet) {
        match self.operation {
            TextOperation::Insert {
                position,
                character,
            } => {
                data.insert_char_cell(self.row, self.column, position, character);
            }
            TextOperation::Delete { position } => {
                data.delete_char_cell(self.row, self.column, position);
            }
            _ => {}
        }
    }
}

impl Transformable for SpreadOperation {
    fn transform(&self, other: &Self) -> Self {
        let operation = self.operation.transform(&other.operation);
        Self {
            row: self.row,
            column: self.column,
            operation: operation,
        }
    }
}

impl ParsableBytes for SpreadOperation {
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend(&(self.row as u64).to_le_bytes());
        bytes.extend(&(self.column as u64).to_le_bytes());
        bytes.extend(self.operation.to_bytes());
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<(SpreadOperation, usize)> {
        if bytes.len() < 16 {
            return None;
        }
        let row = u64::from_le_bytes(bytes[0..8].try_into().ok()?) as usize;
        let column = u64::from_le_bytes(bytes[8..16].try_into().ok()?) as usize;
        let (operation, op_offset) = TextOperation::from_bytes(&bytes[16..])?;
        Some((
            SpreadOperation {
                row,
                column,
                operation,
            },
            16 + op_offset,
        ))
    }
}

impl ParsableBytes for SpreadSheet {
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        let row_count = self.data.len() as u64;
        bytes.extend(&row_count.to_le_bytes());
        for row in &self.data {
            let col_count = row.len() as u64;
            bytes.extend(&col_count.to_le_bytes());
            for cell in row {
                let cell_bytes = cell.as_bytes();
                let cell_len = cell_bytes.len() as u64;
                bytes.extend(&cell_len.to_le_bytes());
                bytes.extend(cell_bytes);
            }
        }
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<(SpreadSheet, usize)> {
        let mut offset = 0;
        let row_count = u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
        offset += 8;
        let mut data = Vec::with_capacity(row_count);
        for _ in 0..row_count {
            let col_count =
                u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
            offset += 8;
            let mut row = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                let cell_len =
                    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
                offset += 8;
                let cell = String::from_utf8(bytes[offset..offset + cell_len].to_vec()).unwrap();
                offset += cell_len;
                row.push(cell);
            }
            data.push(row);
        }
        Some((Self { data }, offset))
    }
}
