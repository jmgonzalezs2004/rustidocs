//! Módulo encargado del manejo de mensajes de redistribución de hash slots.
//!
//! Este módulo implementa la funcionalidad para comunicar cambios en la asignación
//! de hash slots entre nodos del cluster. Los mensajes de rehash se utilizan cuando
//! un nodo se une al cluster y es necesario redistribuir los slots existentes,
//! o cuando se producen cambios en la topología del cluster.

use crate::cluster::types::NodeId;

/// Errores específicos del procesamiento de mensajes de rehash.
#[derive(Debug, PartialEq)]
pub enum RehashMessageError {
    /// Error de serialización/deserialización
    SerializationError(String),
    /// Datos insuficientes para deserializar
    InsufficientData(String),
    /// Rango de slots inválido
    InvalidSlotRange(String),
    /// ID de nodo inválido
    InvalidNodeId(String),
}

impl std::fmt::Display for RehashMessageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RehashMessageError::SerializationError(msg) => {
                write!(f, "Error de serialización: {}", msg)
            }
            RehashMessageError::InsufficientData(msg) => write!(f, "Datos insuficientes: {}", msg),
            RehashMessageError::InvalidSlotRange(msg) => {
                write!(f, "Rango de slots inválido: {}", msg)
            }
            RehashMessageError::InvalidNodeId(msg) => write!(f, "ID de nodo inválido: {}", msg),
        }
    }
}

impl std::error::Error for RehashMessageError {}

/// Mensaje de redistribución de hash slots en el cluster.
///
/// Este mensaje se utiliza para comunicar a un nodo específico qué rango
/// de hash slots debe manejar después de una redistribución. Contiene
/// el identificador del nodo destino y el rango de slots asignados.
///
/// # Campos
///
/// * `node_id` - Identificador único del nodo que recibirá los slots
/// * `start_slot` - Primer slot del rango asignado (inclusivo)
/// * `end_slot` - Último slot del rango asignado (inclusivo)
///
/// # Formato de Serialización
///
/// El mensaje se serializa en el siguiente formato binario:
/// ```text
/// [id_length: 2 bytes][node_id: N bytes][start_slot: 2 bytes][end_slot: 2 bytes]
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct RehashMessage {
    /// Identificador único del nodo destino
    pub node_id: NodeId,
    /// Primer slot del rango asignado (inclusivo)
    pub start_slot: u16,
    /// Último slot del rango asignado (inclusivo)
    pub end_slot: u16,
}

impl RehashMessage {
    /// Crea un nuevo mensaje de rehash.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - Identificador único del nodo destino
    /// * `start_slot` - Primer slot del rango asignado
    /// * `end_slot` - Último slot del rango asignado
    ///
    /// # Retorna
    ///
    /// * `Ok(RehashMessage)` - Mensaje creado exitosamente
    /// * `Err(RehashMessageError)` - Error si los parámetros son inválidos
    ///
    /// # Validaciones
    ///
    /// - El ID del nodo no puede estar vacío
    /// - start_slot debe ser menor o igual que end_slot
    /// - Los slots deben estar en el rango válido (0-16383)
    pub fn new(
        node_id: NodeId,
        start_slot: u16,
        end_slot: u16,
    ) -> Result<Self, RehashMessageError> {
        // Validar que el node_id no esté vacío
        if node_id.is_empty() {
            return Err(RehashMessageError::InvalidNodeId(
                "El ID del nodo no puede estar vacío".to_string(),
            ));
        }

        // Validar que el rango de slots sea válido
        if start_slot > end_slot {
            return Err(RehashMessageError::InvalidSlotRange(format!(
                "start_slot ({}) debe ser menor o igual que end_slot ({})",
                start_slot, end_slot
            )));
        }

        // Validar que los slots estén en el rango válido de Redis Cluster
        const MAX_SLOT: u16 = 16383;
        if end_slot > MAX_SLOT {
            return Err(RehashMessageError::InvalidSlotRange(format!(
                "end_slot ({}) excede el máximo permitido ({})",
                end_slot, MAX_SLOT
            )));
        }

        Ok(Self {
            node_id,
            start_slot,
            end_slot,
        })
    }

    /// Crea un nuevo mensaje de rehash sin validaciones (para compatibilidad).
    ///
    /// Esta función mantiene la compatibilidad con código existente que
    /// espera el comportamiento anterior sin validaciones.
    ///
    /// # Argumentos
    ///
    /// * `node_id` - Identificador único del nodo destino
    /// * `start_slot` - Primer slot del rango asignado
    /// * `end_slot` - Último slot del rango asignado
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `RehashMessage` sin validaciones.
    ///
    /// # Nota
    ///
    /// Esta función existe para mantener compatibilidad con código existente.
    /// Se recomienda usar `new()` para nuevas implementaciones.
    pub fn new_unchecked(node_id: NodeId, start_slot: u16, end_slot: u16) -> Self {
        Self {
            node_id,
            start_slot,
            end_slot,
        }
    }

    /// Obtiene el número de slots en el rango asignado.
    ///
    /// # Retorna
    ///
    /// Número de slots en el rango (end_slot - start_slot + 1).
    pub fn slot_count(&self) -> u16 {
        self.end_slot - self.start_slot + 1
    }

    /// Verifica si un slot específico está dentro del rango asignado.
    ///
    /// # Argumentos
    ///
    /// * `slot` - Número de slot a verificar
    ///
    /// # Retorna
    ///
    /// `true` si el slot está en el rango [start_slot, end_slot], `false` en caso contrario.
    #[allow(dead_code)]
    pub fn contains_slot(&self, slot: u16) -> bool {
        slot >= self.start_slot && slot <= self.end_slot
    }

    /// Serializa el mensaje a formato binario.
    ///
    /// Convierte el mensaje de rehash a un vector de bytes utilizando
    /// un formato binario eficiente para transmisión por red.
    ///
    /// # Retorna
    ///
    /// * `Ok(Vec<u8>)` - Mensaje serializado exitosamente
    /// * `Err(RehashMessageError)` - Error durante la serialización
    ///
    /// # Formato
    ///
    /// ```text
    /// [id_length: 2 bytes BE][node_id: N bytes UTF-8][start_slot: 2 bytes BE][end_slot: 2 bytes BE]
    /// ```
    ///
    /// Donde BE = Big Endian
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - El ID del nodo es demasiado largo (> 65535 bytes)
    /// - Hay problemas de codificación UTF-8
    pub fn to_bytes(&self) -> Result<Vec<u8>, RehashMessageError> {
        let id_bytes = self.node_id.as_bytes();

        // Verificar que el ID no sea demasiado largo
        if id_bytes.len() > u16::MAX as usize {
            return Err(RehashMessageError::SerializationError(format!(
                "ID de nodo demasiado largo: {} bytes (máximo: {})",
                id_bytes.len(),
                u16::MAX
            )));
        }

        let mut result = Vec::with_capacity(2 + id_bytes.len() + 4);

        // Longitud del ID (2 bytes)
        let id_len = id_bytes.len() as u16;
        result.extend_from_slice(&id_len.to_be_bytes());

        // ID del nodo (N bytes)
        result.extend_from_slice(id_bytes);

        // Slots (4 bytes total)
        result.extend_from_slice(&self.start_slot.to_be_bytes());
        result.extend_from_slice(&self.end_slot.to_be_bytes());

        Ok(result)
    }

    /// Deserializa un mensaje desde formato binario.
    ///
    /// Convierte un vector de bytes de vuelta a un `RehashMessage`,
    /// esperando el formato generado por `to_bytes()`.
    ///
    /// # Argumentos
    ///
    /// * `data` - Slice de bytes a deserializar
    ///
    /// # Retorna
    ///
    /// * `Ok(RehashMessage)` - Mensaje deserializado correctamente
    /// * `Err(RehashMessageError)` - Error de deserialización
    ///
    /// # Errores
    ///
    /// Esta función puede fallar si:
    /// - Los datos son demasiado cortos para contener un mensaje válido
    /// - La longitud del ID especificada no coincide con los datos disponibles
    /// - El ID del nodo no es UTF-8 válido
    /// - Los datos están corruptos o en formato incorrecto
    pub fn from_bytes(data: &[u8]) -> Result<Self, RehashMessageError> {
        // Verificar longitud mínima para la longitud del ID
        if data.len() < 2 {
            return Err(RehashMessageError::InsufficientData(format!(
                "Datos demasiado cortos para longitud de ID: {} bytes (mínimo: 2)",
                data.len()
            )));
        }

        // Leer longitud del ID
        let id_len = u16::from_be_bytes([data[0], data[1]]) as usize;

        // Verificar que hay suficientes datos para ID + slots
        let required_len = 2 + id_len + 4; // 2 (id_len) + id_len (id) + 4 (slots)
        if data.len() < required_len {
            return Err(RehashMessageError::InsufficientData(format!(
                "Datos insuficientes: {} bytes disponibles, {} requeridos",
                data.len(),
                required_len
            )));
        }

        // Extraer y validar ID del nodo
        let id_bytes = &data[2..2 + id_len];
        let node_id = String::from_utf8(id_bytes.to_vec()).map_err(|e| {
            RehashMessageError::InvalidNodeId(format!("ID de nodo no es UTF-8 válido: {}", e))
        })?;

        // Extraer slots
        let slots_start = 2 + id_len;
        let slots_data = &data[slots_start..slots_start + 4];
        let start_slot = u16::from_be_bytes([slots_data[0], slots_data[1]]);
        let end_slot = u16::from_be_bytes([slots_data[2], slots_data[3]]);

        // Crear mensaje con validaciones
        Self::new(node_id, start_slot, end_slot)
    }

    /// Obtiene una representación legible del rango de slots.
    ///
    /// # Retorna
    ///
    /// String que describe el rango de slots asignados.
    pub fn slot_range_string(&self) -> String {
        format!(
            "{}-{} ({} slots)",
            self.start_slot,
            self.end_slot,
            self.slot_count()
        )
    }
}

impl std::fmt::Display for RehashMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RehashMessage[node: {}, slots: {}]",
            self.node_id,
            self.slot_range_string()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Crea un RehashMessage de prueba válido
    fn create_test_message() -> RehashMessage {
        RehashMessage::new("test_node".to_string(), 1000, 2000).unwrap()
    }

    /// Crea un RehashMessage con rango específico
    fn create_message_with_range(start: u16, end: u16) -> RehashMessage {
        RehashMessage::new("node_test".to_string(), start, end).unwrap()
    }

    #[test]
    fn test_new_valid_message() {
        let message = RehashMessage::new("test_node".to_string(), 100, 200);
        assert!(message.is_ok());

        let msg = message.unwrap();
        assert_eq!(msg.node_id, "test_node");
        assert_eq!(msg.start_slot, 100);
        assert_eq!(msg.end_slot, 200);
    }

    #[test]
    fn test_new_empty_node_id() {
        let result = RehashMessage::new("".to_string(), 100, 200);
        assert!(result.is_err());
        match result.unwrap_err() {
            RehashMessageError::InvalidNodeId(_) => (),
            _ => panic!("Se esperaba error InvalidNodeId"),
        }
    }

    #[test]
    fn test_new_invalid_slot_range() {
        let result = RehashMessage::new("test".to_string(), 200, 100);
        assert!(result.is_err());
        match result.unwrap_err() {
            RehashMessageError::InvalidSlotRange(_) => (),
            _ => panic!("Se esperaba error InvalidSlotRange"),
        }
    }

    #[test]
    fn test_new_slot_exceeds_maximum() {
        let result = RehashMessage::new("test".to_string(), 16000, 17000);
        assert!(result.is_err());
        match result.unwrap_err() {
            RehashMessageError::InvalidSlotRange(_) => (),
            _ => panic!("Se esperaba error InvalidSlotRange"),
        }
    }

    #[test]
    fn test_new_unchecked() {
        // new_unchecked debe permitir valores inválidos para compatibilidad
        let message = RehashMessage::new_unchecked("".to_string(), 200, 100);
        assert_eq!(message.node_id, "");
        assert_eq!(message.start_slot, 200);
        assert_eq!(message.end_slot, 100);
    }

    #[test]
    fn test_slot_count() {
        let message = create_message_with_range(100, 199);
        assert_eq!(message.slot_count(), 100);

        let single_slot = create_message_with_range(50, 50);
        assert_eq!(single_slot.slot_count(), 1);
    }

    #[test]
    fn test_contains_slot() {
        let message = create_message_with_range(100, 199);

        assert!(message.contains_slot(100)); // Límite inferior
        assert!(message.contains_slot(150)); // Medio del rango
        assert!(message.contains_slot(199)); // Límite superior

        assert!(!message.contains_slot(99)); // Fuera por debajo
        assert!(!message.contains_slot(200)); // Fuera por arriba
    }

    #[test]
    fn test_serialization_roundtrip() {
        let original = create_test_message();
        let bytes = original.to_bytes().unwrap();
        let restored = RehashMessage::from_bytes(&bytes).unwrap();

        assert_eq!(original, restored);
    }

    #[test]
    fn test_serialization_edge_cases() {
        // Mensaje con ID muy corto
        let short_id = RehashMessage::new("a".to_string(), 0, 1).unwrap();
        let bytes = short_id.to_bytes().unwrap();
        let restored = RehashMessage::from_bytes(&bytes).unwrap();
        assert_eq!(short_id, restored);

        // Mensaje con rango de un solo slot
        let single_slot = RehashMessage::new("node".to_string(), 8192, 8192).unwrap();
        let bytes = single_slot.to_bytes().unwrap();
        let restored = RehashMessage::from_bytes(&bytes).unwrap();
        assert_eq!(single_slot, restored);
    }

    #[test]
    fn test_from_bytes_insufficient_data() {
        // Datos demasiado cortos para longitud de ID
        let result = RehashMessage::from_bytes(&[0]);
        assert!(result.is_err());
        match result.unwrap_err() {
            RehashMessageError::InsufficientData(_) => (),
            _ => panic!("Se esperaba error InsufficientData"),
        }

        // Datos insuficientes para ID completo
        let result = RehashMessage::from_bytes(&[0, 5, b'a', b'b']); // Dice 5 bytes pero solo hay 2
        assert!(result.is_err());
        match result.unwrap_err() {
            RehashMessageError::InsufficientData(_) => (),
            _ => panic!("Se esperaba error InsufficientData"),
        }
    }

    #[test]
    fn test_from_bytes_invalid_utf8() {
        let mut data = vec![0, 2]; // ID de 2 bytes
        data.extend_from_slice(&[0xFF, 0xFE]); // UTF-8 inválido
        data.extend_from_slice(&[0, 100]); // start_slot
        data.extend_from_slice(&[0, 200]); // end_slot

        let result = RehashMessage::from_bytes(&data);
        assert!(result.is_err());
        match result.unwrap_err() {
            RehashMessageError::InvalidNodeId(_) => (),
            _ => panic!("Se esperaba error InvalidNodeId"),
        }
    }

    #[test]
    fn test_slot_range_string() {
        let message = create_message_with_range(1000, 1999);
        assert_eq!(message.slot_range_string(), "1000-1999 (1000 slots)");

        let single = create_message_with_range(42, 42);
        assert_eq!(single.slot_range_string(), "42-42 (1 slots)");
    }

    #[test]
    fn test_display_trait() {
        let message = create_test_message();
        let display_str = format!("{}", message);
        assert!(display_str.contains("test_node"));
        assert!(display_str.contains("1000-2000"));
        assert!(display_str.contains("1001 slots"));
    }

    #[test]
    fn test_error_display() {
        let serialization_error = RehashMessageError::SerializationError("test".to_string());
        let insufficient_error = RehashMessageError::InsufficientData("test".to_string());
        let invalid_range_error = RehashMessageError::InvalidSlotRange("test".to_string());
        let invalid_id_error = RehashMessageError::InvalidNodeId("test".to_string());

        assert!(
            serialization_error
                .to_string()
                .contains("Error de serialización")
        );
        assert!(
            insufficient_error
                .to_string()
                .contains("Datos insuficientes")
        );
        assert!(
            invalid_range_error
                .to_string()
                .contains("Rango de slots inválido")
        );
        assert!(invalid_id_error.to_string().contains("ID de nodo inválido"));
    }

    #[test]
    fn test_error_traits() {
        let error = RehashMessageError::SerializationError("test".to_string());

        // Verificar que implementa Debug
        let debug_str = format!("{:?}", error);
        assert!(debug_str.contains("SerializationError"));

        // Verificar que implementa Display
        let display_str = error.to_string();
        assert!(display_str.contains("Error de serialización"));

        // Verificar que implementa Error trait
        let _: &dyn std::error::Error = &error;
    }

    #[test]
    fn test_clone_and_equality() {
        let original = create_test_message();
        let cloned = original.clone();

        assert_eq!(original, cloned);
        assert_eq!(original.node_id, cloned.node_id);
        assert_eq!(original.start_slot, cloned.start_slot);
        assert_eq!(original.end_slot, cloned.end_slot);
    }

    #[test]
    fn test_maximum_valid_slots() {
        // Probar con el rango máximo válido
        let message = RehashMessage::new("test".to_string(), 0, 16383);
        assert!(message.is_ok());

        let msg = message.unwrap();
        assert_eq!(msg.slot_count(), 16384); // 0-16383 = 16384 slots
    }

    #[test]
    fn test_serialization_format() {
        let message = RehashMessage::new("test".to_string(), 0x1234, 0x3FFF).unwrap(); // 0x3FFF = 16383
        let bytes = message.to_bytes().unwrap();

        // Verificar formato: [id_len][id][start][end]
        assert_eq!(bytes[0], 0); // id_len high byte
        assert_eq!(bytes[1], 4); // id_len low byte (4 chars en "test")
        assert_eq!(&bytes[2..6], b"test"); // ID
        assert_eq!(bytes[6], 0x12); // start_slot high byte
        assert_eq!(bytes[7], 0x34); // start_slot low byte
        assert_eq!(bytes[8], 0x3F); // end_slot high byte (0x3FFF = 16383)
        assert_eq!(bytes[9], 0xFF); // end_slot low byte
    }
}
