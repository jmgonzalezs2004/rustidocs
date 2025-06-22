//! Módulo encargado del manejo de flags de estado de nodos en el cluster.
//!
//! Este módulo implementa un sistema de flags bit a bit para representar
//! diferentes estados y propiedades de los nodos en el cluster Redis.
//! Las flags permiten un almacenamiento eficiente y operaciones rápidas
//! sobre múltiples estados booleanos simultáneamente.

/// Flag que indica que el nodo es un master.
///
/// Un nodo master es responsable de manejar un rango específico de hash slots
/// y puede tener nodos slave como réplicas.
pub const MASTER: u16 = 0b0000_0001;

/// Flag que indica que el nodo es un slave (réplica).
///
/// Un nodo slave replica los datos de un nodo master específico y puede
/// promover a master en caso de falla del master original.
pub const SLAVE: u16 = 0b0000_0010;

/// Flag que indica una falla posible (Possible Failure).
///
/// Se establece cuando un nodo no responde dentro del tiempo esperado
/// pero aún no se confirma la falla definitiva.
pub const PFAIL: u16 = 0b0000_0100;

/// Flag que indica una falla confirmada.
///
/// Se establece cuando múltiples nodos confirman que un nodo específico
/// no está disponible y debe ser considerado fuera del cluster.
pub const FAIL: u16 = 0b0000_1000;

/// Flag que indica que el nodo está en proceso de handshake.
///
/// Se utiliza durante el proceso de incorporación de un nodo al cluster
/// mientras se establece la comunicación inicial.
pub const HANDSHAKE: u16 = 0b0001_0000;

/// Flag que indica que el nodo no tiene dirección conocida.
///
/// Se establece cuando se conoce la existencia del nodo pero no se tiene
/// información de conectividad (IP/puerto).
pub const NOADDR: u16 = 0b0010_0000;

/// Flag que indica que este es el nodo local.
///
/// Se utiliza para identificar el nodo actual en operaciones que involucran
/// múltiples nodos del cluster.
pub const ME: u16 = 0b0100_0000;

/// Todas las flags válidas combinadas (para validación).
const ALL_FLAGS: u16 = MASTER | SLAVE | PFAIL | FAIL | HANDSHAKE | NOADDR | ME;

/// Errores específicos del manejo de flags de nodos.
#[derive(Debug, PartialEq)]
pub enum NodeFlagsError {
    /// Flag inválida o no reconocida
    InvalidFlag(u16),
    /// Combinación de flags inválida
    InvalidCombination(String),
    /// Operación no permitida en el estado actual
    InvalidOperation(String),
}

impl std::fmt::Display for NodeFlagsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeFlagsError::InvalidFlag(flag) => write!(f, "Flag inválida: 0b{:016b}", flag),
            NodeFlagsError::InvalidCombination(msg) => write!(f, "Combinación inválida: {}", msg),
            NodeFlagsError::InvalidOperation(msg) => write!(f, "Operación inválida: {}", msg),
        }
    }
}

impl std::error::Error for NodeFlagsError {}

/// Conjunto de flags de estado para nodos del cluster.
///
/// Esta estructura maneja las flags de estado de un nodo usando operaciones
/// bit a bit para eficiencia. Cada flag representa un estado específico
/// del nodo en el cluster (master, slave, falla, etc.).
///
/// # Invariantes
///
/// - Un nodo no puede ser MASTER y SLAVE simultáneamente
/// - PFAIL y FAIL son mutuamente excluyentes
/// - Ciertas combinaciones pueden ser inválidas según el contexto
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeFlags(u16);

impl NodeFlags {
    /// Crea un nuevo conjunto de flags con todas las flags desactivadas.
    ///
    /// # Retorna
    ///
    /// Nueva instancia de `NodeFlags` sin flags activas.
    pub fn new() -> Self {
        NodeFlags(0)
    }

    /// Crea un conjunto de flags desde un valor u16.
    ///
    /// # Argumentos
    ///
    /// * `value` - Valor entero que representa las flags
    ///
    /// # Retorna
    ///
    /// * `Ok(NodeFlags)` - Flags creadas exitosamente
    /// * `Err(NodeFlagsError)` - Error si el valor contiene flags inválidas
    pub fn from_u16(value: u16) -> Result<Self, NodeFlagsError> {
        // Verificar que no haya flags desconocidas
        if (value & !ALL_FLAGS) != 0 {
            return Err(NodeFlagsError::InvalidFlag(value & !ALL_FLAGS));
        }

        let flags = NodeFlags(value);

        // Validar combinaciones
        flags.validate_combination()?;

        Ok(flags)
    }

    /// Activa una flag específica.
    ///
    /// # Argumentos
    ///
    /// * `flag` - Flag a activar (debe ser una de las constantes definidas)
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Flag activada exitosamente
    /// * `Err(NodeFlagsError)` - Error si la flag es inválida o crea una combinación inválida
    pub fn set(&mut self, flag: u16) -> Result<(), NodeFlagsError> {
        // Verificar que la flag sea válida
        if (flag & ALL_FLAGS) != flag || flag == 0 {
            return Err(NodeFlagsError::InvalidFlag(flag));
        }

        // Crear una copia temporal para validar la combinación
        let new_value = self.0 | flag;
        let temp_flags = NodeFlags(new_value);
        temp_flags.validate_combination()?;

        // Si la validación pasa, aplicar el cambio
        self.0 = new_value;
        Ok(())
    }

    /// Desactiva una flag específica.
    ///
    /// # Argumentos
    ///
    /// * `flag` - Flag a desactivar
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Flag desactivada exitosamente
    /// * `Err(NodeFlagsError)` - Error si la flag es inválida
    pub fn unset(&mut self, flag: u16) -> Result<(), NodeFlagsError> {
        // Verificar que la flag sea válida
        if (flag & ALL_FLAGS) != flag || flag == 0 {
            return Err(NodeFlagsError::InvalidFlag(flag));
        }

        self.0 &= !flag;
        Ok(())
    }

    /// Verifica si una flag específica está activa.
    ///
    /// # Argumentos
    ///
    /// * `flag` - Flag a verificar
    ///
    /// # Retorna
    ///
    /// `true` si la flag está activa, `false` en caso contrario.
    pub fn is_set(&self, flag: u16) -> bool {
        (self.0 & flag) != 0
    }

    /// Borra todas las flags, dejando el conjunto vacío.
    pub fn clear(&mut self) {
        self.0 = 0;
    }

    /// Obtiene el valor u16 que representa las flags actuales.
    ///
    /// # Retorna
    ///
    /// Valor entero que representa todas las flags activas.
    pub fn as_u16(&self) -> u16 {
        self.0
    }

    /// Verifica si el nodo es un master.
    ///
    /// # Retorna
    ///
    /// `true` si el nodo tiene la flag MASTER activa.
    pub fn is_master(&self) -> bool {
        self.is_set(MASTER)
    }

    /// Verifica si el nodo es un slave.
    ///
    /// # Retorna
    ///
    /// `true` si el nodo tiene la flag SLAVE activa.
    pub fn is_slave(&self) -> bool {
        self.is_set(SLAVE)
    }

    /// Verifica si el nodo está en estado de falla.
    ///
    /// # Retorna
    ///
    /// `true` si el nodo tiene FAIL o PFAIL activa.
    pub fn is_failed(&self) -> bool {
        self.is_set(FAIL) || self.is_set(PFAIL)
    }

    /// Verifica si el nodo está disponible (no en falla).
    ///
    /// # Retorna
    ///
    /// `true` si el nodo no tiene flags de falla activas.
    pub fn is_available(&self) -> bool {
        !self.is_failed()
    }

    /// Verifica si este es el nodo local.
    ///
    /// # Retorna
    ///
    /// `true` si el nodo tiene la flag ME activa.
    pub fn is_myself(&self) -> bool {
        self.is_set(ME)
    }

    /// Obtiene una lista de nombres de las flags activas.
    ///
    /// # Retorna
    ///
    /// Vector con los nombres de las flags que están activas.
    pub fn active_flags(&self) -> Vec<&'static str> {
        let mut flags = Vec::new();

        if self.is_set(MASTER) {
            flags.push("MASTER");
        }
        if self.is_set(SLAVE) {
            flags.push("SLAVE");
        }
        if self.is_set(PFAIL) {
            flags.push("PFAIL");
        }
        if self.is_set(FAIL) {
            flags.push("FAIL");
        }
        if self.is_set(HANDSHAKE) {
            flags.push("HANDSHAKE");
        }
        if self.is_set(NOADDR) {
            flags.push("NOADDR");
        }
        if self.is_set(ME) {
            flags.push("ME");
        }

        flags
    }

    /// Cuenta el número de flags activas.
    ///
    /// # Retorna
    ///
    /// Número de flags que están activas.
    pub fn count_active(&self) -> u32 {
        self.0.count_ones()
    }

    /// Combina este conjunto de flags con otro usando OR lógico.
    ///
    /// # Argumentos
    ///
    /// * `other` - Otro conjunto de flags para combinar
    ///
    /// # Retorna
    ///
    /// * `Ok(NodeFlags)` - Nuevo conjunto con flags combinadas
    /// * `Err(NodeFlagsError)` - Error si la combinación es inválida
    pub fn union(&self, other: &NodeFlags) -> Result<NodeFlags, NodeFlagsError> {
        let combined = NodeFlags(self.0 | other.0);
        combined.validate_combination()?;
        Ok(combined)
    }

    /// Obtiene la intersección con otro conjunto de flags usando AND lógico.
    ///
    /// # Argumentos
    ///
    /// * `other` - Otro conjunto de flags para intersectar
    ///
    /// # Retorna
    ///
    /// Nuevo conjunto con solo las flags que están activas en ambos conjuntos.
    pub fn intersection(&self, other: &NodeFlags) -> NodeFlags {
        NodeFlags(self.0 & other.0)
    }

    /// Valida que la combinación actual de flags sea válida.
    ///
    /// # Retorna
    ///
    /// * `Ok(())` - Combinación válida
    /// * `Err(NodeFlagsError)` - Error describiendo la combinación inválida
    fn validate_combination(&self) -> Result<(), NodeFlagsError> {
        // Un nodo no puede ser MASTER y SLAVE simultáneamente
        if self.is_set(MASTER) && self.is_set(SLAVE) {
            return Err(NodeFlagsError::InvalidCombination(
                "Un nodo no puede ser MASTER y SLAVE simultáneamente".to_string(),
            ));
        }

        // PFAIL y FAIL son mutuamente excluyentes
        if self.is_set(PFAIL) && self.is_set(FAIL) {
            return Err(NodeFlagsError::InvalidCombination(
                "PFAIL y FAIL son mutuamente excluyentes".to_string(),
            ));
        }

        // Un nodo en HANDSHAKE no debería tener MASTER o SLAVE
        if self.is_set(HANDSHAKE) && (self.is_set(MASTER) || self.is_set(SLAVE)) {
            return Err(NodeFlagsError::InvalidCombination(
                "Un nodo en HANDSHAKE no puede ser MASTER o SLAVE".to_string(),
            ));
        }

        Ok(())
    }
}

impl Default for NodeFlags {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for NodeFlags {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0 == 0 {
            return write!(f, "NodeFlags[]");
        }

        let active = self.active_flags();
        write!(f, "NodeFlags[{}]", active.join(","))
    }
}

impl From<u16> for NodeFlags {
    /// Conversión desde u16 sin validación (para compatibilidad).
    ///
    /// # Nota
    ///
    /// Esta conversión no valida la combinación de flags.
    /// Para validación, usar `from_u16()`.
    fn from(value: u16) -> Self {
        NodeFlags(value)
    }
}

impl From<NodeFlags> for u16 {
    fn from(flags: NodeFlags) -> Self {
        flags.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Crea flags de prueba con una flag específica
    fn create_flags_with(flag: u16) -> NodeFlags {
        let mut flags = NodeFlags::new();
        flags.set(flag).unwrap();
        flags
    }

    #[test]
    fn test_new_flags() {
        let flags = NodeFlags::new();
        assert_eq!(flags.as_u16(), 0);
        assert_eq!(flags.count_active(), 0);
    }

    #[test]
    fn test_set_single_flag() {
        let mut flags = NodeFlags::new();
        assert!(!flags.is_set(MASTER));

        flags.set(MASTER).unwrap();
        assert!(flags.is_set(MASTER));
        assert!(flags.is_master());
        assert_eq!(flags.count_active(), 1);
    }

    #[test]
    fn test_set_multiple_flags() {
        let mut flags = NodeFlags::new();

        flags.set(MASTER).unwrap();
        flags.set(ME).unwrap();
        flags.set(PFAIL).unwrap();

        assert!(flags.is_set(MASTER));
        assert!(flags.is_set(ME));
        assert!(flags.is_set(PFAIL));
        assert_eq!(flags.count_active(), 3);
    }

    #[test]
    fn test_unset_flag() {
        let mut flags = NodeFlags::new();

        flags.set(FAIL).unwrap();
        assert!(flags.is_set(FAIL));
        assert!(flags.is_failed());

        flags.unset(FAIL).unwrap();
        assert!(!flags.is_set(FAIL));
        assert!(!flags.is_failed());
    }

    #[test]
    fn test_clear_all_flags() {
        let mut flags = NodeFlags::new();

        flags.set(MASTER).unwrap();
        flags.set(ME).unwrap();
        flags.set(NOADDR).unwrap();
        assert_eq!(flags.count_active(), 3);

        flags.clear();
        assert_eq!(flags.as_u16(), 0);
        assert_eq!(flags.count_active(), 0);
    }

    #[test]
    fn test_invalid_flag_set() {
        let mut flags = NodeFlags::new();

        // Flag inválida (bit no definido)
        let result = flags.set(0b1000_0000);
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeFlagsError::InvalidFlag(_) => (),
            _ => panic!("Se esperaba error InvalidFlag"),
        }

        // Flag cero (inválida)
        let result = flags.set(0);
        assert!(result.is_err());
    }

    #[test]
    fn test_invalid_flag_unset() {
        let mut flags = NodeFlags::new();

        let result = flags.unset(0b1000_0000);
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeFlagsError::InvalidFlag(_) => (),
            _ => panic!("Se esperaba error InvalidFlag"),
        }
    }

    #[test]
    fn test_master_slave_mutual_exclusion() {
        let mut flags = NodeFlags::new();

        // Establecer MASTER primero
        flags.set(MASTER).unwrap();
        assert!(flags.is_master());

        // Intentar establecer SLAVE debería fallar
        let result = flags.set(SLAVE);
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeFlagsError::InvalidCombination(_) => (),
            _ => panic!("Se esperaba error InvalidCombination"),
        }

        // MASTER debería seguir activo
        assert!(flags.is_master());
        assert!(!flags.is_slave());
    }

    #[test]
    fn test_pfail_fail_mutual_exclusion() {
        let mut flags = NodeFlags::new();

        flags.set(PFAIL).unwrap();
        assert!(flags.is_failed());

        let result = flags.set(FAIL);
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeFlagsError::InvalidCombination(_) => (),
            _ => panic!("Se esperaba error InvalidCombination"),
        }
    }

    #[test]
    fn test_handshake_role_exclusion() {
        let mut flags = NodeFlags::new();

        flags.set(HANDSHAKE).unwrap();

        // No debería poder ser MASTER durante HANDSHAKE
        let result = flags.set(MASTER);
        assert!(result.is_err());

        // No debería poder ser SLAVE durante HANDSHAKE
        let result = flags.set(SLAVE);
        assert!(result.is_err());
    }

    #[test]
    fn test_from_u16_valid() {
        let flags = NodeFlags::from_u16(MASTER | ME).unwrap();
        assert!(flags.is_master());
        assert!(flags.is_myself());
        assert_eq!(flags.count_active(), 2);
    }

    #[test]
    fn test_from_u16_invalid_flag() {
        let result = NodeFlags::from_u16(0b1000_0000); // Flag no definida
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeFlagsError::InvalidFlag(_) => (),
            _ => panic!("Se esperaba error InvalidFlag"),
        }
    }

    #[test]
    fn test_from_u16_invalid_combination() {
        let result = NodeFlags::from_u16(MASTER | SLAVE);
        assert!(result.is_err());
        match result.unwrap_err() {
            NodeFlagsError::InvalidCombination(_) => (),
            _ => panic!("Se esperaba error InvalidCombination"),
        }
    }

    #[test]
    fn test_convenience_methods() {
        let master_flags = create_flags_with(MASTER);
        let slave_flags = create_flags_with(SLAVE);
        let failed_flags = create_flags_with(FAIL);
        let pfail_flags = create_flags_with(PFAIL);
        let me_flags = create_flags_with(ME);

        assert!(master_flags.is_master());
        assert!(!master_flags.is_slave());
        assert!(master_flags.is_available());

        assert!(slave_flags.is_slave());
        assert!(!slave_flags.is_master());

        assert!(failed_flags.is_failed());
        assert!(!failed_flags.is_available());

        assert!(pfail_flags.is_failed());
        assert!(!pfail_flags.is_available());

        assert!(me_flags.is_myself());
    }

    #[test]
    fn test_active_flags() {
        let mut flags = NodeFlags::new();
        flags.set(MASTER).unwrap();
        flags.set(ME).unwrap();

        let active = flags.active_flags();
        assert_eq!(active.len(), 2);
        assert!(active.contains(&"MASTER"));
        assert!(active.contains(&"ME"));
    }

    #[test]
    fn test_union() {
        let flags1 = create_flags_with(MASTER);
        let flags2 = create_flags_with(ME);

        let combined = flags1.union(&flags2).unwrap();
        assert!(combined.is_master());
        assert!(combined.is_myself());
        assert_eq!(combined.count_active(), 2);
    }

    #[test]
    fn test_union_invalid() {
        let master_flags = create_flags_with(MASTER);
        let slave_flags = create_flags_with(SLAVE);

        let result = master_flags.union(&slave_flags);
        assert!(result.is_err());
    }

    #[test]
    fn test_intersection() {
        let mut flags1 = NodeFlags::new();
        flags1.set(MASTER).unwrap();
        flags1.set(ME).unwrap();

        let mut flags2 = NodeFlags::new();
        flags2.set(ME).unwrap();
        flags2.set(NOADDR).unwrap();

        let intersection = flags1.intersection(&flags2);
        assert!(!intersection.is_master());
        assert!(intersection.is_myself());
        assert!(!intersection.is_set(NOADDR));
        assert_eq!(intersection.count_active(), 1);
    }

    #[test]
    fn test_display_trait() {
        let empty_flags = NodeFlags::new();
        assert_eq!(format!("{}", empty_flags), "NodeFlags[]");

        let mut flags = NodeFlags::new();
        flags.set(MASTER).unwrap();
        flags.set(ME).unwrap();
        let display_str = format!("{}", flags);
        assert!(display_str.contains("MASTER"));
        assert!(display_str.contains("ME"));
        assert!(display_str.starts_with("NodeFlags["));
    }

    #[test]
    fn test_error_display() {
        let invalid_flag_error = NodeFlagsError::InvalidFlag(0b1000_0000);
        let invalid_combo_error = NodeFlagsError::InvalidCombination("test".to_string());
        let invalid_op_error = NodeFlagsError::InvalidOperation("test".to_string());

        assert!(invalid_flag_error.to_string().contains("Flag inválida"));
        assert!(
            invalid_combo_error
                .to_string()
                .contains("Combinación inválida")
        );
        assert!(invalid_op_error.to_string().contains("Operación inválida"));
    }

    #[test]
    fn test_error_traits() {
        let error = NodeFlagsError::InvalidFlag(0);

        // Verificar que implementa Debug
        let debug_str = format!("{:?}", error);
        assert!(debug_str.contains("InvalidFlag"));

        // Verificar que implementa Display
        let display_str = error.to_string();
        assert!(display_str.contains("Flag inválida"));

        // Verificar que implementa Error trait
        let _: &dyn std::error::Error = &error;
    }

    #[test]
    fn test_from_into_conversions() {
        let original_value = MASTER | ME;

        // From u16 (sin validación)
        let flags: NodeFlags = original_value.into();
        assert_eq!(flags.as_u16(), original_value);

        // Into u16
        let back_to_u16: u16 = flags.into();
        assert_eq!(back_to_u16, original_value);
    }

    #[test]
    fn test_clone_and_equality() {
        let mut original = NodeFlags::new();
        original.set(MASTER).unwrap();
        original.set(ME).unwrap();

        let cloned = original.clone();
        assert_eq!(original, cloned);
        assert_eq!(original.as_u16(), cloned.as_u16());
    }

    #[test]
    fn test_default_trait() {
        let default_flags = NodeFlags::default();
        let new_flags = NodeFlags::new();
        assert_eq!(default_flags, new_flags);
        assert_eq!(default_flags.as_u16(), 0);
    }

    #[test]
    fn test_all_flag_constants() {
        // Verificar que todas las constantes son únicas y válidas
        let all_flags = [MASTER, SLAVE, PFAIL, FAIL, HANDSHAKE, NOADDR, ME];

        for (i, &flag1) in all_flags.iter().enumerate() {
            // Cada flag debe ser una potencia de 2
            assert_eq!(
                flag1.count_ones(),
                1,
                "Flag 0b{:016b} no es potencia de 2",
                flag1
            );

            // No debe haber flags duplicadas
            for &flag2 in &all_flags[i + 1..] {
                assert_ne!(flag1, flag2, "Flags duplicadas encontradas");
            }

            // Cada flag debe poder establecerse individualmente
            let mut flags = NodeFlags::new();
            assert!(
                flags.set(flag1).is_ok(),
                "No se pudo establecer flag 0b{:016b}",
                flag1
            );
            assert!(flags.is_set(flag1));
        }
    }

    #[test]
    fn test_count_ones_accuracy() {
        let mut flags = NodeFlags::new();
        assert_eq!(flags.count_active(), 0);

        flags.set(MASTER).unwrap();
        assert_eq!(flags.count_active(), 1);

        flags.set(ME).unwrap();
        assert_eq!(flags.count_active(), 2);

        flags.set(NOADDR).unwrap();
        assert_eq!(flags.count_active(), 3);

        flags.unset(ME).unwrap();
        assert_eq!(flags.count_active(), 2);
    }
}
