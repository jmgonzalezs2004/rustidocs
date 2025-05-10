//! Tipos y funciones relacionadas con la generación de mensajes para logs.
//! 
//! Ejemplo de Redis log: ``1533:M 08 May 2025 21:20:45.746 * RDB age 15734 seconds``.
//!
//! - `1533`, Número de proceso que inicia la escritura.
//! - `M`, Rol del proceso (Master, Slave, Sentinel, etc.).
//! - `08 May 2025`, Fecha de la escritura.
//! - `21:20:45.746`, Hora de la escritura.
//! - `*`, Nivel del log (DEBUG, VERBOSE, NOTICE, WARNING)
//!     - `-` Eventos generales y Error,
//!     - `#` Warning; Problema sin detener servicio,
//!     - `*` Notificaciones importantes,
//!     - `=` Debug logs.
//! - `RDB age 15734`, Información sobre el log triggereado.
//!
//! **Levels:** warning < notice < verbose < debug

// IMPORTS
use chrono::Local;

// CÓDIGO

/// Formatea el mensaje de log
pub enum LogType {
    Notice(String, String),
    Error(String, String),
    Debug(String, String),
    RegEvent(String, String),
    Warn(String, String),
    Shutdown,
}

/// Función auxiliar para obtener el timestamp de los logs.
fn get_date() -> String {
    let curr_time = Local::now();
    let msg_time = format!("{}", curr_time.format("%d %b %Y %H:%M:%S%.3f"));
    msg_time
}

impl LogType {
    
    /// Genera los mensajes de logs respetando el tipo de log añadiendo
    /// el PID generador, y el momento exacto de loggeo al mismo.
    /// 
    /// # Returns
    /// * Mensaje tipo `String` respestando formato de Redis.
    /// `PID:ROLE DATE TYPE MESSAGE`
    /// * `None` si el tipo de log es `Shutdown`.`
    pub fn get_log_msg(self) -> Option<String> {
        let date = get_date();
        let pid = std::process::id();
        let format_log = |symbol: &str, msg: String, role: String| {
            Some(format!("{}:{} {} {} {}", pid, date, role, symbol, msg))
        };
        match self {
            LogType::Notice(msg, role) => format_log("*", msg, role),
            LogType::Error(msg, role) => format_log("-", msg, role),
            LogType::Debug(msg, role) => format_log(".", msg, role),
            LogType::RegEvent(msg, role) => format_log("-", msg, role),
            LogType::Warn(msg, role) => format_log("#", msg, role),
            LogType::Shutdown => None,
        }
    }
}

