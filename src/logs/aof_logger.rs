//! Implementación del logger y sus funciones/macros relacionadas.

// IMPORTS
use crate::logs::log_types::LogType;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::sync::{Arc, Mutex};

// CÓDIGOS DE NIVELES DE LOGS
const WARNING: i64 = 0;
pub const NOTICE: i64 = 1;
const VERBOSE: i64 = 2;
const DEBUG: i64 = 3;

// CÓDIGO

/// Logger del servidor que funciona -precondición- sobre archivos `.aof` (append-only file).
/// Cada instancia abre un hilo que maneja el file handler del archivo a appendear,
/// si no existe, lo crea. Y dentro de ese hilo se queda esperando mensajes de log.
///
/// La estructura posee:
///
/// * `level` Tipo de logs permitidos.
/// * `sender` Extremo sender del canal de comunicación con el nodo que loggea la información.
#[derive(Clone)]
pub struct AofLogger {
    level: i64,
    writer: Arc<Mutex<BufWriter<File>>>,
    role: String,
}

impl AofLogger {
    pub fn new(logfile: String, level: i64, role: &str) -> AofLogger {
        let file = create_append_log_file(logfile);
        let writer = Arc::new(Mutex::new(BufWriter::new(file)));
        let role = role.to_string();
        AofLogger {
            level,
            writer,
            role,
        }
    }

    /// Setea el nivel de loggeo permitido.
    pub fn set_level(&mut self, level: i64) {
        self.level = level;
    }

    /// Setea el rol del nodo que loggea. El cambio es guardado
    /// en un log.
    pub fn set_role(&mut self, role: &str) {
        let msg = format!("Node role changed from {} to {}", self.role, role);
        self.process_log(LogType::Notice(msg, self.role.clone()));
        self.role = role.to_string();
    }

    /// Loggea eventos comunes y errores que detienen el funcionamiento
    /// y/o afectan la coherencia de los datos/servidor.
    pub fn log_event(&mut self, msg: String) {
        self.process_log(LogType::RegEvent(msg, self.role.clone()));
    }

    /// Loggea notificaciones importantes.
    pub fn log_notice(&mut self, msg: String) {
        self.process_log(LogType::Notice(msg, self.role.clone()));
    }

    /// Loggea advertencias, (posibles) problemas que todavía no
    /// detengan el funcionamiento del nodo.
    pub fn log_warning(&mut self, msg: String) {
        self.process_log(LogType::Warn(msg, self.role.clone()));
    }

    /// Logs para mostrar acciones detalladamente.
    pub fn log_debug(&mut self, msg: String) {
        self.process_log(LogType::Debug(msg, self.role.clone()));
    }

    pub fn log_error(&mut self, msg: String) {
        self.process_log(LogType::Error(msg, self.role.clone()));
    }

    /// Función auxuliar que procesa el dato recibido por el canal de logs,
    /// verifica el nivel y loggea si el nivel es igual o mayor al tipo de log.
    fn process_log(&mut self, rec_log: LogType) {
        let should_log = match rec_log {
            LogType::Warn(_, _) => true,
            LogType::Error(_, _) if self.level > WARNING => true,
            LogType::Notice(_, _) if self.level >= NOTICE => true,
            LogType::RegEvent(_, _) if self.level >= VERBOSE => true,
            LogType::Debug(_, _) if self.level >= DEBUG => true,
            _ => false,
        };
        if !should_log {
            return;
        }
        let msg = rec_log.get_log_msg();
        if let Ok(mut writer) = self.writer.lock() {
            writeln!(writer, "{}", msg).unwrap();
            writer.flush().unwrap();
        }
    }
}

/// Función auxiliar, para abrir el file en append mode
/// o crearlo si no existe.
fn create_append_log_file(logfile: String) -> File {
    OpenOptions::new()
        .append(true)
        .create(true)
        .open(logfile)
        .unwrap()
}
