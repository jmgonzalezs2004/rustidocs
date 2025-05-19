//! Implementación del logger y sus funciones/macros relacionadas.

// IMPORTS
use crate::config::node_settings::NodeSettings;
use crate::logs::log_types::LogType;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender};
use std::thread;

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
    sender: Sender<LogType>,
    role: String,
}

impl AofLogger {
    /// Método para loggear una operación.
    /// Precondición: **Debe ser llamado una única vez por instancia**
    pub fn start_log_operation(logfile: String, level: i64, receiver: Receiver<LogType>) {
        let file = create_append_log_file(logfile);
        let mut writer = BufWriter::new(file);
        loop {
            let rec_log = receiver.recv().unwrap();
            if let LogType::Shutdown = rec_log {
                break;
            }
            process_log(rec_log, level, &mut writer);
        }
    }

    pub fn new(node_settings: Arc<NodeSettings>) -> Arc<AofLogger> {
        let (sender, receiver) = std::sync::mpsc::channel();
        let logfile = node_settings.get_log_dst();
        let level = set_level(node_settings.get_log_level());
        let role = node_settings.get_role();
        let _ = thread::Builder::new()
            .name("Logger".to_string())
            .spawn(move || {
                AofLogger::start_log_operation(logfile, level, receiver);
            });
        sender
            .send(LogType::Notice(
                "AOF Logger started".to_string(),
                role.to_string(),
            ))
            .unwrap();
        Arc::new(AofLogger {
            level,
            sender,
            role: role.to_string(),
        })
    }

    /// Setea el nivel de loggeo permitido.
    pub fn set_level(&mut self, level: i64) {
        self.level = level;
    }

    /// Setea el rol del nodo que loggea. El cambio es guardado
    /// en un log.
    pub fn set_role(&mut self, role: &str) {
        let msg = format!("Node role changed from {} to {}", self.role, role);
        self.sender
            .send(LogType::Notice(msg, self.role.clone()))
            .unwrap();
        self.role = role.to_string();
    }

    /// Loggea eventos comunes (verbose).
    pub fn log_event(&self, msg: String) {
        self.sender
            .send(LogType::RegEvent(msg, self.role.clone()))
            .unwrap();
    }

    /// Loggea notificaciones importantes.
    pub fn log_notice(&self, msg: String) {
        self.sender
            .send(LogType::Notice(msg, self.role.clone()))
            .unwrap();
    }

    /// Loggea advertencias, (posibles) problemas que todavía no
    /// detengan el funcionamiento del nodo.
    pub fn log_warning(&self, msg: String) {
        self.sender
            .send(LogType::Warn(msg, self.role.clone()))
            .unwrap();
    }

    /// Logs para mostrar acciones detalladamente.
    pub fn log_debug(&self, msg: String) {
        println!("qusie loguear: {:?}", msg);
        self.sender
            .send(LogType::Debug(msg, self.role.clone()))
            .unwrap();
    }

    /// Logs para mostrar errores que compromenten el funcionamiento
    /// y/o consistencia de los datos.
    pub fn log_error(&self, msg: String) {
        self.sender
            .send(LogType::RegEvent(msg, self.role.clone()))
            .unwrap();
    }

    /// Detiene la ejecución del hilo listener y cierra el archivo `.aof`.
    pub fn shutdown(&self) {
        self.sender.send(LogType::Shutdown).unwrap();
    }
}

fn set_level(level: String) -> i64 {
    match level.as_str() {
        "warning" => WARNING,
        "notice" => NOTICE,
        "verbose" => VERBOSE,
        "debug" => DEBUG,
        _ => WARNING,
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

/// Función auxuliar que procesa el dato recibido por el canal de logs,
/// verifica el nivel y loggea si el nivel es igual o mayor al tipo de log.
fn process_log(rec_log: LogType, level: i64, writer: &mut BufWriter<File>) {
    let should_log = match rec_log {
        LogType::Warn(_, _) | LogType::Error(_, _) if level > WARNING => true,
        LogType::Notice(_, _) if level >= NOTICE => true,
        LogType::RegEvent(_, _) if level >= VERBOSE => true,
        LogType::Debug(_, _) if level >= DEBUG => true,
        _ => false,
    };
    if !should_log {
        return;
    }
    let msg = rec_log.get_log_msg();
    if let Some(msg) = msg {
        writeln!(writer, "{}", msg).unwrap();
        writer.flush().unwrap();
    }
}
