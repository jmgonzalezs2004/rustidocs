//! Implementación del logger y sus funciones/macros relacionadas.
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
//! **Levels:** DEBUG > VERBOSE > NOTICE > WARNING

// IMPORTS
use chrono::Local;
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

/// Logger del servidor que funciona -precondición- sobre archivos .aof (append-only file).
/// Cada instancia abre un hilo que maneja el file handler del archivo a appendear,
/// si no existe, lo crea. Y dentro de ese hilo se queda esperando mesajes de log.
///
/// La estructura posee:
///
/// * `level` Tipo de logs permitiddos.
/// * `sender` Extremo sender del canal de comunicación con
/// el nodo que loggea la información.
pub struct AofLogger {
    level: i64,
    sender: Sender<String>,
}

impl AofLogger {
    /// Método para "loggear" una operación.
    /// Por ahora solo imprime un mensaje, más adelante implementar la escritura en disco.
    /// Unico hilo
    pub fn start_log_operation(logfile: String, level: i64, receiver: Receiver<String>) {
        let file = create_append_log_file(logfile);
        let mut writer = BufWriter::new(file);
        write_start_msg(&mut writer);
        loop {
            let rec_log = receiver.recv().unwrap();
            process_log(rec_log, level, &mut writer);
        }
    }

    pub fn new(logfile: String, level: i64) -> Arc<AofLogger> {
        let (sender, receiver) = std::sync::mpsc::channel();
        thread::spawn(move || {
            // TODO: El hilo se debe cerrar cuando se cierre el sv.
            AofLogger::start_log_operation(logfile, level, receiver);
        });
        Arc::new(AofLogger { level, sender })
    }

    /// Setea el nivel de loggeo permitido.
    pub fn set_level(&mut self, level: i64) {
        self.level = level;
    }

    /// Loggea eventos comunes y errores que detienen el funcionamiento
    /// y/o afectan la coherencia de los datos/servidor.
    pub fn log_event(&self, msg: String) {
        self.sender.send(format!("- {}", msg)).unwrap();
    }

    /// Loggea notificaciones importantes.
    pub fn log_notice(&self, msg: String) {
        self.sender.send(format!("* {}", msg)).unwrap();
    }

    /// Loggea advertencias, (posibles) problemas que todavía no
    /// detengan el funcionamiento del nodo.
    pub fn log_warning(&self, msg: String) {
        self.sender.send(format!("# {}", msg)).unwrap();
    }

    /// Logs para mostrar acciones detalladamente.
    pub fn log_debug(&self, msg: String) {
        self.sender.send(format!(". {}", msg)).unwrap();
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

/// Función auxiliar para obtener el timestamp de los logs.
fn get_date() -> String {
    let curr_time = Local::now();
    let msg_time = format!("{}", curr_time.format("%d %b %Y %H:%M:%S%.3f"));
    msg_time
}

/// Función auxiliar para escribir el log inicial.
fn write_start_msg(writer: &mut BufWriter<File>) {
    let pid = std::process::id();
    let start_time = get_date();
    let msg = format!("{}:M {} * AOF Logger started", pid, start_time);
    writeln!(writer, "{}", msg).unwrap();
    writer.flush().unwrap();
}

/// Función auxuliar que procesa el dato recibido por el canal de logs,
/// verifica el nivel y loggea según este.
fn process_log(rec_log: String, level: i64, writer: &mut BufWriter<File>) {
    let pid = std::process::id();
    let curr_time = get_date();
    let msg = format!("{}:M {} {}", pid, curr_time, rec_log); // Todavía no se implementó replica, son todos master.

    let msg_start = rec_log.as_str().chars().next();
    if let Some(c) = msg_start {
        let should_print = match c {
            '#' => level >= WARNING,
            '*' => level >= NOTICE,
            '-' => level >= VERBOSE,
            '.' => level >= DEBUG,
            _ => false,
        };
        if should_print {
            writeln!(writer, "{}", msg).unwrap();
        }
    }
    writer.flush().unwrap();
}
