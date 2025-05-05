/// AofLogger guarda cada operación en disco (Append-Only File).
/// Esqueleto básico:
pub struct AofLogger {
    // Podríamos guardar el path del archivo de log.
    pub logfile: String,
}

impl AofLogger {
    pub fn new(logfile: String) -> Self {
        AofLogger { logfile }
    }

    /// Método para "loggear" una operación.
    /// Por ahora solo imprime un mensaje, más adelante implementar la escritura en disco.
    pub fn log_operation(&self, op: &str) {
        println!("AOF: Registrando operación '{}'", op);
        // Más adelante, acá se va a abrir el archivo y se agregará la operación.
    }
}
