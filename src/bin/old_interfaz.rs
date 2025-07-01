//! Interfaz gráfica para interactuar con el cluster Redis.
//!
//! Este binario proporciona una interfaz gráfica basada en egui para:
//! - Enviar comandos Redis al cluster
//! - Suscribirse a canales pub/sub
//! - Recibir mensajes en tiempo real
//! - Visualizar respuestas del servidor
//!
//! # Uso
//!
//! ```bash
//! cargo run --bin old_interfaz <puerto>
//! ```
//!
//! # Características
//!
//! - Interfaz gráfica moderna con tema oscuro
//! - Soporte completo para comandos Redis
//! - Suscripción en tiempo real a canales pub/sub
//! - Manejo robusto de errores de conexión
//! - Visualización de respuestas formateadas
//!
//! # Comandos soportados
//!
//! - Comandos básicos: GET, SET, DEL, etc.
//! - Comandos de listas: LPUSH, RPUSH, LPOP, etc.
//! - Comandos de sets: SADD, SMEMBERS, etc.
//! - Comandos pub/sub: SUBSCRIBE, UNSUBSCRIBE, PUBLISH

use eframe::egui::{self, Visuals};
use rustidocs::parser::response_parser::{format_resp_message, parse_client_res};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{env, thread};

/// Constantes para la interfaz
const DEFAULT_BUFFER_SIZE: usize = 1024;
const SLEEP_DURATION_MS: u64 = 100;
const DEFAULT_HOST: &str = "127.0.0.1";

/// Función principal del binario.
///
/// Inicializa la aplicación gráfica con egui y maneja el ciclo de vida
/// de la interfaz de usuario.
///
/// # Arguments
///
/// * `args` - Argumentos de línea de comandos (puerto del servidor)
///
/// # Returns
///
/// * `Ok(())` - Aplicación ejecutada exitosamente
/// * `Err(eframe::Error)` - Error durante la ejecución de la interfaz
fn main() -> Result<(), eframe::Error> {
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 {
        eprintln!("Uso: cargo run --bin interfaz <puerto>");
        eprintln!("Ejemplo: cargo run --bin interfaz 7001");
        std::process::exit(1);
    }

    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster - Interfaz Gráfica",
        options,
        Box::new(|_cc| Box::new(RedisApp::new(args))),
    )
}

/// Aplicación principal de la interfaz gráfica.
///
/// Maneja la conexión con el servidor Redis, el envío de comandos,
/// la recepción de respuestas y la suscripción a canales pub/sub.
#[derive(Debug)]
struct RedisApp {
    /// Comando actual a enviar
    message: String,
    /// Respuesta del servidor para comandos normales
    response: String,
    /// Conexión TCP para comandos normales
    main_stream: Option<TcpStream>,
    /// Conexión TCP para suscripciones pub/sub
    sub_stream: Option<TcpStream>,
    /// Mensajes recibidos por suscripciones pub/sub
    incoming_messages: Arc<Mutex<String>>,
    /// Estado de la suscripción pub/sub
    sub_active: Arc<Mutex<bool>>,
}

impl RedisApp {
    /// Crea una nueva instancia de la aplicación Redis.
    ///
    /// Inicializa las conexiones TCP con el servidor y configura
    /// el hilo de escucha para mensajes pub/sub.
    ///
    /// # Arguments
    ///
    /// * `args` - Argumentos de línea de comandos
    ///
    /// # Returns
    ///
    /// Una nueva instancia de `RedisApp` con las conexiones configuradas
    fn new(args: Vec<String>) -> Self {
        let incoming_messages = Arc::new(Mutex::new(String::new()));
        let sub_active = Arc::new(Mutex::new(false));

        let port = &args[1];
        let address = format!("{}:{}", DEFAULT_HOST, port);

        println!("Conectando a: {}", address);

        let main_stream = TcpStream::connect(&address).ok();
        let mut sub_stream = TcpStream::connect(&address).ok();

        // Configurar hilo de escucha para pub/sub
        Self::setup_pubsub_listener(&mut sub_stream, &incoming_messages, &sub_active);

        Self {
            message: String::new(),
            response: String::new(),
            main_stream,
            sub_stream,
            incoming_messages,
            sub_active,
        }
    }

    /// Configura el hilo de escucha para mensajes pub/sub.
    ///
    /// Crea un hilo separado que escucha continuamente mensajes
    /// del canal de suscripción cuando está activo.
    ///
    /// # Arguments
    ///
    /// * `sub_stream` - Stream TCP para suscripciones
    /// * `incoming_messages` - Buffer compartido para mensajes recibidos
    /// * `sub_active` - Flag compartido para el estado de suscripción
    fn setup_pubsub_listener(
        sub_stream: &mut Option<TcpStream>,
        incoming_messages: &Arc<Mutex<String>>,
        sub_active: &Arc<Mutex<bool>>,
    ) {
        if let Some(stream) = sub_stream.as_mut() {
            thread::sleep(Duration::from_millis(500));
            let _ = stream.write_all(b"*3\r\n$4\r\nAUTH\r\n$6\r\npubsub\r\n$6\r\npubsub\r\n");
            let _ = stream.flush();
            //thread::sleep(Duration::from_millis(500));
            let mut buffer = [0u8; DEFAULT_BUFFER_SIZE];
            match stream.read(&mut buffer) {
                Ok(n) => {
                    println!("{:?}", buffer);
                },
                Err(_) => {
                    println!("Error al leer del servidor");   
                }
            }
            
            
            if let Ok(mut clone) = stream.try_clone() {
                let msg_buffer = Arc::clone(incoming_messages);
                let flag = Arc::clone(sub_active);

                thread::spawn(move || {
                    let mut buffer = [0u8; DEFAULT_BUFFER_SIZE];

                    loop {
                        if *flag.lock().unwrap() {
                            match clone.read(&mut buffer) {
                                Ok(0) => break, // Conexión cerrada
                                Ok(n) => {
                                    let msg = String::from_utf8_lossy(&buffer[..n]).to_string();
                                    msg_buffer.lock().unwrap().push_str(&format!("{}\n", msg));
                                }
                                Err(_) => break, // Error de lectura
                            }
                        } else {
                            thread::sleep(Duration::from_millis(SLEEP_DURATION_MS));
                        }
                    }
                });
            }
        }
    }

    /// Envía un comando al servidor Redis.
    ///
    /// Determina si el comando es de suscripción o normal y lo envía
    /// por el canal correspondiente. Maneja la respuesta y actualiza
    /// el estado de la aplicación.
    fn send_message(&mut self) {
        let trimmed = self.message.trim().to_string();
        if trimmed.is_empty() {
            return;
        }

        let upper = trimmed.to_uppercase();

        // Formatear comando RESP
        let resp = match format_resp_message(&trimmed) {
            Ok(formatted) => formatted,
            Err(e) => {
                self.response = format!("Error al formatear comando: {}", e);
                return;
            }
        };

        // Determinar si es comando de suscripción
        if Self::is_subscription_command(&upper) {
            self.handle_subscription_command(&upper, &resp);
        } else {
            self.handle_normal_command(&resp);
        }
    }

    /// Determina si un comando es de suscripción pub/sub.
    ///
    /// # Arguments
    ///
    /// * `command` - Comando en mayúsculas
    ///
    /// # Returns
    ///
    /// `true` si es un comando de suscripción, `false` en caso contrario
    fn is_subscription_command(command: &str) -> bool {
        command.starts_with("SUBSCRIBE")
            || command.starts_with("UNSUBSCRIBE")
            || command.starts_with("PSUBSCRIBE")
            || command.starts_with("PUNSUBSCRIBE")
    }

    /// Maneja comandos de suscripción pub/sub.
    ///
    /// Envía el comando por el canal de suscripción y actualiza
    /// el estado de escucha según el tipo de comando.
    ///
    /// # Arguments
    ///
    /// * `command` - Comando en mayúsculas
    /// * `resp` - Comando formateado en RESP
    fn handle_subscription_command(&mut self, command: &str, resp: &str) {
        if let Some(ref mut stream) = self.sub_stream {
            if stream.write_all(resp.as_bytes()).is_ok() {
                let activate = command.contains("SUBSCRIBE");
                *self.sub_active.lock().unwrap() = activate;

                self.response = format!(
                    "Comando {} enviado. {}",
                    command,
                    if activate {
                        "Escuchando mensajes..."
                    } else {
                        "Suscripción detenida."
                    }
                );
            } else {
                self.response = "Error al enviar comando de suscripción.".to_string();
            }
        } else {
            self.response = "No se pudo conectar al canal de Pub/Sub.".to_string();
        }
    }

    /// Maneja comandos normales de Redis.
    ///
    /// Envía el comando por el canal principal y lee la respuesta
    /// del servidor, parseándola y mostrándola al usuario.
    ///
    /// # Arguments
    ///
    /// * `resp` - Comando formateado en RESP
    fn handle_normal_command(&mut self, resp: &str) {
        if let Some(ref mut stream) = self.main_stream {
            if stream.write_all(resp.as_bytes()).is_ok() {
                let mut buffer = [0; DEFAULT_BUFFER_SIZE];
                match stream.read(&mut buffer) {
                    Ok(n) => {
                        let raw = String::from_utf8_lossy(&buffer[..n]).to_string();
                        match parse_client_res(raw) {
                            Ok(parsed) => {
                                self.response = parsed;
                            }
                            Err(e) => {
                                self.response = format!("Error al parsear respuesta: {}", e);
                            }
                        }
                    }
                    Err(e) => {
                        self.response = format!("Error al leer del servidor: {}", e);
                    }
                }
            } else {
                self.response = "Error al enviar comando normal.".to_string();
            }
        } else {
            self.response = "No se pudo conectar al servidor de comandos.".to_string();
        }
    }
}

impl eframe::App for RedisApp {
    /// Actualiza la interfaz de usuario en cada frame.
    ///
    /// Renderiza todos los elementos de la interfaz:
    /// - Campo de entrada para comandos
    /// - Botón de envío
    /// - Área de respuestas del servidor
    /// - Área de mensajes pub/sub
    ///
    /// # Arguments
    ///
    /// * `ctx` - Contexto de egui para renderizado
    /// * `_frame` - Frame de la aplicación (no usado)
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // Configurar tema oscuro
        let mut style = (*ctx.style()).clone();
        style.visuals = Visuals::dark();
        ctx.set_style(style);

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Redis Cluster - Interfaz Gráfica");

            // Sección de entrada de comandos
            ui.group(|ui| {
                ui.horizontal(|ui| {
                    ui.label("Comando:");
                    ui.text_edit_singleline(&mut self.message);
                });

                if ui.button("Enviar").clicked() {
                    self.send_message();
                }
            });

            // Sección de respuesta del servidor
            if !self.response.trim().is_empty() {
                ui.add_space(10.0);
                ui.separator();
                ui.label("Respuesta del servidor:");
                ui.add_space(5.0);
                ui.code(&self.response);
            }

            // Sección de mensajes pub/sub
            let messages = self.incoming_messages.lock().unwrap();
            if !messages.trim().is_empty() {
                ui.add_space(10.0);
                ui.separator();
                ui.label("Mensajes Pub/Sub:");
                ui.add_space(5.0);
                ui.code(messages.as_str());
            }
        });
    }
}
