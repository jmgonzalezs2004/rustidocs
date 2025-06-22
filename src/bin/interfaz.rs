// main.rs

use eframe::egui::{self, Visuals};
use rustidocs::parser::response_parser::{format_resp_message, parse_client_res};
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
// NUEVO: Imports para el monitoreo de archivos sin dependencias
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, SystemTime};
use std::{env, path::PathBuf, thread};

// NUEVO:
use rfd::FileDialog;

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
        eprintln!("Usage: {} <port_number>", args[0]);
        return Ok(());
    }

    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster - Interfaz Gráfica",
        options,
        Box::new(|_cc| Box::new(RedisApp::new(args))),
    )
}


#[derive(PartialEq)]
enum CurrentView {
    Login,
    MainApp,
    TextEditor,
    SpreadsheetEditor,
}

// MODIFICADO: Añadimos los campos para el monitoreo de archivos
struct RedisApp {
    /// Comando actual a enviar
    message: String,
    /// Respuesta del servidor para comandos normales
    response: String,
    main_stream: Option<TcpStream>,
    sub_stream: Option<TcpStream>,

    incoming_messages: Arc<Mutex<String>>,
    /// Estado de la suscripción pub/sub
    sub_active: Arc<Mutex<bool>>,

    current_view: CurrentView,
    username: String,
    password: String,
    login_error_message: String,

    text_editor_content: String,
    text_editor_filename: String,

    spreadsheet_data: Vec<Vec<String>>,

    open_text_file_requestd: bool,
    open_csv_file_requested: bool,

    // NUEVO: Campos para el sistema de polling de archivos
    watched_file_path: Arc<Mutex<Option<PathBuf>>>,
    file_events_rx: Arc<Mutex<mpsc::Receiver<String>>>,
    file_notifications: Arc<Mutex<Vec<String>>>,
    last_file_content: Arc<Mutex<Option<String>>>,
}

impl RedisApp {
    // MODIFICADO: fn new() para crear el canal y el hilo de polling
    fn new(args: Vec<String>) -> Self {
        let incoming_messages = Arc::new(Mutex::new(String::new()));
        let sub_active = Arc::new(Mutex::new(false));

        let last_file_content = Arc::new(Mutex::new(None::<String>));
        let last_file_content_clone = Arc::clone(&last_file_content);

        let address = format!("127.0.0.1:{}", args[1]);
        let main_stream = TcpStream::connect(&address).ok();
        let sub_stream = TcpStream::connect(&address).ok();

        // Lógica de Redis Pub/Sub (sin cambios)
        if let Some(ref stream) = sub_stream {
            if let Ok(mut clone) = stream.try_clone() {
                let msg_buffer = Arc::clone(incoming_messages);
                let flag = Arc::clone(sub_active);

                thread::spawn(move || {
                    let mut buffer = [0u8; 1024];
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
        // NUEVO: Configuración del canal para el polling de archivos
        let (tx, rx) = mpsc::channel();
        let watched_file_path = Arc::new(Mutex::new(None));
        let watched_file_path_clone = Arc::clone(&watched_file_path);

        // NUEVO: Hilo que hace polling para detectar cambios en el archivo
        thread::spawn(move || {
            let mut last_modified: Option<SystemTime> = None;
            let mut last_path: Option<PathBuf> = None;

            loop {
                thread::sleep(Duration::from_secs(1)); // Revisar cada segundo

                let path_to_watch_opt = watched_file_path_clone.lock().unwrap().clone();

                if let Some(path) = path_to_watch_opt {
                    // Si el archivo que vigilamos ha cambiado, reseteamos el estado
                    if last_path.as_ref() != Some(&path) {
                        last_path = Some(path.clone());
                        last_modified = fs::metadata(&path).and_then(|m| m.modified()).ok();
                        continue; // Saltar a la siguiente iteración
                    }

                    match fs::metadata(&path) {
                        Ok(metadata) => {
                            if let Ok(modified) = metadata.modified() {
                                if let Some(last_mod) = last_modified {
                                    // ...dentro del thread::spawn(move || { ... }) que monitorea el archivo...
                                    // ...dentro del thread::spawn(move || { ... }) que monitorea el archivo...
                                    if modified > last_mod {
                                        let new_content =
                                            fs::read_to_string(&path).unwrap_or_default();
                                        let mut last_content_lock =
                                            last_file_content_clone.lock().unwrap();
                                        let old_content =
                                            last_content_lock.as_ref().cloned().unwrap_or_default();

                                        // Encuentra el primer índice donde difieren
                                        let start = new_content
                                            .chars()
                                            .zip(old_content.chars())
                                            .position(|(a, b)| a != b)
                                            .unwrap_or_else(|| {
                                                std::cmp::min(
                                                    new_content.chars().count(),
                                                    old_content.chars().count(),
                                                )
                                            });

                                        // Encuentra el último índice común desde el final
                                        let mut end_new = new_content.chars().count();
                                        let mut end_old = old_content.chars().count();
                                        while end_new > start
                                            && end_old > start
                                            && new_content.chars().nth(end_new - 1)
                                                == old_content.chars().nth(end_old - 1)
                                        {
                                            end_new -= 1;
                                            end_old -= 1;
                                        }

                                        let change_description = if new_content.chars().count()
                                            > old_content.chars().count()
                                        {
                                            // Inserción (uno o varios caracteres)
                                            let count = end_new.saturating_sub(start);
                                            if count > 0 {
                                                let added: String = new_content
                                                    .chars()
                                                    .skip(start)
                                                    .take(count)
                                                    .collect();
                                                format!(
                                                    "Texto agregado en posición {}: \"{}\"",
                                                    start, added
                                                )
                                            } else {
                                                "Texto agregado (sin detalles)".to_string()
                                            }
                                        } else if new_content.chars().count()
                                            < old_content.chars().count()
                                        {
                                            // Eliminación (uno o varios caracteres)
                                            let count = end_old.saturating_sub(start);
                                            if count > 0 {
                                                let removed: String = old_content
                                                    .chars()
                                                    .skip(start)
                                                    .take(count)
                                                    .collect();
                                                format!(
                                                    "Texto eliminado en posición {}: \"{}\"",
                                                    start, removed
                                                )
                                            } else {
                                                "Texto eliminado (sin detalles)".to_string()
                                            }
                                        } else if new_content != old_content {
                                            "Texto modificado".to_string()
                                        } else {
                                            "Cambio detectado (sin diferencias significativas)"
                                                .to_string()
                                        };

                                        *last_content_lock = Some(new_content);

                                        let _ = tx.send(change_description);
                                    }
                                    // ...resto del thread...
                                    // ...resto del thread...
                                }
                                last_modified = Some(modified);
                            }
                        }
                        Err(_) => {
                            // El archivo ya no existe, pero lo teníamos registrado
                            if last_modified.is_some() {
                                // Notificación de eliminación
                                let _ = tx.send("ELIMINADO".to_string());
                                last_modified = None;
                            }
                        }
                    }
                } else {
                    // Si no hay archivo que vigilar, reseteamos el estado
                    last_path = None;
                    last_modified = None;
                }
            }
        });

        Self {
            message: String::new(),
            response: String::new(),
            main_stream,
            sub_stream,
            incoming_messages,
            sub_active,
            current_view: CurrentView::Login,
            username: String::new(),
            password: String::new(),
            login_error_message: String::new(),
            text_editor_content: String::new(),
            text_editor_filename: "untitled.txt".to_string(),
            spreadsheet_data: vec![vec![String::new(); 5]; 10],
            open_text_file_requestd: false,
            open_csv_file_requested: false,
            // NUEVO: Inicialización de los campos para el monitoreo
            watched_file_path,
            file_events_rx: Arc::new(Mutex::new(rx)),
            file_notifications: Arc::new(Mutex::new(Vec::new())),
            last_file_content,
        }
    }

    /// Envía un comando al servidor Redis.
    ///
    /// Determina si el comando es de suscripción o normal y lo envía
    /// por el canal correspondiente. Maneja la respuesta y actualiza
    /// el estado de la aplicación.
    fn send_message(&mut self) {
        // ... (sin cambios en esta función)
        let trimmed = self.message.trim().to_string();
        if trimmed.is_empty() {
            return;
        }
        if is_sub {
            if let Some(ref mut stream) = self.sub_stream {
                if stream.write_all(resp.as_bytes()).is_ok() {
                    let activate = upper.contains("SUBSCRIBE");
                    *self.sub_active.lock().unwrap() = activate;
                    self.response = format!(
                        "Comando {} enviado. {}",
                        upper,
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
        };

        // Determinar si es comando de suscripción
        if Self::is_subscription_command(&upper) {
            self.handle_subscription_command(&upper, &resp);
        } else {
            if let Some(ref mut stream) = self.main_stream {
                if stream.write_all(resp.as_bytes()).is_ok() {
                    let mut buffer = [0; 1024];
                    match stream.read(&mut buffer) {
                        Ok(n) => {
                            let raw = String::from_utf8_lossy(&buffer[..n]).to_string();
                            self.response = parse_client_res(raw);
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

    fn handle_login(&mut self) {
        // ... (sin cambios en esta función)
        if self.username == "user" && self.password == "password" {
            self.current_view = CurrentView::MainApp;
            self.login_error_message.clear();
        } else {
            self.login_error_message = "Usuario o contraseña incorrectos.".to_string();
        }
    }

    // MODIFICADO: 📂 Abrir archivo de texto para que inicie el monitoreo
    fn open_text_file_dialog(&mut self) {
        if let Some(path) = FileDialog::new()
            .add_filter("Archivos de texto", &["txt"])
            .pick_file()
        {
            match fs::read_to_string(&path) {
                Ok(content) => {
                    self.text_editor_filename = path
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string();
                    self.text_editor_content = content.clone(); // 👈 importante usar .clone()

                    // NUEVO: Actualizar el contenido anterior para comparación futura
                    *self.last_file_content.lock().unwrap() = Some(content);

                    // NUEVO: Informar al hilo de polling qué archivo vigilar
                    *self.watched_file_path.lock().unwrap() = Some(path.clone());

                    // Limpiar notificaciones anteriores y añadir una de confirmación
                    let mut notifications = self.file_notifications.lock().unwrap();
                    notifications.clear();
                    notifications.push(format!(
                        "Vigilando: {}",
                        path.file_name().unwrap_or_default().to_string_lossy()
                    ));
                }

                Err(e) => {
                    self.text_editor_content = format!("Error al abrir archivo: {}", e);
                    *self.watched_file_path.lock().unwrap() = None; // Dejar de vigilar si falla
                }
            }
        }
    }

    // NUEVO: 💾 Función de guardado rápido
    fn save_text_file(&mut self) {
        let path_opt = self.watched_file_path.lock().unwrap().clone();
        if let Some(path) = path_opt {
            if let Err(e) = fs::write(&path, &self.text_editor_content) {
                eprintln!("Error al guardar archivo: {}", e);
                self.file_notifications
                    .lock()
                    .unwrap()
                    .push(format!("Error al guardar: {}", e));
            }
        } else {
            // Si no hay ruta, usamos el diálogo "Guardar Como"
            self.save_text_file_as_dialog();
        }
    }

    // MODIFICADO: La función original se renombra a "Guardar Como"
    fn save_text_file_as_dialog(&mut self) {
        if let Some(path) = FileDialog::new()
            .set_file_name(&self.text_editor_filename)
            .add_filter("Archivos de texto", &["txt"])
            .save_file()
        {
            if fs::write(&path, &self.text_editor_content).is_ok() {
                // Si se guarda exitosamente, empezamos a vigilar este nuevo archivo
                self.text_editor_filename = path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string();
                *self.watched_file_path.lock().unwrap() = Some(path.clone());

                let mut notifications = self.file_notifications.lock().unwrap();
                notifications.clear();
                notifications.push(format!(
                    "Vigilando nuevo archivo: {}",
                    path.file_name().unwrap_or_default().to_string_lossy()
                ));
            }
        }
    }

    // 📂 Abrir CSV
    fn load_spreadsheet_from_csv_dialog(&mut self) {
        // ... (sin cambios en esta función)
        if let Some(path) = FileDialog::new().add_filter("CSV", &["csv"]).pick_file() {
            match fs::read_to_string(&path) {
                Ok(content) => {
                    let rows: Vec<Vec<String>> = content
                        .lines()
                        .map(|line| {
                            line.split(';')
                                .map(|s| s.trim().to_string())
                                .collect::<Vec<String>>()
                        })
                        .collect();

                    let max_cols = rows.iter().map(|r| r.len()).max().unwrap_or(0);
                    self.spreadsheet_data = rows
                        .into_iter()
                        .map(|mut row| {
                            row.resize(max_cols, String::new());
                            row
                        })
                        .collect();
                }
                Err(e) => {
                    eprintln!("Error al abrir CSV: {}", e);
                }
            }
        }
    }

    // 💾 Guardar CSV
    fn save_spreadsheet_to_csv_dialog(&self) {
        // ... (sin cambios en esta función)
        if let Some(path) = FileDialog::new()
            .set_file_name("planilla.csv")
            .add_filter("CSV", &["csv"])
            .save_file()
        {
            let content: String = self
                .spreadsheet_data
                .iter()
                .map(|row| row.join(";"))
                .collect::<Vec<String>>()
                .join("\n");
            if let Err(e) = fs::write(&path, content) {
                eprintln!("Error al guardar CSV: {}", e);
            }
        }
    }

    fn render_login_screen(&mut self, ctx: &egui::Context) {
        // ... (sin cambios en esta función)
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.vertical_centered_justified(|ui| {
                ui.add_space(150.0);
                ui.group(|ui| {
                    ui.set_min_width(300.0);
                    ui.vertical_centered(|ui| {
                        ui.heading("🔐 Redis Login");
                        ui.add_space(15.0);

                        ui.label("Usuario:");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.username)
                                .hint_text("Ingrese usuario"),
                        );

                        ui.label("Contraseña:");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.password)
                                .password(true)
                                .hint_text("Ingrese contraseña"),
                        );

                        ui.add_space(15.0);
                        if ui.button("Iniciar sesión").clicked() {
                            self.handle_login();
                        }

                        if !self.login_error_message.is_empty() {
                            ui.colored_label(egui::Color32::RED, &self.login_error_message);
                        }
                    });
                });
            });
        });
    }

    fn render_main_app(&mut self, ctx: &egui::Context) {
        // ... (sin cambios en esta función)
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Redis Cluster Client");

            ui.horizontal(|ui| {
                if ui.button("Editor de Texto").clicked() {
                    self.current_view = CurrentView::TextEditor;
                }
                if ui.button("Editor de Planilla").clicked() {
                    self.current_view = CurrentView::SpreadsheetEditor;
                }
            });

            ui.separator();
            ui.horizontal(|ui| {
                ui.label("Comando Redis:");
                ui.text_edit_singleline(&mut self.message);
            });
            if ui.button("Enviar Comando").clicked() {
                self.send_message();
            }

            ui.separator();
            ui.collapsing("↪️ Resultado de comando", |ui| {
                if !self.response.trim().is_empty() {
                    ui.code(&self.response);
                } else {
                    ui.label("Sin respuesta aún.");
                }
            });

            ui.collapsing("📡 Canal de Suscripción (Pub/Sub)", |ui| {
                let is_sub_active = *self.sub_active.lock().unwrap();
                if is_sub_active {
                    egui::ScrollArea::vertical().show(ui, |ui| {
                        ui.code(self.incoming_messages.lock().unwrap().as_str());
                    });
                } else {
                    ui.label("No suscrito a ningún canal.");
                }
            });
        });
    }

    // MODIFICADO: fn render_text_editor para mostrar notificaciones y auto-guardar
    fn render_text_editor(&mut self, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("📝 Editor de Texto");

            ui.horizontal(|ui| {
                if ui.button("⬅️ Volver").clicked() {
                    self.current_view = CurrentView::MainApp;
                }
                if ui.button("📂 Abrir").clicked() {
                    self.open_text_file_requestd = true;
                }
                // Botón de guardado rápido
                if ui.button("💾 Guardar").clicked() {
                    self.save_text_file();
                }
                // Botón "Guardar Como"
                if ui.button("💾 Guardar Como...").clicked() {
                    self.save_text_file_as_dialog();
                }
            });

            ui.label(format!("Archivo: {}", self.text_editor_filename));
            ui.add_space(10.0);

            egui::ScrollArea::vertical().show(ui, |ui| {
                // Auto-guardado: si el contenido cambia en la UI, se guarda
                if ui
                    .add(
                        egui::TextEdit::multiline(&mut self.text_editor_content)
                            .desired_width(f32::INFINITY)
                            .desired_rows(20),
                    )
                    .changed()
                {
                    self.save_text_file();
                }
            });

            ui.separator();

            // NUEVO: Panel para mostrar notificaciones del monitoreo de archivos
            ui.collapsing("🔔 Notificaciones de Archivo", |ui| {
                egui::ScrollArea::vertical()
                    .max_height(100.0)
                    .show(ui, |ui| {
                        ui.vertical_centered_justified(|ui| {
                            let notifications = self.file_notifications.lock().unwrap();
                            if notifications.is_empty() {
                                ui.label("No hay notificaciones.");
                            } else {
                                // Mostrar las notificaciones en orden inverso (la más nueva primero)
                                for notif in notifications.iter().rev() {
                                    ui.label(notif);
                                }
                            }
                        });
                    });
            });
        });
    }

    fn render_spreadsheet_editor(&mut self, ctx: &egui::Context) {
        // ... (sin cambios en esta función)
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("📊 Editor de Planilla");

            ui.horizontal(|ui| {
                if ui.button("⬅️ Volver").clicked() {
                    self.current_view = CurrentView::MainApp;
                }
                if ui.button("💾 Guardar CSV").clicked() {
                    self.save_spreadsheet_to_csv_dialog();
                }
                if ui.button("📂 Abrir CSV").clicked() {
                    self.open_csv_file_requested = true;
                }
            });

            ui.horizontal(|ui| {
                if ui.button("Agregar Fila").clicked() {
                    let cols = self.spreadsheet_data.get(0).map_or(0, |row| row.len());
                    self.spreadsheet_data.push(vec![String::new(); cols]);
                }
                if ui.button("Agregar Columna").clicked() {
                    for row in &mut self.spreadsheet_data {
                        row.push(String::new());
                    }
                }
            });

            egui::ScrollArea::both().show(ui, |ui| {
                egui::Grid::new("spreadsheet_grid")
                    .spacing([4.0, 4.0])
                    .show(ui, |ui| {
                        for row in self.spreadsheet_data.iter_mut() {
                            for cell in row.iter_mut() {
                                ui.add(egui::TextEdit::singleline(cell).desired_width(80.0));
                            }
                            ui.end_row();
                        }
                    });
            });
        });
    }
}

// MODIFICADO: fn update() para procesar los mensajes del canal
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
        // La lógica de los diálogos se mueve a funciones separadas para mayor claridad
        if self.open_text_file_requestd {
            self.open_text_file_requestd = false;
            self.open_text_file_dialog();
        }

        if self.open_csv_file_requested {
            self.open_csv_file_requested = false;
            self.load_spreadsheet_from_csv_dialog();
        }

        // NUEVO: Procesar eventos del canal de polling de archivos
        if let Ok(rx) = self.file_events_rx.lock() {
            // Usamos try_iter para no bloquear el hilo de la GUI
            for notification in rx.try_iter() {
                // Si el archivo fue modificado externamente, recargamos el contenido
                if notification.starts_with("MODIFICADO") {
                    if let Some(path) = self.watched_file_path.lock().unwrap().clone() {
                        if let Ok(content) = fs::read_to_string(path) {
                            self.text_editor_content = content;
                            self.file_notifications
                                .lock()
                                .unwrap()
                                .push("¡Archivo recargado desde el disco!".to_string());
                        }
                    }
                }
                self.file_notifications.lock().unwrap().push(notification);
            }
        }

        // Estilo y render SIEMPRE se ejecutan
        let mut style = (*ctx.style()).clone();
        style.visuals = Visuals::dark();
        ctx.set_style(style);

        match self.current_view {
            CurrentView::Login => self.render_login_screen(ctx),
            CurrentView::MainApp => self.render_main_app(ctx),
            CurrentView::TextEditor => self.render_text_editor(ctx),
            CurrentView::SpreadsheetEditor => self.render_spreadsheet_editor(ctx),
        }

        ctx.request_repaint_after(Duration::from_millis(100));
    }
}
