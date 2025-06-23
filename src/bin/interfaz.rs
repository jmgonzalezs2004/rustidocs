// main.rs

use eframe::egui::{self, Visuals};
use rustidocs::app::client;
use rustidocs::app::client::client_init::{self, ClientThread};
use rustidocs::app::client::client_data::Client;
use rustidocs::app::microservice::service::{self, Service};
use rustidocs::app::operation::generic::Instruction;
use rustidocs::app::operation::text::TextOperation;
use rustidocs::network::client_id;
use rustidocs::parser::response_parser::{format_resp_message, parse_client_res};
use std::fs;
use std::io::{Error, Read, Write};
use std::net::TcpStream;
use std::sync::mpsc::Receiver;
// NUEVO: Imports para el monitoreo de archivos sin dependencias
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime};
use std::{env, path::PathBuf, thread};

// NUEVO:
use rfd::FileDialog;

fn main() -> Result<(), eframe::Error> {

    let args: Vec<String> = env::args().collect();

    let mut client_id:u64;
    if args.len() >= 2{
        println!("Se recibe la id: {}", args[1]);

        client_id = args[1].parse::<u64>().unwrap_or(0);

        println!("Se crea cliente con id: {}", client_id);
        }
        else{
            client_id = 0;
        }
    
   
    

    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster",
        options,
        Box::new({
            let client_id_clone = client_id.clone();
            move |_cc| {
                Box::new(RedisApp::new(client_id_clone))
            }
        }),
    )
}

#[derive(PartialEq)]
enum CurrentView {
    Login,
    MainApp,
    TextJoin,
    TextEditor,
    SpreadsheetEditor,
}

// MODIFICADO: Añadimos los campos para el monitoreo de archivos
struct RedisApp {

    client_id: u64,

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
    previous_spreadsheet_data: Vec<Vec<String>>,

    // Campos para la funcionalidad de unirse a texto remoto
    show_remote_join_dialog: bool,
    remote_filename: String,
    remote_ip: String,
    remote_port: String,
    show_creatio_button: bool,

      // CLIENT DATA TEXT
    text_data: Option<Client<String,TextOperation>>,
    text_remote: Option<Receiver<Instruction<TextOperation>>>,
}

impl RedisApp {
    // MODIFICADO: fn new() para crear el canal y el hilo de polling
    fn new(client_id: u64) -> Self {
        
        let last_file_content = Arc::new(Mutex::new(None::<String>));

        
        let initial_table = vec![vec![String::new(); 5]; 10];

        // NUEVO: Configuración del canal para el polling de archivos
        let (tx, rx) = mpsc::channel();
        let watched_file_path = Arc::new(Mutex::new(None));


        Self {
            client_id,
            current_view: CurrentView::Login,
            username: String::new(),
            password: String::new(),
            login_error_message: String::new(),
            text_editor_content: String::new(),
            text_editor_filename: "untitled.txt".to_string(),
            // spreadsheet_data: vec![vec![String::new(); 5]; 10],
            open_text_file_requestd: false,
            open_csv_file_requested: false,
            // NUEVO: Inicialización de los campos para el monitoreo
            watched_file_path,
            file_events_rx: Arc::new(Mutex::new(rx)),
            file_notifications: Arc::new(Mutex::new(Vec::new())),
            last_file_content,
            spreadsheet_data: initial_table.clone(),
            previous_spreadsheet_data: initial_table,
            // Inicializar los nuevos campos
            show_remote_join_dialog: false,
            remote_filename: String::new(),
            remote_ip: String::from("127.0.0.1"),
            remote_port: String::from("6379"),
            show_creatio_button: false,
            text_data: None,
            text_remote: None,
        }
    }

fn apply_new_changes_on_file(&mut self, _ctx: &egui::Context) {
        // Solo procesar si tenemos datos de texto inicializados
        if let Some(text_data) = &mut self.text_data {
            let current_content = self.text_editor_content.clone();
            let stored_content = text_data.local_data.clone();

            // Si hay diferencias entre lo que se muestra y lo que está almacenado
            if current_content != stored_content {
                // Encontrar la posición exacta donde ocurrió el cambio
                let common_prefix_len = current_content
                    .chars()
                    .zip(stored_content.chars())
                    .take_while(|(a, b)| a == b)
                    .count();

                let current_chars: Vec<char> = current_content.chars().collect();
                let stored_chars: Vec<char> = stored_content.chars().collect();

                // Caso 1: Inserción de un solo carácter
                if current_content.len() == stored_content.len() + 1
                    && current_chars[common_prefix_len..]
                        .iter()
                        .skip(1)
                        .eq(stored_chars[common_prefix_len..].iter())
                {
                    // Inserción de un único carácter en la posición common_prefix_len
                    let insert_op = TextOperation::Insert {
                        position: common_prefix_len,
                        character: current_chars[common_prefix_len],
                    };

                    let instruction = text_data.apply_local_operation(insert_op);
                    self.file_notifications.lock().unwrap().push(format!(
                        "Se puso character  '{}' en pos {}",
                        current_chars[common_prefix_len], common_prefix_len
                    ));
                }
                // Caso 2: Eliminación de un solo carácter
                else if current_content.len() == stored_content.len() - 1
                    && current_chars[common_prefix_len..]
                        .iter()
                        .eq(stored_chars[common_prefix_len + 1..].iter())
                {
                    // Eliminación de un único carácter en la posición common_prefix_len
                    let delete_op = TextOperation::Delete {
                        position: common_prefix_len,
                    };

                    let instruction = text_data.apply_local_operation(delete_op);
                    self.file_notifications
                        .lock()
                        .unwrap()
                        .push(format!("borro car en pos {}", common_prefix_len));
                }
                // Caso 3: Múltiples cambios - los procesamos uno por uno
                else {
                    // Para cambios más complejos, procesamos carácter por carácter
                    // Primero aplicamos todas las eliminaciones necesarias
                    let mut common_suffix_len = 0;
                    while common_suffix_len < stored_content.len().min(current_content.len())
                        && current_chars[current_content.len() - 1 - common_suffix_len]
                            == stored_chars[stored_content.len() - 1 - common_suffix_len]
                    {
                        common_suffix_len += 1;
                    }

                    // Rango intermedio donde ocurren cambios
                    let current_mid_start = common_prefix_len;
                    let current_mid_end = current_content.len() - common_suffix_len;
                    let stored_mid_start = common_prefix_len;
                    let stored_mid_end = stored_content.len() - common_suffix_len;

                    // Primero eliminamos caracteres que ya no están
                    for i in (stored_mid_start..stored_mid_end).rev() {
                        let delete_op = TextOperation::Delete { position: i };
                        text_data.apply_local_operation(delete_op);
                        self.file_notifications
                            .lock()
                            .unwrap()
                            .push(format!("se borro car en  {}", i));
                    }

                    // Luego insertamos los nuevos caracteres
                    for (i, &c) in current_chars[current_mid_start..current_mid_end]
                        .iter()
                        .enumerate()
                    {
                        let insert_op = TextOperation::Insert {
                            position: common_prefix_len + i,
                            character: c,
                        };
                        text_data.apply_local_operation(insert_op);
                        self.file_notifications.lock().unwrap().push(format!(
                            "meto car '{}' en pos {}",
                            c,
                            common_prefix_len + i
                        ));
                    }
                }

                // Sincronizamos el editor con el estado actualizado del cliente
                self.text_editor_content = text_data.local_data.clone();
            }

            // Procesar operaciones remotas pendientes
            if let Some(remote) = &self.text_remote {
                for instruction in remote.try_iter() {
                    text_data.receive_remote_instruction(instruction.clone());

                    // Actualizar el contenido del editor
                    self.text_editor_content = text_data.local_data.clone();

                    self.file_notifications.lock().unwrap().push(format!(
                        "remotas del cliente {} (op: {})",
                        instruction.operation_id.client_id, instruction.operation_id.local_seq
                    ));
                }
            }
        }
    }

    fn create_text_client_data(&mut self,mut socket: TcpStream){
        if let Ok((client_data,remote_receiver)) = ClientThread::init::<String, TextOperation>(self.client_id, &mut socket, self.remote_filename.to_string()){
            self.text_editor_content = client_data.local_data.clone();
            self.text_data = Some(client_data);
            self.text_remote= Some(remote_receiver);
        }

    }
    fn connect_to_redis(&self) -> Result<TcpStream,std::io::Error>{
        let address = format!("{}:{}",self.remote_ip,self.remote_port);
        println!("Intento conectar a {}", address);
        TcpStream::connect(address)
    }

    fn create_text_service(&mut self,  redis_address: String)-> Result<JoinHandle<()>,Error>{
        // Llamamos el hashlot y el canal igual al nombre del doc por ahora
        let doc_hash = self.remote_filename.to_string();
        let doc_channel =  self.remote_filename.to_string();
        let doc_name = self.remote_filename.to_string();

        let mut service: Service<String, TextOperation> = Service::new(doc_name,doc_hash,doc_channel,redis_address)?;

        println!("Se creo el service");
        Ok(thread::spawn(move || {
            service.run();
            println!("Se runea el service");

        }))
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

    // 📂 Abrir CSV
    fn load_spreadsheet_from_csv_dialog(&mut self) {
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

                    // Actualizar spreadsheet_data
                    self.spreadsheet_data = rows
                        .iter()
                        .map(|row| {
                            let mut new_row = row.clone();
                            new_row.resize(max_cols, String::new());
                            new_row
                        })
                        .collect();

                    // 👉 Sincronizar previous_spreadsheet_data con una copia exacta
                    self.previous_spreadsheet_data = self.spreadsheet_data.clone();

                    // (Opcional) Guardar el path para monitoreo externo
                    *self.watched_file_path.lock().unwrap() = Some(path);
                }
                Err(e) => {
                    eprintln!("Error al abrir CSV: {}", e);
                    self.file_notifications
                        .lock()
                        .unwrap()
                        .push("❌ Error al abrir archivo CSV.".to_string());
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
        let screen_rect = ctx.screen_rect();

        // 🎨 Fondo
        let painter = ctx.layer_painter(egui::LayerId::background());
        painter.rect_filled(screen_rect, 0.0, egui::Color32::from_rgb(30, 30, 30));

        // 🧭 Panel central con layout centrado
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.with_layout(
                egui::Layout::centered_and_justified(egui::Direction::TopDown),
                |ui| {
                    ui.group(|ui| {
                        ui.set_min_width(350.0);
                        ui.vertical_centered(|ui| {
                            // 🔐 Título
                            ui.heading(
                                egui::RichText::new("🔐 Redis Login")
                                    .size(28.0)
                                    .strong()
                                    .color(egui::Color32::from_rgb(220, 220, 220)),
                            );
                            ui.add_space(25.0);

                            // 👤 Usuario
                            ui.label(egui::RichText::new("Usuario:").size(18.0));
                            ui.add(
                                egui::TextEdit::singleline(&mut self.username)
                                    .hint_text("Ingrese usuario")
                                    .desired_width(f32::INFINITY)
                                    .text_style(egui::TextStyle::Heading),
                            );
                            ui.add_space(15.0);

                            // 🔒 Contraseña
                            ui.label(egui::RichText::new("Contraseña:").size(18.0));
                            ui.add(
                                egui::TextEdit::singleline(&mut self.password)
                                    .password(true)
                                    .hint_text("Ingrese contraseña")
                                    .desired_width(f32::INFINITY)
                                    .text_style(egui::TextStyle::Heading),
                            );
                            ui.add_space(25.0);

                            // 🚀 Botón de login
                            if ui
                                .add_sized(
                                    [ui.available_width(), 40.0],
                                    egui::Button::new(
                                        egui::RichText::new("Iniciar sesión")
                                            .size(20.0)
                                            .color(egui::Color32::WHITE),
                                    ),
                                )
                                .clicked()
                            {
                                self.handle_login();
                            }

                            ui.add_space(10.0);

                            // ⚠️ Error
                            if !self.login_error_message.is_empty() {
                                ui.label(
                                    egui::RichText::new(&self.login_error_message)
                                        .color(egui::Color32::RED)
                                        .strong(),
                                );
                            }
                        });
                    });
                },
            );
        });
    }


    fn render_join_text(&mut self, ctx: &egui::Context){
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("📝 Seleccion de sala");

            ui.horizontal(|ui| {
                if ui.button("⬅️ Volver").clicked() {
                    self.current_view = CurrentView::MainApp;
                }
                // Botón "Unirse a Texto Remoto"
                if ui.button("🔗 Unirse a Texto Remoto").clicked() {
                    self.show_remote_join_dialog = true;
                }
                // Mantener el botón "Crear archivo de texto nuevo"
                if ui.button("Crear archivo de texto nuevo").clicked() {
                    self.show_creatio_button = true;
                }
            });

            // Mostrar nombre de archivo (con indicador "en memoria" si corresponde)
            let filename_display = if self.watched_file_path.lock().unwrap().is_some() {
                format!("Archivo: {}", self.text_editor_filename)
            } else {
                format!("Archivo: {} (en memoria)", self.text_editor_filename)
            };
            ui.label(filename_display);
            ui.add_space(10.0);

            // Ventana emergente para unirse a texto remoto
            if self.show_remote_join_dialog {
                egui::Window::new("Unirse a Texto Remoto")
                    .collapsible(false)
                    .resizable(false)
                    .show(ctx, |ui| {
                        ui.horizontal(|ui| {
                            ui.label("Nombre del archivo:");
                            ui.text_edit_singleline(&mut self.remote_filename);
                        });
                        ui.horizontal(|ui| {
                            ui.label("Dirección IP:");
                            ui.text_edit_singleline(&mut self.remote_ip);
                        });
                        ui.horizontal(|ui| {
                            ui.label("Puerto:");
                            ui.text_edit_singleline(&mut self.remote_port);
                        });

                        ui.separator();

                        ui.horizontal(|ui| {
                            if ui.button("Cancelar").clicked() {
                                self.show_remote_join_dialog = false;
                            }

                            if ui.button("Conectar").clicked() {
                                if let Ok(mut socket) = self.connect_to_redis(){
                                        println!("Creando client_data");
                                        self.create_text_client_data(socket);
                                        println!("Ya fue creado el client");
                                        self.show_creatio_button = false;
                                        self.current_view = CurrentView::TextEditor
                                    }
                                    else{
                                        eprintln!("Error al crear el servicio");
                                        self.show_creatio_button = false;
                                    }

                            }
                        });
                    });
            }

            // Mantener la ventana de creación de texto remoto
            if self.show_creatio_button {
                egui::Window::new("Crear a Texto Remoto")
                    .collapsible(false)
                    .resizable(false)
                    .show(ctx, |ui| {
                        ui.horizontal(|ui| {
                            ui.label("Nombre del archivo:");
                            ui.text_edit_singleline(&mut self.remote_filename);
                        });
                        ui.horizontal(|ui| {
                            ui.label("Dirección IP:");
                            ui.text_edit_singleline(&mut self.remote_ip);
                        });
                        ui.horizontal(|ui| {
                            ui.label("Puerto:");
                            ui.text_edit_singleline(&mut self.remote_port);
                        });

                        ui.separator();

                        ui.horizontal(|ui| {
                            if ui.button("Cancelar").clicked() {
                                self.show_creatio_button = false;
                            }

                            if ui.button("Conectar").clicked() {
                               if let Ok(mut socket) = self.connect_to_redis(){
                                    println!("Creando el servicio");
                                    if let Ok(server) = self.create_text_service( format!("{}:{}",self.remote_ip,self.remote_port)){
                                        println!("Creando client_data");
                                        self.create_text_client_data(socket);
                                        println!("Ya fue creado el client");
                                         self.show_creatio_button = false;
                                        self.current_view = CurrentView::TextEditor
                                    }
                                    else{
                                        eprintln!("Error al crear el servicio");
                                        self.show_creatio_button = false;
                                    }
                                    

                               }
                               else{
                                    println!("Error al conectarse a redis");

                                    self.show_creatio_button = false;
                               }
                               ;
                            }
                        });
                    });
            }
        });
    }

    fn render_main_app(&mut self, ctx: &egui::Context) {
        // ... (sin cambios en esta función)
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Redis Cluster Client");

            ui.horizontal(|ui| {
                if ui.button("Editor de Texto").clicked() {
                    self.current_view = CurrentView::TextJoin;
                }
                if ui.button("Editor de Planilla").clicked() {
                    self.current_view = CurrentView::SpreadsheetEditor;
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
                    self.current_view = CurrentView::TextJoin;
                }
            });

            // Mostrar nombre de archivo (con indicador "en memoria" si corresponde)
            let filename_display = &self.remote_filename;
               
            ui.label(filename_display);
            ui.add_space(10.0);

            egui::ScrollArea::vertical().show(ui, |ui| {
                // Auto-guardado solo si hay una ruta establecida
                let response = ui.add(
                    egui::TextEdit::multiline(&mut self.text_editor_content)
                        .desired_width(f32::INFINITY)
                        .desired_rows(20),
                );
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
                    self.previous_spreadsheet_data
                        .push(vec![String::new(); cols]); // sincronizar
                }
                if ui.button("Agregar Columna").clicked() {
                    for (row, prev_row) in self
                        .spreadsheet_data
                        .iter_mut()
                        .zip(self.previous_spreadsheet_data.iter_mut())
                    {
                        row.push(String::new());
                        prev_row.push(String::new());
                    }
                }
            });

            egui::ScrollArea::both().show(ui, |ui| {
                egui::Grid::new("spreadsheet_grid")
                    .spacing([4.0, 4.0])
                    .striped(true)
                    .show(ui, |ui| {
                        for (row_idx, (row, prev_row)) in self
                            .spreadsheet_data
                            .iter_mut()
                            .zip(self.previous_spreadsheet_data.iter_mut())
                            .enumerate()
                        {
                            for (col_idx, (cell, prev_cell)) in
                                row.iter_mut().zip(prev_row.iter_mut()).enumerate()
                            {
                                let response = egui::TextEdit::singleline(cell)
                                    .desired_width(80.0)
                                    .show(ui);
                                if response.response.changed() && *cell != *prev_cell {
                                    let msg = format!(
                                        "📝 Celda modificada en [Fila {}, Columna {}]: '{}' → '{}'",
                                        row_idx + 1,
                                        col_idx + 1,
                                        prev_cell,
                                        cell
                                    );
                                    *prev_cell = cell.clone(); // actualizar
                                    self.file_notifications.lock().unwrap().push(msg);
                                }
                            }
                            ui.end_row();
                        }
                    });
            });

            // Mostrar notificaciones recientes
            ui.separator();
            ui.heading("🔔 Cambios recientes:");
            for msg in self.file_notifications.lock().unwrap().iter().rev().take(5) {
                ui.label(msg);
            }
        });
    }
}

// MODIFICADO: fn update() para procesar los mensajes del canal
impl eframe::App for RedisApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // La lógica de los diálogos se mueve a funciones separadas para mayor claridad
        if self.open_text_file_requestd {
            self.open_text_file_requestd = false;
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

        if self.current_view == CurrentView::TextEditor{
            self.apply_new_changes_on_file(ctx);
        }
        // Estilo y render SIEMPRE se ejecutan
        let mut style = (*ctx.style()).clone();
        style.visuals = Visuals::dark();
        ctx.set_style(style);

        match self.current_view {
            CurrentView::Login => self.render_login_screen(ctx),
            CurrentView::MainApp => self.render_main_app(ctx),
            CurrentView::TextEditor => self.render_text_editor(ctx),
            CurrentView::TextJoin => self.render_join_text(ctx),
            CurrentView::SpreadsheetEditor => self.render_spreadsheet_editor(ctx),
        }

        ctx.request_repaint_after(Duration::from_millis(100));
    }
}
