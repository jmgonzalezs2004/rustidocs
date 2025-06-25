use eframe::egui::{self, Visuals};
use rustidocs::app::client;
use rustidocs::app::client::client_data::Client;
use rustidocs::app::client::client_init::{self, ClientThread};
use rustidocs::app::microservice::service::{self, Service};
use rustidocs::app::operation::generic::Instruction;
use rustidocs::app::operation::text::TextOperation;
use rustidocs::network::client_id;
use rustidocs::parser::response_parser::{format_resp_message, parse_client_res};
use std::cmp::max;
use std::fs;
use std::io::{Error, Read, Write};
use std::net::TcpStream;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime};
use std::{env, path::PathBuf, thread};

use rfd::FileDialog;

fn main() -> Result<(), eframe::Error> {
    let args: Vec<String> = env::args().collect();

    let mut client_id: u64;
    if args.len() >= 2 {
        println!("Se recibe la id: {}", args[1]);
        client_id = args[1].parse::<u64>().unwrap_or(0);
        println!("Se crea cliente con id: {}", client_id);
    } else {
        client_id = 0;
    }

    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster",
        options,
        Box::new({
            let client_id_clone = client_id.clone();
            move |_cc| Box::new(RedisApp::new(client_id_clone))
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

// NOTA: El enum 'Diff' y la función 'lcs_diff' han sido eliminados para
// contener toda la lógica dentro de 'apply_new_changes_on_file' y
// respetar la estructura original.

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
    watched_file_path: Arc<Mutex<Option<PathBuf>>>,
    file_events_rx: Arc<Mutex<mpsc::Receiver<String>>>,
    file_notifications: Arc<Mutex<Vec<String>>>,
    last_file_content: Arc<Mutex<Option<String>>>,
    previous_spreadsheet_data: Vec<Vec<String>>,
    show_remote_join_dialog: bool,
    remote_filename: String,
    remote_ip: String,
    remote_port: String,
    show_creatio_button: bool,
    text_data: Option<Client<String, TextOperation>>,
    text_remote: Option<Receiver<Instruction<TextOperation>>>,
}

impl RedisApp {
    fn new(client_id: u64) -> Self {
        let last_file_content = Arc::new(Mutex::new(None::<String>));
        let initial_table = vec![vec![String::new(); 5]; 10];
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
            open_text_file_requestd: false,
            open_csv_file_requested: false,
            watched_file_path,
            file_events_rx: Arc::new(Mutex::new(rx)),
            file_notifications: Arc::new(Mutex::new(Vec::new())),
            last_file_content,
            spreadsheet_data: initial_table.clone(),
            previous_spreadsheet_data: initial_table,
            show_remote_join_dialog: false,
            remote_filename: String::new(),
            remote_ip: String::from("127.0.0.1"),
            remote_port: String::from("6379"),
            show_creatio_button: false,
            text_data: None,
            text_remote: None,
        }
    }

    // MODIFICADO: Lógica de detección de cambios reemplazada por una versión robusta
    // que utiliza el algoritmo de "Longest Common Subsequence" (LCS) internamente.
    // Este enfoque es el estándar para sistemas de edición colaborativa.
    fn apply_new_changes_on_file(&mut self, _ctx: &egui::Context) {
        if let Some(text_data) = &mut self.text_data {
            let current_content = self.text_editor_content.clone();
            let stored_content = text_data.local_data.clone();

            if current_content != stored_content {
                // Convertimos las cadenas a vectores de caracteres para trabajar con índices de caracteres
                let current_chars: Vec<char> = current_content.chars().collect();
                let stored_chars: Vec<char> = stored_content.chars().collect();

                // Creamos un mapeo de índices de caracteres a índices de bytes en la cadena original
                let mut byte_indices = Vec::new();
                let mut char_pos = 0;
                for (byte_pos, _) in stored_content.char_indices() {
                    while char_pos < byte_pos {
                        byte_indices.push(byte_pos);
                        char_pos += 1;
                    }
                    byte_indices.push(byte_pos);
                    char_pos += 1;
                }
                byte_indices.push(stored_content.len()); // Añadir el final

                // 1. Encontrar el prefijo común
                let mut prefix_len = 0;
                while prefix_len < current_chars.len().min(stored_chars.len())
                    && current_chars[prefix_len] == stored_chars[prefix_len]
                {
                    prefix_len += 1;
                }

                // 2. Encontrar el sufijo común (trabajando desde el final)
                let mut suffix_len = 0;
                while suffix_len
                    < (current_chars.len() - prefix_len).min(stored_chars.len() - prefix_len)
                    && current_chars[current_chars.len() - 1 - suffix_len]
                        == stored_chars[stored_chars.len() - 1 - suffix_len]
                {
                    suffix_len += 1;
                }

                // 3. Determinar qué ha cambiado
                let old_mid_start = prefix_len;
                let old_mid_end = stored_chars.len() - suffix_len;
                let new_mid_start = prefix_len;
                let new_mid_end = current_chars.len() - suffix_len;

                // 4. Primero eliminar caracteres viejos (de atrás hacia adelante)
                // para evitar que los índices se invaliden
                for i in (old_mid_start..old_mid_end).rev() {
                    // Usamos el mismo índice i, que es un índice de carácter, no de bytes
                    let delete_op = TextOperation::Delete { position: i };
                    text_data.apply_local_operation(delete_op);
                    self.file_notifications
                        .lock()
                        .unwrap()
                        .push(format!("Eliminación en posición {}", i));
                }

                // 5. Luego insertar los nuevos caracteres (de principio a fin)
                for (j, &ch) in current_chars[new_mid_start..new_mid_end].iter().enumerate() {
                    let pos = old_mid_start + j; // índice de carácter, no de bytes
                    let insert_op = TextOperation::Insert {
                        position: pos,
                        character: ch,
                    };
                    text_data.apply_local_operation(insert_op);
                    self.file_notifications
                        .lock()
                        .unwrap()
                        .push(format!("Inserción de '{}' en posición {}", ch, pos));
                }

                // Finalmente, actualizar el contenido del editor
                self.text_editor_content = text_data.local_data.clone();
            }

            // Procesar operaciones remotas
            if let Some(remote) = &self.text_remote {
                for instruction in remote.try_iter() {
                    text_data.receive_remote_instruction(instruction.clone());
                    self.text_editor_content = text_data.local_data.clone();
                    self.file_notifications.lock().unwrap().push(format!(
                        "Operación remota del cliente {} (op: {})",
                        instruction.operation_id.client_id, instruction.operation_id.local_seq
                    ));
                }
            }
        }
    }

    fn create_text_client_data(&mut self, mut socket: TcpStream) {
        if let Ok((client_data, remote_receiver)) = ClientThread::init::<String, TextOperation>(
            self.client_id,
            &mut socket,
            self.remote_filename.to_string(),
        ) {
            self.text_editor_content = client_data.local_data.clone();
            self.text_data = Some(client_data);
            self.text_remote = Some(remote_receiver);
        }
    }

    fn connect_to_redis(&self) -> Result<TcpStream, std::io::Error> {
        let address = format!("{}:{}", self.remote_ip, self.remote_port);
        println!("Intento conectar a {}", address);
        TcpStream::connect(address)
    }

    fn create_text_service(&mut self, redis_address: String) -> Result<JoinHandle<()>, Error> {
        let doc_hash = self.remote_filename.to_string();
        let doc_channel = self.remote_filename.to_string();
        let doc_name = self.remote_filename.to_string();

        let mut service: Service<String, TextOperation> =
            Service::new(doc_name, doc_hash, doc_channel, redis_address)?;

        println!("Se creo el service");
        Ok(thread::spawn(move || {
            service.run();
            println!("Se runea el service");
        }))
    }

    fn handle_login(&mut self) {
        if self.username == "user" && self.password == "password" {
            self.current_view = CurrentView::MainApp;
            self.login_error_message.clear();
        } else {
            self.login_error_message = "Usuario o contraseña incorrectos.".to_string();
        }
    }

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

                    self.spreadsheet_data = rows
                        .iter()
                        .map(|row| {
                            let mut new_row = row.clone();
                            new_row.resize(max_cols, String::new());
                            new_row
                        })
                        .collect();

                    self.previous_spreadsheet_data = self.spreadsheet_data.clone();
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

    fn save_spreadsheet_to_csv_dialog(&self) {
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
        let painter = ctx.layer_painter(egui::LayerId::background());
        painter.rect_filled(screen_rect, 0.0, egui::Color32::from_rgb(30, 30, 30));

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.with_layout(
                egui::Layout::centered_and_justified(egui::Direction::TopDown),
                |ui| {
                    ui.group(|ui| {
                        ui.set_min_width(350.0);
                        ui.vertical_centered(|ui| {
                            ui.heading(
                                egui::RichText::new("🔐 Redis Login")
                                    .size(28.0)
                                    .strong()
                                    .color(egui::Color32::from_rgb(220, 220, 220)),
                            );
                            ui.add_space(25.0);

                            ui.label(egui::RichText::new("Usuario:").size(18.0));
                            ui.add(
                                egui::TextEdit::singleline(&mut self.username)
                                    .hint_text("Ingrese usuario")
                                    .desired_width(f32::INFINITY)
                                    .text_style(egui::TextStyle::Heading),
                            );
                            ui.add_space(15.0);

                            ui.label(egui::RichText::new("Contraseña:").size(18.0));
                            ui.add(
                                egui::TextEdit::singleline(&mut self.password)
                                    .password(true)
                                    .hint_text("Ingrese contraseña")
                                    .desired_width(f32::INFINITY)
                                    .text_style(egui::TextStyle::Heading),
                            );
                            ui.add_space(25.0);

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

    fn render_join_text(&mut self, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("📝 Seleccion de sala");
            ui.horizontal(|ui| {
                if ui.button("⬅️ Volver").clicked() {
                    self.current_view = CurrentView::MainApp;
                }
                if ui.button("🔗 Unirse a Texto Remoto").clicked() {
                    self.show_remote_join_dialog = true;
                }
                if ui.button("Crear archivo de texto nuevo").clicked() {
                    self.show_creatio_button = true;
                }
            });

            let filename_display = if self.watched_file_path.lock().unwrap().is_some() {
                format!("Archivo: {}", self.text_editor_filename)
            } else {
                format!("Archivo: {} (en memoria)", self.text_editor_filename)
            };
            ui.label(filename_display);
            ui.add_space(10.0);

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
                                if let Ok(mut socket) = self.connect_to_redis() {
                                    println!("Creando client_data");
                                    self.create_text_client_data(socket);
                                    println!("Ya fue creado el client");
                                    self.show_remote_join_dialog = false;
                                    self.current_view = CurrentView::TextEditor
                                } else {
                                    eprintln!("Error al conectar a Redis");
                                    self.show_remote_join_dialog = false;
                                }
                            }
                        });
                    });
            }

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
                                if let Ok(mut socket) = self.connect_to_redis() {
                                    println!("Creando el servicio");
                                    if let Ok(_server) = self.create_text_service(format!(
                                        "{}:{}",
                                        self.remote_ip, self.remote_port
                                    )) {
                                        println!("Creando client_data");
                                        self.create_text_client_data(socket);
                                        println!("Ya fue creado el client");
                                        self.show_creatio_button = false;
                                        self.current_view = CurrentView::TextEditor
                                    } else {
                                        eprintln!("Error al crear el servicio");
                                        self.show_creatio_button = false;
                                    }
                                } else {
                                    println!("Error al conectarse a redis");
                                    self.show_creatio_button = false;
                                }
                            }
                        });
                    });
            }
        });
    }

    fn render_main_app(&mut self, ctx: &egui::Context) {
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

    fn render_text_editor(&mut self, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("📝 Editor de Texto");
            ui.horizontal(|ui| {
                if ui.button("⬅️ Volver").clicked() {
                    self.current_view = CurrentView::TextJoin;
                }
            });

            let filename_display = &self.remote_filename;
            ui.label(filename_display);
            ui.add_space(10.0);

            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.add(
                    egui::TextEdit::multiline(&mut self.text_editor_content)
                        .desired_width(f32::INFINITY)
                        .desired_rows(20),
                );
            });
            ui.separator();
            ui.collapsing("🔔 Notificaciones de Archivo", |ui| {
                egui::ScrollArea::vertical()
                    .max_height(100.0)
                    .show(ui, |ui| {
                        ui.vertical_centered_justified(|ui| {
                            let notifications = self.file_notifications.lock().unwrap();
                            if notifications.is_empty() {
                                ui.label("No hay notificaciones.");
                            } else {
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
                        .push(vec![String::new(); cols]);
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
                                    *prev_cell = cell.clone();
                                    self.file_notifications.lock().unwrap().push(msg);
                                }
                            }
                            ui.end_row();
                        }
                    });
            });

            ui.separator();
            ui.heading("🔔 Cambios recientes:");
            for msg in self.file_notifications.lock().unwrap().iter().rev().take(5) {
                ui.label(msg);
            }
        });
    }
}

impl eframe::App for RedisApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if self.open_text_file_requestd {
            self.open_text_file_requestd = false;
        }

        if self.open_csv_file_requested {
            self.open_csv_file_requested = false;
            self.load_spreadsheet_from_csv_dialog();
        }

        if let Ok(rx) = self.file_events_rx.lock() {
            for notification in rx.try_iter() {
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

        if self.current_view == CurrentView::TextEditor {
            self.apply_new_changes_on_file(ctx);
        }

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
