use eframe::egui;
use egui::Visuals;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread;
use std::sync::Arc;
use std::sync::Mutex;
//use rustidocs::parser::command_parser::{format_set, parse_list, parse_string, parse_int, parse_null};

fn main() -> Result<(), eframe::Error> {
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster",
        options,
        Box::new(|_cc| Box::new(RedisApp::new())),
    )
}

struct RedisApp {
    message: String,
    response: String,
    stream: Option<TcpStream>,
    incoming_messages: Arc<Mutex<String>>, // Mensajes push (como Pub/Sub)
}

impl RedisApp {
    fn new() -> Self {
    let incoming_messages = Arc::new(Mutex::new(String::new()));

    let stream = TcpStream::connect("127.0.0.1:12345").ok();

    if let Some(mut stream_clone) = stream.as_ref().map(|s| s.try_clone().unwrap()) {
        let messages_arc = Arc::clone(&incoming_messages);
        thread::spawn(move || {
            let mut buffer = [0u8; 1024];
            loop {
                match stream_clone.read(&mut buffer) {
                    Ok(0) => break, // Conexión cerrada
                    Ok(n) => {
                        let msg = String::from_utf8_lossy(&buffer[..n]).to_string();
                        let mut locked = messages_arc.lock().unwrap();
                        locked.push_str(&format!("{}\n", msg));
                    }
                    Err(_) => break,
                }
            }
        });
    }

    Self {
        message: String::new(),
        response: String::new(),
        stream,
        incoming_messages,
    }
}

    fn send_message(&mut self) {
        if let Some(ref mut stream) = self.stream {
            let command = self.message.to_uppercase();
            let resp = format_resp_message(&self.message);

            if let Ok(mut locked) = self.incoming_messages.lock() {
                locked.clear();
            }

            if stream.write_all(resp.as_bytes()).is_ok() {
                // Pongo esto para evitar que se bloquee hasta recibir mensaje!
                if command.starts_with("SUBSCRIBE") || command.starts_with("UNSUBSCRIBE") {
                    return;
                }

                let mut buffer = [0; 1024];
                match stream.read(&mut buffer) {
                    Ok(bytes_read) => {
                        self.response = String::from_utf8_lossy(&buffer[..bytes_read]).to_string();
                    }
                    Err(err) => {
                        self.response = format!("Error al leer del servidor: {}", err);
                    }
                }
            } else {
                self.response = "Error al enviar mensaje".into();
            }
        } else {
            self.response = "No se pudo conectar al servidor".into();
        }
    }
}

fn format_resp_message(command: &str) -> String {
    let parts: Vec<&str> = command.split_whitespace().collect();
    let mut resp = format!("*{}\r\n", parts.len());
    for part in parts {
        resp.push_str(&format!("${}\r\n", part.len()));
        resp.push_str(part);
        resp.push_str("\r\n");
    }
    resp
}

impl eframe::App for RedisApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // Modo oscuro
        let mut style = (*ctx.style()).clone();
        style.visuals = Visuals::dark();
        ctx.set_style(style);

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.add_space(10.0);
            ui.heading("Redis Cluster");
            ui.add_space(20.0);

            // Entrada de comandos
            ui.group(|ui| {
                ui.horizontal(|ui| {
                    ui.label("Comando:");
                    ui.text_edit_singleline(&mut self.message);
                });

                ui.add_space(10.0);
                if ui.button("Enviar").clicked() {
                    self.send_message();
                }
            });

            // Respuesta
            if !self.response.trim().is_empty() {
                ui.add_space(20.0);
                ui.separator();
                ui.label("Respuesta del servidor:");
                ui.add_space(5.0);
                ui.code(&self.response);
            }

            let messages = self.incoming_messages.lock().unwrap();
            if !messages.trim().is_empty() {
                ui.add_space(10.0);
                ui.code(messages.as_str());
            }
        });
    }
}
