use eframe::egui;
use egui::Visuals;
use std::io::{Read, Write};
use std::net::TcpStream;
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
}

impl RedisApp {
    fn new() -> Self {
        let stream = TcpStream::connect("127.0.0.1:12345").ok(); // Intenta conexión al iniciar
        Self {
            message: String::new(),
            response: String::new(),
            stream,
        }
    }

    fn send_message(&mut self) {
        if let Some(ref mut stream) = self.stream {
            let resp = format_resp_message(&self.message);
            
            if stream.write_all(resp.as_bytes()).is_ok() {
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

            // Footer
            ui.add_space(30.0);
            ui.separator();
            ui.label("Canales subscritos");
        });
    }
}
