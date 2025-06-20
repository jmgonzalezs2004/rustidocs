// TODO: Manjear el caso en que le respondan con -MOVED 12543 127.0.0.1:7003

use eframe::egui::{self, Visuals};
use rustidocs::parser::response_parser::{format_resp_message, parse_client_res};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{env, thread};

fn main() -> Result<(), eframe::Error> {
    let args: Vec<String> = env::args().collect();
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster",
        options,
        Box::new(|_cc| Box::new(RedisApp::new(args))),
    )
}

struct RedisApp {
    message: String,
    response: String,
    main_stream: Option<TcpStream>, // canal para comandos normales
    sub_stream: Option<TcpStream>,  // canal para suscribirse y escuchar
    incoming_messages: Arc<Mutex<String>>,
    sub_active: Arc<Mutex<bool>>,
}

impl RedisApp {
    fn new(args: Vec<String>) -> Self {
        let incoming_messages = Arc::new(Mutex::new(String::new()));
        let sub_active = Arc::new(Mutex::new(false));

        let address = format!("127.0.0.1:{}", args[1]);
        let main_stream = TcpStream::connect(&address).ok();
        let sub_stream = TcpStream::connect(&address).ok();

        // Hilo de escucha Pub/Sub
        if let Some(ref stream) = sub_stream {
            if let Ok(mut clone) = stream.try_clone() {
                let msg_buffer = Arc::clone(&incoming_messages);
                let flag = Arc::clone(&sub_active);

                thread::spawn(move || {
                    let mut buffer = [0u8; 1024];

                    loop {
                        if *flag.lock().unwrap() {
                            match clone.read(&mut buffer) {
                                Ok(0) => break,
                                Ok(n) => {
                                    let msg = String::from_utf8_lossy(&buffer[..n]).to_string();
                                    msg_buffer.lock().unwrap().push_str(&format!("{}\n", msg));
                                }
                                Err(_) => break,
                            }
                        } else {
                            thread::sleep(Duration::from_millis(100));
                        }
                    }
                });
            }
        }

        Self {
            message: String::new(),
            response: String::new(),
            main_stream,
            sub_stream,
            incoming_messages,
            sub_active,
        }
    }

    fn send_message(&mut self) {
        let trimmed = self.message.trim().to_string();
        let upper = trimmed.to_uppercase();

        // Manejar el error de formateo del mensaje RESP
        let resp = match format_resp_message(&trimmed) {
            Ok(formatted) => formatted,
            Err(e) => {
                self.response = format!("Error al formatear comando: {}", e);
                return;
            }
        };

        let is_sub = upper.starts_with("SUBSCRIBE")
            || upper.starts_with("UNSUBSCRIBE")
            || upper.starts_with("PSUBSCRIBE")
            || upper.starts_with("PUNSUBSCRIBE");

        if is_sub {
            // canal de escucha: escribe el comando de suscripción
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
        } else {
            // canal de escritura: comandos normales
            if let Some(ref mut stream) = self.main_stream {
                if stream.write_all(resp.as_bytes()).is_ok() {
                    let mut buffer = [0; 1024];
                    match stream.read(&mut buffer) {
                        Ok(n) => {
                            let raw = String::from_utf8_lossy(&buffer[..n]).to_string();
                            // Manejar el error de parsing de la respuesta del cliente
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
}

impl eframe::App for RedisApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let mut style = (*ctx.style()).clone();
        style.visuals = Visuals::dark();
        ctx.set_style(style);

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Redis Cluster");

            ui.group(|ui| {
                ui.horizontal(|ui| {
                    ui.label("Comando:");
                    ui.text_edit_singleline(&mut self.message);
                });

                if ui.button("Enviar").clicked() {
                    self.send_message();
                }
            });

            if !self.response.trim().is_empty() {
                ui.add_space(10.0);
                ui.separator();
                ui.label("Respuesta del servidor:");
                ui.add_space(5.0);
                ui.code(&self.response);
            }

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
