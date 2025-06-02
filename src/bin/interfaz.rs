
// TODO: Manjear el caso en que le respondan con -MOVED 12543 127.0.0.1:7003

use eframe::egui::{self, Visuals};
use rustidocs::parser::response_parser::{format_resp_message, parse_client_res};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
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
    main_stream: Option<TcpStream>, // comandos normales
    sub_stream: Option<TcpStream>,  // canal pub/sub
    incoming_messages: Arc<Mutex<String>>,
    sub_active: Arc<Mutex<bool>>,
}

impl RedisApp {
    fn new(args: Vec<String>) -> Self {
        let incoming_messages = Arc::new(Mutex::new(String::new()));
        let sub_active = Arc::new(Mutex::new(false));
        
        let address = format!("127.0.0.1:{}", args[1]);
        let main_stream = TcpStream::connect(address.clone()).ok();
        let sub_stream = TcpStream::connect(address).ok();

        if let Some(mut sub_stream_clone) = sub_stream.as_ref().map(|s| s.try_clone().unwrap()) {
            let messages_arc = Arc::clone(&incoming_messages);
            let sub_flag = Arc::clone(&sub_active);

            thread::spawn(move || {
                let mut buffer = [0u8; 1024];
                loop {
                    let is_active = {
                        let guard = sub_flag.lock().unwrap();
                        *guard
                    };

                    if is_active {
                        match sub_stream_clone.read(&mut buffer) {
                            Ok(0) => break, // conexión cerrada
                            Ok(n) => {
                                let msg = String::from_utf8_lossy(&buffer[..n]).to_string();
                                let mut locked = messages_arc.lock().unwrap();
                                locked.push_str(&format!("{}\n", msg));
                            }
                            Err(_) => break,
                        }
                    } else {
                        thread::sleep(std::time::Duration::from_millis(100));
                    }
                }
            });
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
        let command_upper = trimmed.to_uppercase();
        let resp = format_resp_message(&trimmed);

        let is_sub_command = command_upper.starts_with("SUBSCRIBE")
            || command_upper.starts_with("UNSUBSCRIBE")
            || command_upper.starts_with("PSUBSCRIBE")
            || command_upper.starts_with("PUNSUBSCRIBE");

        if is_sub_command {
            if let Some(ref mut sub_stream) = self.sub_stream {
                // Escribir al stream de pub/sub
                if sub_stream.write_all(resp.as_bytes()).is_ok() {
                    let activate = command_upper.contains("SUBSCRIBE");
                    if let Ok(mut active) = self.sub_active.lock() {
                        *active = activate;
                    }
                    self.response = format!(
                        "Comando {} enviado. {}",
                        command_upper,
                        if activate {
                            "Escuchando mensajes..."
                        } else {
                            "Se detuvo la suscripción."
                        }
                    );
                } else {
                    self.response = "Error al enviar comando de suscripción.".to_string();
                }
            } else {
                self.response = "No se pudo conectar al canal pub/sub".to_string();
            }
        } else {
            if let Some(ref mut stream) = self.main_stream {
                if stream.write_all(resp.as_bytes()).is_ok() {
                    let mut buffer = [0; 1024];
                    match stream.read(&mut buffer) {
                        Ok(bytes_read) => {
                            let raw = String::from_utf8_lossy(&buffer[..bytes_read]).to_string();
                            self.response = parse_client_res(raw);
                        }
                        Err(e) => {
                            self.response = format!("Error al leer del servidor: {}", e);
                        }
                    }
                } else {
                    self.response = "Error al enviar comando normal".to_string();
                }
            } else {
                self.response =
                    "No se pudo conectar al servidor para comandos normales.".to_string();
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

            // Entrada de comandos
            ui.group(|ui| {
                ui.horizontal(|ui| {
                    ui.label("Comando:");
                    ui.text_edit_singleline(&mut self.message);
                });

                if ui.button("Enviar").clicked() {
                    self.send_message();
                }
            });

            // Salida normal
            if !self.response.trim().is_empty() {
                ui.add_space(10.0);
                ui.separator();
                ui.label("Respuesta del servidor:");
                ui.add_space(5.0);
                ui.code(&self.response);
            }

            // Mensajes Pub/Sub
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

/*fn main() -> Result<(), eframe::Error> {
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
                        //println!("{}", self.response); TODO: Se tiene que parsear esto!
                        self.response = parse_client_res(self.response.clone());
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
} */
