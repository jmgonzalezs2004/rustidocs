use eframe::egui::{self, Visuals};
use std::fs;
use std::path::PathBuf;

struct TextEditorApp {
    content: String,
    file_path: Option<PathBuf>,
    status: String,
}

impl Default for TextEditorApp {
    fn default() -> Self {
        Self {
            content: String::new(),
            file_path: None,
            status: "No file loaded.".to_string(),
        }
    }
}

impl eframe::App for TextEditorApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let mut style = (*ctx.style()).clone();
        style.visuals = Visuals::dark();
        ctx.set_style(style);
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Editor de Archivos");

            ui.horizontal(|ui| {
                ui.menu_button("Nuevo archivo", |ui| {
                    if ui.button("Archivo .txt").clicked() {
                        self.content.clear();
                        self.file_path = Some(PathBuf::from("nuevo_archivo.txt"));
                        self.status = "Nuevo archivo .txt sin guardar.".to_string();
                        ui.close_menu(); // Opcional: cierra el menú automáticamente
                    }

                    if ui.button("Archivo .md").clicked() {
                        self.content.clear();
                        self.file_path = Some(PathBuf::from("nuevo_archivo.md"));
                        self.status = "Nuevo archivo .md sin guardar.".to_string();
                        ui.close_menu(); // Opcional
                    }
                });

                if ui.button("Abrir archivo").clicked() {
                    if let Some(path) = rfd::FileDialog::new()
                        .add_filter("Text or Markdown", &["txt", "md"])
                        .pick_file()
                    {
                        match fs::read_to_string(&path) {
                            Ok(text) => {
                                self.content = text;
                                self.file_path = Some(path.clone());
                                self.status = format!("Archivo cargado: {}", path.display());
                            }
                            Err(err) => {
                                self.status = format!("Error al leer: {}", err);
                            }
                        }
                    }
                }

                if ui.button("Guardar").clicked() {
                    if let Some(path) = &self.file_path {
                        if let Err(err) = fs::write(path, &self.content) {
                            self.status = format!("Error al guardar: {}", err);
                        } else {
                            self.status = format!("Guardado: {}", path.display());
                        }
                    } else {
                        self.status = "No hay archivo abierto o creado. Use 'Nuevo archivo' o 'Abrir archivo'.".to_string();
                    }
                }
                
            });

            ui.label(&self.status);

            ui.separator();

            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.text_edit_multiline(&mut self.content);
            });
        });
    }
}

fn main() -> Result<(), eframe::Error> {
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Editor de texto",
        options,
        Box::new(|_cc| Box::new(TextEditorApp::default())),
    )
}
