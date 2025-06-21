//! Editor de texto simple con interfaz gráfica.
//!
//! Este binario proporciona un editor de texto básico con las siguientes características:
//! - Crear nuevos archivos (.txt y .md)
//! - Abrir archivos existentes
//! - Guardar archivos
//! - Interfaz gráfica moderna con tema oscuro
//!
//! # Uso
//!
//! ```bash
//! cargo run --bin prueba
//! ```
//!
//! # Características
//!
//! - Interfaz gráfica basada en egui
//! - Soporte para archivos .txt y .md
//! - Editor de texto multilínea
//! - Manejo de errores de archivo
//! - Tema oscuro por defecto

use eframe::egui::{self, Visuals};
use std::fs;
use std::path::PathBuf;

/// Constantes para el editor
const DEFAULT_TXT_FILENAME: &str = "nuevo_archivo.txt";
const DEFAULT_MD_FILENAME: &str = "nuevo_archivo.md";
const DEFAULT_STATUS: &str = "No file loaded.";

/// Aplicación principal del editor de texto.
///
/// Maneja la interfaz gráfica y las operaciones de archivo:
/// creación, apertura, guardado y edición de contenido.
#[derive(Debug)]
struct TextEditorApp {
    /// Contenido actual del editor
    content: String,
    /// Ruta del archivo actual (si existe)
    file_path: Option<PathBuf>,
    /// Mensaje de estado para el usuario
    status: String,
}

impl Default for TextEditorApp {
    /// Crea una nueva instancia del editor con valores por defecto.
    ///
    /// # Returns
    ///
    /// Una nueva instancia de `TextEditorApp` con contenido vacío
    /// y sin archivo cargado.
    fn default() -> Self {
        Self {
            content: String::new(),
            file_path: None,
            status: DEFAULT_STATUS.to_string(),
        }
    }
}

impl TextEditorApp {
    /// Crea un nuevo archivo con el tipo especificado.
    ///
    /// Limpia el contenido actual y establece un nombre de archivo
    /// por defecto según el tipo seleccionado.
    ///
    /// # Arguments
    ///
    /// * `file_type` - Tipo de archivo ("txt" o "md")
    fn create_new_file(&mut self, file_type: &str) {
        self.content.clear();

        let filename = match file_type {
            "txt" => DEFAULT_TXT_FILENAME,
            "md" => DEFAULT_MD_FILENAME,
            _ => DEFAULT_TXT_FILENAME,
        };

        self.file_path = Some(PathBuf::from(filename));
        self.status = format!("Nuevo archivo .{} sin guardar.", file_type);
    }

    /// Abre un archivo seleccionado por el usuario.
    ///
    /// Lee el contenido del archivo y lo carga en el editor.
    /// Maneja errores de lectura y actualiza el estado.
    fn open_file(&mut self) {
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

    /// Guarda el contenido actual en el archivo.
    ///
    /// Escribe el contenido del editor en el archivo actual.
    /// Maneja errores de escritura y actualiza el estado.
    fn save_file(&mut self) {
        if let Some(path) = &self.file_path {
            match fs::write(path, &self.content) {
                Ok(_) => {
                    self.status = format!("Guardado: {}", path.display());
                }
                Err(err) => {
                    self.status = format!("Error al guardar: {}", err);
                }
            }
        } else {
            self.status = "No hay archivo abierto o creado. Use 'Nuevo archivo' o 'Abrir archivo'."
                .to_string();
        }
    }

    /// Renderiza la barra de herramientas con botones de acción.
    ///
    /// Muestra los botones para crear, abrir y guardar archivos,
    /// así como el menú desplegable para nuevos archivos.
    ///
    /// # Arguments
    ///
    /// * `ui` - Contexto de UI de egui
    fn render_toolbar(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            // Menú desplegable para nuevos archivos
            ui.menu_button("Nuevo archivo", |ui| {
                if ui.button("Archivo .txt").clicked() {
                    self.create_new_file("txt");
                    ui.close_menu();
                }

                if ui.button("Archivo .md").clicked() {
                    self.create_new_file("md");
                    ui.close_menu();
                }
            });

            // Botón para abrir archivo
            if ui.button("Abrir archivo").clicked() {
                self.open_file();
            }

            // Botón para guardar archivo
            if ui.button("Guardar").clicked() {
                self.save_file();
            }
        });
    }

    /// Renderiza el área principal del editor.
    ///
    /// Muestra el estado actual, separadores y el editor
    /// de texto multilínea con scroll.
    ///
    /// # Arguments
    ///
    /// * `ui` - Contexto de UI de egui
    fn render_editor_area(&mut self, ui: &mut egui::Ui) {
        // Mostrar estado actual
        ui.label(&self.status);
        ui.separator();

        // Editor de texto con scroll
        egui::ScrollArea::vertical().show(ui, |ui| {
            ui.text_edit_multiline(&mut self.content);
        });
    }
}

impl eframe::App for TextEditorApp {
    /// Actualiza la interfaz de usuario en cada frame.
    ///
    /// Configura el tema oscuro y renderiza todos los elementos
    /// de la interfaz del editor.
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

        // Panel principal
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Editor de Archivos");

            // Barra de herramientas
            self.render_toolbar(ui);

            // Área del editor
            self.render_editor_area(ui);
        });
    }
}

/// Función principal del binario.
///
/// Inicializa la aplicación gráfica del editor de texto
/// con egui y maneja el ciclo de vida de la interfaz.
///
/// # Returns
///
/// * `Ok(())` - Aplicación ejecutada exitosamente
/// * `Err(eframe::Error)` - Error durante la ejecución de la interfaz
fn main() -> Result<(), eframe::Error> {
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Editor de texto",
        options,
        Box::new(|_cc| Box::new(TextEditorApp::default())),
    )
}
