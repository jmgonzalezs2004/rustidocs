//! Visor del Data Store con interfaz gráfica.
//!
//! Este binario proporciona una interfaz gráfica para visualizar
//! el contenido del Data Store del cluster Redis, incluyendo:
//! - Claves y valores almacenados
//! - Información de tipos de datos
//! - Estadísticas del almacenamiento
//! - Navegación por el contenido
//!
//! # Uso
//!
//! ```bash
//! cargo run --bin ds_viewer
//! ```
//!
//! # Características
//!
//! - Interfaz gráfica moderna con tema oscuro
//! - Visualización en tiempo real del Data Store
//! - Navegación por claves y valores
//! - Información detallada de tipos de datos
//! - Estadísticas de almacenamiento

use eframe::egui::{self, Visuals};
use rustidocs::storage::data_store::DataStore;
use rustidocs::storage::deserializer::deserialize_db;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Constantes para el visor
const DEFAULT_WINDOW_TITLE: &str = "Data Store Viewer";
const DEFAULT_NO_DATA_MESSAGE: &str = "No hay datos en el Data Store";

/// Tipo de dato en el Data Store
#[derive(Debug, Clone)]
enum DataType {
    String,
    List,
    Set,
}

/// Valor con su tipo asociado
#[derive(Debug, Clone)]
struct TypedValue {
    data_type: DataType,
    content: String,
}

/// Aplicación principal del visor del Data Store.
///
/// Maneja la interfaz gráfica para visualizar el contenido
/// del Data Store, incluyendo claves, valores y estadísticas.
#[derive(Debug)]
struct DataStoreViewerApp {
    /// Referencia al Data Store para visualizar
    data_store: Arc<Mutex<DataStore>>,
    /// Clave seleccionada actualmente para mostrar detalles
    selected_key: Option<String>,
    /// Filtro de búsqueda para las claves
    search_filter: String,
    /// Estadísticas del Data Store
    stats: DataStoreStats,
}

/// Estadísticas del Data Store para mostrar en la interfaz.
///
/// Contiene información agregada sobre el contenido
/// del Data Store para facilitar la navegación.
#[derive(Debug, Clone)]
struct DataStoreStats {
    /// Número total de claves
    total_keys: usize,
    /// Número de claves por tipo de dato
    keys_by_type: HashMap<String, usize>,
    /// Tamaño total del almacenamiento (aproximado)
    total_size: usize,
}

impl Default for DataStoreStats {
    /// Crea estadísticas vacías por defecto.
    ///
    /// # Returns
    ///
    /// Una nueva instancia de `DataStoreStats` con valores en cero
    fn default() -> Self {
        Self {
            total_keys: 0,
            keys_by_type: HashMap::new(),
            total_size: 0,
        }
    }
}

impl DataStoreViewerApp {
    /// Crea una nueva instancia del visor del Data Store.
    ///
    /// Inicializa la aplicación con una referencia al Data Store
    /// y calcula las estadísticas iniciales.
    ///
    /// # Arguments
    ///
    /// * `data_store` - Referencia al Data Store a visualizar
    ///
    /// # Returns
    ///
    /// Una nueva instancia de `DataStoreViewerApp`
    fn new(data_store: Arc<Mutex<DataStore>>) -> Self {
        let mut app = Self {
            data_store,
            selected_key: None,
            search_filter: String::new(),
            stats: DataStoreStats::default(),
        };

        app.update_stats();
        app
    }

    /// Actualiza las estadísticas del Data Store.
    ///
    /// Calcula el número total de claves, distribución por tipos
    /// y tamaño aproximado del almacenamiento.
    fn update_stats(&mut self) {
        if let Ok(store) = self.data_store.lock() {
            let mut stats = DataStoreStats::default();

            // Contar claves de strings
            for (key, value) in &store.string_db {
                stats.total_keys += 1;
                *stats.keys_by_type.entry("String".to_string()).or_insert(0) += 1;
                stats.total_size += key.len() + value.len();
            }

            // Contar claves de listas
            for (key, list) in &store.list_db {
                stats.total_keys += 1;
                *stats.keys_by_type.entry("List".to_string()).or_insert(0) += 1;
                stats.total_size += key.len() + list.iter().map(|s| s.len()).sum::<usize>();
            }

            // Contar claves de sets
            for (key, set) in &store.set_db {
                stats.total_keys += 1;
                *stats.keys_by_type.entry("Set".to_string()).or_insert(0) += 1;
                stats.total_size += key.len() + set.iter().map(|s| s.len()).sum::<usize>();
            }

            self.stats = stats;
        }
    }

    /// Obtiene todas las claves del Data Store con sus tipos.
    ///
    /// # Returns
    ///
    /// Vector de tuplas (clave, tipo de dato)
    fn get_all_keys_with_types(&self) -> Vec<(String, DataType)> {
        if let Ok(store) = self.data_store.lock() {
            let mut keys = Vec::new();

            // Agregar claves de strings
            for key in store.string_db.keys() {
                keys.push((key.clone(), DataType::String));
            }

            // Agregar claves de listas
            for key in store.list_db.keys() {
                keys.push((key.clone(), DataType::List));
            }

            // Agregar claves de sets
            for key in store.set_db.keys() {
                keys.push((key.clone(), DataType::Set));
            }

            keys
        } else {
            Vec::new()
        }
    }

    /// Obtiene el valor de una clave específica.
    ///
    /// # Arguments
    ///
    /// * `key` - Clave a buscar
    ///
    /// # Returns
    ///
    /// Valor tipado si existe, None en caso contrario
    fn get_value(&self, key: &str) -> Option<TypedValue> {
        if let Ok(store) = self.data_store.lock() {
            // Buscar en strings
            if let Some(value) = store.string_db.get(key) {
                return Some(TypedValue {
                    data_type: DataType::String,
                    content: value.clone(),
                });
            }

            // Buscar en listas
            if let Some(list) = store.list_db.get(key) {
                return Some(TypedValue {
                    data_type: DataType::List,
                    content: format!("[{}]", list.join(", ")),
                });
            }

            // Buscar en sets
            if let Some(set) = store.set_db.get(key) {
                let set_vec: Vec<String> = set.iter().cloned().collect();
                return Some(TypedValue {
                    data_type: DataType::Set,
                    content: format!("{{{}}}", set_vec.join(", ")),
                });
            }
        }

        None
    }

    /// Obtiene las claves filtradas según el filtro de búsqueda.
    ///
    /// # Returns
    ///
    /// Vector de claves que coinciden con el filtro
    fn get_filtered_keys(&self) -> Vec<String> {
        let all_keys = self.get_all_keys_with_types();

        if self.search_filter.is_empty() {
            all_keys.into_iter().map(|(key, _)| key).collect()
        } else {
            all_keys
                .into_iter()
                .filter(|(key, _)| {
                    key.to_lowercase()
                        .contains(&self.search_filter.to_lowercase())
                })
                .map(|(key, _)| key)
                .collect()
        }
    }

    /// Renderiza el panel de estadísticas.
    ///
    /// Muestra información agregada sobre el Data Store
    /// incluyendo total de claves, distribución por tipos y tamaño.
    ///
    /// # Arguments
    ///
    /// * `ui` - Contexto de UI de egui
    fn render_stats_panel(&self, ui: &mut egui::Ui) {
        ui.group(|ui| {
            ui.heading("Estadísticas del Data Store");

            ui.label(format!("Total de claves: {}", self.stats.total_keys));
            ui.label(format!("Tamaño total: {} bytes", self.stats.total_size));

            if !self.stats.keys_by_type.is_empty() {
                ui.separator();
                ui.label("Distribución por tipos:");

                for (type_name, count) in &self.stats.keys_by_type {
                    ui.label(format!("  {}: {}", type_name, count));
                }
            }
        });
    }

    /// Renderiza el panel de navegación de claves.
    ///
    /// Muestra la lista de claves con filtro de búsqueda
    /// y permite seleccionar una clave para ver sus detalles.
    ///
    /// # Arguments
    ///
    /// * `ui` - Contexto de UI de egui
    fn render_keys_panel(&mut self, ui: &mut egui::Ui) {
        ui.group(|ui| {
            ui.heading("Claves");

            // Campo de búsqueda
            ui.horizontal(|ui| {
                ui.label("Buscar:");
                ui.text_edit_singleline(&mut self.search_filter);
            });

            // Lista de claves filtradas
            let filtered_keys = self.get_filtered_keys();

            if filtered_keys.is_empty() {
                ui.label(DEFAULT_NO_DATA_MESSAGE);
            } else {
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for key in filtered_keys {
                        let is_selected = self.selected_key.as_ref() == Some(&key);

                        if ui.selectable_label(is_selected, &key).clicked() {
                            self.selected_key = Some(key);
                        }
                    }
                });
            }
        });
    }

    /// Renderiza el panel de detalles del valor seleccionado.
    ///
    /// Muestra información detallada sobre la clave y valor
    /// seleccionados, incluyendo tipo, tamaño y contenido.
    ///
    /// # Arguments
    ///
    /// * `ui` - Contexto de UI de egui
    fn render_details_panel(&self, ui: &mut egui::Ui) {
        ui.group(|ui| {
            ui.heading("Detalles");

            if let Some(ref selected_key) = self.selected_key {
                if let Some(value) = self.get_value(selected_key) {
                    ui.label(format!("Clave: {}", selected_key));
                    ui.label(format!("Tipo: {:?}", value.data_type));
                    ui.label(format!("Tamaño: {} bytes", value.content.len()));

                    ui.separator();
                    ui.label("Contenido:");
                    ui.code(&value.content);
                } else {
                    ui.label("Clave no encontrada");
                }
            } else {
                ui.label("Selecciona una clave para ver sus detalles");
            }
        });
    }
}

impl eframe::App for DataStoreViewerApp {
    /// Actualiza la interfaz de usuario en cada frame.
    ///
    /// Configura el tema oscuro, actualiza las estadísticas
    /// y renderiza todos los paneles de la interfaz.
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

        // Actualizar estadísticas periódicamente
        self.update_stats();

        // Panel principal con layout horizontal
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(DEFAULT_WINDOW_TITLE);

            ui.horizontal(|ui| {
                // Panel izquierdo: estadísticas y claves
                ui.vertical(|ui| {
                    self.render_stats_panel(ui);
                    self.render_keys_panel(ui);
                });

                // Panel derecho: detalles
                self.render_details_panel(ui);
            });
        });
    }
}

/// Función principal del binario.
///
/// Inicializa la aplicación gráfica del visor del Data Store
/// con egui y maneja el ciclo de vida de la interfaz.
///
/// # Returns
///
/// * `Ok(())` - Aplicación ejecutada exitosamente
/// * `Err(eframe::Error)` - Error durante la ejecución de la interfaz
/*fn main() -> Result<(), eframe::Error> {
    // Crear un Data Store de ejemplo para demostración
    let data_store = Arc::new(Mutex::new(DataStore::new()));

    // Agregar algunos datos de ejemplo
    if let Ok(mut store) = data_store.lock() {
        store.set("ejemplo_string".to_string(), "Hola mundo".to_string());
        store.list_db.insert(
            "ejemplo_lista".to_string(),
            vec!["item1".to_string(), "item2".to_string()],
        );
        store.set_db.insert(
            "ejemplo_set".to_string(),
            vec!["valor1".to_string(), "valor2".to_string()]
                .into_iter()
                .collect(),
        );
    }

    let options = eframe::NativeOptions::default();
    eframe::run_native(
        DEFAULT_WINDOW_TITLE,
        options,
        Box::new(|_cc| Box::new(DataStoreViewerApp::new(data_store))),
    )
}*/

fn main() {
    let ds = deserialize_db("./utils/nodes/node_1/dump.rdb".to_string()).unwrap();
    println!("Datos");
    println!("{:?}", ds.string_db);
    println!("{:?}", ds.list_db);
    println!("{:?}", ds.set_db);
}
