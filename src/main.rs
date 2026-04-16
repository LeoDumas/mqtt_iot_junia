use eframe::egui;
use egui_plot::{Bar, BarChart, Line, Plot, PlotPoints};
use rumqttc::{Client, Event, Incoming, MqttOptions, QoS};
use rumqttd::{Broker, Config};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

#[derive(Deserialize, Clone)]
struct Settings {
    use_embedded_broker: bool,
    broker_host: String,
    broker_port: u16,
    topic: String,
    qos: u8,
    max_cache_items: usize,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
struct Payload {
    #[serde(rename = "MAC_ADDRESS")]
    mac_address: String,
    #[serde(rename = "TIMESTAMP")]
    timestamp: String,
    #[serde(rename = "METRICS")]
    metrics: Metrics,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
struct Metrics {
    #[serde(rename = "LIGHT")]
    light: Option<f32>,
    #[serde(rename = "SOUND")]
    sound: Option<f32>,
    #[serde(rename = "TEMPERATURE")]
    temperature: Option<f32>,
    #[serde(rename = "HUMIDITY")]
    humidity: Option<f32>,
}

fn erreur_signalisee(mac: &str) -> bool {
    mac.split(':')
        .last()
        .and_then(|b| u8::from_str_radix(b, 16).ok())
        .map(|b| b & 1 == 1)
        .unwrap_or(false)
}

fn start_backend(settings: Settings, cache: Arc<Mutex<VecDeque<Payload>>>) {
    if settings.use_embedded_broker {
        println!(
            "Démarrage du broker rumqttd sur {}:{}...",
            settings.broker_host, settings.broker_port
        );

        let broker_config_str = format!(
            r#"
            id = 0

            [router]
            id = 0
            dir = "rumqttd_data"
            max_connections = 10000
            max_outgoing_packet_count = 200
            max_segment_size = 104857600
            max_segment_count = 10

            [v4.local]
            name = "v4-local"
            listen = "{}:{}"
            next_connection_delay_ms = 1

            [v4.local.connections]
            connection_timeout_ms = 60000
            max_client_id_len = 256
            throttle_delay_ms = 0
            max_payload_size = 512000
            max_inflight_count = 500
            max_inflight_size = 1024
            dynamic_filters = true
            "#,
            settings.broker_host, settings.broker_port
        );

        // Lance le broker local dans un thread dédié pour que l'UI reste réactive.
        thread::spawn(move || {
            let config: Config =
                toml::from_str(&broker_config_str).expect("Échec du parsing de la config rumqttd");
            let mut broker = Broker::new(config);
            broker.start().unwrap();
        });

        thread::sleep(Duration::from_millis(500));
    }

    let db =
        Connection::open("weather_data.db").expect("Échec de l'ouverture de la base de données");
    db.execute(
        "CREATE TABLE IF NOT EXISTS metrics (
            id INTEGER PRIMARY KEY,
            mac_address TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            light REAL,
            sound REAL,
            temperature REAL,
            humidity REAL
        )",
        [],
    )
    .expect("Échec de la création de la table");

    let mut mqttoptions =
        MqttOptions::new("rust_iot_gui", &settings.broker_host, settings.broker_port);
    mqttoptions.set_keep_alive(Duration::from_secs(5));

    let (client, mut connection) = Client::new(mqttoptions, 10);

    let qos = if settings.qos == 1 {
        QoS::AtLeastOnce
    } else {
        QoS::AtMostOnce
    };
    client.subscribe(&settings.topic, qos).unwrap();

    println!("Écoute des messages MQTT sur {}...", settings.topic);

    for notification in connection.iter() {
        if let Ok(Event::Incoming(Incoming::Publish(publish))) = notification {
            if let Ok(payload) = serde_json::from_slice::<Payload>(&publish.payload) {
                db.execute(
                    "INSERT INTO metrics (mac_address, timestamp, light, sound, temperature, humidity)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        payload.mac_address,
                        payload.timestamp,
                        payload.metrics.light,
                        payload.metrics.sound,
                        payload.metrics.temperature,
                        payload.metrics.humidity
                    ],
                )
                .unwrap_or_else(|e| {
                    println!("Erreur DB : {}", e);
                    0
                });

                let mut cache_lock = cache.lock().unwrap();
                cache_lock.push_back(payload);
                // Cache FIFO borné pour éviter une croissance mémoire infinie.
                if cache_lock.len() > settings.max_cache_items {
                    cache_lock.pop_front();
                }
            }
        }
    }
}

// GUI
// Une portion du GUI à été faites par IA

struct IotApp {
    cache: Arc<Mutex<VecDeque<Payload>>>,
    selected_mac: Option<String>,
    dismissed_alerts: HashSet<String>,
}

impl IotApp {
    fn new(cache: Arc<Mutex<VecDeque<Payload>>>) -> Self {
        Self {
            cache,
            selected_mac: None,
            dismissed_alerts: HashSet::new(),
        }
    }
}

impl eframe::App for IotApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        // Refresh toutes les 500ms pour afficher les nouvelles données et alertes
        ctx.request_repaint_after(Duration::from_millis(500));

        let data: Vec<Payload> = self.cache.lock().unwrap().iter().cloned().collect();

        // Grouper les payloads par adresse MAC pour l'affichage et la navigation
        let mut mac_order: Vec<String> = Vec::new();
        let mut by_mac: HashMap<String, Vec<usize>> = HashMap::new();
        for (i, p) in data.iter().enumerate() {
            if !by_mac.contains_key(&p.mac_address) {
                mac_order.push(p.mac_address.clone());
            }
            by_mac.entry(p.mac_address.clone()).or_default().push(i);
        }

        // Popup alert
        let error_macs: Vec<String> = mac_order
            .iter()
            .filter(|mac| erreur_signalisee(mac) && !self.dismissed_alerts.contains(*mac))
            .cloned()
            .collect();

        if !error_macs.is_empty() {
            egui::Window::new("⚠ Alertes Devices")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_TOP, [0.0, 60.0])
                .show(&ctx, |ui| {
                    ui.visuals_mut().override_text_color = None;
                    for mac in &error_macs {
                        ui.horizontal(|ui| {
                            ui.colored_label(
                                egui::Color32::from_rgb(220, 50, 50),
                                format!("Erreur signalée — {}", mac),
                            );
                            if ui.button("Ignorer").clicked() {
                                self.dismissed_alerts.insert(mac.clone());
                            }
                        });
                    }
                });
        }

        egui::CentralPanel::default().show_inside(ui, |ui| {
            ui.heading("IoT Weather Dashboard");
            ui.horizontal(|ui| {
                ui.label(format!("Messages en cache : {}", data.len()));
                ui.label(format!("Devices : {}", mac_order.len()));
            });
            ui.separator();

            if mac_order.is_empty() {
                ui.centered_and_justified(|ui| {
                    ui.label("En attente de données MQTT...");
                });
                return;
            }

            if self.selected_mac.is_none()
                || !mac_order.contains(self.selected_mac.as_ref().unwrap())
            {
                self.selected_mac = mac_order.first().cloned();
            }

            ui.horizontal_wrapped(|ui| {
                for mac in &mac_order {
                    let is_error = erreur_signalisee(mac);
                    let label = if is_error {
                        format!("Alerte {}", mac)
                    } else {
                        mac.clone()
                    };
                    let selected = self.selected_mac.as_deref() == Some(mac.as_str());

                    let mut btn = egui::Button::new(&label);
                    if is_error {
                        btn = btn.fill(egui::Color32::from_rgb(80, 20, 20));
                    }
                    if selected {
                        btn = btn.fill(egui::Color32::from_rgb(30, 80, 150));
                    }
                    if ui.add(btn).clicked() {
                        self.selected_mac = Some(mac.clone());
                    }
                }
            });

            ui.separator();

            if let Some(mac) = self.selected_mac.clone() {
                let indices = match by_mac.get(&mac) {
                    Some(v) => v.clone(),
                    None => return,
                };

                let payloads: Vec<&Payload> = indices.iter().map(|&i| &data[i]).collect();
                let latest = payloads.last().copied();

                if let Some(last) = latest {
                    egui::Frame::group(ui.style()).show(ui, |ui| {
                        ui.label(
                            egui::RichText::new(format!(
                                "Dernier message : {}",
                                last.timestamp
                            ))
                            .small(),
                        );
                        ui.horizontal(|ui| {
                            if let Some(t) = last.metrics.temperature {
                                ui.colored_label(
                                    egui::Color32::from_rgb(255, 120, 50),
                                    format!("🌡 {:.1} °C", t),
                                );
                            }
                            if let Some(h) = last.metrics.humidity {
                                ui.colored_label(
                                    egui::Color32::from_rgb(80, 160, 230),
                                    format!("💧 {:.1} %", h),
                                );
                            }
                            if let Some(l) = last.metrics.light {
                                ui.colored_label(
                                    egui::Color32::from_rgb(240, 200, 30),
                                    format!("☀ {:.1} lx", l),
                                );
                            }
                            if let Some(s) = last.metrics.sound {
                                ui.colored_label(
                                    egui::Color32::from_rgb(160, 100, 220),
                                    format!("🔊 {:.1} dB", s),
                                );
                            }
                        });
                    });
                    ui.add_space(6.0);
                }

                let n = payloads.len();
                let mut temp_pts: Vec<[f64; 2]> = Vec::with_capacity(n);
                let mut hum_pts: Vec<[f64; 2]> = Vec::with_capacity(n);
                let mut light_pts: Vec<[f64; 2]> = Vec::with_capacity(n);
                let mut sound_pts: Vec<[f64; 2]> = Vec::with_capacity(n);

                for (idx, p) in payloads.iter().enumerate() {
                    let x = idx as f64;
                    if let Some(v) = p.metrics.temperature {
                        temp_pts.push([x, v as f64]);
                    }
                    if let Some(v) = p.metrics.humidity {
                        hum_pts.push([x, v as f64]);
                    }
                    if let Some(v) = p.metrics.light {
                        light_pts.push([x, v as f64]);
                    }
                    if let Some(v) = p.metrics.sound {
                        sound_pts.push([x, v as f64]);
                    }
                }

                let has_th = !temp_pts.is_empty() || !hum_pts.is_empty();
                if has_th {
                    ui.label(
                        egui::RichText::new("Température & Humidité")
                            .strong()
                            .size(13.0),
                    );
                    Plot::new(format!("th_plot_{}", mac))
                        .height(180.0)
                        .allow_drag(true)
                        .allow_zoom(true)
                        .legend(egui_plot::Legend::default())
                        .show(ui, |plot_ui| {
                            if !temp_pts.is_empty() {
                                plot_ui.line(
                                    Line::new("Température (°C)", PlotPoints::new(temp_pts))
                                        .color(egui::Color32::from_rgb(255, 120, 50))
                                        .width(2.0),
                                );
                            }
                            if !hum_pts.is_empty() {
                                plot_ui.line(
                                    Line::new("Humidité (%)", PlotPoints::new(hum_pts))
                                        .color(egui::Color32::from_rgb(80, 160, 230))
                                        .width(2.0),
                                );
                            }
                        });
                    ui.add_space(4.0);
                }

                let has_ls = !light_pts.is_empty() || !sound_pts.is_empty();
                if has_ls {
                    ui.label(
                        egui::RichText::new("Lumière & Son")
                            .strong()
                            .size(13.0),
                    );
                    Plot::new(format!("ls_plot_{}", mac))
                        .height(180.0)
                        .allow_drag(true)
                        .allow_zoom(true)
                        .legend(egui_plot::Legend::default())
                        .show(ui, |plot_ui| {
                            if !light_pts.is_empty() {
                                plot_ui.line(
                                    Line::new("Lumière (lx)", PlotPoints::new(light_pts))
                                        .color(egui::Color32::from_rgb(240, 200, 30))
                                        .width(2.0),
                                );
                            }
                            if !sound_pts.is_empty() {
                                plot_ui.line(
                                    Line::new("Son (dB)", PlotPoints::new(sound_pts))
                                        .color(egui::Color32::from_rgb(160, 100, 220))
                                        .width(2.0),
                                );
                            }
                        });
                    ui.add_space(4.0);
                }

                // Regroupe les points valides d'une métrique pour calculer sa moyenne globale.
                let avg = |pts: &[[f64; 2]]| -> Option<f64> {
                    if pts.is_empty() {
                        return None;
                    }
                    Some(pts.iter().map(|p| p[1]).sum::<f64>() / pts.len() as f64)
                };

                let avgs: Vec<(&str, f64, egui::Color32)> = [
                    (
                        "Temp",
                        avg(&{
                            let mut v = Vec::new();
                            for p in &payloads {
                                if let Some(t) = p.metrics.temperature {
                                    v.push([0f64, t as f64]);
                                }
                            }
                            v
                        }),
                        egui::Color32::from_rgb(255, 120, 50),
                    ),
                    (
                        "Hum",
                        avg(&{
                            let mut v = Vec::new();
                            for p in &payloads {
                                if let Some(h) = p.metrics.humidity {
                                    v.push([0f64, h as f64]);
                                }
                            }
                            v
                        }),
                        egui::Color32::from_rgb(80, 160, 230),
                    ),
                    (
                        "Lumière",
                        avg(&{
                            let mut v = Vec::new();
                            for p in &payloads {
                                if let Some(l) = p.metrics.light {
                                    v.push([0f64, l as f64]);
                                }
                            }
                            v
                        }),
                        egui::Color32::from_rgb(240, 200, 30),
                    ),
                    (
                        "Son",
                        avg(&{
                            let mut v = Vec::new();
                            for p in &payloads {
                                if let Some(s) = p.metrics.sound {
                                    v.push([0f64, s as f64]);
                                }
                            }
                            v
                        }),
                        egui::Color32::from_rgb(160, 100, 220),
                    ),
                ]
                .iter()
                .filter_map(|(lbl, opt, col)| opt.map(|v| (*lbl, v, *col)))
                .collect();

                if !avgs.is_empty() {
                    ui.label(
                        egui::RichText::new("Moyennes (toutes mesures)")
                            .strong()
                            .size(13.0),
                    );
                    let bars: Vec<Bar> = avgs
                        .iter()
                        .enumerate()
                        .map(|(i, (_, val, col))| {
                            Bar::new(i as f64, *val)
                                .width(0.6)
                                .fill(*col)
                                .name(avgs[i].0)
                        })
                        .collect();

                    Plot::new(format!("bar_plot_{}", mac))
                        .height(160.0)
                        .allow_drag(false)
                        .allow_zoom(false)
                        .legend(egui_plot::Legend::default())
                        .show_x(false)
                        .show(ui, |plot_ui| {
                            plot_ui.bar_chart(BarChart::new("Moyennes", bars));
                        });
                }

                ui.add_space(4.0);
                ui.collapsing("Données brutes", |ui| {
                    egui::ScrollArea::vertical()
                        .max_height(200.0)
                        .show(ui, |ui| {
                            for p in payloads.iter().rev() {
                                ui.horizontal(|ui| {
                                    ui.label(
                                        egui::RichText::new(&p.timestamp)
                                            .small()
                                            .color(egui::Color32::GRAY),
                                    );
                                    if let Some(t) = p.metrics.temperature {
                                        ui.label(format!("{:.1}°C", t));
                                    }
                                    if let Some(h) = p.metrics.humidity {
                                        ui.label(format!("{:.1}%", h));
                                    }
                                    if let Some(l) = p.metrics.light {
                                        ui.label(format!("{:.1}lx", l));
                                    }
                                    if let Some(s) = p.metrics.sound {
                                        ui.label(format!("{:.1}dB", s));
                                    }
                                });
                            }
                        });
                });
            }
        });
    }
}

fn main() -> eframe::Result<()> {
    let settings_str =
        fs::read_to_string("settings.json").expect("Fichier settings.json manquant");
    let settings: Settings =
        serde_json::from_str(&settings_str).expect("Format de settings.json invalide");

    // Cache partagé entre le backend MQTT et le client
    let cache = Arc::new(Mutex::new(VecDeque::new()));

    let backend_cache = cache.clone();
    thread::spawn(move || {
        start_backend(settings, backend_cache);
    });

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([900.0, 750.0]),
        ..Default::default()
    };

    eframe::run_native(
        "IoT MQTT Weather Monitor",
        options,
        Box::new(|_cc| Ok(Box::new(IotApp::new(cache)))),
    )
}
