#![allow(dead_code)] // client complet : l’exemple n’en utilise qu’une partie
//! Client minimal de l'API des plugins du Factorio Server Manager (JSON-RPC 2.0 sur stdin/stdout,
//! un message par ligne). Voir docs/PLUGINS.md du dépôt FactorioServerManager.
//!
//! Ce fichier se copie tel quel dans un plugin : il ne dépend que de `serde_json`.

use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use std::io::{BufRead, Write};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::Duration;

/// Message reçu du manager.
pub enum Incoming {
    /// Notification `event` : `name`, `data`, `at` (ms).
    Event { name: String, data: Value, at: u64 },
    /// Notification `command` : commande de chat `!name` tapée par `player`.
    Command { name: String, player: String, args: String },
    /// Notification `settings_changed`.
    Settings(Value),
    /// Requête qui attend une réponse (`hook`, `service`, `http`, `ws.open`, `shutdown`…) :
    /// répondre avec `reply` ou `reply_error`.
    Request { id: Value, method: String, params: Value },
    /// Autre notification (`ws.message`, `ws.close`…).
    Notification { method: String, params: Value },
    /// Réponse à une requête envoyée avec `send`.
    Response { id: u64, result: Result<Value, Error> },
}

pub struct Fsm {
    rx: Receiver<Value>,
    queue: VecDeque<Value>,
    next: u64,
    /// Requêtes envoyées avec `send`, dont la réponse revient par `next`.
    sent: HashSet<u64>,
}

/// Erreur JSON-RPC : `code` (`-32601` méthode inconnue, `-32602` paramètres invalides, `-32000`
/// échec de l'action) et message lisible.
#[derive(Debug, Clone)]
pub struct Error {
    pub code: i64,
    pub message: String,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

fn write(msg: Value) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{msg}");
    let _ = out.flush();
}

fn result_of(msg: &Value) -> Result<Value, Error> {
    match msg.get("error") {
        Some(e) if !e.is_null() => Err(Error { code: e["code"].as_i64().unwrap_or(-32000), message: e["message"].as_str().unwrap_or("erreur").to_string() }),
        _ => Ok(msg.get("result").cloned().unwrap_or(Value::Null)),
    }
}

fn closed() -> Error {
    Error { code: -32000, message: "le manager a fermé la connexion".into() }
}

/// Écrit dans le journal du plugin (stderr, visible dans l'interface du manager).
#[macro_export]
macro_rules! log {
    ($($t:tt)*) => { eprintln!($($t)*) };
}

impl Fsm {
    /// Lit stdin dans un fil séparé. Attendre ensuite la requête `initialize` avec `initialize`.
    pub fn connect() -> Fsm {
        let (tx, rx) = channel();
        std::thread::spawn(move || {
            for line in std::io::stdin().lock().lines() {
                let Ok(line) = line else { break };
                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                    if tx.send(v).is_err() {
                        break;
                    }
                }
            }
        });
        Fsm { rx, queue: VecDeque::new(), next: 1, sent: HashSet::new() }
    }

    /// Attend `initialize`, répond avec les abonnements et renvoie ses paramètres
    /// (`settings`, `data_dir`, `http_base`, `game`…).
    pub fn initialize(&mut self, subscribe: &[&str]) -> Result<Value, Error> {
        loop {
            let msg = self.rx.recv().map_err(|_| closed())?;
            if msg["method"] == "initialize" {
                self.reply(msg["id"].clone(), json!({ "subscribe": subscribe }));
                return Ok(msg["params"].clone());
            }
        }
    }

    /// Appelle une méthode du manager et attend sa réponse (les autres messages sont gardés).
    pub fn call(&mut self, method: &str, params: Value) -> Result<Value, Error> {
        let id = self.next;
        self.next += 1;
        write(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }));
        loop {
            let msg = self.rx.recv().map_err(|_| closed())?;
            if msg.get("method").is_none() && msg["id"] == json!(id) {
                return result_of(&msg);
            }
            self.queue.push_back(msg);
        }
    }

    /// Envoie une requête sans attendre : sa réponse arrivera par `next` (`Incoming::Response`
    /// avec l'identifiant renvoyé ici). Pour ne pas bloquer pendant une action longue.
    pub fn send(&mut self, method: &str, params: Value) -> u64 {
        let id = self.next;
        self.next += 1;
        self.sent.insert(id);
        write(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }));
        id
    }

    /// Notification au manager (pas de réponse).
    pub fn notify(&self, method: &str, params: Value) {
        write(json!({ "jsonrpc": "2.0", "method": method, "params": params }));
    }

    /// Répond à une requête du manager.
    pub fn reply(&self, id: Value, result: Value) {
        write(json!({ "jsonrpc": "2.0", "id": id, "result": result }));
    }

    /// Répond à une requête du manager par une erreur (`-32000` : échec de l'action).
    pub fn reply_error(&self, id: Value, code: i64, message: &str) {
        write(json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } }));
    }

    /// Monte une route HTTP/WebSocket sous `/api/ext/<id><path>`. `auth` : `public`, `moderator`,
    /// `admin` ou `owner`. Renvoie l'URL relative.
    pub fn http_register(&mut self, path: &str, auth: &str) -> Result<String, Error> {
        let v = self.call("http.register", json!({ "path": path, "auth": auth }))?;
        Ok(v["url"].as_str().unwrap_or_default().to_string())
    }

    /// Écrit un message texte sur une WebSocket ouverte (sans attendre de réponse).
    pub fn ws_send(&self, conn: u64, text: &str) {
        self.notify("ws.send", json!({ "conn": conn, "text": text }));
    }

    /// Ferme une WebSocket.
    pub fn ws_close(&self, conn: u64, code: u16, reason: &str) {
        self.notify("ws.close", json!({ "conn": conn, "code": code, "reason": reason }));
    }

    /// Prochain message du manager ; `None` quand il a fermé la connexion.
    pub fn next(&mut self) -> Option<Incoming> {
        loop {
            let msg = match self.queue.pop_front() {
                Some(m) => m,
                None => self.rx.recv().ok()?,
            };
            if let Some(m) = self.classify(msg) {
                return Some(m);
            }
        }
    }

    /// Comme `next`, mais rend la main après `timeout` : `Ok(None)` si rien n'est arrivé.
    pub fn next_timeout(&mut self, timeout: Duration) -> Result<Option<Incoming>, Error> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let msg = match self.queue.pop_front() {
                Some(m) => m,
                None => {
                    let left = deadline.saturating_duration_since(std::time::Instant::now());
                    match self.rx.recv_timeout(left) {
                        Ok(m) => m,
                        Err(RecvTimeoutError::Timeout) => return Ok(None),
                        Err(RecvTimeoutError::Disconnected) => return Err(closed()),
                    }
                }
            };
            if let Some(m) = self.classify(msg) {
                return Ok(Some(m));
            }
        }
    }

    fn classify(&mut self, msg: Value) -> Option<Incoming> {
        let params = msg.get("params").cloned().unwrap_or(Value::Null);
        let method = msg["method"].as_str().unwrap_or_default().to_string();
        if method.is_empty() {
            // Réponse : à une requête `send`, sinon tardive (appel abandonné).
            let id = msg["id"].as_u64()?;
            return self.sent.remove(&id).then(|| Incoming::Response { id, result: result_of(&msg) });
        }
        if let Some(id) = msg.get("id").filter(|v| !v.is_null()) {
            return Some(Incoming::Request { id: id.clone(), method, params });
        }
        let s = |k: &str| params[k].as_str().unwrap_or_default().to_string();
        Some(match method.as_str() {
            "event" => Incoming::Event { name: s("name"), data: params["data"].clone(), at: params["at"].as_u64().unwrap_or(0) },
            "command" => Incoming::Command { name: s("name"), player: s("player"), args: s("args") },
            "settings_changed" => Incoming::Settings(params["settings"].clone()),
            _ => Incoming::Notification { method, params },
        })
    }
}
