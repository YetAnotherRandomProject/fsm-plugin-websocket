//! Pont WebSocket : expose l'API des plugins sur une WebSocket (`/api/ext/<id>/`), pour qu'un
//! programme qui tourne ailleurs se comporte comme un plugin.
//!
//! Le client parle le même JSON-RPC qu'un plugin `process` : il reçoit `initialize`, `event`,
//! `command`, `hook` et `service`, et appelle les méthodes du manager. Le pont relaie ; tous les
//! clients partagent l'identité du pont (stockage, `plugin.<id>.*`, journal).

mod fsm;

use fsm::{Fsm, Incoming};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

/// Délai laissé aux clients pour répondre à un hook (le manager en accorde 2 s au pont).
const HOOK_TIMEOUT: Duration = Duration::from_millis(1500);
/// Délai laissé à un client pour répondre à un appel de service (le manager en accorde 10 s).
const SERVICE_TIMEOUT: Duration = Duration::from_secs(9);

#[derive(Default)]
struct Client {
    subs: Vec<String>,
    label: String,
}

/// Requête envoyée à un client, en attente de sa réponse.
enum Asked {
    Init,
    Hook(u64),
    Service { mgr_id: Value, deadline: Instant },
}

struct HookWait {
    mgr_id: Value,
    remaining: usize,
    deadline: Instant,
}

struct Bridge {
    fsm: Fsm,
    settings: Value,
    init: Value,
    clients: HashMap<u64, Client>,
    /// Requête relayée au manager -> (client, identifiant de la requête du client).
    forwarded: HashMap<u64, (u64, Value)>,
    asked: HashMap<(u64, u64), Asked>,
    hooks: HashMap<u64, HookWait>,
    next_id: u64,
    /// Abonnements du pont auprès du manager (union de ceux des clients).
    subscribed: BTreeSet<String>,
    commands: HashMap<String, u64>,
    services: HashMap<String, u64>,
}

fn matches(pattern: &str, name: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => pattern == name,
    }
}

fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn command_name(p: &Value) -> String {
    p["name"].as_str().unwrap_or_default().trim_start_matches('!').to_ascii_lowercase()
}

/// Jeton présenté : en-tête `Authorization: Bearer …`, sinon `?token=…`.
fn presented_token(params: &Value) -> Option<String> {
    if let Some(t) = params["headers"]["authorization"].as_str().and_then(|h| h.strip_prefix("Bearer ")) {
        return Some(t.trim().to_string());
    }
    params["query"].as_str()?.split('&').find_map(|kv| kv.strip_prefix("token=")).map(String::from)
}

impl Bridge {
    fn send(&self, conn: u64, msg: Value) {
        if self.clients.contains_key(&conn) {
            self.fsm.ws_send(conn, &msg.to_string());
        }
    }

    fn respond(&self, conn: u64, id: Option<Value>, r: Result<Value, (i64, String)>) {
        let Some(id) = id else { return };
        self.send(conn, match r {
            Ok(v) => json!({ "jsonrpc": "2.0", "id": id, "result": v }),
            Err((code, message)) => json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } }),
        });
    }

    fn ask(&mut self, conn: u64, method: &str, params: Value, what: Asked) {
        let id = self.next_id;
        self.next_id += 1;
        self.asked.insert((conn, id), what);
        self.send(conn, json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }));
    }

    fn notify_client(&self, conn: u64, method: &str, params: Value) {
        self.send(conn, json!({ "jsonrpc": "2.0", "method": method, "params": params }));
    }

    /// Aligne les abonnements du pont sur l'union de ceux des clients.
    fn resync(&mut self) {
        let wanted: BTreeSet<String> = self.clients.values().flat_map(|c| c.subs.iter().cloned()).collect();
        let add: Vec<&String> = wanted.difference(&self.subscribed).collect();
        let remove: Vec<&String> = self.subscribed.difference(&wanted).collect();
        if !add.is_empty() {
            self.fsm.notify("events.subscribe", json!({ "patterns": add }));
        }
        if !remove.is_empty() {
            self.fsm.notify("events.unsubscribe", json!({ "patterns": remove }));
        }
        self.subscribed = wanted;
    }

    /// Renvoie `false` pour arrêter le pont.
    fn handle(&mut self, msg: Incoming) -> bool {
        match msg {
            Incoming::Request { id, method, params } => return self.manager_request(id, &method, params),
            Incoming::Notification { method, params } => {
                let Some(conn) = params["conn"].as_u64() else { return true };
                match method.as_str() {
                    "ws.message" => match params["text"].as_str().map(serde_json::from_str::<Value>) {
                        Some(Ok(m)) => self.client_message(conn, m),
                        Some(Err(_)) => self.send(conn, json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32700, "message": "JSON invalide" } })),
                        None => self.send(conn, json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32700, "message": "messages texte attendus" } })),
                    },
                    "ws.close" => self.drop_client(conn),
                    _ => {}
                }
            }
            Incoming::Event { name, data, at } => {
                for (conn, c) in &self.clients {
                    if c.subs.iter().any(|p| matches(p, &name)) {
                        self.notify_client(*conn, "event", json!({ "name": name, "data": data, "at": at }));
                    }
                }
            }
            Incoming::Command { name, player, args } => {
                if let Some(conn) = self.commands.get(&name) {
                    self.notify_client(*conn, "command", json!({ "name": name, "player": player, "args": args }));
                }
            }
            Incoming::Settings(s) => self.settings = s,
            Incoming::Response { id, result } => {
                if let Some((conn, cid)) = self.forwarded.remove(&id) {
                    self.respond(conn, Some(cid), result.map_err(|e| (e.code, e.message)));
                }
            }
        }
        true
    }

    fn manager_request(&mut self, id: Value, method: &str, params: Value) -> bool {
        match method {
            "ws.open" => {
                let conn = params["conn"].as_u64().unwrap_or(0);
                let expected = self.settings["token"].as_str().unwrap_or("");
                let max = self.settings["max_clients"].as_u64().unwrap_or(10) as usize;
                if expected.is_empty() {
                    self.fsm.reply(id, json!({ "accept": false, "status": 403, "reason": "le pont n'a pas de jeton configuré" }));
                } else if !presented_token(&params).is_some_and(|t| same(&t, expected)) {
                    self.fsm.reply(id, json!({ "accept": false, "status": 401, "reason": "jeton invalide" }));
                } else if self.clients.len() >= max {
                    self.fsm.reply(id, json!({ "accept": false, "status": 429, "reason": "trop de clients connectés" }));
                } else {
                    self.fsm.reply(id, json!({ "accept": true }));
                    let label = params["headers"]["user-agent"].as_str().unwrap_or("client").chars().take(80).collect();
                    eprintln!("client {conn} connecté ({label})");
                    self.clients.insert(conn, Client { subs: vec![], label });
                    let init = json!({
                        "api": self.init["api"],
                        "plugin": self.init["plugin"],
                        "manager": self.init["manager"],
                        "settings": {},
                        "data_dir": null,
                        "game": self.init["game"],
                        "bridge": true,
                    });
                    self.ask(conn, "initialize", init, Asked::Init);
                }
            }
            "http" => self.fsm.reply(id, json!({ "status": 426, "headers": { "upgrade": "websocket" }, "body": "WebSocket attendue : connectez-vous en ws:// ou wss:// avec le jeton du pont." })),
            "hook" => {
                let name = params["name"].as_str().unwrap_or_default().to_string();
                let targets: Vec<u64> = self.clients.iter().filter(|(_, c)| c.subs.iter().any(|p| matches(p, &name))).map(|(k, _)| *k).collect();
                if targets.is_empty() {
                    self.fsm.reply(id, json!({}));
                    return true;
                }
                let key = self.next_id;
                self.hooks.insert(key, HookWait { mgr_id: id, remaining: targets.len(), deadline: Instant::now() + HOOK_TIMEOUT });
                for conn in targets {
                    self.ask(conn, "hook", params.clone(), Asked::Hook(key));
                }
            }
            "service" => {
                let name = command_name(&params);
                match self.services.get(&name).copied().filter(|c| self.clients.contains_key(c)) {
                    Some(conn) => self.ask(conn, "service", params, Asked::Service { mgr_id: id, deadline: Instant::now() + SERVICE_TIMEOUT }),
                    None => self.fsm.reply_error(id, -32000, &format!("aucun client du pont ne fournit le service « {name} »")),
                }
            }
            "shutdown" => {
                for conn in self.clients.keys() {
                    self.fsm.ws_close(*conn, 1001, "pont arrêté");
                }
                self.fsm.reply(id, json!({}));
                return false;
            }
            _ => self.fsm.reply(id, json!({})),
        }
        true
    }

    fn client_message(&mut self, conn: u64, msg: Value) {
        let Some(method) = msg["method"].as_str().map(String::from) else {
            if let Some(id) = msg["id"].as_u64() {
                self.client_response(conn, id, &msg);
            }
            return;
        };
        let id = msg.get("id").cloned().filter(|v| !v.is_null());
        let params = msg.get("params").cloned().unwrap_or(json!({}));
        let r: Result<Value, (i64, String)> = match method.as_str() {
            "events.subscribe" | "events.unsubscribe" => {
                let patterns: Vec<String> = params["patterns"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
                if let Some(c) = self.clients.get_mut(&conn) {
                    if method == "events.subscribe" {
                        for p in patterns {
                            if !c.subs.contains(&p) {
                                c.subs.push(p);
                            }
                        }
                    } else {
                        c.subs.retain(|x| !patterns.contains(x));
                    }
                }
                self.resync();
                Ok(json!({}))
            }
            "commands.register" | "services.register" => {
                let name = command_name(&params);
                let is_command = method == "commands.register";
                let owner = if is_command { self.commands.get(&name) } else { self.services.get(&name) }.copied();
                match owner {
                    Some(other) if other != conn && self.clients.contains_key(&other) => Err((-32000, format!("« {name} » est déjà pris par un autre client du pont"))),
                    _ => match self.fsm.call(&method, params) {
                        Ok(v) => {
                            if is_command {
                                self.commands.insert(name, conn);
                            } else {
                                self.services.insert(name, conn);
                            }
                            Ok(v)
                        }
                        Err(e) => Err((e.code, e.message)),
                    },
                }
            }
            "commands.unregister" => {
                let name = command_name(&params);
                if self.commands.get(&name) == Some(&conn) {
                    self.commands.remove(&name);
                    self.fsm.call("commands.unregister", json!({ "name": name })).map_err(|e| (e.code, e.message))
                } else {
                    Ok(json!({}))
                }
            }
            // Les réglages du pont contiennent son jeton.
            "settings.get" => Ok(json!({})),
            m if m.starts_with("http.") || m.starts_with("ws.") || m == "initialize" || m == "shutdown" => {
                Err((-32601, format!("« {m} » n'est pas disponible à travers le pont")))
            }
            _ => {
                match id {
                    Some(cid) => {
                        let mgr = self.fsm.send(&method, params);
                        self.forwarded.insert(mgr, (conn, cid));
                    }
                    None => self.fsm.notify(&method, params),
                }
                return;
            }
        };
        self.respond(conn, id, r);
    }

    fn client_response(&mut self, conn: u64, id: u64, msg: &Value) {
        let Some(what) = self.asked.remove(&(conn, id)) else { return };
        let error = msg.get("error").filter(|e| !e.is_null());
        let result = msg.get("result").cloned().unwrap_or(Value::Null);
        match what {
            Asked::Init => {
                if let Some(c) = self.clients.get_mut(&conn) {
                    c.subs = result["subscribe"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
                }
                self.resync();
            }
            Asked::Hook(key) => {
                let cancel = error.is_none() && result["cancel"] == json!(true);
                let done = match self.hooks.get_mut(&key) {
                    Some(h) => {
                        h.remaining -= 1;
                        cancel || h.remaining == 0
                    }
                    None => false,
                };
                if done {
                    let h = self.hooks.remove(&key).unwrap();
                    if cancel {
                        let reason = result["reason"].as_str().unwrap_or("sans raison");
                        let who = self.clients.get(&conn).map(|c| c.label.as_str()).unwrap_or("client");
                        self.fsm.reply(h.mgr_id, json!({ "cancel": true, "reason": format!("{reason} ({who})") }));
                    } else {
                        self.fsm.reply(h.mgr_id, json!({}));
                    }
                }
            }
            Asked::Service { mgr_id, .. } => match error {
                Some(e) => self.fsm.reply_error(mgr_id, -32000, e["message"].as_str().unwrap_or("erreur du client")),
                None => self.fsm.reply(mgr_id, result),
            },
        }
    }

    fn drop_client(&mut self, conn: u64) {
        let Some(c) = self.clients.remove(&conn) else { return };
        eprintln!("client {conn} déconnecté ({})", c.label);
        let mine: Vec<String> = self.commands.iter().filter(|(_, v)| **v == conn).map(|(k, _)| k.clone()).collect();
        for name in mine {
            self.commands.remove(&name);
            let _ = self.fsm.call("commands.unregister", json!({ "name": name }));
        }
        self.services.retain(|_, v| *v != conn);
        self.forwarded.retain(|_, (c, _)| *c != conn);
        let pending: Vec<u64> = self.asked.keys().filter(|(c, _)| *c == conn).map(|(_, i)| *i).collect();
        for id in pending {
            // Comme une réponse vide : le hook continue sans ce client, le service échoue.
            match self.asked.remove(&(conn, id)) {
                Some(Asked::Hook(key)) => {
                    if let Some(h) = self.hooks.get_mut(&key) {
                        h.remaining -= 1;
                        if h.remaining == 0 {
                            let h = self.hooks.remove(&key).unwrap();
                            self.fsm.reply(h.mgr_id, json!({}));
                        }
                    }
                }
                Some(Asked::Service { mgr_id, .. }) => self.fsm.reply_error(mgr_id, -32000, "client du pont déconnecté"),
                _ => {}
            }
        }
        self.resync();
    }

    /// Hooks et services restés sans réponse.
    fn expire(&mut self) {
        let now = Instant::now();
        let late: Vec<u64> = self.hooks.iter().filter(|(_, h)| h.deadline <= now).map(|(k, _)| *k).collect();
        for key in late {
            let h = self.hooks.remove(&key).unwrap();
            self.fsm.reply(h.mgr_id, json!({}));
            self.asked.retain(|_, a| !matches!(a, Asked::Hook(k) if *k == key));
        }
        let late: Vec<(u64, u64)> = self.asked.iter().filter(|(_, a)| matches!(a, Asked::Service { deadline, .. } if *deadline <= now)).map(|(k, _)| *k).collect();
        for k in late {
            if let Some(Asked::Service { mgr_id, .. }) = self.asked.remove(&k) {
                self.fsm.reply_error(mgr_id, -32000, "pas de réponse du client du pont");
            }
        }
    }
}

fn main() {
    let mut fsm = Fsm::connect();
    let init = match fsm.initialize(&[]) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("initialisation impossible : {e}");
            return;
        }
    };
    match fsm.http_register("/", "public") {
        Ok(url) => eprintln!("pont WebSocket sur {url}"),
        Err(e) => {
            eprintln!("route non montée : {e}");
            return;
        }
    }
    let settings = init["settings"].clone();
    if settings["token"].as_str().unwrap_or("").is_empty() {
        eprintln!("aucun jeton configuré : toutes les connexions seront refusées (réglage « token »)");
    }
    let mut b = Bridge {
        fsm,
        settings,
        init,
        clients: HashMap::new(),
        forwarded: HashMap::new(),
        asked: HashMap::new(),
        hooks: HashMap::new(),
        next_id: 1,
        subscribed: BTreeSet::new(),
        commands: HashMap::new(),
        services: HashMap::new(),
    };
    loop {
        match b.fsm.next_timeout(Duration::from_millis(200)) {
            Ok(Some(m)) => {
                if !b.handle(m) {
                    break;
                }
            }
            Ok(None) => {}
            Err(_) => break,
        }
        b.expire();
    }
    eprintln!("pont arrêté");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_token() {
        assert_eq!(presented_token(&json!({ "headers": { "authorization": "Bearer abc" }, "query": "" })).as_deref(), Some("abc"));
        assert_eq!(presented_token(&json!({ "headers": {}, "query": "x=1&token=def" })).as_deref(), Some("def"));
        assert_eq!(presented_token(&json!({ "headers": {}, "query": "" })), None);
        assert!(same("abc", "abc") && !same("abc", "abd") && !same("abc", "ab"));
    }

    #[test]
    fn patterns() {
        assert!(matches("game.*", "game.rocket_launched"));
        assert!(!matches("manager.start", "manager.stop"));
    }
}
