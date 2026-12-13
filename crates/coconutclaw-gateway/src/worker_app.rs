//! Request glue: Telegram in, machine in, Telegram out. No state machines.
use serde_json::{Value, json};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use worker::*;

use crate::commands::{self, Command};
use crate::protocol::{JoinRequest, PollRequest, ResultRequest};
use crate::registry::{CODE_MS, Registry};

const START_DOMAIN: &str = "cc-start-v1";
const GRANT_MS: i64 = 120_000;
const BODY_LIMIT: usize = 8 * 1024;
const TEXT_LIMIT: usize = 3_800;

#[wasm_bindgen(inline_js = "
const PREFIX = [0x30,0x2e,0x02,0x01,0x00,0x30,0x05,0x06,0x03,0x2b,0x65,0x70,0x04,0x22,0x04,0x20];
async function seedKey(seed) {
    const pkcs8 = new Uint8Array(16 + seed.length);
    pkcs8.set(PREFIX);
    pkcs8.set(seed, 16);
    return crypto.subtle.importKey('pkcs8', pkcs8, 'Ed25519', true, ['sign']);
}
export async function signSeed(seed, message) {
    const key = await seedKey(seed);
    return new Uint8Array(await crypto.subtle.sign('Ed25519', key, message));
}
export async function publicFromSeed(seed) {
    const key = await seedKey(seed);
    const jwk = await crypto.subtle.exportKey('jwk', key);
    let text = jwk.x.replace(/-/g, '+').replace(/_/g, '/');
    text += '='.repeat((4 - text.length % 4) % 4);
    const raw = atob(text);
    let out = '';
    for (const character of raw) out += character.charCodeAt(0).toString(16).padStart(2, '0');
    return out;
}
export async function verifyRaw(key, signature, message) {
    const publicKey = await crypto.subtle.importKey('raw', key, 'Ed25519', false, ['verify']);
    return crypto.subtle.verify('Ed25519', publicKey, signature.slice(), message.slice());
}
")]
extern "C" {
    #[wasm_bindgen(js_name = signSeed)]
    fn sign_seed(seed: &[u8], message: &[u8]) -> js_sys::Promise;
    #[wasm_bindgen(js_name = publicFromSeed)]
    fn public_from_seed(seed: &[u8]) -> js_sys::Promise;
    #[wasm_bindgen(js_name = verifyRaw)]
    fn verify_raw(key: &[u8], signature: &[u8], message: &[u8]) -> js_sys::Promise;
}

fn now() -> i64 {
    js_sys::Date::now() as i64
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len() / 2)
        .map(|index| u8::from_str_radix(text.get(index * 2..index * 2 + 2)?, 16).ok())
        .collect()
}

fn answer(status: u16, value: Value) -> Response {
    Response::from_json(&value)
        .map(|response| response.with_status(status))
        .unwrap_or_else(|_| Response::empty().unwrap().with_status(500))
}

fn problem(status: u16, code: &str) -> Response {
    answer(status, json!({"error": code}))
}

#[event(fetch)]
pub async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let path = req.path();
    let known = path == "/v1/telegram" || path.starts_with("/v1/machine/");
    if !known || req.method() != Method::Post {
        return Ok(problem(404, "not_found"));
    }
    env.durable_object("MACHINES")?
        .get_by_name("coconutclaw")?
        .fetch_with_request(req)
        .await
}

#[durable_object]
pub struct Machines {
    state: State,
    env: Env,
}

impl DurableObject for Machines {
    fn new(state: State, env: Env) -> Self {
        Self { state, env }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let storage = self.state.storage();
        let mut registry: Registry = storage.get("state").await?.unwrap_or_default();
        let path = req.path();
        let response = match path.as_str() {
            "/v1/telegram" => self.telegram(&mut registry, &mut req).await,
            "/v1/machine/join" => self.join(&mut registry, &mut req).await,
            _ => self.machine(&mut registry, &mut req, &path).await,
        };
        storage.put("state", &registry).await?;
        response
    }
}

impl Machines {
    async fn seed(&self) -> Option<Vec<u8>> {
        let raw = self.env.secret("WORKER_SIGNING_KEY").ok()?.to_string();
        unhex(&raw).filter(|seed| seed.len() == 32)
    }

    async fn sign(&self, message: &[u8]) -> Option<Vec<u8>> {
        let seed = self.seed().await?;
        let value = JsFuture::from(sign_seed(&seed, message)).await.ok()?;
        Some(js_sys::Uint8Array::new(&value).to_vec())
    }

    async fn public_key(&self) -> Option<String> {
        let seed = self.seed().await?;
        let value = JsFuture::from(public_from_seed(&seed)).await.ok()?;
        value.as_string()
    }

    fn owner(&self) -> i64 {
        self.env
            .secret("TELEGRAM_CHAT_ID")
            .ok()
            .and_then(|value| value.to_string().trim().parse().ok())
            .unwrap_or(0)
    }

    async fn send(&self, chat: i64, thread: Option<i32>, text: &str) -> bool {
        let Ok(token) = self.env.secret("TELEGRAM_BOT_TOKEN") else {
            return false;
        };
        let url = format!("https://api.telegram.org/bot{token}/sendMessage");
        let clipped: String = text.chars().take(TEXT_LIMIT).collect();
        let mut body = json!({"chat_id": chat, "text": clipped});
        if let Some(thread) = thread {
            body["message_thread_id"] = json!(thread);
        }
        let Ok(mut request) = Request::new(&url, Method::Post) else {
            return false;
        };
        if request
            .headers_mut()
            .and_then(|headers| headers.set("content-type", "application/json"))
            .is_err()
        {
            return false;
        }
        let request = request.with_body(body.to_string());
        match request.send().await {
            Ok(response) => response.status_code() == 200,
            Err(_) => false,
        }
    }

    async fn telegram(&self, registry: &mut Registry, req: &mut Request) -> Result<Response> {
        let secret = self
            .env
            .secret("TELEGRAM_WEBHOOK_SECRET")
            .map(|value| value.to_string())
            .unwrap_or_default();
        let given = req
            .headers()
            .get("x-telegram-bot-api-secret-token")?
            .unwrap_or_default();
        if secret.is_empty() || given != secret {
            return Ok(problem(401, "unauthorized"));
        }
        let bytes = req.bytes().await?;
        let update: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        if update.get("message").is_none() {
            return Ok(answer(200, json!({"ok": true})));
        }
        let message = &update["message"];
        let chat = message["chat"]["id"].as_i64().unwrap_or(0);
        let from = message["from"]["id"].as_i64().unwrap_or(0);
        let owner = self.owner();
        if owner == 0 || chat != owner || from != owner {
            // Not the owner: say nothing, so a stranger learns nothing.
            return Ok(answer(200, json!({"ok": true})));
        }
        let topic = self
            .env
            .secret("TELEGRAM_TOPIC_ID")
            .ok()
            .and_then(|value| value.to_string().trim().parse::<i32>().ok());
        let thread = message["message_thread_id"].as_i64().map(|id| id as i32);
        if let Some(topic) = topic
            && thread != Some(topic)
        {
            return Ok(answer(200, json!({"ok": true})));
        }
        let text = message["text"]
            .as_str()
            .unwrap_or_default()
            .trim()
            .to_string();
        if text.is_empty() {
            return Ok(answer(200, json!({"ok": true})));
        }
        let reply = self.command(registry, &text, chat, thread).await;
        self.send(chat, thread, &reply).await;
        Ok(answer(200, json!({"ok": true})))
    }

    async fn command(
        &self,
        registry: &mut Registry,
        text: &str,
        chat: i64,
        thread: Option<i32>,
    ) -> String {
        let at = now();
        match commands::parse(text) {
            Command::Approve(code) => match registry.approve(&code, at) {
                Ok(name) => format!(
                    "{name} is ready.\nRun `coconutclaw machine start` there, then send it a task with @{name}."
                ),
                Err(message) => message.to_string(),
            },
            Command::Machines => registry.machines_view(at),
            Command::Result(id) => match registry.task_view(id) {
                Some(task) => {
                    let mut lines = vec![format!(
                        "Task #{} on {}: {}",
                        task.id, task.machine, task.state
                    )];
                    if task.state == "running" {
                        lines.push("The machine has it. No result is confirmed yet. It will not be run again.".to_string());
                    }
                    if let Some(text) = &task.text {
                        lines.push(text.clone());
                    }
                    lines.join("\n")
                }
                None => format!("No task #{id} is stored."),
            },
            Command::Task { machine, prompt } => match registry.route(machine.as_deref(), at) {
                Ok(id) => {
                    let name = registry
                        .machine(&id)
                        .map(|machine| machine.name.clone())
                        .unwrap_or_default();
                    let task = registry.enqueue(&id, &prompt, chat, thread, at);
                    format!("Sent to {name} (task #{}).", task.id)
                }
                Err(message) => message,
            },
            Command::Help => commands::help().to_string(),
        }
    }

    async fn read_body(req: &mut Request) -> std::result::Result<Vec<u8>, Response> {
        let bytes = req.bytes().await.map_err(|_| problem(400, "bad_body"))?;
        if bytes.len() > BODY_LIMIT {
            return Err(problem(413, "body_limit"));
        }
        Ok(bytes)
    }

    async fn join(&self, registry: &mut Registry, req: &mut Request) -> Result<Response> {
        let bytes = match Self::read_body(req).await {
            Ok(bytes) => bytes,
            Err(response) => return Ok(response),
        };
        let Ok(body) = serde_json::from_slice::<JoinRequest>(&bytes) else {
            return Ok(problem(400, "bad_body"));
        };
        if body.machine_id.len() != 64 || unhex(&body.machine_id).is_none() {
            return Ok(problem(400, "bad_machine_id"));
        }
        let Some(worker_key) = self.public_key().await else {
            return Ok(problem(503, "unconfigured"));
        };
        let at = now();
        match registry.join(&body.machine_id, &body.name, &body.platform, at) {
            Ok(Some(code)) => {
                let bot = self
                    .env
                    .var("BOT_USERNAME")
                    .map(|value| value.to_string())
                    .unwrap_or_default();
                let link = if bot.trim().is_empty() {
                    String::new()
                } else {
                    format!("https://t.me/{}?start={code}", bot.trim_start_matches('@'))
                };
                Ok(answer(
                    200,
                    json!({"code": code, "link": link, "worker_key": worker_key, "expires_at": at + CODE_MS}),
                ))
            }
            Ok(None) => Ok(answer(
                200,
                json!({"code": "", "link": "", "worker_key": worker_key, "joined": true}),
            )),
            Err(message) => Ok(answer(409, json!({"error": message}))),
        }
    }

    async fn machine(
        &self,
        registry: &mut Registry,
        req: &mut Request,
        path: &str,
    ) -> Result<Response> {
        let bytes = match Self::read_body(req).await {
            Ok(bytes) => bytes,
            Err(response) => return Ok(response),
        };
        let body: Value = match serde_json::from_slice(&bytes) {
            Ok(body) => body,
            Err(_) => return Ok(problem(400, "bad_body")),
        };
        let id = body["machine_id"].as_str().unwrap_or_default().to_string();
        if id.len() != 64 {
            return Ok(problem(400, "bad_machine_id"));
        }
        let Some(key) = unhex(&id) else {
            return Ok(problem(400, "bad_machine_id"));
        };
        let signature = req
            .headers()
            .get("x-machine-signature")?
            .and_then(|value| unhex(&value));
        let Some(signature) = signature else {
            return Ok(problem(401, "unauthorized"));
        };
        let verified = JsFuture::from(verify_raw(&key, &signature, &bytes))
            .await
            .ok()
            .and_then(|value| value.as_bool())
            .unwrap_or(false);
        if !verified {
            return Ok(problem(401, "unauthorized"));
        }
        let at = now();
        match path {
            "/v1/machine/claim" => match registry.claim(&id, at) {
                Ok((state, name)) => Ok(answer(200, json!({"state": state, "name": name}))),
                Err(message) => Ok(answer(409, json!({"error": message}))),
            },
            "/v1/machine/poll" => self.poll(registry, &id, at).await,
            "/v1/machine/result" => self.result(registry, &id, &body, at).await,
            "/v1/machine/tasks" => {
                if let Err(message) = registry.seen(&id, at) {
                    return Ok(answer(409, json!({"error": message})));
                }
                let online = registry.online(&id, at);
                let tasks: Vec<Value> = registry
                    .recent(&id)
                    .into_iter()
                    .map(|task| json!({"id": task.id, "state": task.state, "prompt": task.prompt}))
                    .collect();
                Ok(answer(200, json!({"online": online, "tasks": tasks})))
            }
            _ => Ok(problem(404, "not_found")),
        }
    }

    async fn poll(&self, registry: &mut Registry, id: &str, at: i64) -> Result<Response> {
        let task = match registry.take(id, at) {
            Ok(task) => task,
            Err(message) => return Ok(answer(409, json!({"error": message}))),
        };
        let Some(task) = task else {
            return Ok(answer(200, json!({"task": null})));
        };
        let hash = blake3::hash(task.prompt.as_bytes()).to_hex().to_string();
        let expires_at = at + GRANT_MS;
        let message = format!("{START_DOMAIN}\n{}\n{id}\n{hash}\n{expires_at}", task.id);
        let Some(signature) = self.sign(message.as_bytes()).await else {
            return Ok(problem(503, "unconfigured"));
        };
        Ok(answer(
            200,
            json!({
                "task": {
                    "id": task.id,
                    "prompt": task.prompt,
                    "start": {
                        "task": task.id,
                        "machine": id,
                        "prompt_sha256": hash,
                        "expires_at": expires_at,
                        "sig": hex(&signature),
                    }
                }
            }),
        ))
    }

    async fn result(
        &self,
        registry: &mut Registry,
        id: &str,
        body: &Value,
        at: i64,
    ) -> Result<Response> {
        let Ok(request) = serde_json::from_value::<ResultRequest>(body.clone()) else {
            return Ok(problem(400, "bad_body"));
        };
        let Some(task) = registry.task_view(request.task) else {
            return Ok(problem(404, "not_found"));
        };
        if task.machine != id {
            return Ok(problem(409, "wrong_machine"));
        }
        if task.state == "done" {
            return Ok(answer(200, json!({"delivered": true, "state": "done"})));
        }
        let (chat, thread) = (task.chat, task.thread);
        let unknown = request.state == "unknown";
        let delivered = if unknown {
            false
        } else {
            self.send(chat, thread, &request.text).await
        };
        let text = if request.text.is_empty() {
            None
        } else {
            Some(request.text.as_str())
        };
        match registry.finish(id, request.task, text, unknown || !delivered, at) {
            Ok(state) => Ok(answer(200, json!({"delivered": delivered, "state": state}))),
            Err(message) => Ok(answer(409, json!({"error": message}))),
        }
    }
}

#[allow(dead_code)]
fn _poll_request_shape() -> PollRequest {
    PollRequest {
        machine_id: String::new(),
        now_ms: 0,
    }
}
