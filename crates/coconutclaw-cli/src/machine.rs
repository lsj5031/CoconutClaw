//! A machine that a Worker sends tasks to.
//!
//! One command joins it (`machine join`), one command runs it (`machine
//! start`). The runner only makes outbound HTTPS requests. Each request is
//! signed with the machine key, and each task arrives with a start grant the
//! Worker signs. A task is never run twice: an unconfirmed result is reported
//! as Unknown and is not retried.
use anyhow::{Context, Result, bail, ensure};
use clap::{Args as ClapArgs, Subcommand};
use coconutclaw_config::CliOverrides;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::sleep;
use std::time::Duration;

use coconutclaw_config::{RuntimeConfig, ensure_instance_layout, preview_runtime_config};

/// The exact bytes the Worker signs for one start grant.
const START_DOMAIN: &str = "cc-start-v1";
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const JOIN_WAIT: Duration = Duration::from_secs(600);
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(ClapArgs, Debug)]
pub(crate) struct Args {
    #[command(subcommand)]
    action: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Register this machine and print one code to send to the bot.
    Join(JoinArgs),
    /// Poll the Worker and run Codex for each task it sends.
    Start,
    /// Show this machine and its recent tasks.
    Status,
}

#[derive(ClapArgs, Debug)]
struct JoinArgs {
    /// Worker address, for example https://claw.example.com
    #[arg(long)]
    worker: Option<String>,
    /// Machine name to show in Telegram. Defaults to this computer's name.
    #[arg(long)]
    name: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct State {
    worker: String,
    name: String,
    machine_id: String,
    worker_key: String,
    joined: bool,
}

#[derive(Debug, Deserialize)]
struct Grant {
    task: i64,
    machine: String,
    prompt_sha256: String,
    expires_at: i64,
    sig: String,
}

#[derive(Debug, Deserialize)]
struct Task {
    id: i64,
    prompt: String,
    start: Grant,
}

#[derive(Debug, Serialize)]
struct ResultBody {
    machine_id: String,
    task: i64,
    state: &'static str,
    text: String,
}

pub(crate) fn run(overrides: &CliOverrides, args: &Args) -> Result<()> {
    let cfg = preview_runtime_config(overrides)?;
    ensure_instance_layout(&cfg).context("failed to create the machine data directory")?;
    let home = home(&cfg);
    match &args.action {
        Command::Join(args) => join(args, &home),
        Command::Start => start(&cfg, &home),
        Command::Status => status(&home),
    }
}

fn home(cfg: &RuntimeConfig) -> PathBuf {
    cfg.data_dir.join("machine")
}

fn key_path(home: &Path) -> PathBuf {
    home.join("device-key")
}

fn state_path(home: &Path) -> PathBuf {
    home.join("machine.json")
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Result<Vec<u8>> {
    ensure!(text.len().is_multiple_of(2), "odd hex length");
    let mut out = Vec::with_capacity(text.len() / 2);
    let bytes = text.as_bytes();
    for pair in bytes.chunks(2) {
        let part = std::str::from_utf8(pair)?;
        out.push(u8::from_str_radix(part, 16).context("invalid hex")?);
    }
    Ok(out)
}

fn prompt_sha256(prompt: &str) -> String {
    blake3::hash(prompt.as_bytes()).to_hex().to_string()
}

/// The bytes the Worker signs for a start grant.
fn start_message(task: i64, machine: &str, prompt_sha256: &str, expires_at: i64) -> String {
    format!("{START_DOMAIN}\n{task}\n{machine}\n{prompt_sha256}\n{expires_at}")
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .context("machine key already exists")?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn load_or_create_key(home: &Path) -> Result<SigningKey> {
    std::fs::create_dir_all(home)?;
    let path = key_path(home);
    if path.exists() {
        let raw = std::fs::read_to_string(&path)?;
        let seed: [u8; 32] = unhex(raw.trim())?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid machine key"))?;
        return Ok(SigningKey::from_bytes(&seed));
    }
    let mut seed = [0u8; 32];
    rand::rng().fill_bytes(&mut seed);
    write_private(&path, hex(&seed).as_bytes())?;
    Ok(SigningKey::from_bytes(&seed))
}

fn read_state(home: &Path) -> Result<State> {
    let raw = std::fs::read_to_string(state_path(home)).context("this machine has not joined")?;
    Ok(serde_json::from_str(&raw)?)
}

fn write_state(home: &Path, state: &State) -> Result<()> {
    std::fs::create_dir_all(home)?;
    std::fs::write(state_path(home), serde_json::to_vec_pretty(state)?)?;
    Ok(())
}

fn client() -> Result<reqwest::blocking::Client> {
    Ok(reqwest::blocking::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()?)
}

fn endpoint(worker: &str, path: &str) -> String {
    format!("{}/v1/machine/{path}", worker.trim_end_matches('/'))
}

/// One signed POST. The signature covers the exact body bytes.
fn post(
    client: &reqwest::blocking::Client,
    worker: &str,
    path: &str,
    body: &Value,
    key: Option<&SigningKey>,
) -> Result<Value> {
    let bytes = serde_json::to_vec(body)?;
    let mut request = client
        .post(endpoint(worker, path))
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("x-machine-signature", hex(&key.sign(&bytes).to_bytes()));
    }
    let response = request
        .body(bytes)
        .send()
        .context("Worker is not reachable")?;
    let status = response.status();
    let text = response.text().unwrap_or_default();
    if !status.is_success() {
        bail!("Worker answered {status}: {text}");
    }
    Ok(serde_json::from_str(&text)?)
}

fn default_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| "machine".to_string())
        .to_lowercase()
}

fn platform() -> String {
    format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)
}

fn join(args: &JoinArgs, home: &Path) -> Result<()> {
    let worker = args
        .worker
        .clone()
        .or_else(|| std::env::var("COCONUTCLAW_WORKER_URL").ok())
        .context("give the Worker address with --worker")?;
    let name = args.name.clone().unwrap_or_else(default_name);
    ensure!(
        (1..=32).contains(&name.chars().count()) && name.trim() == name,
        "machine names are 1 to 32 characters"
    );
    let key = load_or_create_key(home)?;
    let machine_id = hex(&key.verifying_key().to_bytes());
    let client = client()?;
    let answer = post(
        &client,
        &worker,
        "join",
        &json!({"machine_id": machine_id, "name": name, "platform": platform()}),
        None,
    )?;
    let code = answer["code"].as_str().context("Worker sent no code")?;
    let link = answer["link"].as_str().unwrap_or_default();
    let worker_key = answer["worker_key"]
        .as_str()
        .context("Worker sent no signing key")?
        .to_string();
    write_state(
        home,
        &State {
            worker: worker.clone(),
            name: name.clone(),
            machine_id: machine_id.clone(),
            worker_key,
            joined: false,
        },
    )?;

    println!("Send this code to your bot: {code}");
    if !link.is_empty() {
        println!("Or open: {link}");
    }
    println!("Waiting for the bot to accept it");

    let deadline = now_ms() + JOIN_WAIT.as_millis() as i64;
    while now_ms() < deadline {
        let answer = post(
            &client,
            &worker,
            "claim",
            &json!({"machine_id": machine_id}),
            Some(&key),
        )?;
        match answer["state"].as_str() {
            Some("active") => {
                let state = State {
                    joined: true,
                    ..read_state(home)?
                };
                write_state(home, &state)?;
                println!("{name} is ready.");
                println!("Run `coconutclaw machine start` to take tasks.");
                return Ok(());
            }
            Some("expired") => bail!("the code expired; run `machine join` again"),
            Some(_) => sleep(POLL_INTERVAL),
            None => bail!("Worker sent no join state"),
        }
    }
    bail!("no answer within 10 minutes; run `machine join` again")
}

/// Check the Worker's start grant before any Codex run.
fn verify_start(worker_key: &str, machine_id: &str, task: &Task, at_ms: i64) -> Result<()> {
    let grant = &task.start;
    ensure!(grant.task == task.id, "grant names another task");
    ensure!(grant.machine == machine_id, "grant names another machine");
    ensure!(grant.expires_at > at_ms, "start grant expired");
    let expected = prompt_sha256(&task.prompt);
    ensure!(
        grant.prompt_sha256 == expected,
        "start grant names another prompt"
    );
    let key = unhex(worker_key)?;
    let key: [u8; 32] = key
        .try_into()
        .map_err(|_| anyhow::anyhow!("bad Worker key"))?;
    let key = VerifyingKey::from_bytes(&key).context("bad Worker key")?;
    let signature = unhex(&grant.sig)?;
    let signature = Signature::from_slice(&signature).context("bad start signature")?;
    key.verify(
        start_message(
            grant.task,
            &grant.machine,
            &grant.prompt_sha256,
            grant.expires_at,
        )
        .as_bytes(),
        &signature,
    )
    .context("start grant is not signed by the Worker")
}

fn start(cfg: &RuntimeConfig, home: &Path) -> Result<()> {
    let state = read_state(home)?;
    ensure!(state.joined, "this machine has not joined yet");
    let key = load_or_create_key(home)?;
    let client = client()?;
    let cancel = Arc::new(AtomicBool::new(false));
    let flag = cancel.clone();
    ctrlc::set_handler(move || flag.store(true, Ordering::SeqCst))
        .context("failed to register the stop handler")?;
    println!("{} is taking tasks from {}", state.name, state.worker);
    while !cancel.load(Ordering::SeqCst) {
        let answer = match post(
            &client,
            &state.worker,
            "poll",
            &json!({"machine_id": state.machine_id, "now_ms": now_ms()}),
            Some(&key),
        ) {
            Ok(answer) => answer,
            Err(error) => {
                // The network dropped. Wait and try again; the task is not lost.
                tracing::warn!("poll failed, retrying: {error:#}");
                sleep(POLL_INTERVAL);
                continue;
            }
        };
        let Some(task) = answer.get("task").filter(|task| !task.is_null()) else {
            sleep(POLL_INTERVAL);
            continue;
        };
        let task: Task = serde_json::from_value(task.clone())?;
        if let Err(error) = verify_start(&state.worker_key, &state.machine_id, &task, now_ms()) {
            eprintln!("Skipped task {}: {error:#}", task.id);
            sleep(POLL_INTERVAL);
            continue;
        }
        println!("Task {}: {}", task.id, first_line(&task.prompt));
        let output = coconutclaw_provider::run_workspace(&cfg.clone(), &task.prompt, &cancel)?;
        let text = output.raw_output.trim().to_string();
        let text = if text.is_empty() {
            if output.success {
                "Done.".to_string()
            } else {
                format!("Codex stopped with exit code {}.", output.exit_code)
            }
        } else {
            text
        };
        match post(
            &client,
            &state.worker,
            "result",
            &json!(ResultBody {
                machine_id: state.machine_id.clone(),
                task: task.id,
                state: "done",
                text,
            }),
            Some(&key),
        ) {
            Ok(_) => println!("Result sent for task {}.", task.id),
            Err(error) => {
                // The Worker may have sent it already. Never run the task again.
                eprintln!(
                    "Task {}: result not confirmed ({error:#}). The Worker will not run it again. Use /result {} to check.",
                    task.id, task.id
                );
            }
        }
    }
    println!("Stopped.");
    Ok(())
}

fn first_line(text: &str) -> String {
    let line = text.lines().next().unwrap_or_default().trim();
    if line.chars().count() > 60 {
        format!("{}...", line.chars().take(60).collect::<String>())
    } else {
        line.to_string()
    }
}

fn status(home: &Path) -> Result<()> {
    let state = read_state(home)?;
    let key = load_or_create_key(home)?;
    let client = client()?;
    println!("machine: {}", state.name);
    println!("worker:  {}", state.worker);
    println!("joined:  {}", state.joined);
    if !state.joined {
        return Ok(());
    }
    let answer = post(
        &client,
        &state.worker,
        "tasks",
        &json!({"machine_id": state.machine_id}),
        Some(&key),
    )?;
    println!("online:  {}", answer["online"].as_bool().unwrap_or(false));
    if let Some(tasks) = answer["tasks"].as_array()
        && !tasks.is_empty()
    {
        println!("recent tasks:");
        for task in tasks {
            println!(
                "  #{} {} {}",
                task["id"],
                task["state"].as_str().unwrap_or("unknown"),
                first_line(task["prompt"].as_str().unwrap_or_default())
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grant_for(key: &SigningKey, task: i64, machine: &str, prompt: &str) -> Task {
        let hash = prompt_sha256(prompt);
        let expires_at = now_ms() + 60_000;
        let message = start_message(task, machine, &hash, expires_at);
        Task {
            id: task,
            prompt: prompt.to_string(),
            start: Grant {
                task,
                machine: machine.to_string(),
                prompt_sha256: hash,
                expires_at,
                sig: hex(&key.sign(message.as_bytes()).to_bytes()),
            },
        }
    }

    #[test]
    fn a_signed_grant_is_accepted_and_a_tampered_one_is_refused() {
        let key = SigningKey::from_bytes(&[7u8; 32]);
        let machine = hex(&SigningKey::from_bytes(&[9u8; 32])
            .verifying_key()
            .to_bytes());
        let worker = hex(&key.verifying_key().to_bytes());
        let task = grant_for(&key, 4, &machine, "run the tests");
        verify_start(&worker, &machine, &task, now_ms()).unwrap();

        let mut other_prompt = grant_for(&key, 4, &machine, "run the tests");
        other_prompt.prompt = "delete the workspace".to_string();
        assert!(verify_start(&worker, &machine, &other_prompt, now_ms()).is_err());

        let mut other_machine = grant_for(&key, 4, &machine, "run the tests");
        other_machine.start.machine = "00".repeat(32);
        assert!(verify_start(&worker, &machine, &other_machine, now_ms()).is_err());

        let old = grant_for(&key, 4, &machine, "run the tests");
        assert!(verify_start(&worker, &machine, &old, now_ms() + 120_000).is_err());
    }

    #[test]
    fn a_grant_from_another_key_is_refused() {
        let signer = SigningKey::from_bytes(&[3u8; 32]);
        let stranger = SigningKey::from_bytes(&[4u8; 32]);
        let machine = hex(&stranger.verifying_key().to_bytes());
        let task = grant_for(&signer, 1, &machine, "hello");
        let worker = hex(&stranger.verifying_key().to_bytes());
        assert!(verify_start(&worker, &machine, &task, now_ms()).is_err());
    }

    #[test]
    fn the_identity_is_stable_and_private() {
        let dir = tempfile::tempdir().unwrap();
        let first = load_or_create_key(dir.path()).unwrap();
        let second = load_or_create_key(dir.path()).unwrap();
        assert_eq!(
            first.verifying_key().to_bytes(),
            second.verifying_key().to_bytes()
        );
        let raw = std::fs::read_to_string(key_path(dir.path())).unwrap();
        assert_eq!(unhex(raw.trim()).unwrap().len(), 32);
    }
}
