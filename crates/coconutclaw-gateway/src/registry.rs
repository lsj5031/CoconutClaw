//! What the Worker keeps: machines, join codes, tasks and the signing key.
//!
//! Everything here is plain data and plain logic, so it runs in the Worker and
//! in `cargo test` on any host. There is no admission ledger, no authority host
//! and no cutover state.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A machine is online when it polled this recently.
pub const ONLINE_MS: i64 = 20_000;
/// A join code is valid for ten minutes.
pub const CODE_MS: i64 = 600_000;
/// At most this many things may wait for approval at once.
pub const MAX_PENDING: usize = 32;
/// Tasks are kept for `/result`, oldest dropped first.
pub const MAX_TASKS: usize = 200;
const ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Machine {
    pub id: String,
    pub name: String,
    pub platform: String,
    pub added_ms: i64,
    pub last_seen_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default)]
    pub joined: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Task {
    pub id: i64,
    pub machine: String,
    pub prompt: String,
    pub chat: i64,
    #[serde(default)]
    pub thread: Option<i32>,
    pub state: String,
    pub created_ms: i64,
    #[serde(default)]
    pub started_ms: Option<i64>,
    #[serde(default)]
    pub finished_ms: Option<i64>,
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Registry {
    #[serde(default)]
    pub machines: BTreeMap<String, Machine>,
    #[serde(default)]
    pub codes: BTreeMap<String, String>,
    #[serde(default)]
    pub tasks: Vec<Task>,
    #[serde(default)]
    pub next_task: i64,
}

fn code_for(seed: u64) -> String {
    let mut value = seed;
    let mut out = String::new();
    for _ in 0..6 {
        out.push(ALPHABET[(value % ALPHABET.len() as u64) as usize] as char);
        value /= ALPHABET.len() as u64;
    }
    out
}

fn normalise(name: &str) -> String {
    name.trim().to_lowercase()
}

impl Registry {
    pub fn machine(&self, id: &str) -> Option<&Machine> {
        self.machines.get(id)
    }

    pub fn online(&self, id: &str, now: i64) -> bool {
        self.machines.get(id).is_some_and(|machine| {
            machine.joined && now.saturating_sub(machine.last_seen_ms) < ONLINE_MS
        })
    }

    /// Register a machine and give it one code. A machine that already joined
    /// with the same key keeps its name and gets no second code.
    pub fn join(
        &mut self,
        id: &str,
        name: &str,
        platform: &str,
        now: i64,
    ) -> Result<Option<String>, &'static str> {
        let name = normalise(name);
        if name.is_empty() || name.chars().count() > 32 {
            return Err("machine names are 1 to 32 characters");
        }
        if name.starts_with('/') || name.contains(char::is_whitespace) {
            return Err("machine names have no spaces or slashes");
        }
        if self.machines.get(id).is_some_and(|machine| machine.joined) {
            return Ok(None);
        }
        if self
            .machines
            .values()
            .any(|machine| machine.joined && machine.name == name)
        {
            return Err("another machine already uses that name");
        }
        let pending = self
            .machines
            .values()
            .filter(|machine| !machine.joined)
            .count();
        if pending >= MAX_PENDING && !self.machines.contains_key(id) {
            return Err("too many join requests; try again later");
        }
        let seed = (now as u64)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .wrapping_add(id.bytes().map(u64::from).sum::<u64>());
        let mut code = code_for(seed);
        let mut extra = 1u64;
        while self.codes.contains_key(&code) {
            code = code_for(seed.wrapping_add(extra.wrapping_mul(2_654_435_761)));
            extra += 1;
        }
        self.codes.insert(code.clone(), id.to_string());
        self.machines.insert(
            id.to_string(),
            Machine {
                id: id.to_string(),
                name,
                platform: platform.to_string(),
                added_ms: now,
                last_seen_ms: 0,
                code: Some(code.clone()),
                joined: false,
            },
        );
        Ok(Some(code))
    }

    /// The owner sent the code to the bot. Bind it to its machine.
    pub fn approve(&mut self, code: &str, now: i64) -> Result<String, &'static str> {
        let code = code.trim().to_uppercase();
        let Some(id) = self.codes.get(&code).cloned() else {
            return Err("no machine is waiting for that code");
        };
        let Some(machine) = self.machines.get_mut(&id) else {
            return Err("no machine is waiting for that code");
        };
        if machine.joined {
            self.codes.remove(&code);
            return Ok(machine.name.clone());
        }
        machine.joined = true;
        machine.last_seen_ms = now;
        machine.code = None;
        self.codes.remove(&code);
        Ok(machine.name.clone())
    }

    /// The machine asks where it stands. This is also a sign of life.
    pub fn claim(&mut self, id: &str, now: i64) -> Result<(&'static str, String), &'static str> {
        let Some(machine) = self.machines.get_mut(id) else {
            return Err("unknown machine; run `machine join` again");
        };
        let state = if machine.joined {
            machine.last_seen_ms = now;
            "active"
        } else if machine
            .code
            .as_ref()
            .is_some_and(|code| self.codes.contains_key(code))
        {
            "pending"
        } else {
            machine.code = None;
            "expired"
        };
        Ok((state, machine.name.clone()))
    }

    pub fn seen(&mut self, id: &str, now: i64) -> Result<(), &'static str> {
        let Some(machine) = self.machines.get_mut(id) else {
            return Err("unknown machine");
        };
        if !machine.joined {
            return Err("machine is not approved yet");
        }
        machine.last_seen_ms = now;
        Ok(())
    }

    /// Hand the oldest `sent` task to this machine, once.
    pub fn take(&mut self, id: &str, now: i64) -> Result<Option<Task>, &'static str> {
        self.seen(id, now)?;
        let Some(task) = self
            .tasks
            .iter_mut()
            .find(|task| task.machine == id && task.state == "sent")
        else {
            return Ok(None);
        };
        task.state = "running".to_string();
        task.started_ms = Some(now);
        Ok(Some(task.clone()))
    }

    /// Record the machine's answer for a task it was given.
    pub fn finish(
        &mut self,
        id: &str,
        task: i64,
        text: Option<&str>,
        unknown: bool,
        now: i64,
    ) -> Result<String, &'static str> {
        let Some(entry) = self
            .tasks
            .iter_mut()
            .find(|entry| entry.id == task && entry.machine == id)
        else {
            return Err("that task does not belong to this machine");
        };
        if entry.state == "done" {
            return Ok("done".to_string());
        }
        entry.state = if unknown { "unknown" } else { "done" }.to_string();
        entry.finished_ms = Some(now);
        if let Some(text) = text {
            entry.text = Some(text.to_string());
        }
        Ok(entry.state.clone())
    }

    pub fn task_view(&self, task: i64) -> Option<&Task> {
        self.tasks.iter().find(|entry| entry.id == task)
    }

    pub fn recent(&self, id: &str) -> Vec<&Task> {
        let mut tasks: Vec<&Task> = self
            .tasks
            .iter()
            .filter(|task| task.machine == id)
            .collect();
        tasks.reverse();
        tasks.truncate(5);
        tasks
    }

    /// The machine a task goes to, or the plain answer why it cannot go.
    pub fn route(&self, name: Option<&str>, now: i64) -> Result<String, String> {
        match name {
            Some(name) => {
                let wanted = normalise(name);
                let Some(machine) = self
                    .machines
                    .values()
                    .find(|machine| machine.joined && machine.name == wanted)
                else {
                    return Err(format!(
                        "No machine is called {name}. Send /machines to see them."
                    ));
                };
                if !self.online(&machine.id, now) {
                    return Err(format!("{} is offline. Nothing was queued.", machine.name));
                }
                Ok(machine.id.clone())
            }
            None => {
                let online: Vec<&Machine> = self
                    .machines
                    .values()
                    .filter(|machine| machine.joined && self.online(&machine.id, now))
                    .collect();
                match online.len() {
                    1 => Ok(online[0].id.clone()),
                    0 => Err("No machine is online. Send /machines to see them.".to_string()),
                    _ => Err(format!(
                        "More than one machine is online. Name one: {}",
                        online
                            .iter()
                            .map(|machine| format!("@{}", machine.name))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )),
                }
            }
        }
    }

    /// Store a task that is ready to be taken.
    pub fn enqueue(
        &mut self,
        machine: &str,
        prompt: &str,
        chat: i64,
        thread: Option<i32>,
        now: i64,
    ) -> Task {
        self.next_task += 1;
        let task = Task {
            id: self.next_task,
            machine: machine.to_string(),
            prompt: prompt.to_string(),
            chat,
            thread,
            state: "sent".to_string(),
            created_ms: now,
            started_ms: None,
            finished_ms: None,
            text: None,
        };
        self.tasks.push(task.clone());
        if self.tasks.len() > MAX_TASKS {
            self.tasks.remove(0);
        }
        task
    }

    pub fn machines_view(&self, now: i64) -> String {
        if self.machines.is_empty() {
            return "No machines yet. Run `coconutclaw machine join` on one.".to_string();
        }
        let mut lines = Vec::new();
        for machine in self.machines.values() {
            if machine.joined {
                let state = if self.online(&machine.id, now) {
                    "online".to_string()
                } else if machine.last_seen_ms == 0 {
                    "not seen yet".to_string()
                } else {
                    format!(
                        "offline, last seen {} min ago",
                        (now - machine.last_seen_ms) / 60_000
                    )
                };
                lines.push(format!(
                    "{} ({}): {}",
                    machine.name, machine.platform, state
                ));
            } else {
                lines.push(format!("{}: waiting for a code", machine.name));
            }
        }
        lines.join("\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn joined(name: &str) -> (Registry, String) {
        let mut registry = Registry::default();
        let id = format!("{name:0>8}");
        let code = registry
            .join(&id, name, "windows-x86_64", 0)
            .unwrap()
            .unwrap();
        registry.approve(&code, 10).unwrap();
        (registry, id)
    }

    #[test]
    fn a_join_gives_one_code_and_the_owner_binds_it() {
        let mut registry = Registry::default();
        let code = registry
            .join("aa", "office-mac", "macos-aarch64", 0)
            .unwrap()
            .unwrap();
        assert_eq!(code.len(), 6);
        assert_eq!(registry.claim("aa", 1).unwrap().0, "pending");
        assert_eq!(registry.approve(&code, 2).unwrap(), "office-mac");
        assert_eq!(registry.claim("aa", 3).unwrap().0, "active");
        assert_eq!(
            registry.approve(&code, 4),
            Err("no machine is waiting for that code")
        );
    }

    #[test]
    fn a_join_code_expires_after_it_is_dropped() {
        let mut registry = Registry::default();
        registry.join("aa", "mac", "macos", 0).unwrap().unwrap();
        registry.codes.clear();
        assert_eq!(registry.claim("aa", 5).unwrap().0, "expired");
    }

    #[test]
    fn two_machines_cannot_share_a_name() {
        let (mut registry, _) = joined("mac");
        assert_eq!(
            registry.join("bb", "MAC", "linux", 0),
            Err("another machine already uses that name")
        );
    }

    #[test]
    fn a_task_goes_to_the_machine_it_names_and_nowhere_else() {
        let (mut registry, mac) = joined("mac");
        let (_, pc) = {
            let code = registry.join("bb", "pc", "linux", 0).unwrap().unwrap();
            registry.approve(&code, 1).unwrap();
            ((), "bb".to_string())
        };
        registry.seen(&mac, 100).unwrap();
        registry.seen(&pc, 100).unwrap();
        let target = registry.route(Some("mac"), 200).unwrap();
        assert_eq!(target, mac);
        let task = registry.enqueue(&target, "run the tests", 7, Some(3), 200);
        assert!(registry.take(&pc, 300).unwrap().is_none());
        let handed = registry.take(&mac, 300).unwrap().unwrap();
        assert_eq!(handed.id, task.id);
        assert_eq!(handed.state, "running");
    }

    #[test]
    fn a_task_is_never_handed_out_twice() {
        let (mut registry, mac) = joined("mac");
        registry.seen(&mac, 100).unwrap();
        registry.enqueue(&mac, "one", 1, None, 100);
        assert!(registry.take(&mac, 200).unwrap().is_some());
        assert!(registry.take(&mac, 300).unwrap().is_none());
        assert!(registry.take(&mac, 3_600_000).unwrap().is_none());
    }

    #[test]
    fn an_offline_machine_is_told_plainly_and_nothing_is_queued() {
        let (mut registry, mac) = joined("mac");
        registry.seen(&mac, 100).unwrap();
        let answer = registry
            .route(Some("mac"), 100 + ONLINE_MS + 1)
            .unwrap_err();
        assert_eq!(answer, "mac is offline. Nothing was queued.");
        assert!(registry.tasks.is_empty());
    }

    #[test]
    fn plain_text_needs_exactly_one_online_machine() {
        let (mut registry, mac) = joined("mac");
        assert_eq!(
            registry.route(None, 100_000).unwrap_err(),
            "No machine is online. Send /machines to see them."
        );
        registry.seen(&mac, 100_000).unwrap();
        assert_eq!(registry.route(None, 120).unwrap(), mac);
        let code = registry.join("bb", "pc", "linux", 0).unwrap().unwrap();
        registry.approve(&code, 100).unwrap();
        registry.seen("bb", 120).unwrap();
        assert!(registry.route(None, 130).unwrap_err().contains("@mac, @pc"));
    }

    #[test]
    fn an_unknown_name_is_not_a_silent_default() {
        let (mut registry, mac) = joined("mac");
        registry.seen(&mac, 100).unwrap();
        let answer = registry.route(Some("office"), 110).unwrap_err();
        assert!(answer.contains("No machine is called office"));
    }

    #[test]
    fn a_result_finishes_only_its_own_task() {
        let (mut registry, mac) = joined("mac");
        registry.seen(&mac, 100).unwrap();
        let task = registry.enqueue(&mac, "one", 1, None, 100);
        registry.take(&mac, 200).unwrap();
        assert_eq!(
            registry.finish("bb", task.id, Some("x"), false, 300),
            Err("that task does not belong to this machine")
        );
        assert_eq!(
            registry.finish(&mac, task.id, Some("the reply"), false, 300),
            Ok("done".to_string())
        );
        assert_eq!(
            registry.task_view(task.id).unwrap().text.as_deref(),
            Some("the reply")
        );
        assert_eq!(
            registry.finish(&mac, task.id, None, true, 400),
            Ok("done".to_string())
        );
    }

    #[test]
    fn a_lost_result_leaves_the_task_running_and_unretried() {
        let (mut registry, mac) = joined("mac");
        registry.seen(&mac, 100).unwrap();
        let task = registry.enqueue(&mac, "one", 1, None, 100);
        registry.take(&mac, 200).unwrap();
        assert_eq!(registry.task_view(task.id).unwrap().state, "running");
        assert!(registry.take(&mac, 500).unwrap().is_none());
    }
}
