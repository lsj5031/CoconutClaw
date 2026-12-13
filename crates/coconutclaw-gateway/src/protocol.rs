//! Bodies that cross between the Worker and a machine.
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug)]
pub struct JoinRequest {
    pub machine_id: String,
    pub name: String,
    pub platform: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct MachineRequest {
    pub machine_id: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct PollRequest {
    pub machine_id: String,
    #[serde(default)]
    pub now_ms: i64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct ResultRequest {
    pub machine_id: String,
    pub task: i64,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub state: String,
}
