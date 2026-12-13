//! What a Telegram message asks for. Plain data, so it is tested natively.

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Approve(String),
    Machines,
    Task {
        machine: Option<String>,
        prompt: String,
    },
    Result(i64),
    Help,
}

const HELP: &str = "Send a task with @name, or /task name text.\n/machines lists machines and their state.\n/result 12 shows a task.\n/join CODE accepts a new machine.";

pub fn help() -> &'static str {
    HELP
}

fn is_code(text: &str) -> bool {
    text.len() == 6 && text.chars().all(|c| c.is_ascii_alphanumeric())
}

pub fn parse(text: &str) -> Command {
    let text = text.trim();
    if let Some(rest) = text.strip_prefix('/') {
        let (head, rest) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
        let rest = rest.trim();
        return match head.to_ascii_lowercase().as_str() {
            "join" | "start" if !rest.is_empty() => Command::Approve(rest.to_string()),
            "join" | "start" => Command::Help,
            "machines" | "nodes" => Command::Machines,
            "result" => match rest.split_whitespace().next() {
                Some(id) => id.parse().map_or(Command::Help, Command::Result),
                None => Command::Help,
            },
            "task" => match rest.split_once(char::is_whitespace) {
                Some((name, prompt)) if !prompt.trim().is_empty() => Command::Task {
                    machine: Some(name.to_string()),
                    prompt: prompt.trim().to_string(),
                },
                _ => Command::Help,
            },
            "help" => Command::Help,
            _ => Command::Help,
        };
    }
    if let Some(rest) = text.strip_prefix('@')
        && let Some((name, prompt)) = rest.split_once(char::is_whitespace)
        && !prompt.trim().is_empty()
    {
        return Command::Task {
            machine: Some(name.to_string()),
            prompt: prompt.trim().to_string(),
        };
    }
    if is_code(text) {
        return Command::Approve(text.to_uppercase());
    }
    Command::Task {
        machine: None,
        prompt: text.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_comes_before_the_task() {
        assert_eq!(
            parse("@office-mac run the tests"),
            Command::Task {
                machine: Some("office-mac".into()),
                prompt: "run the tests".into()
            }
        );
        assert_eq!(
            parse("/task office-mac run the tests"),
            Command::Task {
                machine: Some("office-mac".into()),
                prompt: "run the tests".into()
            }
        );
    }

    #[test]
    fn plain_text_is_a_task_with_no_name() {
        assert_eq!(
            parse("run the tests"),
            Command::Task {
                machine: None,
                prompt: "run the tests".into()
            }
        );
    }

    #[test]
    fn a_bare_code_joins_and_so_does_a_deep_link() {
        assert_eq!(parse("ab7k2m"), Command::Approve("AB7K2M".into()));
        assert_eq!(parse("/start ab7k2m"), Command::Approve("ab7k2m".into()));
        assert_eq!(parse("/join ab7k2m"), Command::Approve("ab7k2m".into()));
    }

    #[test]
    fn the_lists_and_results_read_back() {
        assert_eq!(parse("/machines"), Command::Machines);
        assert_eq!(parse("/result 12"), Command::Result(12));
        assert_eq!(parse("/result"), Command::Help);
        assert_eq!(parse("/nothing"), Command::Help);
    }

    #[test]
    fn a_named_task_needs_both_parts() {
        assert_eq!(
            parse("@office-mac"),
            Command::Task {
                machine: None,
                prompt: "@office-mac".into()
            }
        );
        assert_eq!(parse("/task"), Command::Help);
    }
}
