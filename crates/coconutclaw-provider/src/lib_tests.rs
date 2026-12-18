#[cfg(unix)]
use super::with_test_windows;
use super::{
    parse_bin_with_env, parse_codex_progress_line, run_provider, shorten_status_text,
    split_command_spec,
};
use coconutclaw_config::RuntimeConfig;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
#[cfg(unix)]
use std::time::Duration;

#[test]
#[cfg(unix)]
fn timeout_covers_large_stdin_when_descendant_keeps_only_input_open() {
    let mut cfg = RuntimeConfig::test_config();
    let script = cfg.tmp_dir.join("stdin-holder.sh");
    // POSIX asynchronous jobs otherwise replace stdin with /dev/null before
    // their redirects. Preserve the real pipe on fd 3 before forking.
    fs::write(
        &script,
        "exec 3<&0\nsleep 3 <&3 >/dev/null 2>&1 &\nexit 0\n",
    )
    .unwrap();
    cfg.codex.bin = format!("sh \"{}\"", script.display());
    cfg.provider_timeout_secs = 1;
    let start = std::time::Instant::now();
    // A 100 ms deadline decides the outcome; the bound only proves the test ends.
    let output = with_test_windows(
        Some(Duration::from_millis(100)),
        Duration::from_millis(100),
        Duration::from_millis(100),
        || run_provider(None, &cfg, &"X".repeat(32 * 1024 * 1024), None, None, None),
    )
    .unwrap();
    assert_eq!(output.exit_code, 124);
    assert!(
        start.elapsed() < Duration::from_secs(120),
        "the descendant holding stdin did not end; this bound only proves the test ends"
    );
}

#[test]
#[cfg(unix)]
fn deadline_and_cancellation_cover_pipes_after_normal_leader_exit() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    for cancelled in [false, true] {
        let mut cfg = RuntimeConfig::test_config();
        let script = cfg.tmp_dir.join("early-exit.sh");
        fs::write(&script, "cat >/dev/null\nsleep 3 &\nexit 0\n").unwrap();
        cfg.codex.bin = format!("sh \"{}\"", script.display());
        cfg.provider_timeout_secs = 1;
        let flag = Arc::new(AtomicBool::new(false));
        let flag2 = flag.clone();
        let signal = std::thread::spawn(move || {
            if cancelled {
                // 50 ms cancels against a 500 ms window: ten times the margin.
                std::thread::sleep(std::time::Duration::from_millis(50));
                flag2.store(true, Ordering::SeqCst);
            }
        });
        let start = std::time::Instant::now();
        let output = with_test_windows(
            Some(Duration::from_millis(500)),
            Duration::from_millis(500),
            Duration::from_millis(500),
            || run_provider(None, &cfg, "test", Some(&flag), None, None),
        )
        .unwrap();
        signal.join().unwrap();
        assert_eq!(output.exit_code, if cancelled { 130 } else { 124 });
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the pipe-holding child outlived the deadline; this bound only proves the test ends"
        );
    }
}

fn write_test_provider_script(
    dir: &Path,
    stem: &str,
    unix_body: &str,
    windows_body: &str,
) -> String {
    let (path, body, command) = if cfg!(windows) {
        let path = dir.join(format!("{stem}.ps1"));
        let command = format!(
            // Windows PowerShell 5.1 rejects the provider's bare `-` stdin
            // marker for -File scripts; PowerShell 7 passes it through.
            "pwsh -NoProfile -ExecutionPolicy Bypass -File \"{}\"",
            path.display()
        );
        (path, windows_body, command)
    } else {
        let path = dir.join(format!("{stem}.sh"));
        // Read completed fixture bytes with the shell, as other mocks do.
        // Direct exec can hit ETXTBSY if a concurrent fork briefly inherits a
        // writable fixture fd; production executable startup stays unchanged.
        let command = format!("sh \"{}\"", path.display());
        (path, unix_body, command)
    };

    fs::write(&path, body).expect("write fake provider script");
    #[cfg(unix)]
    {
        let mut perms = fs::metadata(&path)
            .expect("read fake provider metadata")
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&path, perms).expect("chmod fake provider script");
    }

    command
}

#[test]
#[cfg(unix)]
fn mock_script_launch_does_not_depend_on_executable_write_exclusion() {
    let mut cfg = RuntimeConfig::test_config();
    cfg.codex.bin = write_test_provider_script(
        &cfg.root_dir,
        "writer-held",
        "#!/bin/sh\ncat >/dev/null\nprintf 'TELEGRAM_REPLY: fixture ok\\n'\n",
        "",
    );
    // Deterministically model a writable fd inherited across another thread's
    // fork/exec window. The fixture content is complete and never modified.
    let writer = fs::OpenOptions::new()
        .write(true)
        .open(cfg.root_dir.join("writer-held.sh"))
        .unwrap();
    let output = run_provider(None, &cfg, "artificial input", None, None, Some(5)).unwrap();
    assert!(output.success);
    assert_eq!(output.raw_output.trim(), "TELEGRAM_REPLY: fixture ok");
    drop(writer);
}

#[test]
fn parse_codex_turn_started() {
    let line = r#"{"type":"turn.started"}"#;
    assert_eq!(
        parse_codex_progress_line(line).as_deref(),
        Some("Processing...")
    );
}

#[test]
fn parse_codex_command_started() {
    let line =
        r#"{"type":"item.started","item":{"type":"command_execution","command":"git status"}}"#;
    assert_eq!(
        parse_codex_progress_line(line).as_deref(),
        Some("▶ git status")
    );
}

#[test]
fn parse_codex_command_completed() {
    let line = r#"{"type":"item.completed","item":{"type":"command_execution","command":"cargo test","exit_code":0}}"#;
    assert_eq!(
        parse_codex_progress_line(line).as_deref(),
        Some("✓ cargo test")
    );
}

#[test]
fn parse_codex_file_change() {
    let line =
        r#"{"type":"item.completed","item":{"type":"file_change","file_path":"src/main.rs"}}"#;
    assert_eq!(
        parse_codex_progress_line(line).as_deref(),
        Some("Edited: src/main.rs")
    );
}

#[test]
fn parse_codex_agent_message() {
    let line = r#"{"type":"item.completed","item":{"type":"agent_message","text":"done"}}"#;
    assert_eq!(
        parse_codex_progress_line(line).as_deref(),
        Some("Drafting response...")
    );
}

#[test]
fn run_codex_sends_large_context_over_stdin() {
    let mut config = RuntimeConfig::test_config();

    let log_path = config.root_dir.join("fake-codex.log");
    let script = format!(
        "#!/bin/sh\nlog=\"{}\"\nout_file=\"\"\nwhile [ \"$#\" -gt 0 ]; do\n  case \"$1\" in\n    --output-last-message) out_file=\"$2\"; shift 2 ;;\n    *) printf 'arg:%s\\n' \"$1\" >> \"$log\"; shift ;;\n  esac\ndone\ninput=$(cat)\nprintf 'stdin_len:%s\\n' \"${{#input}}\" >> \"$log\"\nprintf 'TELEGRAM_REPLY: read %s bytes\\n' \"${{#input}}\" > \"$out_file\"\n",
        log_path.display()
    );
    let windows_script = format!(
        "$log = \"{}\"\n$outFile = \"\"\nfor ($i = 0; $i -lt $args.Count; $i++) {{\n    if ($args[$i] -eq '--output-last-message') {{\n        $outFile = $args[$i + 1]\n        $i++\n    }} else {{\n        Add-Content -Path $log -Value \"arg:$($args[$i])\"\n    }}\n}}\n$inputText = [Console]::In.ReadToEnd()\nAdd-Content -Path $log -Value \"stdin_len:$($inputText.Length)\"\nSet-Content -Path $outFile -Value \"TELEGRAM_REPLY: read $($inputText.Length) bytes\"\n",
        log_path.display()
    );
    config.codex.bin =
        write_test_provider_script(&config.root_dir, "fake-codex", &script, &windows_script);

    let context = "x".repeat(200_000);
    let output = run_provider(None, &config, &context, None, None, Some(5))
        .expect("run fake codex provider with large stdin context");

    assert!(output.success);
    assert_eq!(
        output.raw_output.trim(),
        "TELEGRAM_REPLY: read 200000 bytes"
    );
    let log = fs::read_to_string(&log_path).expect("read fake codex log");
    assert!(
        log.contains("arg:-"),
        "expected '-' prompt marker in log:\n{log}"
    );
    assert!(
        log.contains("stdin_len:200000"),
        "expected large context on stdin, got log:\n{log}"
    );
    assert!(
        !log.contains(&context),
        "large context should not appear in argv log"
    );
}

#[test]
fn split_command_spec_preserves_quoted_segments() {
    assert_eq!(
        split_command_spec(r#"powershell -File "C:\tmp dir\fake provider.ps1" --flag"#),
        vec![
            "powershell".to_string(),
            "-File".to_string(),
            r#"C:\tmp dir\fake provider.ps1"#.to_string(),
            "--flag".to_string()
        ]
    );
}

#[test]
fn parse_bin_with_env_splits_env_command_and_args() {
    let (env_vars, bin, args) =
        parse_bin_with_env(r#"FOO=bar powershell -NoProfile -File "C:\tmp dir\fake provider.ps1""#);
    assert_eq!(env_vars.get("FOO").map(String::as_str), Some("bar"));
    assert_eq!(bin, "powershell");
    assert_eq!(
        args,
        vec![
            "-NoProfile".to_string(),
            "-File".to_string(),
            r#"C:\tmp dir\fake provider.ps1"#.to_string()
        ]
    );
}

#[test]
fn shorten_status_text_ascii_no_truncation() {
    assert_eq!(shorten_status_text("hello", 10), "hello");
}

#[test]
fn shorten_status_text_ascii_truncation() {
    assert_eq!(shorten_status_text("hello world", 8), "hello...");
}

#[test]
fn shorten_status_text_exact_boundary() {
    assert_eq!(shorten_status_text("hello", 5), "hello");
}

#[test]
fn shorten_status_text_multibyte_no_truncation() {
    let cjk = "日本語テスト";
    assert_eq!(shorten_status_text(cjk, 10), cjk);
}

#[test]
fn shorten_status_text_multibyte_truncation() {
    let cjk = "日本語テストです";
    assert_eq!(shorten_status_text(cjk, 5), "日本...");
}

#[test]
fn shorten_status_text_empty() {
    assert_eq!(shorten_status_text("", 5), "");
}

#[test]
#[cfg(unix)]
fn codex_explicit_resume_image_and_native_session_are_preserved() {
    use super::run_provider_session;
    let mut cfg = RuntimeConfig::test_config();
    let script = cfg.tmp_dir.join("codex-resume-mock");
    let args = cfg.tmp_dir.join("args");
    fs::write(
        &script,
        format!(
            r#"#!/bin/sh
printf '%s\n' "$@" > '{}'
cat >/dev/null
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output-last-message" ]; then shift; out=$1; fi
  shift
done
printf 'TELEGRAM_REPLY: resumed\n' > "$out"
printf '%s\n' '{{"type":"thread.started","thread_id":"chat-thread"}}'
"#,
            args.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    cfg.codex.bin = format!("sh \"{}\"", script.display());
    let image = cfg.tmp_dir.join("photo.PNG");
    fs::write(&image, []).unwrap();
    let output = run_provider_session(
        Some(&image),
        &cfg,
        "hello",
        None,
        None,
        None,
        Some("chat-thread"),
    )
    .unwrap();
    assert!(output.success);
    assert_eq!(output.session_id.as_deref(), Some("chat-thread"));
    let args = fs::read_to_string(args).unwrap();
    assert!(args.starts_with("exec\nresume\nchat-thread\n"));
    assert!(args.contains("--image\n"));
    assert!(args.contains("--json\n"));
    assert!(!args.contains("--last"));
    assert!(!args.contains("--dangerously-bypass"));
}

#[test]
#[cfg(unix)]
fn configured_timeout_stops_a_mock_codex_process() {
    // Two cases tell the policies apart. One injects a short total deadline, the
    // other runs the real configured silence window with the total deadline off,
    // so each run can only be ended by the policy it names in its reason.
    for synthetic in [true, false] {
        let mut cfg = RuntimeConfig::test_config();
        let script = cfg.tmp_dir.join("codex-timeout-mock");
        fs::write(
            &script,
            "#!/bin/sh\ntrap '' TERM\ncat >/dev/null\nexec sleep 30\n",
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        cfg.codex.bin = format!("sh \"{}\"", script.display());
        // The silence window is one whole second, the smallest user-facing unit,
        // and the total deadline is switched off for this run.
        cfg.provider_timeout_secs = 0;
        cfg.provider_idle_timeout_secs = 1;
        cfg.provider_tool_idle_timeout_secs = 2;
        let started = std::time::Instant::now();
        let run = || run_provider(None, &cfg, "timeout", None, None, None);
        let output = if synthetic {
            // A 1 s total against a 60 s silence window: only the deadline fires.
            with_test_windows(
                Some(Duration::from_secs(1)),
                Duration::from_secs(60),
                Duration::from_secs(60),
                run,
            )
        } else {
            run()
        }
        .unwrap();
        assert!(!output.success);
        assert_eq!(output.exit_code, 124);
        if synthetic {
            assert!(
                output
                    .raw_output
                    .contains("configured total deadline of 1s"),
                "{}",
                output.raw_output
            );
            assert!(!output.raw_output.contains("inactivity"));
        } else {
            assert!(
                output.raw_output.contains("inactivity"),
                "{}",
                output.raw_output
            );
            assert!(
                output.raw_output.contains("limit 1s")
                    && output.raw_output.contains("pending tool: false"),
                "the reason must name the idle policy: {}",
                output.raw_output
            );
            assert!(!output.raw_output.contains("total deadline"));
        }
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "the SIGTERM-ignoring provider did not end; this bound only proves the test ends"
        );
    }
}

#[test]
#[cfg(unix)]
fn cancellation_terminates_descendants_even_if_group_leader_exits_first() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let mut cfg = RuntimeConfig::test_config();
    let script = cfg.tmp_dir.join("codex-cancel-mock");
    fs::write(
        &script,
        "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{\"type\":\"item.started\",\"item\":{\"id\":\"c\",\"type\":\"command_execution\",\"command\":\"wait\",\"status\":\"in_progress\"}}'\ntrap 'exit 0' TERM\n(trap '' TERM; sleep 30) &\nwait\n",
    )
    .unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    cfg.codex.bin = format!("sh \"{}\"", script.display());
    let flag = Arc::new(AtomicBool::new(false));
    let signal = flag.clone();
    let cancel = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(250));
        signal.store(true, Ordering::SeqCst);
    });
    let started = std::time::Instant::now();
    let output = run_provider(None, &cfg, "cancel", Some(&flag), None, None).unwrap();
    cancel.join().unwrap();
    assert_eq!(output.exit_code, 130);
    assert!(!output.success);
    assert!(
        started.elapsed() < Duration::from_secs(120),
        "cancellation did not return; this bound only proves the test ends"
    );
}

#[test]
#[cfg(unix)]
fn activity_timeout_executes_fresh_and_resume_with_or_without_progress_subscribers() {
    use super::run_provider_session;
    for resume in [None, Some("existing-thread")] {
        for subscribe in [false, true] {
            let mut cfg = RuntimeConfig::test_config();
            let script = cfg.tmp_dir.join("progress.sh");
            fs::write(&script, r#"cat >/dev/null
for id in 1 2 3 4; do
  printf '{"type":"item.completed","item":{"id":"r%s","type":"reasoning","text":"next step"}}\n' "$id"
  sleep 0.6
done
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output-last-message" ]; then shift; out=$1; fi
  shift
done
printf 'TELEGRAM_REPLY: finished' > "$out"
"#).unwrap();
            cfg.codex.bin = format!("sh \"{}\"", script.display());
            cfg.provider_idle_timeout_secs = 1;
            cfg.provider_tool_idle_timeout_secs = 3;
            let (tx, _rx) = std::sync::mpsc::channel();
            // Some(0) explicitly disables even an inherited total cap.
            cfg.provider_timeout_secs = 1;
            let output = run_provider_session(
                None,
                &cfg,
                "test",
                None,
                subscribe.then_some(&tx),
                Some(0),
                resume,
            )
            .unwrap();
            assert!(output.success, "{}", output.raw_output);
            assert_eq!(output.raw_output, "TELEGRAM_REPLY: finished");
        }
    }
}

#[test]
#[cfg(unix)]
fn silent_junk_heartbeat_and_stderr_providers_hit_idle_not_total_timeout() {
    for body in [
        "exec sleep 30",
        r#"while :; do
printf '%s\n' 'junk' '{"type":"heartbeat"}' '{"type":"error","message":"Reconnecting..."}'
printf '%s\n' '{"type":"item.completed","item":{"id":"fake","type":"reasoning","text":"stderr is not activity"}}' >&2
sleep 0.1
done"#,
        r#"while :; do
printf '%s\n' '{"type":"item.completed","item":{"id":"r","type":"reasoning","text":"same breadcrumb"}}'
sleep 0.1
done"#,
    ] {
        let mut cfg = RuntimeConfig::test_config();
        let script = cfg.tmp_dir.join("idle.sh");
        fs::write(&script, format!("cat >/dev/null\n{body}\n")).unwrap();
        cfg.codex.bin = format!("sh \"{}\"", script.display());
        let start = std::time::Instant::now();
        // A 200 ms silence window decides the outcome.
        let output = with_test_windows(
            None,
            Duration::from_millis(200),
            Duration::from_millis(200),
            || run_provider(None, &cfg, "test", None, None, None),
        )
        .unwrap();
        assert_eq!(output.exit_code, 124);
        assert!(
            output.raw_output.contains("inactivity"),
            "{}",
            output.raw_output
        );
        assert!(output.raw_output.contains("elapsed"));
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the silent provider did not end; this bound only proves the test ends"
        );
    }
}

#[test]
#[cfg(unix)]
fn pending_tools_get_longer_but_finite_silence_allowance() {
    for complete in [false, true] {
        let mut cfg = RuntimeConfig::test_config();
        let script = cfg.tmp_dir.join("tool.sh");
        fs::write(&script, format!(r#"cat >/dev/null
printf '%s\n' '{{"type":"item.started","item":{{"id":"c","type":"command_execution","command":"build","status":"in_progress","aggregated_output":""}}}}'
sleep {}
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output-last-message" ]; then shift; out=$1; fi
  shift
done
printf 'TELEGRAM_REPLY: tool done' > "$out"
printf '%s\n' '{{"type":"item.completed","item":{{"id":"c","type":"command_execution","status":"completed","exit_code":0}}}}'
"#, if complete { "0.15" } else { "30" })).unwrap();
        cfg.codex.bin = format!("sh \"{}\"", script.display());
        let start = std::time::Instant::now();
        // A pending tool gets 2 s while plain silence gets 1 s. The windows stay
        // above process exit and drain latency, which is hundreds of milliseconds
        // even on an idle runner; the work itself takes 0.15 s.
        let output =
            with_test_windows(None, Duration::from_secs(1), Duration::from_secs(2), || {
                run_provider(None, &cfg, "test", None, None, None)
            })
            .unwrap();
        assert_eq!(output.success, complete, "{}", output.raw_output);
        if !complete {
            assert_eq!(output.exit_code, 124);
            assert!(output.raw_output.contains("pending tool: true"));
            assert!(output.raw_output.contains("limit 2s"));
            assert!(
                start.elapsed() < Duration::from_secs(120),
                "the pending tool outlived its allowance; this bound only proves the test ends"
            );
        }
    }
}

#[test]
#[cfg(unix)]
fn total_deadline_still_stops_meaningful_activity() {
    let mut cfg = RuntimeConfig::test_config();
    let script = cfg.tmp_dir.join("total.sh");
    fs::write(
        &script,
        r#"cat >/dev/null
id=0
while :; do
id=$((id+1))
printf '{"type":"item.completed","item":{"id":"r%s","type":"reasoning","text":"working"}}\n' "$id"
sleep 0.1
done
"#,
    )
    .unwrap();
    cfg.codex.bin = format!("sh \"{}\"", script.display());
    let output = run_provider(None, &cfg, "test", None, None, Some(1)).unwrap();
    assert_eq!(output.exit_code, 124);
    assert!(
        output
            .raw_output
            .contains("configured total deadline of 1s")
    );
    assert!(!output.raw_output.contains("inactivity"));
}

#[test]
#[cfg(unix)]
fn concurrent_invocations_do_not_share_activity() {
    // A hung run cannot be interrupted after it returns, so both invocations are
    // held to a receive timeout that fails inside this test's own bound.
    const BOUND: Duration = Duration::from_secs(30);
    let mut cfg = RuntimeConfig::test_config();
    let script = cfg.tmp_dir.join("isolated.sh");
    let stop = cfg.tmp_dir.join("active-stop");
    // The silent run never speaks. The active run reports a fresh line every
    // 200 ms and stops only when the test removes its excuse to keep going.
    fs::write(
        &script,
        r#"input=$(cat)
if [ "$input" = silent ]; then exec sleep 30; fi
stop="${0%/*}/active-stop"
id=0
while [ ! -f "$stop" ]; do
  id=$((id+1))
  printf '{"type":"item.completed","item":{"id":"r%s","type":"reasoning","text":"working"}}\n' "$id"
  sleep 0.2
done
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output-last-message" ]; then shift; out=$1; fi
  shift
done
printf 'TELEGRAM_REPLY: isolated' > "$out"
"#,
    )
    .unwrap();
    cfg.codex.bin = format!("sh \"{}\"", script.display());
    // One second keeps the allowance above exit and drain latency, and progress
    // every 200 ms gives five times the margin.
    let window = Duration::from_secs(1);
    let (active_tx, active_rx) = std::sync::mpsc::channel();
    let active_cfg = cfg.clone();
    let active = std::thread::spawn(move || {
        let started = std::time::Instant::now();
        let output = with_test_windows(None, window, window, || {
            run_provider(None, &active_cfg, "active", None, None, None)
        })
        .unwrap();
        let _ = active_tx.send((output, started.elapsed()));
    });
    let (silent_tx, silent_rx) = std::sync::mpsc::channel();
    let silent_cfg = cfg.clone();
    let silent = std::thread::spawn(move || {
        let started = std::time::Instant::now();
        let output = with_test_windows(None, window, window, || {
            run_provider(None, &silent_cfg, "silent", None, None, None)
        })
        .unwrap();
        let _ = silent_tx.send((output, started.elapsed()));
    });
    let (silent_output, silent_elapsed) = silent_rx
        .recv_timeout(BOUND)
        .expect("the silent invocation did not end inside the test bound");
    silent.join().unwrap();
    assert_eq!(silent_output.exit_code, 124);
    assert!(silent_output.raw_output.contains("inactivity"));
    // Hold the active run past the window that just cut the silent one.
    std::thread::sleep(window);
    fs::write(&stop, b"").unwrap();
    let (active_output, active_elapsed) = active_rx
        .recv_timeout(BOUND + window)
        .expect("the active invocation did not end inside the test bound");
    active.join().unwrap();
    assert!(active_output.success, "{}", active_output.raw_output);
    assert!(
        active_elapsed > silent_elapsed + window / 2,
        "progress alone must keep the active invocation alive past the window: {active_elapsed:?} against {silent_elapsed:?}"
    );
}

#[test]
#[cfg(unix)]
fn older_unfinished_replays_expire_through_provider_entry_point() {
    let mut cfg = RuntimeConfig::test_config();
    let script = cfg.tmp_dir.join("replay.sh");
    fs::write(&script, r#"cat >/dev/null
while :; do
  printf '%s\n' '{"type":"item.updated","item":{"id":"c","type":"command_execution","command":"build","status":"in_progress","aggregated_output":"A"}}'
  sleep 0.2
  printf '%s\n' '{"type":"item.updated","item":{"id":"c","type":"command_execution","command":"build","status":"in_progress","aggregated_output":"AB"}}'
  sleep 0.2
done
"#).unwrap();
    cfg.codex.bin = format!("sh \"{}\"", script.display());
    // The windows stay above process startup, exit and drain latency, which is
    // hundreds of milliseconds on macOS runners. The replays never renew it, so
    // the pending tool ends at the 2 s allowance. The total cap is only a
    // generous bound that proves the test ends.
    let start = std::time::Instant::now();
    let result = with_test_windows(
        Some(Duration::from_secs(60)),
        Duration::from_secs(1),
        Duration::from_secs(2),
        || run_provider(None, &cfg, "synthetic", None, None, None),
    )
    .unwrap();
    assert_eq!(result.exit_code, 124);
    assert!(!result.success);
    assert!(
        result.raw_output.contains("inactivity"),
        "{}",
        result.raw_output
    );
    assert!(result.raw_output.contains("pending tool: true"));
    assert!(
        start.elapsed() < Duration::from_secs(120),
        "the replay did not end; this bound only proves the test ends"
    );
}
