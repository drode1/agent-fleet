use std::path::Path;

fn workflow() -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join(".github/workflows/rust.yml"),
    )
    .unwrap()
}

fn macos_job(text: &str) -> &str {
    let at = text.find("\n  build-macos:\n").expect("build-macos job");
    let rest = &text[at + 1..];
    let end = rest
        .match_indices('\n')
        .map(|(i, _)| i + 1)
        .find(|&line| {
            let text = &rest[line..];
            text.starts_with("  ")
                && text
                    .as_bytes()
                    .get(2)
                    .is_some_and(|c| c.is_ascii_alphabetic())
        })
        .unwrap_or(rest.len());
    &rest[..end]
}

fn step<'a>(job: &'a str, name: &str) -> &'a str {
    let (_, step) = job
        .split_once(&format!("- name: {name}\n"))
        .unwrap_or_else(|| panic!("build-macos step {name}"));
    step.split("\n    - name:").next().unwrap()
}

#[test]
fn macos_ci_avoids_the_starved_arm64_pool_cancels_superseded_runs_and_bounds_work() {
    let text = workflow();
    assert!(
        text.contains(
            "concurrency:\n  group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}\n  cancel-in-progress: ${{ github.event_name == 'pull_request' }}"
        ),
        "superseded runs must not keep competing for macOS runners"
    );
    let macos = macos_job(&text);
    let runner = macos
        .lines()
        .find_map(|l| l.trim().strip_prefix("runs-on:"))
        .map(str::trim)
        .expect("build-macos runs-on");
    assert_eq!(
        runner, "macos-26-intel",
        "the macOS leg uses the Intel pool while arm64 runner acquisition is unreliable"
    );
    let before_steps = macos
        .split_once("\n    steps:\n")
        .map(|(before, _)| before)
        .expect("build-macos steps");
    assert!(
        before_steps
            .lines()
            .any(|line| line == "    timeout-minutes: 25"),
        "the macOS job itself is bounded so an unlisted step cannot hold a scarce runner"
    );
    assert!(
        !macos
            .lines()
            .any(|line| line.trim().starts_with("run: cargo build")),
        "cargo test already builds the crate; a separate build wastes scarce macOS runner time"
    );
    for name in ["Clippy", "Run tests"] {
        assert!(
            step(macos, name)
                .lines()
                .any(|line| line.trim() == "timeout-minutes: 15"),
            "a hung macOS {name} step is bounded instead of holding a scarce runner"
        );
    }
}
