//! Corrupt evolution state must error, never silently reset fields
//! to 0/None — in particular a corrupt `consumed` timestamp must not
//! resurrect a spent single-use gate approval.

use std::path::PathBuf;
use vazi_evolution::state::{EvolutionState, GateApproval, EVOLUTION_FILE};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-evo-state-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn corrupt_fields_error_instead_of_defaulting() {
    let dir = temp_dir("corrupt");
    let mut state = EvolutionState::default();
    state.approvals.push(GateApproval {
        evidence_id: "ev1".into(),
        change_hash: "abc".into(),
        baseline_revision: Some(3),
        approver: "admin".into(),
        approved_at_micros: 100,
        consumed_at_micros: Some(200),
    });
    state.save(&dir).unwrap();
    let loaded = EvolutionState::load(&dir).unwrap();
    assert_eq!(loaded.approvals[0].consumed_at_micros, Some(200));

    let good = std::fs::read_to_string(dir.join(EVOLUTION_FILE)).unwrap();
    for bad in [
        // Corrupt consumed -> must not become None (re-approval).
        good.replace("\t200\n", "\tgarbage\n"),
        // Corrupt baseline / approved_at / seq.
        good.replace("\t3\t", "\tx\t"),
        good.replace("\t100\t", "\tx\t"),
        good.replace("seq\t0", "seq\tx"),
        // Missing header.
        good.replacen("evora-evolution\t1\n", "", 1),
        // Bad escape.
        good.replace("ev1", "ev%zz"),
    ] {
        std::fs::write(dir.join(EVOLUTION_FILE), &bad).unwrap();
        assert!(
            EvolutionState::load(&dir).is_err(),
            "corrupt state should error: {bad:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
