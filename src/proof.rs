//! Orphan proof and kill permission as one explicit state machine.
//!
//! The host, pid and process start identify one process attempt. Every write to the
//! attempt's proof goes through [`write`]; a report without a start, an event of an older
//! attempt, and a same-attempt event older than the state's latest write are refused. A keep
//! is the exception to the last: an agent's write is never stale against the host's clock.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A process the host's scan proved an orphan: reparented to init or a dead group leader,
/// its device gone, its lock's recorded owner dead, its worktree retired, gone or unheld,
/// or a stray in a live agent's worktree (reported only — the fleet never proves that one
/// killable).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Orphan {
    pub host: String,
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Why the scan proved it. This is evidence, never the killability test: killability is
    /// the variant of [`ProofState`] the record sits in.
    pub why: String,
    /// First proved.
    pub since: DateTime<Utc>,
    /// The proved process's start time: the attempt id. It is mandatory because without it a
    /// reused pid cannot be told from the process the proof named.
    pub started: DateTime<Utc>,
}

/// A process a service manager runs: a member of a systemd `*.service` cgroup or a
/// launchd job, or a descendant of one. Intentional, never an orphan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Service {
    pub host: String,
    pub pid: u32,
    /// The unit or label that owns it.
    pub unit: String,
    /// The process's start time: the record dies with the process it named.
    pub started: DateTime<Utc>,
    /// First reported.
    pub since: DateTime<Utc>,
}

/// A `proc.kept` fold: the declaration, who wrote it (`by` is the envelope actor — the
/// owning agent or its lead), and when it was written.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Kept {
    pub host: String,
    pub pid: u32,
    /// The agent the process belongs to; its retire ends the keep.
    pub agent: String,
    /// Who declared it (the event's actor id).
    pub by: String,
    pub why: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
    /// The process's start time: `keep_of` matches on it so a reused pid is not covered.
    pub started: DateTime<Utc>,
    /// Where the process ran when declared: a descendant inside this tree, started at or
    /// after the kept process, is covered by the same keep.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// When declared.
    pub since: DateTime<Utc>,
}

/// One process attempt's proof state. `Unproved` is stored too: its `last_started` and the
/// record's `at` are what refuse a late proof or clear of the attempt that just ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ProcProof {
    pub host: String,
    pub pid: u32,
    /// The newest event time the state machine accepted for this record.
    pub at: DateTime<Utc>,
    pub state: ProofState,
}

/// The state, with each state's data on that state. `Orphan` is killable proof;
/// `ReportOnly` is the same scan visibility for a stray in a live tree and never permits a
/// kill. `Kept` and `Service` are live claims that win over a scan proof of the same process.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum ProofState {
    Unproved {
        /// The attempt that ended, when it was known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_started: Option<DateTime<Utc>>,
    },
    Orphan(Orphan),
    ReportOnly(Orphan),
    Kept(Kept),
    Service(Service),
}

impl ProcProof {
    /// The scan's orphan record whether killable or report-only.
    pub fn orphan(&self) -> Option<&Orphan> {
        match &self.state {
            ProofState::Orphan(o) | ProofState::ReportOnly(o) => Some(o),
            _ => None,
        }
    }

    /// The scan's orphan record only when it is killable proof.
    pub fn killable_orphan(&self) -> Option<&Orphan> {
        match &self.state {
            ProofState::Orphan(o) => Some(o),
            _ => None,
        }
    }

    pub fn report_only(&self) -> bool {
        matches!(self.state, ProofState::ReportOnly(_))
    }

    pub fn kept(&self) -> Option<&Kept> {
        match &self.state {
            ProofState::Kept(k) => Some(k),
            _ => None,
        }
    }

    #[cfg(test)]
    pub fn orphan_mut(&mut self) -> Option<&mut Orphan> {
        match &mut self.state {
            ProofState::Orphan(o) | ProofState::ReportOnly(o) => Some(o),
            _ => None,
        }
    }

    #[cfg(test)]
    pub fn kept_mut(&mut self) -> Option<&mut Kept> {
        match &mut self.state {
            ProofState::Kept(k) => Some(k),
            _ => None,
        }
    }

    pub fn service(&self) -> Option<&Service> {
        match &self.state {
            ProofState::Service(s) => Some(s),
            _ => None,
        }
    }

    /// The current attempt's start, or the ended attempt an `Unproved` tombstone remembers.
    pub fn started(&self) -> Option<DateTime<Utc>> {
        match &self.state {
            ProofState::Unproved { last_started } => *last_started,
            ProofState::Orphan(o) | ProofState::ReportOnly(o) => Some(o.started),
            ProofState::Kept(k) => Some(k.started),
            ProofState::Service(s) => Some(s.started),
        }
    }
}

/// One write to the proof state. The reducer builds these from events; no other writer
/// touches the map.
pub enum ProofWrite {
    /// A host scan proof (`why` present) or its clear (`why` absent).
    Scan {
        started: Option<DateTime<Utc>>,
        cwd: Option<String>,
        why: Option<String>,
        since: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
    },
    /// An agent's keep declaration.
    Keep { record: Kept, at: DateTime<Utc> },
    /// A host's service-ownership report, or its clear when `unit` is absent.
    Service {
        record: Option<Service>,
        clear_started: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
    },
    /// The keep ended: retired owner, expired deadline, or a scan finding it no longer live.
    /// `started` is the attempt a host scan names; internal expiry leaves it `None`, meaning
    /// the current one.
    EndKeep {
        started: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
    },
}

impl ProofWrite {
    fn at(&self) -> DateTime<Utc> {
        match self {
            Self::Scan { at, .. }
            | Self::Keep { at, .. }
            | Self::Service { at, .. }
            | Self::EndKeep { at, .. } => *at,
        }
    }

    /// The process attempt the write names. A legacy clear with no start means the current
    /// attempt: it can only remove kill permission, never add it, and the next scan restores
    /// a proof it wrongly cleared.
    fn started(&self, current: Option<&ProcProof>) -> Option<DateTime<Utc>> {
        match self {
            Self::Scan { started, why, .. } if why.is_some() => *started,
            Self::Scan { started, .. } => started.or_else(|| current.and_then(ProcProof::started)),
            Self::Keep { record, .. } => Some(record.started),
            Self::Service {
                record,
                clear_started,
                ..
            } => record
                .as_ref()
                .map(|s| s.started)
                .or(*clear_started)
                .or_else(|| current.and_then(ProcProof::started)),
            Self::EndKeep { started, .. } => {
                started.or_else(|| current.and_then(ProcProof::started))
            }
        }
    }
}

fn unproved(host: &str, pid: u32, started: Option<DateTime<Utc>>, at: DateTime<Utc>) -> ProcProof {
    ProcProof {
        host: host.into(),
        pid,
        at,
        state: ProofState::Unproved {
            last_started: started,
        },
    }
}

fn scan_proof(host: &str, pid: u32, at: DateTime<Utc>, o: Orphan) -> ProcProof {
    let state = if o.why == crate::scan::LIVE_WHY {
        ProofState::ReportOnly(o)
    } else {
        ProofState::Orphan(o)
    };
    ProcProof {
        host: host.into(),
        pid,
        at,
        state,
    }
}

fn same_attempt_started(current: Option<&ProcProof>, attempted: Option<DateTime<Utc>>) -> bool {
    match (current.and_then(ProcProof::started), attempted) {
        (Some(c), Some(a)) => c == a,
        _ => false,
    }
}

/// Whether `attempted` is the same process or a reuse newer than the current one. An older
/// start is an event of an older attempt and the table refuses it before the match.
fn attempt_order_ok(current: Option<&ProcProof>, attempted: Option<DateTime<Utc>>) -> bool {
    match (current.and_then(ProcProof::started), attempted) {
        (Some(c), Some(a)) => a >= c,
        (None, _) | (_, None) => true,
    }
}

/// The one transition table. It returns the new record, or `None` for a refused write. A
/// transition is pure: publishing, signalling and scanning all happen outside the reducer.
pub fn write(
    host: &str,
    pid: u32,
    current: Option<&ProcProof>,
    input: ProofWrite,
) -> Option<ProcProof> {
    let at = input.at();
    let attempted = input.started(current);
    if !attempt_order_ok(current, attempted) {
        return None;
    }
    let same = same_attempt_started(current, attempted);
    // A keep and its end (an agent's write, a retire on another host) are stamped on other
    // clocks than the host's scan: never stale against one. They never grant a kill, and the
    // record's newest accepted time never goes back.
    let keep = matches!(input, ProofWrite::Keep { .. } | ProofWrite::EndKeep { .. });
    if same && !keep && current.is_some_and(|c| at < c.at) {
        return None;
    }
    let at = current.map_or(at, |c| if keep { at.max(c.at) } else { at });
    let kept = matches!(current.map(|c| &c.state), Some(ProofState::Kept(_)));
    let record = |state| ProcProof {
        host: host.into(),
        pid,
        at,
        state,
    };
    match input {
        ProofWrite::Scan {
            started: None,
            why: Some(_),
            ..
        } => None,
        ProofWrite::Scan {
            started,
            cwd,
            why: Some(why),
            since,
            ..
        } => {
            // A standing keep wins over any start on its pid (a reused pid, or a stepped
            // clock reading the kept process with another start); service ownership only
            // over its own attempt.
            let claimed =
                kept || matches!(current.map(|c| &c.state), Some(ProofState::Service(_))) && same;
            if claimed {
                return None;
            }
            let started = started?;
            Some(scan_proof(
                host,
                pid,
                at,
                Orphan {
                    host: host.into(),
                    pid,
                    cwd,
                    why,
                    since: since.unwrap_or(at),
                    started,
                },
            ))
        }
        // A clear of this or a newer attempt leaves a tombstone even with no record yet: a
        // proof it superseded, folded late, must not create kill permission.
        ProofWrite::Scan { why: None, .. } => match current.map(|c| &c.state) {
            Some(ProofState::Kept(_)) => None,
            Some(ProofState::Service(_)) if same => None,
            _ if attempted.is_none() => None,
            _ => Some(unproved(host, pid, attempted, at)),
        },
        ProofWrite::Keep { record: k, .. } => {
            let service_claimed =
                matches!(current.map(|c| &c.state), Some(ProofState::Service(_))) && same;
            (!service_claimed).then(|| record(ProofState::Kept(k)))
        }
        ProofWrite::Service {
            record: Some(s), ..
        } => (!kept).then(|| record(ProofState::Service(s))),
        ProofWrite::Service { record: None, .. } => {
            if matches!(current.map(|c| &c.state), Some(ProofState::Service(_))) && same {
                Some(unproved(host, pid, attempted, at))
            } else {
                None
            }
        }
        ProofWrite::EndKeep { .. } => {
            if matches!(current.map(|c| &c.state), Some(ProofState::Kept(_))) && same {
                Some(unproved(host, pid, attempted, at))
            } else {
                None
            }
        }
    }
}

/// Why a proof state does not permit signalling the live process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillRefusal {
    Unproved,
    ReportOnly,
    Kept,
    Service,
    LiveStartUnknown,
    ReusedPid,
}

/// Whether the live process's start is the recorded attempt. Both sides come from the
/// platform's one-second start reader, so equality is exact; two attempts inside one
/// displayed second remain indistinguishable, a window no comparison here can close.
pub fn same_start(recorded: DateTime<Utc>, live: Option<DateTime<Utc>>) -> bool {
    live.is_some_and(|l| recorded == l)
}

/// Whether a live process can still be the one legacy scan evidence grouped. The legacy
/// worktree-group record carries no start time, so its scan read time is the only attempt
/// bound: what started after it cannot be proved the process the scan saw. Equality is the
/// same-second window the platform's start reader cannot close.
#[cfg(test)]
pub fn legacy_scan_attempt(
    evidence_at: DateTime<Utc>,
    live_started: Option<DateTime<Utc>>,
) -> bool {
    live_started.is_some_and(|started| started <= evidence_at)
}

/// The single kill-permission check. Only `Orphan` permits a kill, and only while the live
/// process still is the process attempt the proof names.
pub fn may_kill(
    proof: Option<&ProcProof>,
    live_started: Option<DateTime<Utc>>,
) -> Result<(), KillRefusal> {
    let Some(proof) = proof else {
        return Err(KillRefusal::Unproved);
    };
    match &proof.state {
        ProofState::Unproved { .. } => Err(KillRefusal::Unproved),
        ProofState::ReportOnly(_) => Err(KillRefusal::ReportOnly),
        ProofState::Kept(_) => Err(KillRefusal::Kept),
        ProofState::Service(_) => Err(KillRefusal::Service),
        ProofState::Orphan(o) if live_started.is_none() => Err(KillRefusal::LiveStartUnknown),
        ProofState::Orphan(o) if !same_start(o.started, live_started) => {
            Err(KillRefusal::ReusedPid)
        }
        ProofState::Orphan(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(min: i64) -> DateTime<Utc> {
        "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + chrono::Duration::minutes(min)
    }

    fn scan(started: Option<DateTime<Utc>>, why: Option<&str>, at: DateTime<Utc>) -> ProofWrite {
        ProofWrite::Scan {
            started,
            cwd: Some("/w".into()),
            why: why.map(str::to_string),
            since: None,
            at,
        }
    }

    fn keep(started: DateTime<Utc>, at: DateTime<Utc>) -> ProofWrite {
        ProofWrite::Keep {
            record: Kept {
                host: "h".into(),
                pid: 42,
                agent: "agent:h/s/a".into(),
                by: "agent:h/s/a".into(),
                why: "review server".into(),
                until: None,
                started,
                cwd: None,
                since: at,
            },
            at,
        }
    }

    fn service(started: DateTime<Utc>, at: DateTime<Utc>) -> ProofWrite {
        ProofWrite::Service {
            record: Some(Service {
                host: "h".into(),
                pid: 42,
                unit: "x.service".into(),
                started,
                since: at,
            }),
            clear_started: None,
            at,
        }
    }

    fn write_one(current: Option<&ProcProof>, input: ProofWrite) -> Option<ProcProof> {
        write("h", 42, current, input)
    }

    #[test]
    fn scan_proof_requires_the_process_attempt_and_kill_requires_that_same_attempt_live() {
        assert!(write_one(None, scan(None, Some("worktree gone"), at(1))).is_none());
        let proof = write_one(None, scan(Some(at(0)), Some("worktree gone"), at(1))).unwrap();
        assert!(proof.killable_orphan().is_some());
        assert_eq!(may_kill(Some(&proof), Some(at(0))), Ok(()));
        assert_eq!(
            may_kill(Some(&proof), Some(at(0) + chrono::Duration::seconds(1))),
            Err(KillRefusal::ReusedPid),
            "one second of start-time resolution is still another process attempt"
        );
        assert_eq!(
            may_kill(Some(&proof), Some(at(0) + chrono::Duration::seconds(30))),
            Err(KillRefusal::ReusedPid),
            "the pid is another process attempt"
        );
        assert_eq!(
            may_kill(Some(&proof), None),
            Err(KillRefusal::LiveStartUnknown),
            "an unreadable live start fails closed"
        );
    }

    #[test]
    fn legacy_scan_evidence_ends_at_its_scan_write() {
        assert!(legacy_scan_attempt(at(10), Some(at(9))));
        assert!(legacy_scan_attempt(at(10), Some(at(10))));
        assert!(
            !legacy_scan_attempt(at(10), Some(at(10) + chrono::Duration::seconds(1))),
            "a process started after the evidence is a reuse, not what it grouped"
        );
        assert!(!legacy_scan_attempt(at(10), None));
    }

    #[test]
    fn a_live_worktree_stray_is_report_only_never_kill_permission() {
        let proof = write_one(None, scan(Some(at(0)), Some(crate::scan::LIVE_WHY), at(1))).unwrap();
        assert!(proof.report_only());
        assert!(proof.orphan().is_some());
        assert_eq!(
            may_kill(Some(&proof), Some(at(0))),
            Err(KillRefusal::ReportOnly)
        );
    }

    #[test]
    fn an_older_attempt_and_a_stale_same_attempt_write_are_refused() {
        let current = write_one(None, scan(Some(at(10)), Some("worktree gone"), at(20))).unwrap();
        assert!(
            write_one(
                Some(&current),
                scan(Some(at(9)), Some("parent gone"), at(30))
            )
            .is_none(),
            "a proof of the process that previously held the pid must not move the state"
        );
        assert!(
            write_one(
                Some(&current),
                scan(Some(at(10)), Some("parent gone"), at(19))
            )
            .is_none(),
            "a same-attempt write older than the newest accepted write is stale"
        );
        let newer = write_one(
            Some(&current),
            scan(Some(at(11)), Some("parent gone"), at(21)),
        )
        .unwrap();
        assert_eq!(
            newer.orphan().unwrap().started,
            at(11),
            "pid reuse is a new attempt"
        );
    }

    #[test]
    fn a_clear_leaves_a_tombstone_that_rejects_stale_writes_of_its_attempt() {
        let proof = write_one(None, scan(Some(at(10)), Some("worktree gone"), at(20))).unwrap();
        let cleared = write_one(Some(&proof), scan(Some(at(10)), None, at(21))).unwrap();
        assert!(matches!(cleared.state, ProofState::Unproved { .. }));
        assert_eq!(
            may_kill(Some(&cleared), Some(at(10))),
            Err(KillRefusal::Unproved)
        );
        assert!(
            write_one(
                Some(&cleared),
                scan(Some(at(10)), Some("worktree gone"), at(20))
            )
            .is_none(),
            "a proof older than the clear must not resurrect kill permission"
        );
        assert!(
            write_one(
                Some(&cleared),
                scan(Some(at(9)), Some("worktree gone"), at(22))
            )
            .is_none(),
            "a late proof of an older attempt must not resurrect kill permission"
        );
        assert!(
            write_one(
                Some(&cleared),
                scan(Some(at(11)), Some("worktree gone"), at(22))
            )
            .is_some(),
            "a reused pid is another attempt and may be proved on its own evidence"
        );
    }

    #[test]
    fn clears_affect_only_the_proof_states_they_name() {
        let t = at(0);
        let orphan = write_one(None, scan(Some(t), Some("worktree gone"), at(1))).unwrap();
        let kept = write_one(Some(&orphan), keep(t, at(2))).unwrap();
        assert!(kept.kept().is_some());
        assert!(
            write_one(Some(&kept), scan(Some(t), None, at(3))).is_none(),
            "an orphan scan's clear is not an end to a keep claim"
        );
        let superseded = write_one(Some(&orphan), scan(Some(at(10)), None, at(3))).unwrap();
        assert_eq!(
            superseded.state,
            ProofState::Unproved {
                last_started: Some(at(10))
            },
            "a clear naming a newer attempt ends the old proof and remembers the new attempt"
        );
        let ended = write_one(
            Some(&kept),
            ProofWrite::EndKeep {
                started: None,
                at: at(4),
            },
        )
        .unwrap();
        assert_eq!(
            ended.state,
            ProofState::Unproved {
                last_started: Some(t)
            },
            "the tombstone remembers the ended keep's attempt"
        );

        let orphan = write_one(None, scan(Some(t), Some("worktree gone"), at(1))).unwrap();
        let service = write_one(Some(&orphan), service(t, at(2))).unwrap();
        assert!(service.service().is_some());
        assert!(
            write_one(Some(&service), scan(Some(t), None, at(3))).is_none(),
            "an orphan scan's clear is not a service clear"
        );
        let cleared = write_one(
            Some(&service),
            ProofWrite::Service {
                record: None,
                clear_started: Some(t),
                at: at(4),
            },
        )
        .unwrap();
        assert_eq!(
            cleared.state,
            ProofState::Unproved {
                last_started: Some(t)
            },
            "the tombstone remembers the ended service's attempt"
        );
    }

    #[test]
    fn claims_win_only_for_their_own_process_attempt() {
        let old = at(0);
        let new = at(10);
        let orphan = write_one(None, scan(Some(old), Some("worktree gone"), at(1))).unwrap();
        let kept = write_one(Some(&orphan), keep(old, at(2))).unwrap();
        assert!(
            write_one(Some(&kept), scan(Some(old), Some("worktree gone"), at(3))).is_none(),
            "the scan does not undo a live claim for the same process"
        );
        assert!(
            write_one(Some(&kept), scan(Some(new), Some("worktree gone"), at(3))).is_none(),
            "a standing keep wins over any start on its pid: a stepped clock reads the kept \
             process with another start, and only the host seeing it gone ends the keep"
        );
        let ended = write_one(
            Some(&kept),
            ProofWrite::EndKeep {
                started: Some(old),
                at: at(3),
            },
        )
        .unwrap();
        let reused =
            write_one(Some(&ended), scan(Some(new), Some("worktree gone"), at(3))).unwrap();
        assert_eq!(
            reused.orphan().unwrap().started,
            new,
            "once the keep ended, the process now holding its pid is proved on its own evidence"
        );

        let service = write_one(Some(&reused), service(new, at(4))).unwrap();
        assert!(
            write_one(
                Some(&service),
                scan(Some(new), Some("worktree gone"), at(5))
            )
            .is_none(),
            "service ownership is a claim for this same process attempt"
        );
        assert!(
            write_one(
                Some(&service),
                scan(Some(at(11)), Some("worktree gone"), at(5))
            )
            .is_some(),
            "a newer attempt is not covered by the old service report"
        );
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum K {
        Refused,
        Unproved,
        Orphan,
        ReportOnly,
        Kept,
        Service,
    }

    fn kind(p: Option<ProcProof>) -> K {
        match p.map(|p| p.state) {
            None => K::Refused,
            Some(ProofState::Unproved { .. }) => K::Unproved,
            Some(ProofState::Orphan(_)) => K::Orphan,
            Some(ProofState::ReportOnly(_)) => K::ReportOnly,
            Some(ProofState::Kept(_)) => K::Kept,
            Some(ProofState::Service(_)) => K::Service,
        }
    }

    /// docs/STATE-MACHINES.md "Test it": every state × every write, for the same process
    /// attempt and for a newer one (a reused pid), against the written list of legal moves.
    /// An older attempt's write is refused from every state.
    #[test]
    fn every_state_and_write_follows_the_transition_table() {
        use K::*;
        let t = at(0);
        let states: Vec<(&str, Option<ProcProof>)> = vec![
            ("none", None),
            ("unproved", Some(unproved("h", 42, Some(t), at(1)))),
            (
                "orphan",
                write_one(None, scan(Some(t), Some("worktree gone"), at(1))),
            ),
            (
                "report-only",
                write_one(None, scan(Some(t), Some(crate::scan::LIVE_WHY), at(1))),
            ),
            ("kept", write_one(None, keep(t, at(1)))),
            ("service", write_one(None, service(t, at(1)))),
        ];
        let writes = |s: DateTime<Utc>| -> Vec<(&str, ProofWrite)> {
            let w = at(2);
            vec![
                ("proof", scan(Some(s), Some("worktree gone"), w)),
                ("report-only", scan(Some(s), Some(crate::scan::LIVE_WHY), w)),
                ("clear", scan(Some(s), None, w)),
                ("keep", keep(s, w)),
                ("service", service(s, w)),
                (
                    "service-clear",
                    ProofWrite::Service {
                        record: None,
                        clear_started: Some(s),
                        at: w,
                    },
                ),
                (
                    "end-keep",
                    ProofWrite::EndKeep {
                        started: Some(s),
                        at: w,
                    },
                ),
            ]
        };
        // Rows: none, unproved, orphan, report-only, kept, service.
        // Columns: proof, report-only, clear, keep, service, service-clear, end-keep.
        let same: [[K; 7]; 6] = [
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [Refused, Refused, Refused, Kept, Refused, Refused, Unproved],
            [
                Refused, Refused, Refused, Refused, Service, Unproved, Refused,
            ],
        ];
        // A standing keep is a live claim on the pid: a newer start is a reused pid or a
        // stepped clock, and the keep wins until its process is gone, its deadline passes
        // or its owner retires.
        let newer: [[K; 7]; 6] = [
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
            [Refused, Refused, Refused, Kept, Refused, Refused, Refused],
            [
                Orphan, ReportOnly, Unproved, Kept, Service, Refused, Refused,
            ],
        ];
        for (expected, started) in [(same, t), (newer, at(1))] {
            for (row, (sname, state)) in states.iter().enumerate() {
                for (col, (wname, write)) in writes(started).into_iter().enumerate() {
                    assert_eq!(
                        kind(write_one(state.as_ref(), write)),
                        expected[row][col],
                        "{sname} × {wname} (started {started})"
                    );
                }
            }
        }
        for (sname, state) in states.iter().skip(1) {
            for (wname, write) in writes(t - chrono::Duration::minutes(1)) {
                assert_eq!(
                    kind(write_one(state.as_ref(), write)),
                    Refused,
                    "{sname} × older {wname}"
                );
            }
        }
    }

    #[test]
    fn a_clear_folded_before_its_delayed_proof_leaves_a_tombstone_that_refuses_it() {
        let cleared = write_one(None, scan(Some(at(10)), None, at(21))).unwrap();
        assert!(matches!(cleared.state, ProofState::Unproved { .. }));
        assert!(
            write_one(
                Some(&cleared),
                scan(Some(at(10)), Some("worktree gone"), at(20))
            )
            .is_none(),
            "the proof the clear superseded must not create kill permission"
        );
    }

    #[test]
    fn a_keep_is_not_stale_against_a_scan_written_on_another_clock() {
        let proof = write_one(None, scan(Some(at(10)), Some("worktree gone"), at(30))).unwrap();
        let kept = write_one(Some(&proof), keep(at(10), at(29))).unwrap();
        assert!(kept.kept().is_some(), "a spooled keep still wins");
        assert_eq!(
            kept.at,
            at(30),
            "the record's newest accepted time never goes back"
        );
        assert_eq!(may_kill(Some(&kept), Some(at(10))), Err(KillRefusal::Kept));
        let retired = write_one(
            Some(&kept),
            ProofWrite::EndKeep {
                started: None,
                at: at(29),
            },
        );
        assert!(
            retired.is_some_and(|r| r.kept().is_none()),
            "a retire stamped on a clock behind the host's still ends the keep"
        );
    }

    #[test]
    fn keep_and_service_writes_for_an_older_attempt_do_not_overwrite_newer_proof() {
        let proof = write_one(None, scan(Some(at(10)), Some("worktree gone"), at(20))).unwrap();
        assert!(write_one(Some(&proof), keep(at(9), at(21))).is_none());
        assert!(write_one(Some(&proof), service(at(9), at(21))).is_none());
        assert!(write_one(Some(&proof), keep(at(10), at(21))).is_some());
        assert!(write_one(Some(&proof), service(at(10), at(21))).is_some());
    }
}
