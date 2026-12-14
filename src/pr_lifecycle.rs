//! The explicit lifecycle of one pull request from READY evidence through independent review,
//! verdict and merge. The reducer keeps one value per `<owner/repo>#<pr>`; every event that
//! changes any of those facts goes through `next`, never directly into its fields.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// One pull request's lifecycle. `Ended` is terminal for the attempt that ended: spooled
/// evidence written before that end changes nothing, while a READY written after it can open
/// the reopened PR's new attempt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PrLifecycle {
    Open(Box<OpenPr>),
    Ended(PrEnded),
}

impl Default for PrLifecycle {
    fn default() -> Self {
        Self::Open(Box::default())
    }
}

/// A `review.posted` fact that has folded. It is evidence, not yet the review state: only the
/// successful spawn of its writer's review attempt can promote it to `Reviewed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ReviewPost {
    pub sha: String,
    pub findings: u64,
    pub by: String,
    pub at: DateTime<Utc>,
}

/// The facts of a PR whose merge lifecycle has not ended. These are separate evidence tracks:
/// a verdict may arrive before its READY folds, and a merge request before either. They are in
/// one value so `Ended` cannot coexist with any of them.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OpenPr {
    /// The plain worker now accountable for the PR: the first whose READY named it, moved
    /// across a handoff to the replacement that inherited the work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub implementer: Option<String>,
    /// Earlier implementers nearest first. A handoff continues the work; it does not make the
    /// worker it replaced an independent reviewer of that same work.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub implementer_predecessors: Vec<String>,
    /// That implementer's newest READY evidence. Unlike `State.reports`, a later ordinary tell
    /// does not overwrite it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<Ready>,
    /// The newest READY each worker wrote for this PR, whether or not the implementer binding
    /// had caught up with its handoff yet. Kept so a replacement's READY that folds before the
    /// successful handoff can be replayed through the same transition table when it lands.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ready_evidence: Vec<ReadyEvidence>,
    #[serde(default)]
    pub review: ReviewState,
    /// Current-attempt review posts whose spawn evidence may fold before or after them. A fresh
    /// READY drops the prior attempt's posts; promotion compares writer, sha and attempt time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub review_posts: Vec<ReviewPost>,
    #[serde(default)]
    pub verdict: VerdictState,
    #[serde(default)]
    pub merge: MergeState,
}

/// A worker's durable READY fact as it folded. `implementer_candidate` is the fold's judgment
/// of the writer's role then; the transition table re-checks the binding it can make now.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ReadyEvidence {
    pub worker: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha: Option<String>,
    pub implementer_candidate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead: Option<String>,
    pub at: DateTime<Utc>,
}

/// A worker's READY at one full head sha. `worker` is the implementer currently accountable
/// for it; a successful handoff moves that accountability without erasing the evidence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Ready {
    pub sha: String,
    pub worker: String,
    /// The worker profile, repository and lead the fold knew when the READY landed, kept
    /// because the spawn record they came from prunes while the PR is still open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead: Option<String>,
    pub at: DateTime<Utc>,
}

/// The independent-review evidence at the READY's sha.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum ReviewState {
    /// No READY evidence names a sha yet.
    #[default]
    NotRequired,
    /// The READY is durable evidence; the host owes the reviewer spawn.
    Due {
        sha: String,
        worker: String,
        since: DateTime<Utc>,
    },
    /// The host wrote the reviewer spawn.
    Requested {
        sha: String,
        worker: String,
        spawn: String,
        task: String,
        reviewer: String,
        since: DateTime<Utc>,
        /// The reviewer's own current down, when the up/down race has it down before the
        /// spawn result lands. The merge gate applies the grace clock because the reducer has none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        down_since: Option<DateTime<Utc>>,
    },
    /// The reviewer spawn answered ok.
    Running {
        sha: String,
        worker: String,
        spawn: String,
        task: String,
        reviewer: String,
        since: DateTime<Utc>,
        /// The reviewer's own current down, when it is down. The merge gate applies the grace
        /// clock because the reducer has none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        down_since: Option<DateTime<Utc>>,
    },
    /// The reviewer wrote `review.posted` for this sha.
    Reviewed {
        sha: String,
        findings: u64,
        by: String,
        at: DateTime<Utc>,
    },
    /// Nobody can still post the review.
    Gone {
        sha: String,
        why: String,
        at: DateTime<Utc>,
    },
}

impl ReviewState {
    fn sha(&self) -> Option<&str> {
        match self {
            Self::NotRequired => None,
            Self::Due { sha, .. }
            | Self::Requested { sha, .. }
            | Self::Running { sha, .. }
            | Self::Reviewed { sha, .. }
            | Self::Gone { sha, .. } => Some(sha),
        }
    }

    fn worker(&self) -> Option<&str> {
        match self {
            Self::Due { worker, .. }
            | Self::Requested { worker, .. }
            | Self::Running { worker, .. } => Some(worker),
            _ => None,
        }
    }

    /// The reviewer of an attempt whose evidence is still being collected. Once the attempt is
    /// Reviewed or Gone, that reviewer may take other roles in later work without rewriting it.
    fn active_reviewer(&self) -> Option<&str> {
        match self {
            Self::Requested { reviewer, .. } | Self::Running { reviewer, .. } => Some(reviewer),
            _ => None,
        }
    }
}

/// The verdict evidence. A refused verdict can only be a READY verdict: CHANGES is a veto and
/// is never refused on writer grounds, so the type cannot represent the impossible pair.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum VerdictState {
    #[default]
    None,
    Ready {
        sha: String,
        by: String,
        at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at_head: Option<bool>,
    },
    Changes {
        sha: String,
        by: String,
        at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at_head: Option<bool>,
    },
    Refused {
        sha: String,
        by: String,
        why: String,
        at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at_head: Option<bool>,
    },
}

impl VerdictState {
    fn accepted(&self) -> Option<(&str, &str, DateTime<Utc>)> {
        match self {
            Self::Ready { sha, by, at, .. } | Self::Changes { sha, by, at, .. } => {
                Some((sha, by, *at))
            }
            _ => None,
        }
    }

    fn refused_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Refused { at, .. } => Some(*at),
            _ => None,
        }
    }

    fn at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::None => None,
            Self::Ready { at, .. } | Self::Changes { at, .. } | Self::Refused { at, .. } => {
                Some(*at)
            }
        }
    }
}

/// The newest merge request's evidence as the fold knows it. Running a gate is host-local, so
/// the log's explicit request states are requested and answered; `merge.done` ends the PR's
/// whole lifecycle instead of being a result flag here.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum MergeState {
    #[default]
    None,
    Requested {
        id: String,
        sha: String,
        host: String,
        by: String,
        since: DateTime<Utc>,
    },
    Answered {
        id: String,
        sha: String,
        ok: bool,
        text: String,
        at: DateTime<Utc>,
    },
}

impl MergeState {
    fn at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::None => None,
            Self::Requested { since, .. } => Some(*since),
            Self::Answered { at, .. } => Some(*at),
        }
    }
}

/// The terminal end of the PR's merge lifecycle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PrEnded {
    pub sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_review: Option<String>,
    pub at: DateTime<Utc>,
}

/// The lifecycle input one folded event carries. Side-effecting code never writes the state;
/// it writes protocol events, and the fold maps them to this enum.
#[derive(Debug, Clone, PartialEq)]
pub enum PrEvent {
    Ready {
        worker: String,
        sha: Option<String>,
        implementer_candidate: bool,
        profile: Option<String>,
        repo: Option<String>,
        lead: Option<String>,
        at: DateTime<Utc>,
    },
    ImplementerReplaced {
        old: String,
        new: String,
        profile: String,
        repo: String,
        lead: Option<String>,
    },
    ReviewerSpawn {
        id: String,
        worker: String,
        sha: String,
        task: String,
        reviewer: String,
        at: DateTime<Utc>,
    },
    ReviewerSpawnResult {
        spawn: String,
        ok: bool,
        error: Option<String>,
        at: DateTime<Utc>,
    },
    ReviewPosted {
        sha: String,
        findings: u64,
        by: String,
        at: DateTime<Utc>,
    },
    Verdict {
        sha: String,
        verdict: crate::event::Verdict,
        by: String,
        refused: Option<String>,
        at: DateTime<Utc>,
        at_head: Option<bool>,
    },
    MergeRequested {
        id: String,
        sha: String,
        host: String,
        by: String,
        at: DateTime<Utc>,
    },
    MergeResult {
        id: String,
        ok: bool,
        text: String,
        at: DateTime<Utc>,
    },
    MergeDone {
        sha: String,
        commit: Option<String>,
        skip_review: Option<String>,
        at: DateTime<Utc>,
    },
    ReviewerTaskClosed {
        task: String,
        at: DateTime<Utc>,
    },
    ReviewerRetired {
        agent: String,
        at: DateTime<Utc>,
    },
    ReviewerDown {
        agent: String,
        at: DateTime<Utc>,
    },
    ReviewerAssigned {
        task: String,
        agent: String,
        /// The agent this assignee's spawn replaces, when it is a handoff replacement.
        replaces: Option<String>,
        at: DateTime<Utc>,
    },
    ReviewerUp {
        agent: String,
    },
}

/// Whether two sha strings name the same commit, allowing the short sha a reviewer spawn
/// carries to match the READY's full sha.
pub(crate) fn same_sha(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() {
        return false;
    }
    let (a, b) = (a.to_ascii_lowercase(), b.to_ascii_lowercase());
    a.starts_with(&b) || b.starts_with(&a)
}

fn review_matches(review: &ReviewState, sha: &str) -> bool {
    review.sha().is_some_and(|s| same_sha(s, sha))
}

/// Whether `reviewer` is independent of the work `worker` delivered. A handoff predecessor is
/// still an implementer of the same work, never newly independent of it.
fn independent_reviewer(open: &OpenPr, reviewer: &str, worker: &str) -> bool {
    reviewer != worker
        && open.implementer.as_deref() != Some(reviewer)
        && !open
            .implementer_predecessors
            .iter()
            .any(|old| old == reviewer)
}

/// Promote a folded post only when the running review attempt proves both the writer and that
/// the post belongs to this attempt. `since` is the attempt's spawn request or handoff time, so
/// a spooled post of a prior same-sha attempt cannot satisfy a later one.
fn settle_review(open: &mut OpenPr) {
    let ReviewState::Running {
        sha,
        worker,
        reviewer,
        since,
        ..
    } = &open.review
    else {
        return;
    };
    let post = independent_reviewer(open, reviewer, worker)
        .then(|| {
            open.review_posts
                .iter()
                .find(|post| post.by == *reviewer && same_sha(&post.sha, sha) && post.at >= *since)
        })
        .flatten();
    if let Some(post) = post {
        open.review = ReviewState::Reviewed {
            sha: post.sha.clone(),
            findings: post.findings,
            by: post.by.clone(),
            at: post.at,
        };
    }
}

fn refuse_verdict(verdict: &mut VerdictState, key: &str, worker: &str) {
    let implementer = || format!("{worker} is {key}'s implementer");
    match verdict.clone() {
        VerdictState::Ready {
            sha,
            by,
            at,
            at_head,
        } if by == worker => {
            *verdict = VerdictState::Refused {
                sha,
                why: implementer(),
                by,
                at,
                at_head,
            };
        }
        VerdictState::Refused {
            sha,
            by,
            at,
            at_head,
            ..
        } if by == worker => {
            *verdict = VerdictState::Refused {
                sha,
                why: implementer(),
                by,
                at,
                at_head,
            };
        }
        _ => {}
    }
}

/// An accepted verdict, kept or incoming, as the transition table reads it.
struct Judged<'a> {
    sha: &'a str,
    by: &'a str,
    at: DateTime<Utc>,
    changes: bool,
    /// The hub's observation: was `sha` the live head. `None`: it could not look.
    at_head: Option<bool>,
}

/// The one transition table of the kept verdict: whether `new` replaces `kept`. `ready` is the
/// newest READY, the head's stand-in only where the hub could not observe the live one.
fn verdict_replaces(kept: &Judged, new: &Judged, ready: Option<&Ready>) -> bool {
    if new.at < kept.at {
        return false;
    }
    let named_by_ready = |sha: &str| ready.is_some_and(|r| same_sha(sha, &r.sha));
    match (same_sha(kept.sha, new.sha), new.at_head) {
        // A veto at this sha falls only to its own writer.
        (true, _) => !(kept.changes && !new.changes && kept.by != new.by),
        (false, Some(true)) => true,
        (false, Some(false)) => false,
        // Unobserved: it must not erase a verdict at the live head or at the newest READY's
        // sha, unless it names a READY that moved the head after that verdict.
        (false, None) if kept.at_head == Some(true) => {
            named_by_ready(new.sha) && ready.is_some_and(|r| r.at > kept.at)
        }
        (false, None) => named_by_ready(new.sha) || !named_by_ready(kept.sha),
    }
}

fn apply_ready(open: &mut OpenPr, key: &str, evidence: &ReadyEvidence) {
    let mut bound = false;
    if open.implementer.is_none() && evidence.implementer_candidate {
        open.implementer = Some(evidence.worker.clone());
        bound = true;
    }
    if open.implementer.as_deref() == Some(evidence.worker.as_str()) {
        let newer = open.ready.as_ref().is_none_or(|r| r.at <= evidence.at);
        if let (Some(sha), true) = (&evidence.sha, newer) {
            let sha = sha.to_ascii_lowercase();
            open.ready = Some(Ready {
                sha: sha.clone(),
                worker: evidence.worker.clone(),
                profile: evidence.profile.clone(),
                repo: evidence.repo.clone(),
                lead: evidence.lead.clone(),
                at: evidence.at,
            });
            let reopen = match &open.review {
                ReviewState::NotRequired
                | ReviewState::Reviewed { .. }
                | ReviewState::Gone { .. } => true,
                ReviewState::Due { .. }
                | ReviewState::Requested { .. }
                | ReviewState::Running { .. } => {
                    !(review_matches(&open.review, &sha)
                        && open.review.worker() == Some(evidence.worker.as_str()))
                }
            };
            if reopen {
                open.review_posts.retain(|post| post.at >= evidence.at);
                open.review = ReviewState::Due {
                    sha,
                    worker: evidence.worker.clone(),
                    since: evidence.at,
                };
            }
        }
    }
    if bound {
        refuse_verdict(&mut open.verdict, key, &evidence.worker);
    }
}

/// The one transition table. A move it does not list returns the state unchanged; `Ended`
/// refuses every event written for the ended PR attempt.
pub fn next(key: &str, state: &PrLifecycle, event: &PrEvent) -> PrLifecycle {
    let mut state = state.clone();
    // A close or merge ends the attempt it was written for, not every later use of the same PR
    // number. A READY written after that end is the reopened PR's new attempt; spooled evidence
    // written before it stays terminal evidence of the old one.
    if let PrLifecycle::Ended(ended) = &state {
        match event {
            PrEvent::Ready {
                sha: Some(_), at, ..
            } if at > &ended.at => {
                state = PrLifecycle::Open(Box::default());
            }
            _ => return state,
        }
    }
    let PrLifecycle::Open(open) = &state else {
        return state;
    };
    let mut open = open.clone();
    match event {
        PrEvent::Ready {
            worker,
            sha,
            implementer_candidate,
            profile,
            repo,
            lead,
            at,
        } => {
            let evidence = ReadyEvidence {
                worker: worker.clone(),
                sha: sha.as_ref().map(|sha| sha.to_ascii_lowercase()),
                implementer_candidate: *implementer_candidate,
                profile: profile.clone(),
                repo: repo.clone(),
                lead: lead.clone(),
                at: *at,
            };
            if let Some(kept) = open
                .ready_evidence
                .iter_mut()
                .find(|kept| kept.worker == evidence.worker)
            {
                if evidence.at >= kept.at {
                    *kept = evidence.clone();
                }
            } else {
                open.ready_evidence.push(evidence.clone());
            }
            apply_ready(open.as_mut(), key, &evidence);
        }
        PrEvent::ImplementerReplaced {
            old,
            new,
            profile,
            repo,
            lead,
        } => {
            let active_reviewer = open.review.active_reviewer().map(str::to_string);
            if open.implementer.as_deref() == Some(old.as_str())
                && new != old
                && !open.implementer_predecessors.contains(new)
                && active_reviewer.as_deref() != Some(new.as_str())
            {
                open.implementer = Some(new.clone());
                if !open.implementer_predecessors.contains(old) {
                    open.implementer_predecessors.insert(0, old.clone());
                }
                if let Some(ready) = &mut open.ready
                    && ready.worker == *old
                {
                    ready.worker = new.clone();
                    ready.profile = Some(profile.clone());
                    ready.repo = Some(repo.clone());
                    ready.lead = lead.clone();
                }
                match &mut open.review {
                    ReviewState::Due { worker, .. }
                    | ReviewState::Requested { worker, .. }
                    | ReviewState::Running { worker, .. }
                        if worker == old =>
                    {
                        *worker = new.clone();
                    }
                    _ => {}
                }
                if let Some(evidence) = open
                    .ready_evidence
                    .iter()
                    .filter(|evidence| evidence.worker == *new)
                    .max_by_key(|evidence| evidence.at)
                    .cloned()
                {
                    let mut evidence = evidence;
                    if evidence.profile.is_none() {
                        evidence.profile = Some(profile.clone());
                    }
                    if evidence.repo.is_none() {
                        evidence.repo = Some(repo.clone());
                    }
                    if evidence.lead.is_none() {
                        evidence.lead = lead.clone();
                    }
                    apply_ready(open.as_mut(), key, &evidence);
                }
                refuse_verdict(&mut open.verdict, key, new);
            }
        }
        PrEvent::ReviewerSpawn {
            id,
            worker,
            sha,
            task,
            reviewer,
            at,
        } => {
            let sha = sha.to_ascii_lowercase();
            let conflicts = open
                .review
                .sha()
                .is_some_and(|current| !same_sha(current, &sha));
            let worker_matches = match &open.review {
                ReviewState::Due {
                    worker: current,
                    since,
                    ..
                } => current == worker && at >= since,
                _ => false,
            };
            let ready_allows = open
                .ready
                .as_ref()
                .is_some_and(|ready| ready.worker == *worker && same_sha(&ready.sha, &sha));
            if independent_reviewer(&open, reviewer, worker)
                && worker_matches
                && ready_allows
                && !conflicts
                && matches!(open.review, ReviewState::Due { .. })
            {
                open.review = ReviewState::Requested {
                    sha,
                    worker: worker.clone(),
                    spawn: id.clone(),
                    task: task.clone(),
                    reviewer: reviewer.clone(),
                    since: *at,
                    down_since: None,
                };
            }
        }
        PrEvent::ReviewerSpawnResult {
            spawn,
            ok,
            error,
            at,
        } => match open.review.clone() {
            ReviewState::Requested {
                sha,
                worker,
                spawn: id,
                task,
                reviewer,
                since,
                down_since,
            } if id == *spawn => {
                open.review = if *ok {
                    ReviewState::Running {
                        sha,
                        worker,
                        spawn: id,
                        task,
                        reviewer,
                        since,
                        down_since,
                    }
                } else {
                    ReviewState::Gone {
                        sha,
                        why: format!(
                            "its spawn failed{}",
                            error
                                .as_deref()
                                .map(|e| format!(": {e}"))
                                .unwrap_or_default()
                        ),
                        at: *at,
                    }
                };
            }
            ReviewState::Running {
                sha,
                worker,
                spawn: id,
                task,
                reviewer,
                since,
                down_since,
            } if id == *spawn && !*ok => {
                open.review = ReviewState::Gone {
                    sha,
                    why: format!(
                        "its spawn failed{}",
                        error
                            .as_deref()
                            .map(|e| format!(": {e}"))
                            .unwrap_or_default()
                    ),
                    at: *at,
                };
                let _ = (worker, task, reviewer, since, down_since);
            }
            _ => {}
        },
        PrEvent::ReviewPosted {
            sha,
            findings,
            by,
            at,
        } => {
            let sha = sha.to_ascii_lowercase();
            open.review_posts.push(ReviewPost {
                sha,
                findings: *findings,
                by: by.clone(),
                at: *at,
            });
        }
        PrEvent::Verdict {
            sha,
            verdict,
            by,
            refused,
            at,
            at_head,
        } => {
            let sha = sha.to_ascii_lowercase();
            if let Some(why) = refused {
                if open.verdict.accepted().is_none()
                    && open.verdict.refused_at().is_none_or(|since| since <= *at)
                {
                    open.verdict = VerdictState::Refused {
                        sha,
                        by: by.clone(),
                        why: why.clone(),
                        at: *at,
                        at_head: *at_head,
                    };
                }
            } else {
                let mut at_head = *at_head;
                let replace = match &open.verdict {
                    VerdictState::None => true,
                    VerdictState::Refused { at: since, .. } => since <= at,
                    VerdictState::Ready {
                        sha: kept_sha,
                        by: kept_by,
                        at: kept_at,
                        at_head: kept_head,
                    }
                    | VerdictState::Changes {
                        sha: kept_sha,
                        by: kept_by,
                        at: kept_at,
                        at_head: kept_head,
                    } => {
                        let kept = Judged {
                            sha: kept_sha,
                            by: kept_by,
                            at: *kept_at,
                            changes: matches!(open.verdict, VerdictState::Changes { .. }),
                            at_head: *kept_head,
                        };
                        let new = Judged {
                            sha: &sha,
                            by,
                            at: *at,
                            changes: *verdict == crate::event::Verdict::Changes,
                            at_head,
                        };
                        // An unobserved second verdict at the same sha keeps what was seen of
                        // the head, unless a READY has moved it since.
                        if same_sha(&sha, kept.sha)
                            && open.ready.as_ref().is_none_or(|r| r.at <= kept.at)
                        {
                            at_head = at_head.or(kept.at_head);
                        }
                        verdict_replaces(&kept, &new, open.ready.as_ref())
                    }
                };
                if replace {
                    open.verdict = match verdict {
                        crate::event::Verdict::Ready => VerdictState::Ready {
                            sha,
                            by: by.clone(),
                            at: *at,
                            at_head,
                        },
                        crate::event::Verdict::Changes => VerdictState::Changes {
                            sha,
                            by: by.clone(),
                            at: *at,
                            at_head,
                        },
                    };
                }
            }
        }
        PrEvent::MergeRequested {
            id,
            sha,
            host,
            by,
            at,
        } => {
            if open.merge.at().is_none_or(|since| since <= *at) {
                open.merge = MergeState::Requested {
                    id: id.clone(),
                    sha: sha.clone(),
                    host: host.clone(),
                    by: by.clone(),
                    since: *at,
                };
            }
        }
        PrEvent::MergeResult { id, ok, text, at } => {
            if let MergeState::Requested {
                id: current, sha, ..
            } = &open.merge
                && current == id
            {
                open.merge = MergeState::Answered {
                    id: id.clone(),
                    sha: sha.clone(),
                    ok: *ok,
                    text: text.clone(),
                    at: *at,
                };
            }
        }
        PrEvent::MergeDone {
            sha,
            commit,
            skip_review,
            at,
        } => {
            // Terminal evidence ends only attempts that existed when it was written. A close
            // itself is terminal at any head, but a spooled `merge.done` written before this
            // open attempt's READY, verdict or merge request must not end that newer attempt.
            let newer_attempt = [
                open.ready.as_ref().map(|ready| ready.at),
                open.verdict.at(),
                open.merge.at(),
            ]
            .into_iter()
            .flatten()
            .any(|evidence_at| evidence_at > *at);
            if newer_attempt {
                return PrLifecycle::Open(open);
            }
            return PrLifecycle::Ended(PrEnded {
                sha: sha.clone(),
                commit: commit.clone(),
                skip_review: skip_review.clone(),
                at: *at,
            });
        }
        PrEvent::ReviewerTaskClosed { task, at } => {
            let (sha, why) = match &open.review {
                ReviewState::Requested {
                    sha, task: current, ..
                }
                | ReviewState::Running {
                    sha, task: current, ..
                } if current == task => (sha.clone(), "its task is closed".to_string()),
                _ => return PrLifecycle::Open(open),
            };
            open.review = ReviewState::Gone { sha, why, at: *at };
        }
        PrEvent::ReviewerRetired { agent, at } => {
            let (sha, why) = match &open.review {
                ReviewState::Requested { sha, reviewer, .. }
                | ReviewState::Running { sha, reviewer, .. }
                    if reviewer == agent =>
                {
                    (sha.clone(), "its agent is retired".to_string())
                }
                _ => return PrLifecycle::Open(open),
            };
            open.review = ReviewState::Gone { sha, why, at: *at };
        }
        PrEvent::ReviewerDown { agent, at } => {
            if let ReviewState::Requested {
                reviewer,
                down_since,
                ..
            }
            | ReviewState::Running {
                reviewer,
                down_since,
                ..
            } = &mut open.review
                && reviewer == agent
            {
                down_since.get_or_insert(*at);
            }
        }
        PrEvent::ReviewerAssigned {
            task,
            agent,
            replaces,
            at,
        } => {
            let predecessors = open.implementer_predecessors.clone();
            let implementer = open.implementer.clone();
            let independent = |worker: &str| {
                agent != worker
                    && implementer.as_deref() != Some(agent.as_str())
                    && !predecessors.iter().any(|old| old == agent)
            };
            match &mut open.review {
                ReviewState::Requested {
                    task: current,
                    worker,
                    reviewer,
                    since,
                    down_since,
                    ..
                } if current == task
                    && independent(worker)
                    && reviewer != agent
                    && replaces.as_deref() == Some(reviewer.as_str()) =>
                {
                    *reviewer = agent.clone();
                    *since = *at;
                    *down_since = None;
                }
                ReviewState::Running {
                    task: current,
                    worker,
                    reviewer,
                    since,
                    down_since,
                    ..
                } if current == task
                    && independent(worker)
                    && reviewer != agent
                    && replaces.as_deref() == Some(reviewer.as_str()) =>
                {
                    *reviewer = agent.clone();
                    *since = *at;
                    *down_since = None;
                }
                _ => {}
            }
        }
        PrEvent::ReviewerUp { agent } => {
            if let ReviewState::Requested {
                reviewer,
                down_since,
                ..
            }
            | ReviewState::Running {
                reviewer,
                down_since,
                ..
            } = &mut open.review
                && reviewer == agent
            {
                *down_since = None;
            }
        }
    }
    settle_review(&mut open);
    PrLifecycle::Open(open)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
    const OTHER: &str = "ffffffffffffffffffffffffffffffffffffffff";

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + seconds, 0).unwrap()
    }

    fn ready(worker: &str, sha: &str, seconds: i64, candidate: bool) -> PrEvent {
        PrEvent::Ready {
            worker: worker.into(),
            sha: Some(sha.into()),
            implementer_candidate: candidate,
            profile: Some("devin".into()),
            repo: Some("o/r".into()),
            lead: Some("agent:h/s/lead".into()),
            at: at(seconds),
        }
    }

    #[test]
    fn every_state_refuses_the_moves_the_table_does_not_list() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::Verdict {
                sha: SHA.into(),
                verdict: crate::event::Verdict::Changes,
                by: "agent:h/s/lead".into(),
                refused: None,
                at: at(2),
                at_head: None,
            },
        );
        // A newer READY verdict for the older sha must not erase the current head's veto.
        s = next(
            "o/r#7",
            &s,
            &PrEvent::Verdict {
                sha: OTHER.into(),
                verdict: crate::event::Verdict::Ready,
                by: "agent:h/s/lead".into(),
                refused: None,
                at: at(3),
                at_head: None,
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(matches!(open.verdict, VerdictState::Changes { .. }));
        // A newer READY at a new head starts a fresh independent review.
        s = next("o/r#7", &s, &ready("agent:h/s/dv", OTHER, 4, true));
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(matches!(open.review, ReviewState::Due { .. }));
        // merge.done is terminal; late events of the old attempt are refused.
        s = next(
            "o/r#7",
            &s,
            &PrEvent::MergeDone {
                sha: OTHER.into(),
                commit: Some("m".into()),
                skip_review: None,
                at: at(5),
            },
        );
        let ended = s.clone();
        for e in [
            ready("agent:h/s/other", OTHER, 4, true),
            PrEvent::Verdict {
                sha: OTHER.into(),
                verdict: crate::event::Verdict::Changes,
                by: "agent:h/s/lead".into(),
                refused: None,
                at: at(6),
                at_head: None,
            },
            PrEvent::ReviewPosted {
                sha: OTHER.into(),
                findings: 0,
                by: "agent:h/s/rv".into(),
                at: at(6),
            },
        ] {
            assert_eq!(next("o/r#7", &s, &e), ended);
        }
    }

    /// #627: the live head moves past the last READY tell (a lead's own commit), and the
    /// verdict written there replaces the kept one; a later stale one does not take it back.
    #[test]
    fn a_verdict_at_the_live_head_replaces_the_one_at_the_older_ready() {
        use crate::event::Verdict::{Changes, Ready};
        const NEW: &str = "abcdefabcdefabcdefabcdefabcdefabcdefabcd";
        let verdict = |sha: &str, verdict, seconds, at_head: Option<bool>| PrEvent::Verdict {
            sha: sha.into(),
            verdict,
            by: "agent:h/s/lead".into(),
            refused: None,
            at: at(seconds),
            at_head,
        };
        let kept = |s: &PrLifecycle| {
            let PrLifecycle::Open(open) = s else {
                panic!("open")
            };
            let (sha, _, _) = open.verdict.accepted().expect("a verdict");
            sha.to_string()
        };
        for old in [Ready, Changes] {
            let mut s = next(
                "o/r#7",
                &PrLifecycle::default(),
                &ready("agent:h/s/dv", SHA, 1, true),
            );
            s = next("o/r#7", &s, &verdict(SHA, old, 2, Some(true)));
            s = next("o/r#7", &s, &verdict(NEW, Ready, 3, Some(true)));
            assert_eq!(kept(&s), NEW, "kept {old:?}");
            // A late verdict for another sha, not the live head, the older READY included.
            for stale in [SHA, OTHER] {
                s = next("o/r#7", &s, &verdict(stale, Ready, 4, None));
                assert_eq!(kept(&s), NEW, "stale {stale}");
            }
            // An older write never wins, live head or not.
            s = next("o/r#7", &s, &verdict(OTHER, Ready, 0, Some(true)));
            assert_eq!(kept(&s), NEW);
            // A READY newer than the kept verdict moves the head again: a verdict at it
            // counts even from a writer that could not observe the head.
            s = next("o/r#7", &s, &ready("agent:h/s/dv", OTHER, 5, true));
            s = next("o/r#7", &s, &verdict(OTHER, Ready, 6, None));
            assert_eq!(kept(&s), OTHER);
        }
    }

    /// The writer that could not see the head (`at_head` false): what it may and may not move.
    #[test]
    fn a_verdict_without_the_live_head_moves_only_what_it_may() {
        use crate::event::Verdict::{Changes, Ready};
        let verdict = |sha: &str, verdict, seconds, at_head: Option<bool>| PrEvent::Verdict {
            sha: sha.into(),
            verdict,
            by: "agent:h/s/lead".into(),
            refused: None,
            at: at(seconds),
            at_head,
        };
        let kept = |s: &PrLifecycle| {
            let PrLifecycle::Open(open) = s else {
                panic!("open")
            };
            let (sha, _, _) = open.verdict.accepted().expect("a verdict");
            (
                sha.to_string(),
                matches!(open.verdict, VerdictState::Changes { .. }),
            )
        };
        let apply = |s: PrLifecycle, e: PrEvent| next("o/r#7", &s, &e);
        // No READY at all: the veto at the live head stands against another sha.
        let mut s = apply(PrLifecycle::default(), verdict(SHA, Changes, 1, Some(true)));
        s = apply(s, verdict(OTHER, Ready, 2, None));
        assert_eq!(kept(&s), (SHA.to_string(), true));
        // The same sha still replaces, and keeps what was known about the head.
        s = apply(s, verdict(SHA, Ready, 3, None));
        s = apply(s, verdict(OTHER, Ready, 4, None));
        assert_eq!(kept(&s), (SHA.to_string(), false));
        // A READY moved the head: a second verdict at the old sha does not claim it again.
        s = apply(s, ready("agent:h/s/dv", OTHER, 5, true));
        s = apply(s, verdict(SHA, Ready, 6, None));
        s = apply(s, verdict(OTHER, Ready, 7, None));
        assert_eq!(kept(&s), (OTHER.to_string(), false));
    }

    /// What the hub saw is not the live head moves no verdict at another sha, and another
    /// writer's READY does not lift a CHANGES at the same sha.
    #[test]
    fn a_stale_verdict_never_replaces_and_a_veto_survives() {
        use crate::event::Verdict::{Changes, Ready};
        let verdict = |sha: &str, verdict, by: &str, seconds, at_head| PrEvent::Verdict {
            sha: sha.into(),
            verdict,
            by: by.into(),
            refused: None,
            at: at(seconds),
            at_head,
        };
        let veto = next(
            "o/r#7",
            &PrLifecycle::default(),
            &verdict(SHA, Changes, "agent:h/s/lead", 1, Some(true)),
        );
        for e in [
            verdict(OTHER, Ready, "agent:h/s/rv", 2, Some(false)),
            verdict(OTHER, Changes, "agent:h/s/rv", 2, Some(false)),
            verdict(SHA, Ready, "agent:h/s/rv", 2, Some(true)),
            verdict(SHA, Ready, "agent:h/s/rv", 2, None),
        ] {
            assert_eq!(next("o/r#7", &veto, &e), veto, "{e:?}");
        }
        // Its own writer lifts it.
        let lifted = verdict(SHA, Ready, "agent:h/s/lead", 2, Some(true));
        assert_ne!(next("o/r#7", &veto, &lifted), veto);
    }

    #[test]
    fn binding_the_writer_as_implementer_refines_an_earlier_refusals_why() {
        let mut s = PrLifecycle::default();
        s = next(
            "o/r#7",
            &s,
            &PrEvent::Verdict {
                sha: SHA.into(),
                verdict: crate::event::Verdict::Ready,
                by: "agent:h/s/dv".into(),
                refused: Some("agent:h/s/dv is no reviewer, lead or root for o/r#7".into()),
                at: at(1),
                at_head: None,
            },
        );
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 2, true));
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        let VerdictState::Refused { why, .. } = &open.verdict else {
            panic!("not refused: {:?}", open.verdict)
        };
        assert_eq!(why, "agent:h/s/dv is o/r#7's implementer");
    }

    #[test]
    fn a_reviewer_spawn_needs_the_due_ready_it_answers() {
        let spawn = |worker: &str, sha: &str| PrEvent::ReviewerSpawn {
            id: "sp".into(),
            worker: worker.into(),
            sha: sha.into(),
            task: "task:r/s-rv".into(),
            reviewer: "agent:h/s/rv".into(),
            at: at(2),
        };
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &spawn("agent:h/s/dv", SHA));
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::NotRequired),
            "a spawn with no READY created review evidence"
        );
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next("o/r#7", &s, &spawn("agent:h/s/other", SHA));
        s = next("o/r#7", &s, &spawn("agent:h/s/dv", OTHER));
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::Due { .. }),
            "a spawn of another worker or sha moved the due review: {:?}",
            open.review
        );
    }

    #[test]
    fn a_review_handoff_clears_the_old_reviewers_down_clock() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: "agent:h/s/dv".into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: "agent:h/s/rv".into(),
                at: at(2),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawnResult {
                spawn: "sp".into(),
                ok: true,
                error: None,
                at: at(3),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerDown {
                agent: "agent:h/s/rv".into(),
                at: at(4),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerAssigned {
                task: "task:r/s-rv".into(),
                agent: "agent:h/s/rv2".into(),
                replaces: Some("agent:h/s/rv".into()),
                at: at(5),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        let ReviewState::Running {
            reviewer,
            since,
            down_since,
            ..
        } = &open.review
        else {
            panic!("running")
        };
        assert_eq!(reviewer, "agent:h/s/rv2");
        assert_eq!(*since, at(5));
        assert_eq!(*down_since, None);
    }

    #[test]
    fn a_review_handoff_never_launders_the_pr_workers_own_review() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: "agent:h/s/dv".into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: "agent:h/s/rv".into(),
                at: at(2),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerAssigned {
                task: "task:r/s-rv".into(),
                agent: "agent:h/s/dv".into(),
                replaces: Some("agent:h/s/rv".into()),
                at: at(3),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        let ReviewState::Requested { reviewer, .. } = &open.review else {
            panic!("not requested")
        };
        assert_eq!(reviewer, "agent:h/s/rv");
    }

    #[test]
    fn independence_the_active_reviewer_cannot_inherit_the_work_it_reviews() {
        let (worker, reviewer) = ("agent:h/s/dv", "agent:h/s/rv");
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready(worker, SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: worker.into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: reviewer.into(),
                at: at(2),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawnResult {
                spawn: "sp".into(),
                ok: true,
                error: None,
                at: at(3),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ImplementerReplaced {
                old: worker.into(),
                new: reviewer.into(),
                profile: "devin".into(),
                repo: "o/r".into(),
                lead: Some("agent:h/s/lead".into()),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert_eq!(open.implementer.as_deref(), Some(worker));
        let ReviewState::Running {
            worker: review_worker,
            reviewer: current,
            ..
        } = &open.review
        else {
            panic!("not running: {:?}", open.review)
        };
        assert_eq!(review_worker, worker);
        assert_eq!(current, reviewer);
    }

    #[test]
    fn independence_an_implementer_predecessor_cannot_take_the_review_over() {
        let (old, worker, reviewer) = ("agent:h/s/dv", "agent:h/s/dv2", "agent:h/s/rv");
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready(old, SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ImplementerReplaced {
                old: old.into(),
                new: worker.into(),
                profile: "devin".into(),
                repo: "o/r".into(),
                lead: Some("agent:h/s/lead".into()),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: worker.into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: reviewer.into(),
                at: at(2),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerAssigned {
                task: "task:r/s-rv".into(),
                agent: old.into(),
                replaces: Some(reviewer.into()),
                at: at(3),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        let ReviewState::Requested {
            reviewer: current, ..
        } = &open.review
        else {
            panic!("not requested: {:?}", open.review)
        };
        assert_eq!(current, reviewer);
    }

    #[test]
    fn independence_an_implementer_predecessor_cannot_be_the_initial_reviewer() {
        let (old, worker) = ("agent:h/s/dv", "agent:h/s/dv2");
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready(old, SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ImplementerReplaced {
                old: old.into(),
                new: worker.into(),
                profile: "devin".into(),
                repo: "o/r".into(),
                lead: Some("agent:h/s/lead".into()),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: worker.into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: old.into(),
                at: at(2),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::Due { .. }),
            "the predecessor's spawn must not start the independent review: {:?}",
            open.review
        );
    }

    #[test]
    fn independence_a_post_by_the_worker_or_a_predecessor_never_promotes() {
        for (reviewer, predecessors) in [
            ("agent:h/s/dv", vec![]),
            ("agent:h/s/old", vec!["agent:h/s/old".to_string()]),
        ] {
            let open = OpenPr {
                implementer: Some("agent:h/s/dv".into()),
                implementer_predecessors: predecessors,
                review: ReviewState::Running {
                    sha: SHA.into(),
                    worker: "agent:h/s/dv".into(),
                    spawn: "sp".into(),
                    task: "task:r/s-rv".into(),
                    reviewer: reviewer.into(),
                    since: at(1),
                    down_since: None,
                },
                ..Default::default()
            };
            let s = PrLifecycle::Open(Box::new(open));
            let s = next(
                "o/r#7",
                &s,
                &PrEvent::ReviewPosted {
                    sha: SHA.into(),
                    findings: 0,
                    by: reviewer.into(),
                    at: at(2),
                },
            );
            let PrLifecycle::Open(open) = &s else {
                panic!("open")
            };
            assert!(
                matches!(open.review, ReviewState::Running { .. }),
                "{reviewer} is not independent of the work: {:?}",
                open.review
            );
        }
    }

    #[test]
    fn a_fresh_ready_after_a_finished_review_reopens_it_even_at_the_same_sha() {
        let spawn = PrEvent::ReviewerSpawn {
            id: "sp".into(),
            worker: "agent:h/s/dv".into(),
            sha: SHA.into(),
            task: "task:r/s-rv".into(),
            reviewer: "agent:h/s/rv".into(),
            at: at(2),
        };
        let running = PrEvent::ReviewerSpawnResult {
            spawn: "sp".into(),
            ok: true,
            error: None,
            at: at(3),
        };
        for finish in [
            PrEvent::ReviewPosted {
                sha: SHA.into(),
                findings: 0,
                by: "agent:h/s/rv".into(),
                at: at(4),
            },
            PrEvent::ReviewerTaskClosed {
                task: "task:r/s-rv".into(),
                at: at(4),
            },
        ] {
            let mut s = PrLifecycle::default();
            s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
            s = next("o/r#7", &s, &spawn);
            s = next("o/r#7", &s, &running);
            s = next("o/r#7", &s, &finish);
            s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 5, true));
            let PrLifecycle::Open(open) = &s else {
                panic!("open")
            };
            assert!(
                matches!(
                    &open.review,
                    ReviewState::Due { sha, .. } if sha == SHA
                ),
                "a finished review must be askable again: {:?}",
                open.review
            );
        }
    }

    #[test]
    fn a_reviewer_down_before_the_spawn_result_carries_into_running() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: "agent:h/s/dv".into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: "agent:h/s/rv".into(),
                at: at(2),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerDown {
                agent: "agent:h/s/rv".into(),
                at: at(3),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawnResult {
                spawn: "sp".into(),
                ok: true,
                error: None,
                at: at(4),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        let ReviewState::Running { down_since, .. } = &open.review else {
            panic!("running: {:?}", open.review)
        };
        assert_eq!(*down_since, Some(at(3)));
    }

    #[test]
    fn events_of_the_prior_same_sha_review_attempt_do_not_move_the_next_one() {
        let spawn = |id: &str, reviewer: &str, at_s: i64| PrEvent::ReviewerSpawn {
            id: id.into(),
            worker: "agent:h/s/dv".into(),
            sha: SHA.into(),
            task: format!("task:r/{reviewer}"),
            reviewer: format!("agent:h/s/{reviewer}"),
            at: at(at_s),
        };
        let result = |id: &str, at_s: i64| PrEvent::ReviewerSpawnResult {
            spawn: id.into(),
            ok: true,
            error: None,
            at: at(at_s),
        };
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next("o/r#7", &s, &spawn("sp1", "rv1", 2));
        s = next("o/r#7", &s, &result("sp1", 3));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerTaskClosed {
                task: "task:r/rv1".into(),
                at: at(4),
            },
        );
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 5, true));
        s = next("o/r#7", &s, &spawn("sp2", "rv2", 6));
        s = next("o/r#7", &s, &result("sp2", 7));
        // The old attempt's late report and duplicate result are not the new attempt's evidence.
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewPosted {
                sha: SHA.into(),
                findings: 0,
                by: "agent:h/s/rv1".into(),
                at: at(8),
            },
        );
        s = next("o/r#7", &s, &result("sp1", 9));
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::Running { .. }),
            "the second attempt is still running: {:?}",
            open.review
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewPosted {
                sha: SHA.into(),
                findings: 2,
                by: "agent:h/s/rv2".into(),
                at: at(10),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(matches!(
            open.review,
            ReviewState::Reviewed { findings: 2, .. }
        ));
    }

    #[test]
    fn binding_the_verdict_writer_as_implementer_refuses_a_ready_verdict() {
        let mut s = PrLifecycle::default();
        s = next(
            "o/r#7",
            &s,
            &PrEvent::Verdict {
                sha: SHA.into(),
                verdict: crate::event::Verdict::Ready,
                by: "agent:h/s/dv".into(),
                refused: None,
                at: at(1),
                at_head: None,
            },
        );
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 2, true));
        let PrLifecycle::Open(open) = s else {
            panic!("open")
        };
        assert!(matches!(open.verdict, VerdictState::Refused { .. }));
    }

    #[test]
    fn a_review_posted_before_the_spawn_result_still_counts_once_that_spawn_is_up() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: "agent:h/s/dv".into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: "agent:h/s/rv".into(),
                at: at(2),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewPosted {
                sha: SHA.into(),
                findings: 1,
                by: "agent:h/s/rv".into(),
                at: at(3),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::Requested { .. }),
            "the result has not proved the reviewer yet: {:?}",
            open.review
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawnResult {
                spawn: "sp".into(),
                ok: true,
                error: None,
                at: at(4),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::Reviewed { findings: 1, .. }),
            "the folded post is the successful attempt's evidence: {:?}",
            open.review
        );
    }

    #[test]
    fn a_review_posted_before_a_failed_spawn_result_never_counts() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawn {
                id: "sp".into(),
                worker: "agent:h/s/dv".into(),
                sha: SHA.into(),
                task: "task:r/s-rv".into(),
                reviewer: "agent:h/s/rv".into(),
                at: at(2),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewPosted {
                sha: SHA.into(),
                findings: 1,
                by: "agent:h/s/rv".into(),
                at: at(3),
            },
        );
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawnResult {
                spawn: "sp".into(),
                ok: false,
                error: Some("brief did not start".into()),
                at: at(4),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::Gone { .. }),
            "a failed spawn cannot authorize its post: {:?}",
            open.review
        );
    }

    #[test]
    fn a_fresh_ready_does_not_inherit_the_prior_attempts_pending_review_post() {
        let spawn = |id: &str, reviewer: &str, at_s: i64| PrEvent::ReviewerSpawn {
            id: id.into(),
            worker: "agent:h/s/dv".into(),
            sha: SHA.into(),
            task: format!("task:r/{reviewer}"),
            reviewer: format!("agent:h/s/{reviewer}"),
            at: at(at_s),
        };
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next("o/r#7", &s, &spawn("sp1", "rv1", 2));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewPosted {
                sha: SHA.into(),
                findings: 1,
                by: "agent:h/s/rv1".into(),
                at: at(3),
            },
        );
        s = next("o/r#7", &s, &ready("agent:h/s/dv", OTHER, 4, true));
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 5, true));
        s = next("o/r#7", &s, &spawn("sp2", "rv1", 6));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ReviewerSpawnResult {
                spawn: "sp2".into(),
                ok: true,
                error: None,
                at: at(7),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        assert!(
            matches!(open.review, ReviewState::Running { .. }),
            "the new attempt needs its own post: {:?}",
            open.review
        );
    }

    #[test]
    fn merge_done_written_before_the_current_attempt_does_not_end_it() {
        let mut s = PrLifecycle::default();
        // The same sha can be a reopened PR's new attempt: the write time, not the sha alone,
        // distinguishes the terminal evidence's attempt.
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 3, true));
        let before = s.clone();
        s = next(
            "o/r#7",
            &s,
            &PrEvent::MergeDone {
                sha: SHA.into(),
                commit: None,
                skip_review: None,
                at: at(2),
            },
        );
        assert_eq!(s, before, "the close evidence predates this attempt");
    }

    #[test]
    fn a_ready_written_after_the_end_reopens_the_pr_but_a_spooled_one_does_not() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::MergeDone {
                sha: SHA.into(),
                commit: Some("m".into()),
                skip_review: None,
                at: at(5),
            },
        );
        let ended = s.clone();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 4, true));
        assert_eq!(s, ended, "written before the end: old attempt evidence");
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 6, true));
        assert!(
            matches!(s, PrLifecycle::Open(_)),
            "written after it: a reopened PR's new attempt"
        );
    }

    #[test]
    fn a_handoff_moves_the_readys_profile_repo_and_lead_to_the_replacement() {
        let mut s = PrLifecycle::default();
        s = next("o/r#7", &s, &ready("agent:h/s/dv", SHA, 1, true));
        s = next(
            "o/r#7",
            &s,
            &PrEvent::ImplementerReplaced {
                old: "agent:h/s/dv".into(),
                new: "agent:h/s/dv-2".into(),
                profile: "codex".into(),
                repo: "o/other".into(),
                lead: Some("agent:h/s/new-lead".into()),
            },
        );
        let PrLifecycle::Open(open) = &s else {
            panic!("open")
        };
        let ready = open.ready.as_ref().expect("ready");
        assert_eq!(ready.worker, "agent:h/s/dv-2");
        assert_eq!(ready.profile.as_deref(), Some("codex"));
        assert_eq!(ready.repo.as_deref(), Some("o/other"));
        assert_eq!(ready.lead.as_deref(), Some("agent:h/s/new-lead"));
    }
}
