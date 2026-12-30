//! Per-thread bot turn tracking for runaway-loop prevention.
//!
//! Shared between Discord and Slack adapters so both platforms apply the same
//! soft/hard limit semantics. Both counters reset on a human message in the
//! thread. Runs before self-check so a bot's own messages count too — this
//! means `soft_limit=20` caps the *total* bot messages in a thread, not per-bot.

use std::collections::{HashMap, VecDeque};
use std::sync::OnceLock;

use regex::Regex;
use sha2::{Digest, Sha256};

/// Absolute per-thread cap on consecutive bot turns without human intervention.
/// A human message resets both soft and hard counters to 0, allowing bots to
/// resume. This is *not* a lifetime total — it guards against runaway loops
/// between human resets.
pub const HARD_BOT_TURN_LIMIT: u32 = 1000;

/// Stable prefix used in all bot turn limit warning messages.
/// Referenced by the dedup check in the Discord adapter — changing this
/// string requires updating the dedup check too.
pub const BOT_TURN_LIMIT_WARNING_PREFIX: &str = "⚠️ Bot turn limit reached";

#[derive(Debug, PartialEq, Eq)]
pub enum TurnResult {
    /// Counter below limits — continue normally.
    Ok,
    /// Counter == soft_limit — warn once, then stop.
    SoftLimit(u32),
    /// Counter > soft_limit — silently stop (already warned).
    Throttled,
    /// Counter == HARD_BOT_TURN_LIMIT — warn once, then stop.
    HardLimit,
    /// Counter > HARD_BOT_TURN_LIMIT — silently stop (already warned).
    Stopped,
}

pub struct BotTurnTracker {
    soft_limit: u32,
    counts: HashMap<String, (u32, u32)>,
}

impl BotTurnTracker {
    pub fn new(soft_limit: u32) -> Self {
        Self {
            soft_limit,
            counts: HashMap::new(),
        }
    }

    pub fn on_bot_message(&mut self, thread_id: &str) -> TurnResult {
        let (soft, hard) = self.counts.entry(thread_id.to_string()).or_insert((0, 0));
        *soft += 1;
        *hard += 1;
        if *hard > HARD_BOT_TURN_LIMIT {
            TurnResult::Stopped
        } else if *hard == HARD_BOT_TURN_LIMIT {
            TurnResult::HardLimit
        } else if *soft > self.soft_limit {
            TurnResult::Throttled
        } else if *soft == self.soft_limit {
            TurnResult::SoftLimit(*soft)
        } else {
            TurnResult::Ok
        }
    }

    pub fn on_human_message(&mut self, thread_id: &str) {
        if let Some((soft, hard)) = self.counts.get_mut(thread_id) {
            *soft = 0;
            *hard = 0;
        }
    }

    /// High-level decision for a bot message: increments the counter and
    /// returns what the adapter should do. Collapses the warn-once semantics
    /// and user-facing message formatting so Discord/Slack (and future adapters)
    /// don't duplicate the match.
    pub fn classify_bot_message(&mut self, thread_id: &str) -> TurnAction {
        match self.on_bot_message(thread_id) {
            TurnResult::Ok => TurnAction::Continue,
            TurnResult::SoftLimit(n) => TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                turns: n,
                user_message: format!(
                    "{} ({n}/{soft}). \
                     A human must reply in this thread to continue bot-to-bot conversation.",
                    BOT_TURN_LIMIT_WARNING_PREFIX,
                    soft = self.soft_limit,
                ),
            },
            TurnResult::HardLimit => TurnAction::WarnAndStop {
                severity: TurnSeverity::Hard,
                turns: HARD_BOT_TURN_LIMIT,
                user_message: format!(
                    "🛑 Hard bot turn limit reached ({HARD_BOT_TURN_LIMIT}). \
                     A human must reply to continue."
                ),
            },
            TurnResult::Throttled | TurnResult::Stopped => TurnAction::SilentStop,
        }
    }
}

// ---------------------------------------------------------------------------
// Admission-aware bot guard
// ---------------------------------------------------------------------------

/// Rolling window used by [`BotAdmissionGuard`]'s optional rate cap.
pub const BOT_ADMISSION_WINDOW_SECS: u64 = 3600;

/// One platform-agnostic arrival event in a dispatcher batch.
///
/// The guard deliberately evaluates a whole batch, not each Discord/Slack
/// message: one ACP/model turn is the unit of cost, regardless of how many
/// transport messages were merged into that turn.
#[derive(Debug, Clone)]
pub struct AdmissionEvent {
    pub is_bot: bool,
    pub text: String,
    pub sender_id: String,
    pub receiver_id: String,
}

impl AdmissionEvent {
    pub fn new(
        is_bot: bool,
        text: impl Into<String>,
        sender_id: impl Into<String>,
        receiver_id: impl Into<String>,
    ) -> Self {
        Self {
            is_bot,
            text: text.into(),
            sender_id: sender_id.into(),
            receiver_id: receiver_id.into(),
        }
    }
}

#[derive(Debug, Default)]
struct AdmissionThreadState {
    /// Consecutive admitted bot-caused model turns without fresh progress.
    no_progress: u32,
    /// Consecutive admitted bot-caused model turns without human intervention.
    hard: u32,
    /// Unix timestamps of admitted bot-caused model turns inside the window.
    admissions: VecDeque<u64>,
    /// Concrete evidence fingerprints already consumed as progress.
    progress_fingerprints: VecDeque<String>,
    soft_warned: bool,
    hard_warned: bool,
    rate_warned: bool,
}

impl AdmissionThreadState {
    fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Why the admission guard stopped a bot-caused batch before model entry.
///
/// Recovery bridges need this distinction: a rolling rate-window suppression
/// may be retried after the window ages out, while no-progress and hard-cap
/// suppressions require human intervention rather than automatic resurrection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionSuppressionCause {
    /// Compiled-in absolute consecutive bot-admission cap.
    HardTurnCap,
    /// Operator-configured rolling admission-rate window.
    RateWindow,
    /// Consecutive bot admissions carried no fresh progress evidence.
    NoProgress,
}

impl AdmissionSuppressionCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HardTurnCap => "hard_turn_cap",
            Self::RateWindow => "rate_window",
            Self::NoProgress => "no_progress",
        }
    }
}

/// Detailed outcome of admission classification. `TurnAction` remains the
/// compact public control signal; recovery transport additionally needs the
/// cause and, for rate windows, the earliest safe retry delay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionDecision {
    pub action: TurnAction,
    pub suppression_cause: Option<AdmissionSuppressionCause>,
    pub retry_after_secs: Option<u64>,
}

impl AdmissionDecision {
    fn continue_decision() -> Self {
        Self {
            action: TurnAction::Continue,
            suppression_cause: None,
            retry_after_secs: None,
        }
    }

    fn suppressed(
        action: TurnAction,
        suppression_cause: AdmissionSuppressionCause,
        retry_after_secs: Option<u64>,
    ) -> Self {
        Self {
            action,
            suppression_cause: Some(suppression_cause),
            retry_after_secs,
        }
    }
}

/// Admission-aware loop/cost guard used by the batched dispatcher.
///
/// Unlike [`BotTurnTracker`], this guard counts only bot-caused batches that are
/// about to enter the model. Passive bot chatter, a bot's own output, and
/// Discord/Slack message chunking do not consume the budget. Fresh artifact or
/// verdict evidence resets the no-progress streak; repeating the same evidence
/// does not.
pub struct BotAdmissionGuard {
    soft_limit: u32,
    max_per_hour: u32,
    window_secs: u64,
    states: HashMap<String, AdmissionThreadState>,
}

impl BotAdmissionGuard {
    /// `soft_limit` is the consecutive no-progress admission limit.
    /// `max_per_hour == 0` disables the rolling rate cap.
    pub fn new(soft_limit: u32, max_per_hour: u32) -> Self {
        Self {
            soft_limit,
            max_per_hour,
            window_secs: BOT_ADMISSION_WINDOW_SECS,
            states: HashMap::new(),
        }
    }

    /// Test-visible constructor for a custom rate window.
    pub fn with_window_secs(soft_limit: u32, max_per_hour: u32, window_secs: u64) -> Self {
        Self {
            soft_limit,
            max_per_hour,
            window_secs,
            states: HashMap::new(),
        }
    }

    /// Human intervention opens a new causal segment and clears both loop and
    /// burn-rate state for the thread.
    pub fn on_human_message(&mut self, thread_id: &str) {
        if let Some(state) = self.states.get_mut(thread_id) {
            state.reset();
        }
    }

    /// Evaluate one dispatcher batch as at most one model admission.
    ///
    /// Any human-authored event in the batch resets the thread and allows the
    /// batch: human intervention is definitionally outside a bot-only loop.
    /// Otherwise, if at least one bot-authored event is present, the whole
    /// batch is classified as one admission using the concatenated bot text as
    /// progress evidence. Even an empty-text bot batch counts: reaching this
    /// point means a model turn is about to be admitted (for example an
    /// attachment-only turn), so an empty prompt must not bypass the cost guard.
    pub fn classify_batch(
        &mut self,
        thread_id: &str,
        events: &[AdmissionEvent],
        now_unix: u64,
    ) -> TurnAction {
        self.classify_batch_detailed(thread_id, events, now_unix).action
    }

    /// Batch classification with recovery metadata. The detailed form is used
    /// by the dispatcher before it hands a suppressed batch to a recovery hook.
    pub fn classify_batch_detailed(
        &mut self,
        thread_id: &str,
        events: &[AdmissionEvent],
        now_unix: u64,
    ) -> AdmissionDecision {
        if events.iter().any(|event| !event.is_bot) {
            self.on_human_message(thread_id);
            return AdmissionDecision::continue_decision();
        }

        if !events.iter().any(|event| event.is_bot) {
            return AdmissionDecision::continue_decision();
        }
        let bot_texts: Vec<&str> = events
            .iter()
            .filter(|event| event.is_bot && !event.text.is_empty())
            .map(|event| event.text.as_str())
            .collect();
        let combined = bot_texts.join("\n");
        self.classify_bot_admission_detailed(thread_id, &combined, now_unix)
    }

    /// Evaluate one bot-caused model admission. Counters are committed only
    /// when the admission is allowed; suppressed attempts therefore do not
    /// themselves burn budget, but warn-once flags prevent warning spam.
    pub fn classify_bot_admission(
        &mut self,
        thread_id: &str,
        text: &str,
        now_unix: u64,
    ) -> TurnAction {
        self.classify_bot_admission_detailed(thread_id, text, now_unix)
            .action
    }

    fn classify_bot_admission_detailed(
        &mut self,
        thread_id: &str,
        text: &str,
        now_unix: u64,
    ) -> AdmissionDecision {
        let soft_limit = self.soft_limit;
        let max_per_hour = self.max_per_hour;
        let window_secs = self.window_secs;
        let state = self.states.entry(thread_id.to_string()).or_default();
        state
            .admissions
            .retain(|ts| now_unix.saturating_sub(*ts) <= window_secs);

        let fingerprint = progress_fingerprint(text);
        let fresh_progress = !fingerprint.is_empty()
            && !state
                .progress_fingerprints
                .iter()
                .any(|seen| seen == &fingerprint);
        let next_no_progress = if fresh_progress {
            0
        } else {
            state.no_progress.saturating_add(1)
        };
        let next_hard = state.hard.saturating_add(1);

        if next_hard > HARD_BOT_TURN_LIMIT {
            let cause = AdmissionSuppressionCause::HardTurnCap;
            if state.hard_warned {
                return AdmissionDecision::suppressed(TurnAction::SilentStop, cause, None);
            }
            state.hard_warned = true;
            return AdmissionDecision::suppressed(
                TurnAction::WarnAndStop {
                    severity: TurnSeverity::Hard,
                    turns: HARD_BOT_TURN_LIMIT,
                    user_message: format!(
                        "🛑 Hard bot turn limit reached ({HARD_BOT_TURN_LIMIT} consecutive bot model admissions). \
                         A human must reply to continue."
                    ),
                },
                cause,
                None,
            );
        }

        if max_per_hour > 0 && state.admissions.len() >= max_per_hour as usize {
            let retry_after_secs = state.admissions.front().map(|oldest| {
                let age = now_unix.saturating_sub(*oldest);
                window_secs.saturating_sub(age).saturating_add(1)
            });
            let cause = AdmissionSuppressionCause::RateWindow;
            if state.rate_warned {
                return AdmissionDecision::suppressed(
                    TurnAction::SilentStop,
                    cause,
                    retry_after_secs,
                );
            }
            state.rate_warned = true;
            return AdmissionDecision::suppressed(
                TurnAction::WarnAndStop {
                    severity: TurnSeverity::Hard,
                    turns: max_per_hour,
                    user_message: format!(
                        "{} ({max_per_hour}/{max_per_hour} bot model admissions in the last hour). \
                         Bot-to-bot admissions are paused until older admissions age out, or a human \
                         replies in this thread.",
                        BOT_TURN_LIMIT_WARNING_PREFIX,
                    ),
                },
                cause,
                retry_after_secs,
            );
        }

        if next_no_progress > soft_limit {
            let cause = AdmissionSuppressionCause::NoProgress;
            if state.soft_warned {
                return AdmissionDecision::suppressed(TurnAction::SilentStop, cause, None);
            }
            state.soft_warned = true;
            return AdmissionDecision::suppressed(
                TurnAction::WarnAndStop {
                    severity: TurnSeverity::Soft,
                    turns: soft_limit,
                    user_message: format!(
                        "{} ({soft_limit}/{soft_limit} consecutive bot model admissions without new progress). \
                         The next evidence-free bot admission was suppressed. A human must reply in this thread \
                         to continue bot-to-bot conversation.",
                        BOT_TURN_LIMIT_WARNING_PREFIX,
                    ),
                },
                cause,
                None,
            );
        }

        state.hard = next_hard;
        state.no_progress = next_no_progress;
        state.admissions.push_back(now_unix);
        // A successful admission means any time-based rate warning episode has
        // ended (older entries aged out or a human reset the guard), so a later
        // cap hit can warn again instead of disappearing silently forever.
        state.rate_warned = false;
        if fresh_progress {
            // Fresh evidence opens a new no-progress episode. The next episode
            // may need its own warning; warn-once is per episode, not process lifetime.
            state.soft_warned = false;
            state.progress_fingerprints.push_back(fingerprint);
            while state.progress_fingerprints.len() > 40 {
                state.progress_fingerprints.pop_front();
            }
        }
        AdmissionDecision::continue_decision()
    }
}

fn normalize_evidence(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn evidence_matches(re: &Regex, text: &str, limit: usize) -> Vec<String> {
    let mut out: Vec<String> = re
        .find_iter(text)
        .map(|m| normalize_evidence(m.as_str()))
        .collect();
    out.sort();
    out.dedup();
    out.truncate(limit);
    out
}

fn file_path_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)(?:(?:/Users/|/tmp/|/var/|\.{1,2}/)[^\s`'\")]+|[\w.-]+/[\w./-]+)\.(?:py|rs|toml|md|jsonl?|log|png|jpg|html|csv|sh|ya?ml|txt)\b"#)
            .expect("file path progress regex")
    })
}

fn commit_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)\b(?:commit|committed|sha|rev|revision)\s*[:#]?\s*[0-9a-f]{7,40}\b"#)
            .expect("commit progress regex")
    })
}

fn test_result_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)\b(?:pytest|unittest|cargo\s+test|npm\s+test|go\s+test)\b[^\n]{0,120}\b(?:pass|passed|ok|fail|failed|error)\b|\b\d+\s+(?:passed|failed)\b"#)
            .expect("test-result progress regex")
    })
}

fn explicit_verdict_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?im)^\s*(?:verdict|result|status|結論|结果|狀態|状态|驗收|验收|審查結果|审查结果|判定)\s*[:：]\s*(?:pass|passed|fail|failed|blocked|done|complete|ok|通過|通过|不通過|不通过|完成|閉環|闭环|卡住|退回)"#)
            .expect("explicit-verdict progress regex")
    })
}

fn task_state_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)\b(?:P\d+|案\d+|task[-_ ]?[A-Za-z0-9]+)\b[^\n]{0,80}(?:done|complete|closed|pass|failed|blocked|已完成|閉環|闭环|退回|通過|通过)"#)
            .expect("task-state progress regex")
    })
}

fn completion_claim_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?:測試通過|测试通过|驗證通過|验证通过|修復完成|修复完成|已完成並驗證|已完成并验证|已閉環|已闭环)"#)
            .expect("completion-claim progress regex")
    })
}

/// Return a fingerprint of concrete progress evidence, or an empty string when
/// no strong evidence is present. Reusing the same fingerprint must not reset
/// the no-progress streak forever; genuinely new paths, commits, test results,
/// verdicts, or completion claims produce a different fingerprint.
fn progress_fingerprint(text: &str) -> String {
    let mut parts = Vec::new();
    let groups = [
        ("artifact_path", file_path_re(), 12usize),
        ("commit", commit_re(), 8usize),
        ("test_result", test_result_re(), 8usize),
        ("explicit_verdict", explicit_verdict_re(), 8usize),
        ("task_state", task_state_re(), 8usize),
        ("completion_claim", completion_claim_re(), 8usize),
    ];
    for (name, re, limit) in groups {
        let matches = evidence_matches(re, text, limit);
        if !matches.is_empty() {
            parts.push(format!("{name}={}", matches.join("|")));
        }
    }
    if parts.is_empty() {
        return String::new();
    }
    let digest = Sha256::digest(parts.join("\n").as_bytes());
    digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
        .chars()
        .take(20)
        .collect()
}

/// Log severity hint for `TurnAction::WarnAndStop`.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum TurnSeverity {
    /// Soft limit — typically logged at `info!`.
    Soft,
    /// Hard absolute cap — typically logged at `warn!`.
    Hard,
}

/// High-level action for a bot message after calling
/// [`BotTurnTracker::classify_bot_message`].
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum TurnAction {
    /// Safe to continue processing this bot message.
    Continue,
    /// Stop processing; if the message did not come from our own bot, the
    /// caller should post `user_message` to the thread so humans see why
    /// the bot went quiet. `turns` is the counter value at the warning
    /// point — useful as a structured log field.
    WarnAndStop {
        severity: TurnSeverity,
        turns: u32,
        user_message: String,
    },
    /// Stop processing silently — the warning was already sent on a previous
    /// turn; further warnings would spam the thread.
    SilentStop,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bot_turns_increment() {
        let mut t = BotTurnTracker::new(5);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
    }

    #[test]
    fn soft_limit_triggers() {
        let mut t = BotTurnTracker::new(3);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::SoftLimit(3));
    }

    #[test]
    fn human_resets_both_counters() {
        let mut t = BotTurnTracker::new(3);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        t.on_human_message("t1");
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::SoftLimit(3));
    }

    #[test]
    fn hard_limit_triggers() {
        let mut t = BotTurnTracker::new(HARD_BOT_TURN_LIMIT + 1);
        for _ in 0..HARD_BOT_TURN_LIMIT - 1 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        assert_eq!(t.on_bot_message("t1"), TurnResult::HardLimit);
    }

    #[test]
    fn hard_limit_does_not_fire_at_legacy_100() {
        let mut t = BotTurnTracker::new(HARD_BOT_TURN_LIMIT + 1);
        for i in 1..=100 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok, "turn {i}");
        }
    }

    #[test]
    fn hard_limit_resets_on_human() {
        let mut t = BotTurnTracker::new(HARD_BOT_TURN_LIMIT + 1);
        for _ in 0..HARD_BOT_TURN_LIMIT - 1 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        t.on_human_message("t1");
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
    }

    #[test]
    fn hard_before_soft_when_equal() {
        let mut t = BotTurnTracker::new(HARD_BOT_TURN_LIMIT);
        for _ in 0..HARD_BOT_TURN_LIMIT - 1 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        assert_eq!(t.on_bot_message("t1"), TurnResult::HardLimit);
    }

    #[test]
    fn threads_are_independent() {
        let mut t = BotTurnTracker::new(3);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::SoftLimit(3));
        assert_eq!(t.on_bot_message("t2"), TurnResult::Ok);
    }

    #[test]
    fn human_on_unknown_thread_is_noop() {
        let mut t = BotTurnTracker::new(5);
        t.on_human_message("unknown");
    }

    #[test]
    fn two_bot_pingpong_hits_soft_limit() {
        let mut t = BotTurnTracker::new(20);
        for i in 1..20 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok, "turn {i}");
        }
        assert_eq!(t.on_bot_message("t1"), TurnResult::SoftLimit(20));
    }

    #[test]
    fn two_bot_pingpong_human_resets() {
        let mut t = BotTurnTracker::new(20);
        for _ in 0..15 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        t.on_human_message("t1");
        for _ in 0..15 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        for _ in 0..4 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        assert_eq!(t.on_bot_message("t1"), TurnResult::SoftLimit(20));
    }

    #[test]
    fn soft_limit_warn_once_semantics() {
        let mut t = BotTurnTracker::new(20);
        for _ in 0..19 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        assert_eq!(t.on_bot_message("t1"), TurnResult::SoftLimit(20));
        assert_eq!(t.on_bot_message("t1"), TurnResult::Throttled);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Throttled);
    }

    #[test]
    fn hard_limit_warn_once_semantics() {
        let mut t = BotTurnTracker::new(HARD_BOT_TURN_LIMIT + 1);
        for _ in 0..HARD_BOT_TURN_LIMIT - 1 {
            assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        }
        assert_eq!(t.on_bot_message("t1"), TurnResult::HardLimit);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Stopped);
    }

    // System messages (thread created, pin, etc.) must not reset the counter.
    // Filtering happens at the call site; this verifies the counter stays put
    // when on_human_message is never called. Regression for openabdev/openab#497.
    #[test]
    fn system_message_does_not_reset_counter() {
        let mut t = BotTurnTracker::new(3);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::Ok);
        assert_eq!(t.on_bot_message("t1"), TurnResult::SoftLimit(3));
    }

    #[test]
    fn classify_returns_continue_under_limits() {
        let mut t = BotTurnTracker::new(5);
        assert_eq!(t.classify_bot_message("t1"), TurnAction::Continue);
    }

    #[test]
    fn classify_returns_warn_and_stop_on_soft_limit() {
        let mut t = BotTurnTracker::new(3);
        let _ = t.classify_bot_message("t1");
        let _ = t.classify_bot_message("t1");
        assert_eq!(
            t.classify_bot_message("t1"),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                turns: 3,
                user_message: format!(
                    "{} (3/3). \
                     A human must reply in this thread to continue bot-to-bot conversation.",
                    BOT_TURN_LIMIT_WARNING_PREFIX,
                ),
            },
        );
    }

    #[test]
    fn classify_returns_silent_stop_past_soft_limit() {
        let mut t = BotTurnTracker::new(2);
        let _ = t.classify_bot_message("t1");
        let _ = t.classify_bot_message("t1");
        assert_eq!(t.classify_bot_message("t1"), TurnAction::SilentStop);
        assert_eq!(t.classify_bot_message("t1"), TurnAction::SilentStop);
    }

    #[test]
    fn classify_returns_warn_and_stop_on_hard_limit() {
        let mut t = BotTurnTracker::new(HARD_BOT_TURN_LIMIT + 1);
        for _ in 0..HARD_BOT_TURN_LIMIT - 1 {
            let _ = t.classify_bot_message("t1");
        }
        assert_eq!(
            t.classify_bot_message("t1"),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Hard,
                turns: HARD_BOT_TURN_LIMIT,
                user_message: format!(
                    "🛑 Hard bot turn limit reached ({HARD_BOT_TURN_LIMIT}). \
                     A human must reply to continue."
                ),
            },
        );
        assert_eq!(t.classify_bot_message("t1"), TurnAction::SilentStop);
    }

    #[test]
    fn classify_is_per_thread_independent() {
        let mut t = BotTurnTracker::new(2);
        assert_eq!(t.classify_bot_message("t1"), TurnAction::Continue);
        assert!(matches!(
            t.classify_bot_message("t1"),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                ..
            },
        ));
        assert_eq!(t.classify_bot_message("t2"), TurnAction::Continue);
        assert!(matches!(
            t.classify_bot_message("t2"),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                ..
            },
        ));
    }

    // End-to-end: human message must fully reset classify behavior on the
    // same thread, including unlocking new `Continue` responses.
    #[test]
    fn classify_resumes_after_human_message() {
        let mut t = BotTurnTracker::new(2);
        let _ = t.classify_bot_message("t1"); // Continue
        assert!(matches!(
            t.classify_bot_message("t1"),
            TurnAction::WarnAndStop { .. },
        ));
        // Without a human message, the next classify is silent.
        assert_eq!(t.classify_bot_message("t1"), TurnAction::SilentStop);
        // Human resets — classify starts at Continue again.
        t.on_human_message("t1");
        assert_eq!(t.classify_bot_message("t1"), TurnAction::Continue);
        assert!(matches!(
            t.classify_bot_message("t1"),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                turns: 2,
                ..
            },
        ));
    }
    // --- Admission-aware guard tests ---

    fn bot_event(text: &str) -> AdmissionEvent {
        AdmissionEvent::new(true, text, "bot-a", "bot-b")
    }

    #[test]
    fn admission_batch_counts_multiple_bot_messages_once() {
        let mut guard = BotAdmissionGuard::new(3, 0);
        let events = vec![bot_event("first"), bot_event("second"), bot_event("third")];
        assert_eq!(
            guard.classify_batch("t1", &events, 1000),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &events, 1001),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &events, 1002),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &events, 1003),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                turns: 3,
                ..
            }
        ));
    }

    #[test]
    fn admission_batch_human_event_resets_and_allows() {
        let mut guard = BotAdmissionGuard::new(2, 0);
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("one")], 1000),
            TurnAction::Continue
        );
        let mixed = vec![
            bot_event("two"),
            AdmissionEvent::new(false, "human intervention", "human", "bot-b"),
        ];
        assert_eq!(
            guard.classify_batch("t1", &mixed, 1001),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("three")], 1002),
            TurnAction::Continue
        );
    }

    #[test]
    fn admission_fresh_progress_resets_no_progress_streak() {
        let mut guard = BotAdmissionGuard::new(2, 0);
        assert_eq!(
            guard.classify_batch("t1", &[bot_event(" investigating")], 1000),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch(
                "t1",
                &[bot_event("Result: PASS\ncargo test passed: 3 passed")],
                1001,
            ),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("more work")], 1002),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("still no evidence")], 1003),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &[bot_event("yet another empty update")], 1004),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                turns: 2,
                ..
            }
        ));
    }

    #[test]
    fn admission_repeated_same_progress_does_not_reset() {
        let mut guard = BotAdmissionGuard::new(2, 0);
        let evidence = "Result: PASS\ncargo test passed: 3 passed";
        assert_eq!(
            guard.classify_batch("t1", &[bot_event(evidence)], 1000),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event(evidence)], 1001),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event(evidence)], 1002),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &[bot_event(evidence)], 1003),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                turns: 2,
                ..
            }
        ));
    }

    #[test]
    fn admission_empty_bot_text_still_counts_as_model_admission() {
        let mut guard = BotAdmissionGuard::new(1, 0);
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("")], 1000),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &[bot_event("")], 1001),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                turns: 1,
                ..
            }
        ));
    }

    #[test]
    fn admission_new_progress_evidence_resets_again() {
        let mut guard = BotAdmissionGuard::new(2, 0);
        assert_eq!(
            guard.classify_batch(
                "t1",
                &[bot_event("Result: PASS\ncargo test passed: 3 passed")],
                1000
            ),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("commit abc1234 fixed parser")], 1001),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("no evidence yet")], 1002),
            TurnAction::Continue
        );
    }

    #[test]
    fn admission_fresh_progress_rearms_soft_warning_for_next_episode() {
        let mut guard = BotAdmissionGuard::new(1, 0);
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("no evidence")], 1000),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &[bot_event("still none")], 1001),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Soft,
                ..
            }
        ));
        assert_eq!(
            guard.classify_batch(
                "t1",
                &[bot_event("Result: PASS\ncargo test passed: 3 passed")],
                1002,
            ),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("new episode")], 1003),
            TurnAction::Continue
        );
        assert!(
            matches!(
                guard.classify_batch("t1", &[bot_event("new episode still empty")], 1004),
                TurnAction::WarnAndStop {
                    severity: TurnSeverity::Soft,
                    ..
                }
            ),
            "fresh progress must re-arm the per-episode soft warning"
        );
    }

    #[test]
    fn admission_rate_limit_warns_once_and_suppressed_attempts_do_not_burn() {
        let mut guard = BotAdmissionGuard::new(100, 2);
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("one")], 1000),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("two")], 1001),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &[bot_event("three")], 1002),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Hard,
                turns: 2,
                ..
            }
        ));
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("four")], 1003),
            TurnAction::SilentStop
        );
        // The suppressed attempts did not enter the model, so after the window
        // only the two real admissions constrain the rate.
        assert_eq!(
            guard.classify_batch(
                "t1",
                &[bot_event("later")],
                1000 + BOT_ADMISSION_WINDOW_SECS + 1
            ),
            TurnAction::Continue
        );
    }

    #[test]
    fn admission_rate_warning_rearms_after_window_recovers() {
        let mut guard = BotAdmissionGuard::with_window_secs(100, 2, 10);
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("one")], 1000),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("two")], 1001),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &[bot_event("three")], 1002),
            TurnAction::WarnAndStop {
                severity: TurnSeverity::Hard,
                ..
            }
        ));
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("later")], 1012),
            TurnAction::Continue
        );
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("next")], 1013),
            TurnAction::Continue
        );
        assert!(
            matches!(
                guard.classify_batch("t1", &[bot_event("third in window")], 1014),
                TurnAction::WarnAndStop {
                    severity: TurnSeverity::Hard,
                    ..
                }
            ),
            "a later rate-limit episode must produce its own warning"
        );
    }

    #[test]
    fn admission_human_reset_clears_rate_and_warn_flags() {
        let mut guard = BotAdmissionGuard::new(1, 1);
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("one")], 1000),
            TurnAction::Continue
        );
        assert!(matches!(
            guard.classify_batch("t1", &[bot_event("two")], 1001),
            TurnAction::WarnAndStop { .. }
        ));
        guard.on_human_message("t1");
        assert_eq!(
            guard.classify_batch("t1", &[bot_event("three")], 1002),
            TurnAction::Continue
        );
    }

    #[test]
    fn admission_detects_multiline_verdict_and_artifact() {
        assert!(!progress_fingerprint("Verdict: PASS").is_empty());
        assert!(!progress_fingerprint("updated crates/openab-core/src/bot_turns.rs").is_empty());
        assert!(progress_fingerprint("ordinary status chatter").is_empty());
    }
}
