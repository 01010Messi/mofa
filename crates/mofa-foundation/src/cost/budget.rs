//! Budget enforcer — concrete async per-agent budget enforcement.

use mofa_kernel::budget::{BudgetConfig, BudgetError, BudgetStatus};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Usage tracked per day (cost, tokens, day_key)
pub type AgentDailyUsage = (f64, u64, String);

/// Session usage of one agent: session_id -> (cost, tokens)
pub type AgentSessionUsage = HashMap<String, (f64, u64)>;

/// Session id used by the agent-only methods ([`BudgetEnforcer::check_budget`],
/// [`BudgetEnforcer::record_usage`]) that don't take a session id.
pub const DEFAULT_SESSION_ID: &str = "";

/// Per-agent budget enforcer. Thread-safe.
///
/// Budget limits are defined by [`BudgetConfig`] (from `mofa-kernel`) and set
/// per agent. Session limits (`max_*_per_session`) are tracked per
/// `(agent_id, session_id)`, so each session of an agent has its own session
/// budget. Daily limits (`max_*_per_day`) are tracked per agent and count
/// usage from all of its sessions.
#[derive(Debug, Clone)]
pub struct BudgetEnforcer {
    configs: Arc<RwLock<HashMap<String, BudgetConfig>>>,
    /// agent_id -> session usage of that agent
    session_usage: Arc<RwLock<HashMap<String, AgentSessionUsage>>>,
    daily_usage: Arc<RwLock<HashMap<String, AgentDailyUsage>>>,
}

impl BudgetEnforcer {
    pub fn new() -> Self {
        Self {
            configs: Arc::new(RwLock::new(HashMap::new())),
            session_usage: Arc::new(RwLock::new(HashMap::new())),
            daily_usage: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn set_budget(&self, agent_id: impl Into<String>, config: BudgetConfig) {
        self.configs.write().await.insert(agent_id.into(), config);
    }

    pub async fn get_budget(&self, agent_id: &str) -> Option<BudgetConfig> {
        self.configs.read().await.get(agent_id).cloned()
    }

    /// Check budget before an LLM call. Returns `Err(BudgetError)` if over limit.
    ///
    /// Uses the agent's default session; see [`Self::check_session_budget`].
    pub async fn check_budget(&self, agent_id: &str) -> Result<(), BudgetError> {
        self.check_session_budget(agent_id, DEFAULT_SESSION_ID)
            .await
    }

    /// Check the session limits of `session_id` and the agent's daily limits
    /// before an LLM call. Returns `Err(BudgetError)` if over limit.
    pub async fn check_session_budget(
        &self,
        agent_id: &str,
        session_id: &str,
    ) -> Result<(), BudgetError> {
        let configs = self.configs.read().await;
        let config = match configs.get(agent_id) {
            Some(c) if c.has_limits() => c,
            _ => return Ok(()),
        };

        let session = self.session_usage.read().await;
        if let Some(&(cost, tokens)) = session.get(agent_id).and_then(|s| s.get(session_id)) {
            if let Some(max) = config.max_cost_per_session
                && cost >= max
            {
                return Err(BudgetError::SessionCostExceeded {
                    spent: cost,
                    limit: max,
                });
            }
            if let Some(max) = config.max_tokens_per_session
                && tokens >= max
            {
                return Err(BudgetError::SessionTokensExceeded {
                    used: tokens,
                    limit: max,
                });
            }
        }

        let today = today_key();
        let daily = self.daily_usage.read().await;
        if let Some(&(cost, tokens, ref date)) = daily.get(agent_id)
            && date == &today
        {
            if let Some(max) = config.max_cost_per_day
                && cost >= max
            {
                return Err(BudgetError::DailyCostExceeded {
                    spent: cost,
                    limit: max,
                });
            }
            if let Some(max) = config.max_tokens_per_day
                && tokens >= max
            {
                return Err(BudgetError::DailyTokensExceeded {
                    used: tokens,
                    limit: max,
                });
            }
        }

        Ok(())
    }

    /// Record usage after a successful LLM call.
    ///
    /// Uses the agent's default session; see [`Self::record_session_usage`].
    pub async fn record_usage(&self, agent_id: &str, cost: f64, tokens: u64) {
        self.record_session_usage(agent_id, DEFAULT_SESSION_ID, cost, tokens)
            .await;
    }

    /// Record usage for `session_id` after a successful LLM call. The usage
    /// also counts towards the agent's daily totals.
    pub async fn record_session_usage(
        &self,
        agent_id: &str,
        session_id: &str,
        cost: f64,
        tokens: u64,
    ) {
        {
            let mut session = self.session_usage.write().await;
            let entry = session
                .entry(agent_id.to_string())
                .or_default()
                .entry(session_id.to_string())
                .or_insert((0.0, 0));
            entry.0 += cost;
            entry.1 += tokens;
        }
        {
            let today = today_key();
            let mut daily = self.daily_usage.write().await;
            let entry = daily
                .entry(agent_id.to_string())
                .or_insert((0.0, 0, today.clone()));
            if entry.2 != today {
                entry.0 = 0.0;
                entry.1 = 0;
                entry.2 = today;
            }
            entry.0 += cost;
            entry.1 += tokens;
        }
    }

    /// Budget status of an agent. `session_cost` / `session_tokens` are the
    /// totals of all of the agent's sessions since they were last reset.
    pub async fn get_status(&self, agent_id: &str) -> BudgetStatus {
        let (session_cost, session_tokens) = self
            .session_usage
            .read()
            .await
            .get(agent_id)
            .map(|sessions| {
                sessions
                    .values()
                    .fold((0.0, 0), |(c, t), &(cost, tokens)| (c + cost, t + tokens))
            })
            .unwrap_or((0.0, 0));
        self.build_status(agent_id, session_cost, session_tokens)
            .await
    }

    /// Budget status of one session of an agent. Daily figures cover all of
    /// the agent's sessions.
    pub async fn get_session_status(&self, agent_id: &str, session_id: &str) -> BudgetStatus {
        let (session_cost, session_tokens) = self
            .session_usage
            .read()
            .await
            .get(agent_id)
            .and_then(|sessions| sessions.get(session_id))
            .copied()
            .unwrap_or((0.0, 0));
        self.build_status(agent_id, session_cost, session_tokens)
            .await
    }

    async fn build_status(
        &self,
        agent_id: &str,
        session_cost: f64,
        session_tokens: u64,
    ) -> BudgetStatus {
        let config = self
            .configs
            .read()
            .await
            .get(agent_id)
            .cloned()
            .unwrap_or_default();
        let today = today_key();
        let (daily_cost, daily_tokens) = {
            let daily = self.daily_usage.read().await;
            match daily.get(agent_id) {
                Some(&(cost, tokens, ref date)) if date == &today => (cost, tokens),
                _ => (0.0, 0),
            }
        };
        BudgetStatus::new(
            session_cost,
            daily_cost,
            session_tokens,
            daily_tokens,
            config,
        )
    }

    /// Clear the session usage of all of the agent's sessions. Daily usage is kept.
    pub async fn reset_session(&self, agent_id: &str) {
        self.session_usage.write().await.remove(agent_id);
    }

    /// Clear the session usage of one session. Daily usage is kept.
    pub async fn reset_session_usage(&self, agent_id: &str, session_id: &str) {
        let mut session = self.session_usage.write().await;
        if let Some(sessions) = session.get_mut(agent_id) {
            sessions.remove(session_id);
            if sessions.is_empty() {
                session.remove(agent_id);
            }
        }
    }

    pub async fn reset_usage(&self, agent_id: &str) {
        self.session_usage.write().await.remove(agent_id);
        self.daily_usage.write().await.remove(agent_id);
    }
}

impl Default for BudgetEnforcer {
    fn default() -> Self {
        Self::new()
    }
}

/// Day-based key for daily bucketing (UTC)
fn today_key() -> String {
    let days = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        / 86400;
    format!("day-{}", days)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_enforcer_no_config_allows_all() {
        let enforcer = BudgetEnforcer::new();
        assert!(enforcer.check_budget("agent-1").await.is_ok());
    }

    #[tokio::test]
    async fn test_enforcer_within_budget() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_cost_per_session(10.0)
                    .unwrap(),
            )
            .await;
        enforcer.record_usage("agent-1", 5.0, 1000).await;
        assert!(enforcer.check_budget("agent-1").await.is_ok());
    }

    #[tokio::test]
    async fn test_enforcer_session_cost_exceeded() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_cost_per_session(10.0)
                    .unwrap(),
            )
            .await;
        enforcer.record_usage("agent-1", 11.0, 5000).await;
        let result = enforcer.check_budget("agent-1").await;
        assert!(result.is_err());
        match result.unwrap_err() {
            BudgetError::SessionCostExceeded { spent, limit } => {
                assert!((spent - 11.0).abs() < 0.001);
                assert!((limit - 10.0).abs() < 0.001);
            }
            other => panic!("Expected SessionCostExceeded, got: {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_enforcer_token_exceeded() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_tokens_per_session(1000)
                    .unwrap(),
            )
            .await;
        enforcer.record_usage("agent-1", 0.0, 1500).await;
        assert!(enforcer.check_budget("agent-1").await.is_err());
    }

    #[tokio::test]
    async fn test_enforcer_reset_session() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_cost_per_session(10.0)
                    .unwrap(),
            )
            .await;
        enforcer.record_usage("agent-1", 11.0, 5000).await;
        assert!(enforcer.check_budget("agent-1").await.is_err());
        enforcer.reset_session("agent-1").await;
        assert!(enforcer.check_budget("agent-1").await.is_ok());
    }

    #[tokio::test]
    async fn test_enforcer_get_status() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_cost_per_session(10.0)
                    .and_then(|c| c.with_max_tokens_per_session(50_000))
                    .unwrap(),
            )
            .await;
        enforcer.record_usage("agent-1", 3.50, 2000).await;
        enforcer.record_usage("agent-1", 1.25, 800).await;
        let status = enforcer.get_status("agent-1").await;
        assert!((status.session_cost - 4.75).abs() < 0.001);
        assert_eq!(status.session_tokens, 2800);
        assert!(!status.is_exceeded());
    }

    #[tokio::test]
    async fn test_enforcer_sessions_have_separate_session_budgets() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_tokens_per_session(1000)
                    .unwrap(),
            )
            .await;
        enforcer
            .record_session_usage("agent-1", "session-a", 0.0, 1500)
            .await;
        assert!(
            enforcer
                .check_session_budget("agent-1", "session-a")
                .await
                .is_err()
        );
        assert!(
            enforcer
                .check_session_budget("agent-1", "session-b")
                .await
                .is_ok()
        );
        assert_eq!(
            enforcer
                .get_session_status("agent-1", "session-b")
                .await
                .session_tokens,
            0
        );
    }

    #[tokio::test]
    async fn test_enforcer_daily_budget_counts_all_sessions() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_tokens_per_session(1000)
                    .and_then(|c| c.with_max_tokens_per_day(1500))
                    .unwrap(),
            )
            .await;
        enforcer
            .record_session_usage("agent-1", "session-a", 0.0, 800)
            .await;
        enforcer
            .record_session_usage("agent-1", "session-b", 0.0, 800)
            .await;
        // Each session is under its session limit, but together they are over
        // the daily limit, which also blocks a brand new session.
        match enforcer.check_session_budget("agent-1", "session-c").await {
            Err(BudgetError::DailyTokensExceeded { used, limit }) => {
                assert_eq!(used, 1600);
                assert_eq!(limit, 1500);
            }
            other => panic!("Expected DailyTokensExceeded, got: {:?}", other),
        }
        let status = enforcer.get_status("agent-1").await;
        assert_eq!(status.session_tokens, 1600);
        assert_eq!(status.daily_tokens, 1600);
    }

    #[tokio::test]
    async fn test_enforcer_reset_one_session() {
        let enforcer = BudgetEnforcer::new();
        enforcer
            .set_budget(
                "agent-1",
                BudgetConfig::default()
                    .with_max_cost_per_session(10.0)
                    .unwrap(),
            )
            .await;
        enforcer
            .record_session_usage("agent-1", "session-a", 11.0, 0)
            .await;
        enforcer
            .record_session_usage("agent-1", "session-b", 11.0, 0)
            .await;
        enforcer.reset_session_usage("agent-1", "session-a").await;
        assert!(
            enforcer
                .check_session_budget("agent-1", "session-a")
                .await
                .is_ok()
        );
        assert!(
            enforcer
                .check_session_budget("agent-1", "session-b")
                .await
                .is_err()
        );
        // Daily usage is not cleared by a session reset.
        assert!((enforcer.get_status("agent-1").await.daily_cost - 22.0).abs() < 0.001);
    }
}
