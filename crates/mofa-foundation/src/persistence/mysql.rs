//! MySQL/MariaDB 存储后端
//! MySQL/MariaDB storage backend
//!
//! 提供基于 MySQL/MariaDB 的持久化实现
//! Provides a persistence implementation based on MySQL/MariaDB

use super::entities::*;
use super::traits::*;
use async_trait::async_trait;
use sqlx::Row;
use sqlx::mysql::{MySqlPool, MySqlPoolOptions, MySqlRow};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use uuid::Uuid;

/// MySQL 存储
/// MySQL storage
pub struct MySqlStore {
    pool: MySqlPool,
    connected: AtomicBool,
}

impl MySqlStore {
    pub async fn connect(database_url: &str) -> PersistenceResult<Self> {
        let pool = MySqlPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|e| PersistenceError::Connection(e.to_string()))?;

        Ok(Self {
            pool,
            connected: AtomicBool::new(true),
        })
    }

    pub async fn connect_with_options(
        database_url: &str,
        max_connections: u32,
    ) -> PersistenceResult<Self> {
        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections)
            .connect(database_url)
            .await
            .map_err(|e| PersistenceError::Connection(e.to_string()))?;

        Ok(Self {
            pool,
            connected: AtomicBool::new(true),
        })
    }

    pub fn from_pool(pool: MySqlPool) -> Self {
        Self {
            pool,
            connected: AtomicBool::new(true),
        }
    }

    pub async fn shared(database_url: &str) -> PersistenceResult<Arc<Self>> {
        Ok(Arc::new(Self::connect(database_url).await?))
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    fn parse_message_row(row: &MySqlRow) -> PersistenceResult<LLMMessage> {
        let content_str: String = row
            .try_get("content")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let content: MessageContent = serde_json::from_str(&content_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let role_str: String = row
            .try_get("role")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let role = role_str
            .parse()
            .map_err(|e: String| PersistenceError::Serialization(e))?;

        let id_str: String = row
            .try_get("id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let id =
            Uuid::parse_str(&id_str).map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let session_id_str: String = row
            .try_get("chat_session_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let chat_session_id = Uuid::parse_str(&session_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let agent_id_str: String = row
            .try_get("agent_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let agent_id = Uuid::parse_str(&agent_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let user_id_str: String = row
            .try_get("user_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let user_id = Uuid::parse_str(&user_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let tenant_id: Uuid = row
            .try_get::<Option<String>, _>("tenant_id")
            .ok()
            .flatten()
            .and_then(|s| Uuid::parse_str(&s).ok())
            .unwrap_or(Uuid::nil());

        let parent_message_id: Option<Uuid> = row
            .try_get::<Option<String>, _>("parent_message_id")
            .ok()
            .flatten()
            .and_then(|s| Uuid::parse_str(&s).ok());

        Ok(LLMMessage {
            id,
            chat_session_id,
            agent_id,
            user_id,
            tenant_id,
            parent_message_id,
            role,
            content,
            create_time: row
                .try_get("create_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            update_time: row
                .try_get("update_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
        })
    }

    fn parse_api_call_row(row: &MySqlRow) -> PersistenceResult<LLMApiCall> {
        let status_str: String = row
            .try_get("status")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let status = match status_str.as_str() {
            "success" => ApiCallStatus::Success,
            "failed" => ApiCallStatus::Failed,
            "timeout" => ApiCallStatus::Timeout,
            "rate_limited" => ApiCallStatus::RateLimited,
            "cancelled" => ApiCallStatus::Cancelled,
            _ => ApiCallStatus::Failed,
        };

        let id_str: String = row
            .try_get("id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let id =
            Uuid::parse_str(&id_str).map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let session_id_str: String = row
            .try_get("chat_session_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let chat_session_id = Uuid::parse_str(&session_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let agent_id_str: String = row
            .try_get("agent_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let agent_id = Uuid::parse_str(&agent_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let user_id_str: String = row
            .try_get("user_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let user_id = Uuid::parse_str(&user_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let tenant_id: Uuid = row
            .try_get::<Option<String>, _>("tenant_id")
            .ok()
            .flatten()
            .and_then(|s| Uuid::parse_str(&s).ok())
            .unwrap_or(Uuid::nil());

        let request_message_id_str: String = row
            .try_get("request_message_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let request_message_id = Uuid::parse_str(&request_message_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let response_message_id_str: String = row
            .try_get("response_message_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let response_message_id = Uuid::parse_str(&response_message_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let prompt_tokens_details: Option<TokenDetails> = row
            .try_get::<Option<String>, _>("prompt_tokens_details")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());

        let completion_tokens_details: Option<TokenDetails> = row
            .try_get::<Option<String>, _>("completion_tokens_details")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());

        let price_details: Option<PriceDetails> = row
            .try_get::<Option<String>, _>("price_details")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());

        Ok(LLMApiCall {
            id,
            chat_session_id,
            agent_id,
            user_id,
            tenant_id,
            request_message_id,
            response_message_id,
            model_name: row
                .try_get("model_name")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            status,
            error_message: row.try_get("error_message").ok(),
            error_code: row.try_get("error_code").ok(),
            prompt_tokens: row.try_get("prompt_tokens").unwrap_or(0),
            completion_tokens: row.try_get("completion_tokens").unwrap_or(0),
            total_tokens: row.try_get("total_tokens").unwrap_or(0),
            prompt_tokens_details,
            completion_tokens_details,
            total_price: row.try_get("total_price").ok(),
            price_details,
            latency_ms: row.try_get("latency_ms").ok(),
            time_to_first_token_ms: row.try_get("time_to_first_token_ms").ok(),
            tokens_per_second: row.try_get("tokens_per_second").ok(),
            api_response_id: row.try_get("api_response_id").ok(),
            create_time: row
                .try_get("create_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            update_time: row
                .try_get("update_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
        })
    }

    fn parse_session_row(row: &MySqlRow) -> PersistenceResult<ChatSession> {
        let id_str: String = row
            .try_get("id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let id =
            Uuid::parse_str(&id_str).map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let user_id_str: String = row
            .try_get("user_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let user_id = Uuid::parse_str(&user_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let agent_id_str: String = row
            .try_get("agent_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let agent_id = Uuid::parse_str(&agent_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let tenant_id: Uuid = row
            .try_get::<Option<String>, _>("tenant_id")
            .ok()
            .flatten()
            .and_then(|s| Uuid::parse_str(&s).ok())
            .unwrap_or(Uuid::nil());

        let metadata: HashMap<String, serde_json::Value> = row
            .try_get::<Option<String>, _>("metadata")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();

        Ok(ChatSession {
            id,
            user_id,
            agent_id,
            tenant_id,
            title: row.try_get("title").ok(),
            metadata,
            create_time: row
                .try_get("create_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            update_time: row
                .try_get("update_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
        })
    }
}

#[async_trait]
impl MessageStore for MySqlStore {
    async fn save_message(&self, message: &LLMMessage) -> PersistenceResult<()> {
        let content_json = serde_json::to_string(&message.content)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        sqlx::query(
            r#"
            INSERT INTO entity_llm_message
            (id, chat_session_id, agent_id, user_id, tenant_id, parent_message_id, role, content, create_time, update_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE content = VALUES(content), update_time = VALUES(update_time)
            "#,
        )
        .bind(message.id.to_string())
        .bind(message.chat_session_id.to_string())
        .bind(message.agent_id.to_string())
        .bind(message.user_id.to_string())
        .bind(message.tenant_id.to_string())
        .bind(message.parent_message_id.map(|u| u.to_string()))
        .bind(message.role.to_string())
        .bind(content_json)
        .bind(message.create_time)
        .bind(message.update_time)
        .execute(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(())
    }

    async fn get_message(&self, id: Uuid) -> PersistenceResult<Option<LLMMessage>> {
        let row = sqlx::query("SELECT * FROM entity_llm_message WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_message_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn get_session_messages(&self, session_id: Uuid) -> PersistenceResult<Vec<LLMMessage>> {
        let rows = sqlx::query(
            "SELECT * FROM entity_llm_message WHERE chat_session_id = ? ORDER BY create_time ASC",
        )
        .bind(session_id.to_string())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_message_row).collect()
    }

    async fn get_session_messages_paginated(
        &self,
        session_id: Uuid,
        offset: i64,
        limit: i64,
    ) -> PersistenceResult<Vec<LLMMessage>> {
        let rows = sqlx::query("SELECT * FROM entity_llm_message WHERE chat_session_id = ? ORDER BY create_time ASC LIMIT ? OFFSET ?")
            .bind(session_id.to_string())
            .bind(limit)
            .bind(offset)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_message_row).collect()
    }

    async fn delete_message(&self, id: Uuid) -> PersistenceResult<bool> {
        let result = sqlx::query("DELETE FROM entity_llm_message WHERE id = ?")
            .bind(id.to_string())
            .execute(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(result.rows_affected() > 0)
    }

    async fn delete_session_messages(&self, session_id: Uuid) -> PersistenceResult<i64> {
        let result = sqlx::query("DELETE FROM entity_llm_message WHERE chat_session_id = ?")
            .bind(session_id.to_string())
            .execute(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(result.rows_affected() as i64)
    }

    async fn count_session_messages(&self, session_id: Uuid) -> PersistenceResult<i64> {
        let row = sqlx::query(
            "SELECT COUNT(*) as count FROM entity_llm_message WHERE chat_session_id = ?",
        )
        .bind(session_id.to_string())
        .fetch_one(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        let count: i64 = row
            .try_get("count")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        Ok(count)
    }
}

#[async_trait]
impl ApiCallStore for MySqlStore {
    async fn save_api_call(&self, call: &LLMApiCall) -> PersistenceResult<()> {
        let prompt_tokens_details = call
            .prompt_tokens_details
            .as_ref()
            .and_then(|d| serde_json::to_string(d).ok());
        let completion_tokens_details = call
            .completion_tokens_details
            .as_ref()
            .and_then(|d| serde_json::to_string(d).ok());
        let price_details = call
            .price_details
            .as_ref()
            .and_then(|d| serde_json::to_string(d).ok());

        sqlx::query(
            r#"
            INSERT INTO entity_llm_api_call
            (id, chat_session_id, agent_id, user_id, tenant_id, request_message_id, response_message_id,
             model_name, status, error_message, error_code, prompt_tokens, completion_tokens, total_tokens,
             prompt_tokens_details, completion_tokens_details, total_price, price_details,
             latency_ms, time_to_first_token_ms, tokens_per_second, api_response_id,
             create_time, update_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                status = VALUES(status), error_message = VALUES(error_message),
                completion_tokens = VALUES(completion_tokens), total_tokens = VALUES(total_tokens),
                update_time = VALUES(update_time), latency_ms = VALUES(latency_ms)
            "#,
        )
        .bind(call.id.to_string())
        .bind(call.chat_session_id.to_string())
        .bind(call.agent_id.to_string())
        .bind(call.user_id.to_string())
        .bind(call.tenant_id.to_string())
        .bind(call.request_message_id.to_string())
        .bind(call.response_message_id.to_string())
        .bind(&call.model_name)
        .bind(call.status.to_string())
        .bind(&call.error_message)
        .bind(&call.error_code)
        .bind(call.prompt_tokens)
        .bind(call.completion_tokens)
        .bind(call.total_tokens)
        .bind(prompt_tokens_details)
        .bind(completion_tokens_details)
        .bind(call.total_price)
        .bind(price_details)
        .bind(call.latency_ms)
        .bind(call.time_to_first_token_ms)
        .bind(call.tokens_per_second)
        .bind(&call.api_response_id)
        .bind(call.create_time)
        .bind(call.update_time)
        .execute(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(())
    }

    async fn get_api_call(&self, id: Uuid) -> PersistenceResult<Option<LLMApiCall>> {
        let row = sqlx::query("SELECT * FROM entity_llm_api_call WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_api_call_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn query_api_calls(&self, filter: &QueryFilter) -> PersistenceResult<Vec<LLMApiCall>> {
        let mut sql = String::from("SELECT * FROM entity_llm_api_call WHERE 1=1");
        let binds = push_api_call_filters(&mut sql, filter);

        sql.push_str(" ORDER BY create_time DESC");

        let limit = filter.limit.unwrap_or(100);
        let offset = filter.offset.unwrap_or(0);
        sql.push_str(&format!(" LIMIT {} OFFSET {}", limit, offset));

        let rows = bind_api_call_filters(sqlx::query(&sql), &binds)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_api_call_row).collect()
    }

    async fn get_statistics(&self, filter: &QueryFilter) -> PersistenceResult<UsageStatistics> {
        // MySQL returns SUM() and AVG() over integer or DECIMAL columns as
        // DECIMAL, which sqlx cannot decode into i64 or f64. Cast every
        // aggregate to the type UsageStatistics uses.
        let mut sql = String::from(
            r#"
            SELECT
                COUNT(*) as total_calls,
                CAST(COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0) AS SIGNED) as success_count,
                CAST(COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0) AS SIGNED) as failed_count,
                CAST(COALESCE(SUM(total_tokens), 0) AS SIGNED) as total_tokens,
                CAST(COALESCE(SUM(prompt_tokens), 0) AS SIGNED) as total_prompt_tokens,
                CAST(COALESCE(SUM(completion_tokens), 0) AS SIGNED) as total_completion_tokens,
                CAST(SUM(total_price) AS DOUBLE) as total_cost,
                CAST(AVG(latency_ms) AS DOUBLE) as avg_latency_ms,
                AVG(tokens_per_second) as avg_tokens_per_second
            FROM entity_llm_api_call WHERE 1=1
        "#,
        );
        let binds = push_api_call_filters(&mut sql, filter);

        let row = bind_api_call_filters(sqlx::query(&sql), &binds)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        parse_statistics_row(&row)
    }

    async fn delete_api_call(&self, id: Uuid) -> PersistenceResult<bool> {
        let result = sqlx::query("DELETE FROM entity_llm_api_call WHERE id = ?")
            .bind(id.to_string())
            .execute(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(result.rows_affected() > 0)
    }

    async fn cleanup_old_records(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> PersistenceResult<i64> {
        let result = sqlx::query("DELETE FROM entity_llm_api_call WHERE create_time < ?")
            .bind(before)
            .execute(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(result.rows_affected() as i64)
    }
}

#[async_trait]
impl SessionStore for MySqlStore {
    async fn create_session(&self, session: &ChatSession) -> PersistenceResult<()> {
        let metadata = serde_json::to_string(&session.metadata)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        sqlx::query(r#"
            INSERT INTO entity_chat_session (id, user_id, agent_id, tenant_id, title, metadata, create_time, update_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        "#)
        .bind(session.id.to_string())
        .bind(session.user_id.to_string())
        .bind(session.agent_id.to_string())
        .bind(session.tenant_id.to_string())
        .bind(&session.title)
        .bind(metadata)
        .bind(session.create_time)
        .bind(session.update_time)
        .execute(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(())
    }

    async fn get_session(&self, id: Uuid) -> PersistenceResult<Option<ChatSession>> {
        let row = sqlx::query("SELECT * FROM entity_chat_session WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_session_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn get_user_sessions(&self, user_id: Uuid) -> PersistenceResult<Vec<ChatSession>> {
        let rows = sqlx::query(
            "SELECT * FROM entity_chat_session WHERE user_id = ? ORDER BY update_time DESC",
        )
        .bind(user_id.to_string())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_session_row).collect()
    }

    async fn update_session(&self, session: &ChatSession) -> PersistenceResult<()> {
        let metadata = serde_json::to_string(&session.metadata)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let result = sqlx::query(
            "UPDATE entity_chat_session SET title = ?, metadata = ?, update_time = ? WHERE id = ?",
        )
        .bind(&session.title)
        .bind(metadata)
        .bind(session.update_time)
        .bind(session.id.to_string())
        .execute(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        if result.rows_affected() == 0 {
            return Err(PersistenceError::NotFound(format!(
                "Session {} not found",
                session.id
            )));
        }

        Ok(())
    }

    async fn delete_session(&self, id: Uuid) -> PersistenceResult<bool> {
        let result = sqlx::query("DELETE FROM entity_chat_session WHERE id = ?")
            .bind(id.to_string())
            .execute(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        Ok(result.rows_affected() > 0)
    }
}

#[async_trait]
impl ProviderStore for MySqlStore {
    async fn get_provider(&self, id: Uuid) -> PersistenceResult<Option<super::entities::Provider>> {
        let row = sqlx::query("SELECT * FROM entity_provider WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_provider_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn get_provider_by_name(
        &self,
        tenant_id: Uuid,
        name: &str,
    ) -> PersistenceResult<Option<super::entities::Provider>> {
        let row =
            sqlx::query("SELECT * FROM entity_provider WHERE tenant_id = ? AND provider_name = ?")
                .bind(tenant_id.to_string())
                .bind(name)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_provider_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn list_providers(
        &self,
        tenant_id: Uuid,
    ) -> PersistenceResult<Vec<super::entities::Provider>> {
        let rows = sqlx::query(
            "SELECT * FROM entity_provider WHERE tenant_id = ? ORDER BY create_time DESC",
        )
        .bind(tenant_id.to_string())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_provider_row).collect()
    }

    async fn get_enabled_providers(
        &self,
        tenant_id: Uuid,
    ) -> PersistenceResult<Vec<super::entities::Provider>> {
        let rows = sqlx::query("SELECT * FROM entity_provider WHERE tenant_id = ? AND enabled = TRUE ORDER BY create_time DESC")
            .bind(tenant_id.to_string())
            .fetch_all(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_provider_row).collect()
    }
}

#[async_trait]
impl AgentStore for MySqlStore {
    async fn get_agent(&self, id: Uuid) -> PersistenceResult<Option<super::entities::Agent>> {
        let row = sqlx::query("SELECT * FROM entity_agent WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_agent_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn get_agent_by_code(
        &self,
        code: &str,
    ) -> PersistenceResult<Option<super::entities::Agent>> {
        let row = sqlx::query("SELECT * FROM entity_agent WHERE agent_code = ?")
            .bind(code)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_agent_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn get_agent_by_code_and_tenant(
        &self,
        tenant_id: Uuid,
        code: &str,
    ) -> PersistenceResult<Option<super::entities::Agent>> {
        let row = sqlx::query("SELECT * FROM entity_agent WHERE tenant_id = ? AND agent_code = ?")
            .bind(tenant_id.to_string())
            .bind(code)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => Ok(Some(Self::parse_agent_row(&row)?)),
            None => Ok(None),
        }
    }

    async fn list_agents(&self, tenant_id: Uuid) -> PersistenceResult<Vec<super::entities::Agent>> {
        let rows =
            sqlx::query("SELECT * FROM entity_agent WHERE tenant_id = ? ORDER BY agent_order")
                .bind(tenant_id.to_string())
                .fetch_all(&self.pool)
                .await
                .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_agent_row).collect()
    }

    async fn get_active_agents(
        &self,
        tenant_id: Uuid,
    ) -> PersistenceResult<Vec<super::entities::Agent>> {
        let rows = sqlx::query("SELECT * FROM entity_agent WHERE tenant_id = ? AND agent_status = TRUE ORDER BY agent_order")
            .bind(tenant_id.to_string())
            .fetch_all(&self.pool)
            .await
            .map_err(|e| PersistenceError::Query(e.to_string()))?;

        rows.iter().map(Self::parse_agent_row).collect()
    }

    async fn get_agent_with_provider(
        &self,
        id: Uuid,
    ) -> PersistenceResult<Option<super::entities::AgentConfig>> {
        let row = sqlx::query(
            r#"
            SELECT
                a.*,
                p.id as provider_id, p.tenant_id as provider_tenant_id, p.provider_name, p.provider_type,
                p.api_base, p.api_key, p.enabled as provider_enabled,
                p.create_time as provider_create_time, p.update_time as provider_update_time
            FROM entity_agent a
            INNER JOIN entity_provider p ON a.provider_id = p.id
            WHERE a.id = ?
            "#
        )
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => {
                let agent = Self::parse_agent_row_from_join(&row)?;
                let provider = Self::parse_provider_row_from_join(&row)?;
                Ok(Some(super::entities::AgentConfig { provider, agent }))
            }
            None => Ok(None),
        }
    }

    async fn get_agent_by_code_with_provider(
        &self,
        code: &str,
    ) -> PersistenceResult<Option<super::entities::AgentConfig>> {
        let row = sqlx::query(
            r#"
            SELECT
                a.*,
                p.id as provider_id, p.tenant_id as provider_tenant_id, p.provider_name, p.provider_type,
                p.api_base, p.api_key, p.enabled as provider_enabled,
                p.create_time as provider_create_time, p.update_time as provider_update_time
            FROM entity_agent a
            INNER JOIN entity_provider p ON a.provider_id = p.id
            WHERE a.agent_code = ?
            "#
        )
        .bind(code)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => {
                let agent = Self::parse_agent_row_from_join(&row)?;
                let provider = Self::parse_provider_row_from_join(&row)?;
                Ok(Some(super::entities::AgentConfig { provider, agent }))
            }
            None => Ok(None),
        }
    }

    async fn get_agent_by_code_and_tenant_with_provider(
        &self,
        tenant_id: Uuid,
        code: &str,
    ) -> PersistenceResult<Option<super::entities::AgentConfig>> {
        let row = sqlx::query(
            r#"
            SELECT
                a.*,
                p.id as provider_id, p.tenant_id as provider_tenant_id, p.provider_name, p.provider_type,
                p.api_base, p.api_key, p.enabled as provider_enabled,
                p.create_time as provider_create_time, p.update_time as provider_update_time
            FROM entity_agent a
            INNER JOIN entity_provider p ON a.provider_id = p.id
            WHERE a.tenant_id = ? AND a.agent_code = ?
            "#
        )
        .bind(tenant_id.to_string())
        .bind(code)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| PersistenceError::Query(e.to_string()))?;

        match row {
            Some(row) => {
                let agent = Self::parse_agent_row_from_join(&row)?;
                let provider = Self::parse_provider_row_from_join(&row)?;
                Ok(Some(super::entities::AgentConfig { provider, agent }))
            }
            None => Ok(None),
        }
    }
}

impl MySqlStore {
    fn parse_provider_row(row: &MySqlRow) -> PersistenceResult<super::entities::Provider> {
        let id_str: String = row
            .try_get("id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let id =
            Uuid::parse_str(&id_str).map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let tenant_id_str: String = row
            .try_get("tenant_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let tenant_id = Uuid::parse_str(&tenant_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        Ok(super::entities::Provider {
            id,
            tenant_id,
            provider_name: row
                .try_get("provider_name")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            provider_type: row
                .try_get("provider_type")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            api_base: row
                .try_get("api_base")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            api_key: row
                .try_get("api_key")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            enabled: row
                .try_get("enabled")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            create_time: row
                .try_get("create_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            update_time: row
                .try_get("update_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
        })
    }

    fn parse_agent_row(row: &MySqlRow) -> PersistenceResult<super::entities::Agent> {
        let id_str: String = row
            .try_get("id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let id =
            Uuid::parse_str(&id_str).map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let tenant_id_str: String = row
            .try_get("tenant_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let tenant_id = Uuid::parse_str(&tenant_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let provider_id_str: String = row
            .try_get("provider_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let provider_id = Uuid::parse_str(&provider_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let custom_params: Option<serde_json::Value> = row
            .try_get::<Option<String>, _>("custom_params")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());

        let thinking: Option<serde_json::Value> = row
            .try_get::<Option<String>, _>("thinking")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());

        Ok(super::entities::Agent {
            id,
            tenant_id,
            agent_code: row
                .try_get("agent_code")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            agent_name: row
                .try_get("agent_name")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            agent_order: row
                .try_get("agent_order")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            agent_status: row
                .try_get("agent_status")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            context_limit: row.try_get("context_limit").ok(),
            custom_params,
            max_completion_tokens: row.try_get("max_completion_tokens").ok(),
            model_name: row
                .try_get("model_name")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            provider_id,
            response_format: row.try_get("response_format").ok(),
            system_prompt: row
                .try_get("system_prompt")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            temperature: row.try_get("temperature").ok(),
            stream: row.try_get("stream").ok(),
            thinking,
            create_time: row
                .try_get("create_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            update_time: row
                .try_get("update_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
        })
    }

    fn parse_provider_row_from_join(
        row: &MySqlRow,
    ) -> PersistenceResult<super::entities::Provider> {
        let id_str: String = row
            .try_get("provider_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let id =
            Uuid::parse_str(&id_str).map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let tenant_id_str: String = row
            .try_get("provider_tenant_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let tenant_id = Uuid::parse_str(&tenant_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        Ok(super::entities::Provider {
            id,
            tenant_id,
            provider_name: row
                .try_get("provider_name")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            provider_type: row
                .try_get("provider_type")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            api_base: row
                .try_get("api_base")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            api_key: row
                .try_get("api_key")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            enabled: row
                .try_get("provider_enabled")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            create_time: row
                .try_get("provider_create_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            update_time: row
                .try_get("provider_update_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
        })
    }

    fn parse_agent_row_from_join(row: &MySqlRow) -> PersistenceResult<super::entities::Agent> {
        let id_str: String = row
            .try_get("id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let id =
            Uuid::parse_str(&id_str).map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let tenant_id_str: String = row
            .try_get("tenant_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let tenant_id = Uuid::parse_str(&tenant_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        // Use provider_id from the prefixed column
        let provider_id_str: String = row
            .try_get("provider_id")
            .map_err(|e| PersistenceError::Query(e.to_string()))?;
        let provider_id = Uuid::parse_str(&provider_id_str)
            .map_err(|e| PersistenceError::Serialization(e.to_string()))?;

        let custom_params: Option<serde_json::Value> = row
            .try_get::<Option<String>, _>("custom_params")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());

        let thinking: Option<serde_json::Value> = row
            .try_get::<Option<String>, _>("thinking")
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());

        Ok(super::entities::Agent {
            id,
            tenant_id,
            agent_code: row
                .try_get("agent_code")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            agent_name: row
                .try_get("agent_name")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            agent_order: row
                .try_get("agent_order")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            agent_status: row
                .try_get("agent_status")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            context_limit: row.try_get("context_limit").ok(),
            custom_params,
            max_completion_tokens: row.try_get("max_completion_tokens").ok(),
            model_name: row
                .try_get("model_name")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            provider_id,
            response_format: row.try_get("response_format").ok(),
            system_prompt: row
                .try_get("system_prompt")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            temperature: row.try_get("temperature").ok(),
            stream: row.try_get("stream").ok(),
            thinking,
            create_time: row
                .try_get("create_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
            update_time: row
                .try_get("update_time")
                .map_err(|e| PersistenceError::Query(e.to_string()))?,
        })
    }
}

impl PersistenceStore for MySqlStore {
    fn backend_name(&self) -> &str {
        "mysql"
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    async fn close(&self) -> PersistenceResult<()> {
        self.pool.close().await;
        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }
}

/// A bind value for the shared API-call filter.
enum ApiCallFilterBind {
    Text(String),
    Time(chrono::DateTime<chrono::Utc>),
}

/// Appends the `QueryFilter` conditions shared by `query_api_calls` and
/// `get_statistics`, so listing and statistics always filter the same rows.
fn push_api_call_filters(sql: &mut String, filter: &QueryFilter) -> Vec<ApiCallFilterBind> {
    let mut binds = Vec::new();

    if let Some(user_id) = filter.user_id {
        sql.push_str(" AND user_id = ?");
        binds.push(ApiCallFilterBind::Text(user_id.to_string()));
    }
    if let Some(session_id) = filter.session_id {
        sql.push_str(" AND chat_session_id = ?");
        binds.push(ApiCallFilterBind::Text(session_id.to_string()));
    }
    if let Some(agent_id) = filter.agent_id {
        sql.push_str(" AND agent_id = ?");
        binds.push(ApiCallFilterBind::Text(agent_id.to_string()));
    }
    if let Some(status) = filter.status {
        sql.push_str(" AND status = ?");
        binds.push(ApiCallFilterBind::Text(status.to_string()));
    }
    if let Some(ref model_name) = filter.model_name {
        sql.push_str(" AND model_name = ?");
        binds.push(ApiCallFilterBind::Text(model_name.clone()));
    }
    if let Some(start_time) = filter.start_time {
        sql.push_str(" AND create_time >= ?");
        binds.push(ApiCallFilterBind::Time(start_time));
    }
    if let Some(end_time) = filter.end_time {
        sql.push_str(" AND create_time <= ?");
        binds.push(ApiCallFilterBind::Time(end_time));
    }

    binds
}

fn bind_api_call_filters<'q>(
    mut query: sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    binds: &'q [ApiCallFilterBind],
) -> sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments> {
    for bind in binds {
        query = match bind {
            ApiCallFilterBind::Text(value) => query.bind(value),
            ApiCallFilterBind::Time(value) => query.bind(value),
        };
    }
    query
}

/// Reads a `get_statistics` row. A column that fails to decode is an error
/// rather than a silent zero, so a type mismatch can't hide real usage.
fn parse_statistics_row(row: &MySqlRow) -> PersistenceResult<UsageStatistics> {
    let decode_err = |e: sqlx::Error| PersistenceError::Query(e.to_string());
    Ok(UsageStatistics {
        total_calls: row.try_get("total_calls").map_err(decode_err)?,
        success_count: row.try_get("success_count").map_err(decode_err)?,
        failed_count: row.try_get("failed_count").map_err(decode_err)?,
        total_tokens: row.try_get("total_tokens").map_err(decode_err)?,
        total_prompt_tokens: row.try_get("total_prompt_tokens").map_err(decode_err)?,
        total_completion_tokens: row.try_get("total_completion_tokens").map_err(decode_err)?,
        total_cost: row.try_get("total_cost").map_err(decode_err)?,
        avg_latency_ms: row.try_get("avg_latency_ms").map_err(decode_err)?,
        avg_tokens_per_second: row.try_get("avg_tokens_per_second").map_err(decode_err)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // These tests need a running MySQL/MariaDB server. Run them with:
    // MOFA_TEST_MYSQL_URL=mysql://user:pass@127.0.0.1:3306/mofa_test \
    //   cargo test -p mofa-foundation --features persistence-mysql -- --ignored mysql
    async fn test_store() -> MySqlStore {
        let url = std::env::var("MOFA_TEST_MYSQL_URL")
            .expect("set MOFA_TEST_MYSQL_URL to run the MySQL tests");
        let store = MySqlStore::connect(&url).await.unwrap();
        // Same column types as scripts/sql/migrations/mysql_init.sql.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS entity_llm_api_call (
                id CHAR(36) PRIMARY KEY,
                chat_session_id CHAR(36) NOT NULL,
                agent_id CHAR(36) NOT NULL,
                user_id CHAR(36) NOT NULL,
                tenant_id CHAR(36) NOT NULL,
                request_message_id CHAR(36) NOT NULL,
                response_message_id CHAR(36) NOT NULL,
                model_name VARCHAR(100) NOT NULL,
                status ENUM('success', 'failed', 'timeout', 'rate_limited', 'cancelled') DEFAULT 'success' NOT NULL,
                error_message TEXT,
                error_code VARCHAR(50),
                prompt_tokens INT NOT NULL DEFAULT 0,
                completion_tokens INT NOT NULL DEFAULT 0,
                total_tokens INT NOT NULL DEFAULT 0,
                prompt_tokens_details JSON,
                completion_tokens_details JSON,
                total_price DECIMAL(15, 10),
                price_details JSON,
                latency_ms INT,
                time_to_first_token_ms INT,
                tokens_per_second DOUBLE,
                api_response_id VARCHAR(255),
                create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
                update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
            )
            "#,
        )
        .execute(&store.pool)
        .await
        .unwrap();
        store
    }

    /// Saves four calls for one fresh user: three in the last hour (two
    /// successes on different models and one failure) and one success from
    /// two days ago. Returns the user id and the current time.
    async fn seed_usage_calls(store: &MySqlStore) -> (Uuid, chrono::DateTime<chrono::Utc>) {
        let user_id = Uuid::now_v7();
        let tenant_id = Uuid::now_v7();
        let agent_id = Uuid::now_v7();
        let session_id = Uuid::now_v7();
        let now = chrono::Utc::now();

        let success = |model: &str, prompt: i32, completion: i32, minutes_ago: i64, price: f64| {
            let request = now - chrono::Duration::minutes(minutes_ago);
            LLMApiCall::success(
                session_id,
                agent_id,
                user_id,
                tenant_id,
                Uuid::now_v7(),
                Uuid::now_v7(),
                model,
                prompt,
                completion,
                request,
                request + chrono::Duration::milliseconds(800),
            )
            .with_price(price, None)
        };

        let calls = vec![
            success("gpt-4", 100, 50, 30, 0.5),
            success("gpt-3.5", 10, 5, 20, 0.25),
            LLMApiCall::failed(
                session_id,
                agent_id,
                user_id,
                tenant_id,
                Uuid::now_v7(),
                "gpt-4",
                "upstream error",
                None,
                now - chrono::Duration::minutes(10),
            ),
            success("gpt-4", 1000, 500, 2 * 24 * 60, 2.0),
        ];
        for call in &calls {
            store.save_api_call(call).await.unwrap();
        }
        (user_id, now)
    }

    async fn assert_usage_statistics(store: &MySqlStore) {
        let (user_id, now) = seed_usage_calls(store).await;

        let all = store
            .get_statistics(&QueryFilter::new().user(user_id))
            .await
            .unwrap();
        assert_eq!(all.total_calls, 4);
        assert_eq!(all.success_count, 3);
        assert_eq!(all.failed_count, 1);
        assert_eq!(all.total_prompt_tokens, 1110);
        assert_eq!(all.total_completion_tokens, 555);
        assert_eq!(all.total_tokens, 1665);
        let cost = all.total_cost.expect("total_cost should be reported");
        assert!((cost - 2.75).abs() < 1e-9, "total_cost was {cost}");
        assert!(
            all.avg_latency_ms.is_some(),
            "avg_latency_ms should be reported"
        );
        assert!(all.avg_tokens_per_second.is_some());

        let last_hour = QueryFilter::new()
            .user(user_id)
            .time_range(now - chrono::Duration::hours(1), now);
        let recent = store.get_statistics(&last_hour).await.unwrap();
        assert_eq!(recent.total_calls, 3);
        assert_eq!(recent.total_tokens, 165);
        assert_eq!(store.query_api_calls(&last_hour).await.unwrap().len(), 3);

        let failed = store
            .get_statistics(
                &QueryFilter::new()
                    .user(user_id)
                    .with_status(ApiCallStatus::Failed),
            )
            .await
            .unwrap();
        assert_eq!(failed.total_calls, 1);
        assert_eq!(failed.success_count, 0);

        let small_model = store
            .get_statistics(&QueryFilter::new().user(user_id).model("gpt-3.5"))
            .await
            .unwrap();
        assert_eq!(small_model.total_calls, 1);
        assert_eq!(small_model.total_tokens, 15);

        let no_calls = store
            .get_statistics(&QueryFilter::new().user(Uuid::now_v7()))
            .await
            .unwrap();
        assert_eq!(no_calls.total_calls, 0);
        assert_eq!(no_calls.total_tokens, 0);
        assert!(no_calls.total_cost.is_none());
    }

    #[tokio::test]
    #[ignore = "requires MOFA_TEST_MYSQL_URL pointing at a MySQL/MariaDB server"]
    async fn mysql_usage_statistics_report_tokens_cost_and_respect_filters() {
        let store = test_store().await;
        assert_usage_statistics(&store).await;
    }
}
