//! 重试规则匹配器
//!
//! 检查错误是否匹配配置的重试规则

use crate::proxy::ProxyError;
use crate::settings::{RetryConfig, RetryMatchMode, RetryRule};
use regex::Regex;

/// 检查错误是否应该在同一个 Provider 上重试
pub fn should_retry_on_same_provider(error: &ProxyError, config: &RetryConfig) -> bool {
    if !config.enabled {
        return false;
    }

    let ProxyError::UpstreamError { status, body } = error else {
        return false;
    };

    let body_text = match body {
        Some(text) => text.to_lowercase(),
        None => return false,
    };

    for rule in &config.rules {
        if !rule.enabled {
            continue;
        }

        if matches_rule(rule, *status, &body_text) {
            log::info!(
                "[Retry] 匹配到重试规则: {} (status={}, body_preview={})",
                rule.name,
                status,
                truncate_text(&body_text, 100)
            );
            return true;
        }
    }

    false
}

/// 检查单个规则是否匹配
fn matches_rule(rule: &RetryRule, status: u16, body_text: &str) -> bool {
    let status_match = rule.status_codes.is_empty() || rule.status_codes.contains(&status);

    if !status_match {
        return false;
    }

    if rule.keywords.is_empty() {
        return true;
    }

    if rule.use_regex {
        matches_regex_keywords(rule, body_text)
    } else {
        matches_plain_keywords(rule, body_text)
    }
}

/// 普通关键词匹配
fn matches_plain_keywords(rule: &RetryRule, body_text: &str) -> bool {
    match rule.match_mode {
        RetryMatchMode::Any => rule.keywords.iter().any(|kw| body_text.contains(kw)),
        RetryMatchMode::All => rule.keywords.iter().all(|kw| body_text.contains(kw)),
    }
}

/// 正则表达式匹配
fn matches_regex_keywords(rule: &RetryRule, body_text: &str) -> bool {
    let patterns: Vec<_> = rule
        .keywords
        .iter()
        .filter_map(|kw| Regex::new(kw).ok())
        .collect();

    if patterns.is_empty() {
        return false;
    }

    match rule.match_mode {
        RetryMatchMode::Any => patterns.iter().any(|re| re.is_match(body_text)),
        RetryMatchMode::All => patterns.iter().all(|re| re.is_match(body_text)),
    }
}

/// 计算指数退避延迟
pub fn calculate_backoff_delay(attempt: u32, config: &RetryConfig) -> std::time::Duration {
    let delay_ms = (config.initial_delay_ms as f64
        * config.backoff_multiplier.powi(attempt as i32 - 1))
    .min(config.max_delay_ms as f64) as u64;

    std::time::Duration::from_millis(delay_ms)
}

fn truncate_text(text: &str, max_len: usize) -> String {
    if text.len() <= max_len {
        text.to_string()
    } else {
        format!("{}...", &text[..max_len])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::RetryRule;

    #[test]
    fn test_matches_plain_keywords_any() {
        let rule = RetryRule {
            id: "test".to_string(),
            name: "Test".to_string(),
            enabled: true,
            status_codes: vec![403],
            keywords: vec!["temporarily".to_string(), "suspended".to_string()],
            use_regex: false,
            match_mode: RetryMatchMode::Any,
        };

        assert!(matches_rule(&rule, 403, "user temporarily suspended"));
        assert!(matches_rule(&rule, 403, "account is suspended"));
        assert!(!matches_rule(&rule, 403, "access denied"));
        assert!(!matches_rule(&rule, 404, "temporarily suspended"));
    }

    #[test]
    fn test_matches_plain_keywords_all() {
        let rule = RetryRule {
            id: "test".to_string(),
            name: "Test".to_string(),
            enabled: true,
            status_codes: vec![403],
            keywords: vec!["temporarily".to_string(), "suspended".to_string()],
            use_regex: false,
            match_mode: RetryMatchMode::All,
        };

        assert!(matches_rule(&rule, 403, "user temporarily suspended"));
        assert!(!matches_rule(&rule, 403, "temporarily unavailable"));
        assert!(!matches_rule(&rule, 403, "account suspended"));
    }

    #[test]
    fn test_matches_regex() {
        let rule = RetryRule {
            id: "test".to_string(),
            name: "Test".to_string(),
            enabled: true,
            status_codes: vec![429],
            keywords: vec![r"rate\s+limit".to_string(), r"too\s+many".to_string()],
            use_regex: true,
            match_mode: RetryMatchMode::Any,
        };

        assert!(matches_rule(&rule, 429, "rate limit exceeded"));
        assert!(matches_rule(&rule, 429, "too many requests"));
        assert!(!matches_rule(&rule, 429, "ratelimit exceeded"));
    }

    #[test]
    fn test_calculate_backoff_delay() {
        let config = RetryConfig {
            enabled: true,
            max_retries: 3,
            initial_delay_ms: 1000,
            max_delay_ms: 10000,
            backoff_multiplier: 2.0,
            rules: vec![],
        };

        assert_eq!(calculate_backoff_delay(1, &config).as_millis(), 1000);
        assert_eq!(calculate_backoff_delay(2, &config).as_millis(), 2000);
        assert_eq!(calculate_backoff_delay(3, &config).as_millis(), 4000);
        assert_eq!(calculate_backoff_delay(4, &config).as_millis(), 8000);
        assert_eq!(calculate_backoff_delay(5, &config).as_millis(), 10000);
    }
}
