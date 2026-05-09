use std::collections::HashMap;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use opentelemetry::trace::{Span, SpanKind, Status, Tracer, TracerProvider};
use opentelemetry::{KeyValue};
use opentelemetry_otlp::{Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;

use crate::proxy::handler_context::RequestContext;
use crate::proxy::providers::ProviderType;
use crate::proxy::usage::parser::TokenUsage;
use crate::settings::{
    get_settings, LangfuseSettings, LangsmithSettings, ObservabilityProvider,
    ObservabilitySettings,
};

#[derive(Debug, Clone)]
struct ObservedExchange {
    span_name: String,
    app_type: String,
    provider_id: String,
    provider_type: String,
    request_model: String,
    response_model: Option<String>,
    session_id: String,
    request_body: Option<String>,
    response_body: Option<String>,
    is_streaming: bool,
    status_code: u16,
    latency_ms: u64,
    first_token_ms: Option<u64>,
    usage: Option<TokenUsage>,
    error_message: Option<String>,
}

pub fn export_success(
    ctx: &RequestContext,
    response_body: Option<String>,
    response_model: Option<String>,
    usage: Option<TokenUsage>,
    status_code: u16,
    is_streaming: bool,
    first_token_ms: Option<u64>,
) {
    let exchange = ObservedExchange {
        span_name: format!("cc-switch {} request", ctx.app_type_str),
        app_type: ctx.app_type_str.to_string(),
        provider_id: ctx.provider.id.clone(),
        provider_type: ProviderType::from_app_type_and_config(&ctx.app_type, &ctx.provider)
            .to_string(),
        request_model: ctx.request_model.clone(),
        response_model,
        session_id: ctx.session_id.clone(),
        request_body: ctx.client_request_body.clone(),
        response_body,
        is_streaming,
        status_code,
        latency_ms: ctx.latency_ms(),
        first_token_ms,
        usage,
        error_message: None,
    };

    tokio::spawn(async move {
        if let Err(err) = emit_exchange(exchange).await {
            log::warn!("[Observability] export failed: {err}");
        }
    });
}

pub fn export_error(
    ctx: &RequestContext,
    status_code: u16,
    error_message: String,
    is_streaming: bool,
) {
    let exchange = ObservedExchange {
        span_name: format!("cc-switch {} request", ctx.app_type_str),
        app_type: ctx.app_type_str.to_string(),
        provider_id: ctx.provider.id.clone(),
        provider_type: ProviderType::from_app_type_and_config(&ctx.app_type, &ctx.provider)
            .to_string(),
        request_model: ctx.request_model.clone(),
        response_model: None,
        session_id: ctx.session_id.clone(),
        request_body: ctx.client_request_body.clone(),
        response_body: None,
        is_streaming,
        status_code,
        latency_ms: ctx.latency_ms(),
        first_token_ms: None,
        usage: None,
        error_message: Some(error_message),
    };

    tokio::spawn(async move {
        if let Err(err) = emit_exchange(exchange).await {
            log::warn!("[Observability] error export failed: {err}");
        }
    });
}

async fn emit_exchange(exchange: ObservedExchange) -> Result<(), String> {
    let Some(config) = get_settings().observability else {
        return Ok(());
    };
    if !config.enabled {
        return Ok(());
    }

    let request_body = exchange
        .request_body
        .as_deref()
        .map(|body| truncate_utf8(body, config.max_body_bytes));
    let response_body = exchange
        .response_body
        .as_deref()
        .map(|body| truncate_utf8(body, config.max_body_bytes));

    let (endpoint, headers, environment_label) = resolve_export_target(&config)?;

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(endpoint)
        .with_headers(headers)
        .build()
        .map_err(|err| format!("build exporter failed: {err}"))?;

    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter)
        .with_resource(
            Resource::builder()
                .with_attributes(vec![
                    KeyValue::new("service.name", "cc-switch"),
                    KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
                    KeyValue::new("deployment.environment", environment_label),
                ])
                .build(),
        )
        .build();

    let tracer = provider.tracer("cc-switch-observability");
    let mut span = tracer
        .span_builder(exchange.span_name)
        .with_kind(SpanKind::Client)
        .start(&tracer);

    span.set_attribute(KeyValue::new("session.id", exchange.session_id.clone()));
    span.set_attribute(KeyValue::new(
        "langsmith.trace.session_id",
        exchange.session_id.clone(),
    ));
    span.set_attribute(KeyValue::new(
        "langfuse.session.id",
        exchange.session_id.clone(),
    ));
    span.set_attribute(KeyValue::new("ccswitch.app_type", exchange.app_type));
    span.set_attribute(KeyValue::new("ccswitch.provider_id", exchange.provider_id));
    span.set_attribute(KeyValue::new("ccswitch.provider_type", exchange.provider_type));
    span.set_attribute(KeyValue::new(
        "ccswitch.capture_mode",
        config.capture_mode.clone(),
    ));
    span.set_attribute(KeyValue::new("gen_ai.operation.name", "chat"));
    span.set_attribute(KeyValue::new(
        "gen_ai.request.model",
        exchange.request_model.clone(),
    ));
    span.set_attribute(KeyValue::new("http.status_code", i64::from(exchange.status_code)));
    span.set_attribute(KeyValue::new(
        "ccswitch.is_streaming",
        exchange.is_streaming,
    ));
    span.set_attribute(KeyValue::new(
        "ccswitch.latency_ms",
        exchange.latency_ms as i64,
    ));

    if let Some(first_token_ms) = exchange.first_token_ms {
        span.set_attribute(KeyValue::new(
            "ccswitch.first_token_ms",
            first_token_ms as i64,
        ));
    }

    if let Some(model) = exchange.response_model {
        span.set_attribute(KeyValue::new("gen_ai.response.model", model));
    }

    if let Some(usage) = exchange.usage {
        span.set_attribute(KeyValue::new(
            "gen_ai.usage.input_tokens",
            usage.input_tokens as i64,
        ));
        span.set_attribute(KeyValue::new(
            "gen_ai.usage.output_tokens",
            usage.output_tokens as i64,
        ));
        span.set_attribute(KeyValue::new(
            "ccswitch.usage.cache_read_tokens",
            usage.cache_read_tokens as i64,
        ));
        span.set_attribute(KeyValue::new(
            "ccswitch.usage.cache_creation_tokens",
            usage.cache_creation_tokens as i64,
        ));
    }

    if let Some(body) = request_body {
        span.set_attribute(KeyValue::new("input.value", body.clone()));
        span.set_attribute(KeyValue::new("ccswitch.client_request", body.clone()));
        span.set_attribute(KeyValue::new("langfuse.trace.input", body.clone()));
        span.set_attribute(KeyValue::new("inputs", body));
    }

    if let Some(body) = response_body {
        span.set_attribute(KeyValue::new("output.value", body.clone()));
        span.set_attribute(KeyValue::new("ccswitch.client_response", body.clone()));
        span.set_attribute(KeyValue::new("langfuse.trace.output", body.clone()));
        span.set_attribute(KeyValue::new("outputs", body));
    }

    match exchange.error_message {
        Some(message) => {
            span.set_status(Status::error(message.clone()));
            span.set_attribute(KeyValue::new("error.message", message));
        }
        None => {
            span.set_status(Status::Ok);
        }
    }

    span.end();
    provider
        .shutdown()
        .map_err(|err| format!("shutdown exporter failed: {err}"))?;
    Ok(())
}

fn resolve_export_target(
    config: &ObservabilitySettings,
) -> Result<(String, HashMap<String, String>, String), String> {
    match config.provider {
        ObservabilityProvider::Langfuse => {
            if config.langfuse.public_key.is_empty() || config.langfuse.secret_key.is_empty() {
                return Err("langfuse key is empty".to_string());
            }
            Ok((
                langfuse_endpoint(&config.langfuse),
                langfuse_headers(&config.langfuse),
                if config.langfuse.environment.is_empty() {
                    "production".to_string()
                } else {
                    config.langfuse.environment.clone()
                },
            ))
        }
        ObservabilityProvider::Langsmith => {
            if config.langsmith.api_key.is_empty() {
                return Err("langsmith api key is empty".to_string());
            }
            Ok((
                langsmith_endpoint(&config.langsmith),
                langsmith_headers(&config.langsmith),
                "production".to_string(),
            ))
        }
    }
}

fn langfuse_endpoint(config: &LangfuseSettings) -> String {
    let base = trim_trailing_slash(&config.base_url);
    if base.ends_with("/api/public/otel") {
        base.to_string()
    } else {
        format!("{base}/api/public/otel")
    }
}

fn langfuse_headers(config: &LangfuseSettings) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    let encoded = BASE64_STANDARD.encode(format!(
        "{}:{}",
        config.public_key, config.secret_key
    ));
    headers.insert("authorization".to_string(), format!("Basic {encoded}"));
    headers
}

fn langsmith_endpoint(config: &LangsmithSettings) -> String {
    let base = trim_trailing_slash(&config.base_url);
    if base.ends_with("/otel") {
        base.to_string()
    } else {
        format!("{base}/otel")
    }
}

fn langsmith_headers(config: &LangsmithSettings) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert("x-api-key".to_string(), config.api_key.clone());
    headers.insert(
        "authorization".to_string(),
        format!("Bearer {}", config.api_key),
    );
    if !config.project.is_empty() {
        headers.insert("langsmith-project".to_string(), config.project.clone());
    }
    if !config.workspace.is_empty() {
        headers.insert("langsmith-workspace".to_string(), config.workspace.clone());
    }
    headers
}

fn trim_trailing_slash(input: &str) -> &str {
    input.trim().trim_end_matches('/')
}

fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }

    let mut end = max_bytes.min(input.len());
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }

    format!("{}...[truncated]", &input[..end])
}
