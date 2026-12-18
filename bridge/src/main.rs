use clap::Parser;
use gemini_unified_bridge as bridge;

#[derive(Parser, Debug)]
#[command(
    name = "gemini-unified-bridge",
    version,
    about = "Headless Rust bridge for Google AI Studio + Gemini Web"
)]
enum Cli {
    /// Run the OpenAI-compatible HTTP server.
    Serve {
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        #[arg(long, default_value_t = 8082)]
        port: u16,
        /// Single pinned Google account (still accepted; see `--accounts`).
        #[arg(long, env = "GEMINI_BRIDGE_ACCOUNT")]
        account: Option<String>,
        /// Google accounts to rotate over, comma separated.
        #[arg(long, env = "GEMINI_BRIDGE_ACCOUNTS", value_delimiter = ',')]
        accounts: Vec<String>,
        /// Local API key required as `Authorization: Bearer`.
        #[arg(long, env = "GEMINI_BRIDGE_API_KEY")]
        api_key: Option<String>,
        /// Chrome profile used to bootstrap/renew the Google session.
        #[arg(
            long,
            env = "GEMINI_BRIDGE_CHROME_PROFILE",
            default_value = "~/.cache/agent-browser-chrome-profile"
        )]
        chrome_profile: String,
        /// Enable only these model ids (comma separated).
        #[arg(long, env = "GEMINI_BRIDGE_ONLY_MODELS", value_delimiter = ',')]
        only_models: Vec<String>,
        /// Upstream backend: `studio` (AI Studio) or `web` (gemini.google.com).
        #[arg(long, env = "GEMINI_BRIDGE_BACKEND", default_value = "studio")]
        backend: String,
        /// Gemini-web generation transport: `webchannel` (`v1/processSession`,
        /// default), `stream-sse` (experimental SSE fallback), or
        /// `stream-generate` (legacy A/B path).
        #[arg(long, env = "GEMINI_BRIDGE_WEB_ENGINE", default_value = "webchannel")]
        web_engine: String,
    },
    /// Print the authenticated session and discovered models (no generation).
    Check {
        #[arg(long, env = "GEMINI_BRIDGE_ACCOUNT")]
        account: Option<String>,
        #[arg(
            long,
            env = "GEMINI_BRIDGE_CHROME_PROFILE",
            default_value = "~/.cache/agent-browser-chrome-profile"
        )]
        chrome_profile: String,
    },
    /// Send one prompt through the requested backend.
    Ask {
        prompt: String,
        #[arg(long, default_value = "studio")]
        backend: String,
        #[arg(long, default_value = "gemini-4-neon")]
        model: String,
        #[arg(long)]
        effort: Option<String>,
        #[arg(long, env = "GEMINI_BRIDGE_ACCOUNT")]
        account: Option<String>,
        #[arg(
            long,
            env = "GEMINI_BRIDGE_CHROME_PROFILE",
            default_value = "~/.cache/agent-browser-chrome-profile"
        )]
        chrome_profile: String,
        /// Gemini-web generation transport (`webchannel`, `stream-sse`, or `stream-generate`).
        #[arg(long, env = "GEMINI_BRIDGE_WEB_ENGINE", default_value = "webchannel")]
        web_engine: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "gemini_unified_bridge=info".into()),
        )
        .init();
    match Cli::parse() {
        Cli::Serve {
            host,
            port,
            account,
            accounts,
            api_key,
            chrome_profile,
            only_models,
            backend,
            web_engine,
        } => {
            // `clap` already resolved CLI > env > default into `web_engine`;
            // propagate it so the web transport sees an explicit `--web-engine`.
            std::env::set_var("GEMINI_BRIDGE_WEB_ENGINE", &web_engine);
            let backend = match backend.as_str() {
                "web" | "gemini-web" | "gemini_web" => bridge::protocol::Backend::Web,
                _ => bridge::protocol::Backend::Studio,
            };
            bridge::openai::serve(bridge::openai::ServeOptions {
                host,
                port,
                account,
                accounts,
                api_key,
                chrome_profile,
                only_models,
                backend,
            })
            .await?;
        }
        Cli::Check {
            account,
            chrome_profile,
        } => {
            let report = bridge::account::check(&chrome_profile, account.as_deref()).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Cli::Ask {
            prompt,
            backend,
            model,
            effort,
            account,
            chrome_profile,
            web_engine,
        } => {
            std::env::set_var("GEMINI_BRIDGE_WEB_ENGINE", &web_engine);
            let text = bridge::openai::ask_once(
                &chrome_profile,
                account.as_deref(),
                &backend,
                &model,
                effort.as_deref(),
                &prompt,
            )
            .await?;
            println!("{text}");
        }
    }
    Ok(())
}
