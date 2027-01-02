//! Iris CLI — command-line interface for the unified messaging system.

mod commands;
mod generated {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../generated/cli.rs"
    ));
}
mod invocation;
mod remote;

use clap::{Parser, Subcommand};

use invocation::InvocationMode;

mod watch;

mod token;

#[derive(Parser)]
#[command(name = "iris")]
#[command(version, about = "LLM-first, source-agnostic messaging system")]
#[command(
    long_about = "Iris normalizes messages from multiple sources (Telegram, SMS, Email, etc.) into a unified API."
)]
struct Cli {
    /// Invocation mode: `local` runs in-process with local configuration and
    /// no key; `remote` calls an explicit HTTP server with a key.
    #[arg(
        long,
        global = true,
        env = "IRIS_CLI_MODE",
        value_enum,
        default_value_t = InvocationMode::Local,
        hide_env_values = true
    )]
    mode: InvocationMode,
    /// Protected launcher channel directory supplied by the launch wrapper for
    /// direct CLI reader proofs. Poll commands fail closed without it.
    #[arg(
        long,
        global = true,
        env = "IRIS_LAUNCH_CHANNEL",
        hide_env_values = true
    )]
    launch_channel: Option<std::path::PathBuf>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a generated API operation.
    #[command(flatten)]
    Generated(generated::GeneratedCommand),
    /// Serve the HTTP API.
    Serve(commands::ServeArgs),
    /// Mint, list, revoke and re-grant scoped service tokens (operator-local).
    Token(token::TokenArgs),
}

#[tokio::main]
async fn main() -> anyhow::Result<std::process::ExitCode> {
    tracing_subscriber::fmt::init();

    let cli = Cli::parse();
    let Cli {
        mode,
        command,
        launch_channel,
    } = cli;

    let exit = match command {
        Commands::Generated(command) => {
            iris_audit::with_local_caller_if_unset(commands::execute_generated(
                command,
                launch_channel.as_deref(),
                mode,
            ))
            .await?
        }
        Commands::Serve(args) => {
            commands::serve(args).await?;
            std::process::ExitCode::SUCCESS
        }
        Commands::Token(args) => match token::execute(args).await {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("iris token: {error}");
                std::process::exit(error.exit_code());
            }
        },
    };
    Ok(exit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{Parser, error::ErrorKind};

    #[test]
    fn generated_watch_preserves_cursor_and_keeps_output_flag_out_of_request() {
        let cli = Cli::try_parse_from(["iris", "watch", "--cursor", "inc.7"]).unwrap();
        let Commands::Generated(generated::GeneratedCommand::Watch(args)) = cli.command else {
            panic!("expected generated watch command");
        };
        assert_eq!(args.cursor.as_deref(), Some("inc.7"));
        assert!(!args.include_cursor);

        let command = generated::GeneratedCommand::Watch(args);
        let parameters = command.parameters_json();
        assert_eq!(parameters["cursor"], "inc.7");
        assert!(
            parameters.get("include_cursor").is_none(),
            "CLI-only output flags must not enter the request schema"
        );

        let cli = Cli::try_parse_from(["iris", "watch", "--include-cursor"]).unwrap();
        let Commands::Generated(generated::GeneratedCommand::Watch(args)) = cli.command else {
            panic!("expected generated watch command");
        };
        assert!(args.include_cursor);
        assert_eq!(args.cursor, None);
    }

    #[test]
    fn generated_watch_rejects_a_value_for_boolean_output_flag() {
        let Err(error) = Cli::try_parse_from(["iris", "watch", "--include-cursor=true"]) else {
            panic!("set-true flags reject supplied values");
        };
        assert_eq!(error.kind(), ErrorKind::TooManyValues);
    }

    #[test]
    fn generated_watch_help_describes_replay_options() {
        let Err(error) = Cli::try_parse_from(["iris", "watch", "--help"]) else {
            panic!("--help should render clap help");
        };
        assert_eq!(error.kind(), ErrorKind::DisplayHelp);
        let help = error.to_string();
        assert!(help.contains("--cursor <CURSOR>"), "help: {help}");
        assert!(help.contains("--include-cursor"), "help: {help}");
        assert!(
            help.contains("Include the opaque replay cursor alongside each streamed message"),
            "help: {help}"
        );
    }
}
