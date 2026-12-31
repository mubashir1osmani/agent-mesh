use crate::client;
use mesh_pro::{ApiClient, DevicePoll, Entitlement, Store};
use std::time::{Duration, SystemTime};

const LOGIN_HELP: &str = "\
Usage:
  agent-mesh login [--token TOKEN] [--api-base URL]
  agent-mesh logout
  agent-mesh status

Without --token, prints a URL and code and waits until the login is approved.
";

pub async fn login(
    mut args: impl Iterator<Item = String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut token = None;
    let mut api_base = std::env::var("AGENT_MESH_API_BASE").ok();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--token" => {
                token = Some(
                    args.next()
                        .ok_or("agent-mesh login: --token needs a value")?,
                );
            }
            "--api-base" => {
                api_base = Some(
                    args.next()
                        .ok_or("agent-mesh login: --api-base needs a URL")?,
                );
            }
            "--help" | "-h" => {
                print!("{LOGIN_HELP}");
                return Ok(());
            }
            other => {
                eprintln!("agent-mesh login: unrecognized argument `{other}`\n\n{LOGIN_HELP}");
                std::process::exit(2);
            }
        }
    }
    let api_base = api_base.unwrap_or_else(|| mesh_pro::DEFAULT_API_BASE.to_owned());
    let store = Store::from_env();
    let api = ApiClient::new()?;
    if let Some(token) = token {
        let ent = store.login_with_token(&api, &api_base, &token).await?;
        client::refresh_account().await;
        println!("Logged in.");
        print_entitlement(&ent);
        return Ok(());
    }

    let start = api.device_start(&api_base).await?;
    println!("{}", start.verification_url);
    println!("Code: {}", start.user_code);
    println!("Waiting for approval.");
    let deadline = SystemTime::now() + Duration::from_secs(start.expires_in.max(1));
    let interval = Duration::from_secs(start.interval.max(1));
    loop {
        if SystemTime::now() >= deadline {
            eprintln!("login timed out; run `agent-mesh login` to try again");
            std::process::exit(1);
        }
        match api.device_poll(&api_base, &start.device_code).await? {
            DevicePoll::Pending { .. } => tokio::time::sleep(interval).await,
            DevicePoll::Expired => {
                eprintln!("that login code expired; run `agent-mesh login` to try again");
                std::process::exit(1);
            }
            DevicePoll::Approved {
                token,
                plan,
                pro,
                account_id,
                email,
                cache_ttl_seconds,
            } => {
                let ent = Entitlement {
                    plan,
                    pro,
                    account_id,
                    email,
                    cache_ttl_seconds,
                };
                store.save_session(&api_base, &token, &ent)?;
                client::refresh_account().await;
                println!("Logged in.");
                print_entitlement(&ent);
                return Ok(());
            }
        }
    }
}

pub async fn logout() -> Result<(), Box<dyn std::error::Error>> {
    mesh_pro::logout()?;
    client::refresh_account().await;
    println!("Logged out.");
    Ok(())
}

pub async fn status() -> Result<(), Box<dyn std::error::Error>> {
    let store = Store::from_env();
    if store.load().is_none() {
        println!("Not logged in.");
        std::process::exit(1);
    }
    let api = ApiClient::new()?;
    let answer = store.status(&api).await;
    // Good news or bad, the hub should not go on with what it heard before.
    client::refresh_account().await;
    match answer {
        Ok(status) => {
            println!("  api: {}", status.api_base.unwrap_or_default());
            if let Some(email) = &status.email {
                println!("  email: {email}");
            }
            if let Some(account) = &status.account_id {
                println!("  account: {account}");
            }
            match &status.plan {
                Some(plan) => println!("  plan: {plan}"),
                None => println!("  plan: unknown"),
            }
            println!("  pro: {}", if status.pro { "yes" } else { "no" });
            if let Some(notice) = &status.notice {
                println!("  note: {notice}");
            }
            if status.offline {
                println!("  offline, using the cached answer");
                if let Some(until) = status.cache_valid_until_unix {
                    println!("  cache valid until unix {until}");
                }
            }
            Ok(())
        }
        Err(err) => {
            eprintln!("agent-mesh status: {err}");
            std::process::exit(1);
        }
    }
}

fn print_entitlement(ent: &Entitlement) {
    println!("  account: {}", ent.account_id);
    if let Some(email) = &ent.email {
        println!("  email: {email}");
    }
    println!("  plan: {}", ent.plan);
    println!("  pro: {}", if ent.pro { "yes" } else { "no" });
}
