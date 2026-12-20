#![forbid(unsafe_code)]

use serde_json::{Value, json};
use std::{env, error::Error, thread, time::Duration};

const HELP: &str = "flux publish TOPIC KEY PAYLOAD [UUID]
flux consume TOPIC PARTITION [FROM]
flux replay TOPIC PARTITION FROM [COUNT]
flux inspect";
type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn endpoint(topic: &str) -> Result<String> {
    if !(1..=128).contains(&topic.len())
        || !topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err("invalid topic".into());
    }
    Ok(format!("http://127.0.0.1:3000/v1/topics/{topic}/events"))
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let client = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(30)))
        .max_redirects(0)
        .proxy(None)
        .build()
        .new_agent();
    match args.as_slice() {
        [cmd] if cmd == "inspect" => print!(
            "{}",
            client
                .get("http://127.0.0.1:3000/metrics")
                .call()?
                .body_mut()
                .read_to_string()?
        ),
        [cmd, topic, key, payload, extra @ ..] if cmd == "publish" && extra.len() <= 1 => {
            let body =
                json!({"key":key,"payload":payload,"schema_version":1,"event_id":extra.first()});
            let response = client
                .post(endpoint(topic)?)
                .send_json(&body)?
                .body_mut()
                .read_json::<Value>()?;
            println!("{response}");
        }
        [cmd, topic, part, extra @ ..]
            if (cmd == "consume" && extra.len() <= 1)
                || (cmd == "replay" && (1..=2).contains(&extra.len())) =>
        {
            let url = endpoint(topic)?;
            let partition = part.parse::<u32>()?;
            let mut from = extra
                .first()
                .map(|v| v.parse::<u64>())
                .transpose()?
                .unwrap_or(0);
            let mut remaining = extra
                .get(1)
                .map(|v| v.parse::<u64>())
                .transpose()?
                .unwrap_or(u64::MAX);
            if remaining == 0 {
                return Err("count must be positive".into());
            }
            while remaining > 0 {
                let limit = remaining.min(100);
                let rows: Vec<Value> = client
                    .get(format!(
                        "{url}?partition={partition}&from={from}&limit={limit}"
                    ))
                    .call()?
                    .body_mut()
                    .read_json()?;
                if rows.is_empty() {
                    if cmd == "replay" {
                        break;
                    }
                    thread::sleep(Duration::from_millis(250));
                }
                for row in rows {
                    if row["offset"].as_u64() != Some(from) {
                        return Err("unexpected offset".into());
                    }
                    println!("{row}");
                    remaining -= 1;
                    from = from.checked_add(1).ok_or("offset overflow")?;
                }
            }
        }
        [cmd] if cmd == "--help" => println!("{HELP}"),
        _ => return Err(HELP.into()),
    }
    Ok(())
}

#[test]
fn rejects_path_injection() {
    for t in ["", "../", "a?b", "a#b", "%20"] {
        assert!(endpoint(t).is_err());
    }
}
