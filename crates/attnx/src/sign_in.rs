use std::error::Error;
use std::process::{ExitCode, Stdio};

use attnx::{ChatGptAccount, SignedIn};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, stdin};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

const USAGE: &str = "https://chatgpt.com/settings/usage";
/// Opens an address in the user's browser.
const OPEN: &str = if cfg!(target_os = "macos") {
    "open"
} else {
    "xdg-open"
};
/// The longest request that is read. The answer to a sign-in has under 1 KiB, and browsers add
/// headers of a few KiB.
const LONGEST: u64 = 64 * 1024;

/// Waits until the user has signed in with a browser, on this machine or on another one.
pub async fn sign_in(account: ChatGptAccount) -> Result<ExitCode, Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let attempt = account.begin(format!("http://127.0.0.1:{port}/auth/callback"))?;
    let (came, mut requests) = unbounded_channel();
    tokio::spawn(listen(listener, came));
    println!("Sign in to ChatGPT in your browser. When it does not open, go to:\n");
    println!("{}\n", attempt.address);
    println!(
        "When that browser is on another machine, it ends on a page that does not load. Paste"
    );
    println!("the address of that page here.\n");
    let browser = Command::new(OPEN)
        .arg(&attempt.address)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    drop(browser);
    let mut lines = BufReader::new(stdin()).lines();
    let mut is_typing = true;
    let (answer, browser) = loop {
        let (address, browser) = tokio::select! {
            Some((address, browser)) = requests.recv() => (address, Some(browser)),
            line = lines.next_line(), if is_typing => match line? {
                Some(line) => (line, None),
                None => {
                    is_typing = false;
                    continue;
                }
            },
        };
        match (attempt.answer(&address).transpose(), browser) {
            (Some(answer), browser) => break (answer, browser),
            (None, Some(browser)) => respond(browser, 404, "This is not the sign-in.").await,
            (None, None) if address.trim().is_empty() => {}
            (None, None) => println!("That address does not belong to this sign-in."),
        }
    };
    let done = match answer {
        Ok(consent) => account.finish(&attempt, consent).await,
        Err(why) => Err(why),
    };
    if let Some(browser) = browser {
        let text = match &done {
            Ok(_) => "attnx is signed in to ChatGPT. You can close this page.",
            Err(_) => "attnx is not signed in. The terminal says why.",
        };
        respond(browser, 200, text).await;
    }
    let SignedIn { email, .. } = done?;
    let email = email.map_or_else(String::new, |email| format!(" as {email}"));
    println!("Signed in{email}. OpenAI's models now answer on your ChatGPT plan.");
    println!("See what is left, and set limits, at {USAGE}");
    Ok(ExitCode::SUCCESS)
}

pub async fn sign_out(account: ChatGptAccount) -> Result<ExitCode, Box<dyn Error>> {
    let ended = account.sign_out().await?;
    println!("Signed out of ChatGPT.");
    if let Err(why) = ended {
        println!("OpenAI did not confirm it, so disconnect attnx in ChatGPT's settings too: {why}");
    }
    Ok(ExitCode::SUCCESS)
}

/// Says who is signed in, for another program.
pub fn show_account(account: &ChatGptAccount) -> Result<ExitCode, Box<dyn Error>> {
    println!("{}", json!({"chatgpt": account.signed_in()?}));
    Ok(ExitCode::SUCCESS)
}

/// Browsers open connections that they may never use, so none of them holds up the others.
async fn listen(listener: TcpListener, came: UnboundedSender<(String, TcpStream)>) {
    while let Ok((mut browser, _)) = listener.accept().await {
        let came = came.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new((&mut browser).take(LONGEST)).lines();
            let first = lines.next_line().await.ok().flatten();
            // A browser that has not sent all of its request may not read the response.
            while let Ok(Some(line)) = lines.next_line().await
                && !line.is_empty()
            {}
            if let Some(address) = first.as_deref().and_then(|line| line.split(' ').nth(1)) {
                let _ = came.send((address.into(), browser));
            }
        });
    }
}

async fn respond(mut browser: TcpStream, status: u16, text: &str) {
    let page = format!(
        "<!doctype html><meta charset=utf-8><meta name=color-scheme content=\"light dark\">\
         <title>attnx</title><p style=\"font: 1.2em sans-serif; margin: 3em\">{text}"
    );
    let head = format!(
        "HTTP/1.1 {status} \r\ncontent-type: text/html\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n",
        page.len()
    );
    // The terminal says the same, so nothing is lost when the browser is gone.
    let _ = browser.write_all((head + &page).as_bytes()).await;
}
