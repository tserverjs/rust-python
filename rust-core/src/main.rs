use std::{
    env,
    net::{IpAddr, TcpListener},
    sync::{Arc, OnceLock},
    time::Duration,
};
use axum::{
    extract::{ws::Message, ws::WebSocket, State, WebSocketUpgrade},
    http::Uri,
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use futures::{sink::SinkExt, stream::StreamExt};
use serde_json::Value;
use sha2::{Digest, Sha224};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tracing::Level;
use tracing_subscriber::{filter::LevelFilter, FmtSubscriber};

// ==================== 伪装页面 ====================

const FAKE_HTML: &str = r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Alex's Tech Blog - 记录技术与生活</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; background: #f5f5f5; color: #333; line-height: 1.6; }
        header { background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 2rem 0; text-align: center; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
        header h1 { font-size: 2rem; margin-bottom: 0.5rem; }
        header p { opacity: 0.9; font-size: 1.1rem; }
        nav { background: white; box-shadow: 0 2px 5px rgba(0,0,0,0.05); position: sticky; top: 0; z-index: 100; }
        nav ul { list-style: none; display: flex; justify-content: center; flex-wrap: wrap; max-width: 800px; margin: 0 auto; }
        nav li { margin: 0; }
        nav a { display: block; padding: 1rem 1.5rem; text-decoration: none; color: #555; font-weight: 500; transition: color 0.3s; }
        nav a:hover { color: #667eea; }
        .container { max-width: 800px; margin: 2rem auto; padding: 0 1rem; }
        .post { background: white; border-radius: 12px; padding: 2rem; margin-bottom: 2rem; box-shadow: 0 2px 15px rgba(0,0,0,0.05); transition: transform 0.2s; }
        .post:hover { transform: translateY(-3px); box-shadow: 0 5px 25px rgba(0,0,0,0.1); }
        .post h2 { color: #333; margin-bottom: 0.5rem; font-size: 1.5rem; }
        .meta { color: #999; font-size: 0.9rem; margin-bottom: 1rem; }
        .post p { color: #555; margin-bottom: 1rem; }
        .tag { display: inline-block; background: #f0f0f0; color: #666; padding: 0.2rem 0.8rem; border-radius: 20px; font-size: 0.85rem; margin-right: 0.5rem; }
        footer { text-align: center; padding: 2rem; color: #999; font-size: 0.9rem; margin-top: 3rem; border-top: 1px solid #eee; }
        @media (max-width: 600px) { header h1 { font-size: 1.5rem; } .post { padding: 1.5rem; } }
    </style>
</head>
<body>
    <header>
        <h1>Alex's Tech Blog</h1>
        <p>分享编程、开源与数码生活</p>
    </header>
    <nav>
        <ul>
            <li><a href="/">首页</a></li>
            <li><a href="/">文章</a></li>
            <li><a href="/">项目</a></li>
            <li><a href="/">关于</a></li>
        </ul>
    </nav>
    <div class="container">
        <article class="post">
            <h2>使用 Python 构建高性能异步服务</h2>
            <div class="meta">2026-08-10 · 阅读 2,341 · Python</div>
            <p>在现代 Web 开发中，异步编程已经成为提升并发能力的关键技术。本文将深入探讨 asyncio 与 aiohttp 的最佳实践...</p>
            <span class="tag">Python</span>
            <span class="tag">Async</span>
            <span class="tag">Backend</span>
        </article>
        <article class="post">
            <h2>我的 Homelab 搭建日记：从 0 到 All-in-One</h2>
            <div class="meta">2026-07-28 · 阅读 4,128 · 数码</div>
            <p>最近把家里闲置的 NUC 改造成了 All-in-One 服务器，跑了 Docker、NAS、智能家居中枢...</p>
            <span class="tag">Homelab</span>
            <span class="tag">Docker</span>
            <span class="tag">NAS</span>
        </article>
        <article class="post">
            <h2>Git 工作流进阶：Rebase 还是 Merge？</h2>
            <div class="meta">2026-07-15 · 阅读 1,892 · 工具</div>
            <p>团队协作中，分支管理策略往往决定了代码历史的整洁程度。今天我们来聊聊什么时候该用 rebase...</p>
            <span class="tag">Git</span>
            <span class="tag">DevOps</span>
        </article>
    </div>
    <footer>
        <p>Alex's Tech Blog · Powered by Rust</p>
    </footer>
</body>
</html>"#;

const BLOCKED_DOMAINS: &[&str] = &[
    "speedtest.net", "fast.com", "speedtest.cn", "speed.cloudflare.com", "speedof.me",
    "testmy.net", "bandwidth.place", "speed.io", "librespeed.org", "speedcheck.org",
];

/// 全局复用的 HTTP Client，自带连接池
fn http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

// ==================== 配置 ====================

struct Config {
    uuid: String,
    domain: String,
    sub_path: String,
    name: String,
    ws_path: String,
    port: u16,
    debug: bool,
}

impl Config {
    fn from_env() -> Self {
        let uuid = env::var("UUID")
            .unwrap_or_else(|_| "8e085da7-1524-4fbd-8675-8a80aafcddbd".to_string());
        let domain = env::var("DOMAIN").unwrap_or_default();
        let sub_path = env::var("SUB_PATH").unwrap_or_else(|_| "hello-word".to_string());
        let name = env::var("NAME").unwrap_or_else(|_| "rust".to_string());

        let raw_ws = env::var("WSPATH")
            .unwrap_or_else(|_| uuid[..uuid.len().min(8)].to_string());
        let ws_path = raw_ws.trim_matches('/').to_string();

        let mut port = 3000u16;
        for key in ["SERVER_PORT", "PORT"] {
            if let Ok(v) = env::var(key) {
                let v = v.trim();
                if !v.is_empty() && v != "0" {
                    if let Ok(p) = v.parse::<u16>() {
                        if p > 0 {
                            port = p;
                            break;
                        }
                    }
                }
            }
        }
        let debug = env::var("DEBUG").unwrap_or_default().to_lowercase() == "true";

        Self {
            uuid,
            domain,
            sub_path,
            name,
            ws_path,
            port,
            debug,
        }
    }
}

struct AppState {
    config: Config,
}

// ==================== 端口检测 ====================

fn is_port_available(port: u16) -> bool {
    TcpListener::bind(("0.0.0.0", port)).is_ok()
}

fn find_available_port(start: u16) -> Option<u16> {
    for p in start..=65535 {
        if is_port_available(p) {
            return Some(p);
        }
    }
    None
}

// ==================== 域名屏蔽 ====================

fn is_blocked_domain(host: &str) -> bool {
    let host_bytes = host.as_bytes();
    BLOCKED_DOMAINS.iter().any(|blocked| {
        let b = blocked.as_bytes();
        // 精确匹配
        if host_bytes.len() == b.len()
            && host_bytes
                .iter()
                .zip(b)
                .all(|(h, d)| h.eq_ignore_ascii_case(d))
        {
            return true;
        }
        // 子域匹配：xxx.blocked-domain
        let prefix_len = b.len() + 1;
        if host_bytes.len() > prefix_len
            && host_bytes[host_bytes.len() - prefix_len] == b'.'
            && host_bytes[host_bytes.len() - b.len()..]
                .iter()
                .zip(b)
                .all(|(h, d)| h.eq_ignore_ascii_case(d))
        {
            return true;
        }
        false
    })
}

// ==================== IP / ISP 探测 ====================

async fn resolve_host(host: &str) -> String {
    // 已经是 IP 地址则直接返回
    if host.parse::<IpAddr>().is_ok() {
        return host.to_string();
    }
    let client = http_client();
    let url = format!(
        "https://dns.google/resolve?name={}&type=A",
        host.replace(' ', "")
    );
    if let Ok(Ok(resp)) = timeout(Duration::from_secs(5), client.get(&url).send()).await {
        if resp.status().is_success() {
            if let Ok(json) = resp.json::<Value>().await {
                if let Some(answers) = json.get("Answer").and_then(|a| a.as_array()) {
                    for ans in answers {
                        if ans.get("type").and_then(|t| t.as_i64()) == Some(1) {
                            if let Some(ip) = ans.get("data").and_then(|d| d.as_str()) {
                                return ip.to_string();
                            }
                        }
                    }
                }
            }
        }
    }
    // DNS 在线解析失败 → 回退到本地系统解析
    let addrs = std::net::ToSocketAddrs::to_socket_addrs(&format!("{}:80", host));
    if let Ok(mut addrs) = addrs {
        if let Some(addr) = addrs.find(|a| a.ip().is_ipv4()) {
            return addr.ip().to_string();
        }
    }
    host.to_string()
}

async fn get_isp() -> String {
    let client = http_client();
    if let Ok(Ok(resp)) = timeout(
        Duration::from_secs(3),
        client
            .get("https://api.ip.sb/geoip")
            .header("User-Agent", "Mozilla/5.0")
            .send(),
    )
    .await
    {
        if resp.status().is_success() {
            if let Ok(json) = resp.json::<Value>().await {
                let cc = json.get("country_code").and_then(|v| v.as_str()).unwrap_or("");
                let isp = json.get("isp").and_then(|v| v.as_str()).unwrap_or("");
                return format!("{}-{}", cc, isp.replace(' ', "_"));
            }
        }
    }
    if let Ok(Ok(resp)) = timeout(
        Duration::from_secs(3),
        client
            .get("http://ip-api.com/json")
            .header("User-Agent", "Mozilla/5.0")
            .send(),
    )
    .await
    {
        if resp.status().is_success() {
            if let Ok(json) = resp.json::<Value>().await {
                let cc = json.get("countryCode").and_then(|v| v.as_str()).unwrap_or("");
                let org = json.get("org").and_then(|v| v.as_str()).unwrap_or("");
                return format!("{}-{}", cc, org.replace(' ', "_"));
            }
        }
    }
    "Unknown".to_string()
}

/// 获取公网 IP。
/// - 有域名 → 解析域名得到实际公网 IP（订阅里写 IP，节点直连更稳；TLS 时域名走 SNI）
/// - 无域名 → 探测本机能看到的公网 IP
async fn get_public_ip(config: &Config) -> String {
    if !config.domain.is_empty() && config.domain != "your-domain.com" {
        return resolve_host(&config.domain).await;
    }
    let client = http_client();
    let endpoints = [
        "https://api-ipv4.ip.sb/ip",
        "https://ifconfig.me/ip",
        "https://api.ipify.org",
    ];
    for url in &endpoints {
        if let Ok(Ok(resp)) = timeout(Duration::from_secs(5), client.get(*url).send()).await {
            if resp.status().is_success() {
                if let Ok(ip) = resp.text().await {
                    let ip = ip.trim().to_string();
                    if !ip.is_empty() {
                        return ip;
                    }
                }
            }
        }
    }
    "127.0.0.1".to_string()
}

// ==================== 协议解析 ====================

// SOCKS5 风格地址解析：ATYP + Host + Port(2 BE)
// 返回 (host, port, 相对 data 的已消费字节数)
fn parse_socks5_request(data: &[u8]) -> Option<(String, u16, usize)> {
    if data.is_empty() {
        return None;
    }
    let atyp = data[0];
    let mut offset = 1usize;
    let (host, new_offset) = match atyp {
        1 => {
            // IPv4
            if offset + 4 > data.len() {
                return None;
            }
            let ip = format!(
                "{}.{}.{}.{}",
                data[offset],
                data[offset + 1],
                data[offset + 2],
                data[offset + 3]
            );
            (ip, offset + 4)
        }
        3 => {
            // 域名
            if offset >= data.len() {
                return None;
            }
            let len = data[offset] as usize;
            offset += 1;
            if offset + len > data.len() {
                return None;
            }
            let domain = String::from_utf8_lossy(&data[offset..offset + len]).to_string();
            (domain, offset + len)
        }
        4 => {
            // IPv6
            if offset + 16 > data.len() {
                return None;
            }
            let mut ip = String::new();
            for i in 0..8 {
                if i > 0 {
                    ip.push(':');
                }
                ip.push_str(&format!(
                    "{:02x}{:02x}",
                    data[offset + i * 2],
                    data[offset + i * 2 + 1]
                ));
            }
            (ip, offset + 16)
        }
        _ => return None,
    };
    offset = new_offset;
    if offset + 2 > data.len() {
        return None;
    }
    let port = u16::from_be_bytes([data[offset], data[offset + 1]]);
    offset += 2;
    Some((host, port, offset))
}

// VLESS: ver(0) + uuid(16) + addons_len(1) + addons + cmd(1) + socks5_addr
fn parse_vless_request(data: &[u8], uuid: &str) -> Option<(String, u16, usize)> {
    if data.len() < 19 || data[0] != 0 {
        return None;
    }
    let uuid_bytes = match uuid::Uuid::parse_str(uuid) {
        Ok(u) => *u.as_bytes(),
        Err(_) => return None,
    };
    if data[1..17] != uuid_bytes {
        return None;
    }
    let addons_len = data[17] as usize;
    let cmd_offset = 18 + addons_len;
    if cmd_offset >= data.len() {
        return None;
    }
    if data[cmd_offset] != 1 {
        // 仅支持 cmd=1 (TCP)
        return None;
    }
    let socks5_offset = cmd_offset + 1;
    if socks5_offset >= data.len() {
        return None;
    }
    parse_socks5_request(&data[socks5_offset..])
        .map(|(host, port, consumed)| (host, port, socks5_offset + consumed))
}

// Trojan WS: sha224(uuid)(56 hex) + \r\n + socks5_addr
fn parse_trojan_request(data: &[u8], uuid: &str) -> Option<(String, u16, usize)> {
    if data.len() < 58 {
        return None;
    }
    let received_hash = std::str::from_utf8(&data[..56]).ok()?;
    let expected = trojan_uuid_hash(uuid);
    if received_hash != expected {
        return None;
    }
    let mut offset = 56usize;
    if data.len() >= offset + 2 && &data[offset..offset + 2] == b"\r\n" {
        offset += 2;
    }
    if offset >= data.len() {
        return None;
    }
    parse_socks5_request(&data[offset..])
        .map(|(host, port, consumed)| (host, port, offset + consumed))
}

fn trojan_uuid_hash(uuid: &str) -> String {
    let mut hasher = Sha224::new();
    hasher.update(uuid.replace('-', "").as_bytes());
    hex::encode(hasher.finalize())
}

// Shadowsocks: 直接 socks5_addr
fn parse_shadowsocks_request(data: &[u8]) -> Option<(String, u16, usize)> {
    parse_socks5_request(data)
}

// VMESS: ver(1) + uuid(16) + aid(4) + cmd(1) + socks5_addr
fn parse_vmess_request(data: &[u8], uuid: &str) -> Option<(String, u16, usize)> {
    if data.len() < 25 || data[0] != 1 {
        return None;
    }
    let uuid_bytes = match uuid::Uuid::parse_str(uuid) {
        Ok(u) => *u.as_bytes(),
        Err(_) => return None,
    };
    if data[1..17] != uuid_bytes {
        return None;
    }
    let cmd_offset = 21usize;
    if cmd_offset >= data.len() {
        return None;
    }
    if data[cmd_offset] != 1 {
        // 仅支持 cmd=1 (TCP)
        return None;
    }
    let socks5_offset = cmd_offset + 1;
    if socks5_offset >= data.len() {
        return None;
    }
    parse_socks5_request(&data[socks5_offset..])
        .map(|(host, port, consumed)| (host, port, socks5_offset + consumed))
}

// ==================== TCP 转发 ====================

async fn relay_tcp(ws: WebSocket, host: String, port: u16, rest_data: &[u8]) {
    if is_blocked_domain(&host) {
        println!("DEBUG - Blocked domain: {}", host);
        let _ = ws.close().await;
        return;
    }

    let resolved = resolve_host(&host).await;
    println!(
        "DEBUG - Connecting {} -> {}:{} ",
        host, resolved, port
    );
    let mut tcp = match timeout(
        Duration::from_secs(5),
        TcpStream::connect((resolved.as_str(), port)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            println!("DEBUG - TCP connect failed: {}:{} err={}", host, port, e);
            let _ = ws.close().await;
            return;
        }
        Err(_) => {
            println!("DEBUG - TCP connect timeout: {}:{}", host, port);
            let _ = ws.close().await;
            return;
        }
    };

    let _ = tcp.set_nodelay(true);

    // 透传首包剩余数据（如 TLS Client Hello）
    if !rest_data.is_empty() {
        if let Err(e) = tcp.write_all(rest_data).await {
            println!("DEBUG - Write initial rest_data failed: {}", e);
            let _ = ws.close().await;
            return;
        }
    }

    let (mut tcp_read, mut tcp_write) = tcp.split();
    let (mut sender, mut receiver) = ws.split();

    // 用 mpsc 通道把 TCP 回包安全转发到 WebSocket sender
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Message>(32);
    let tx2 = tx.clone();

    // 回包 task：从通道取出消息，发给 WebSocket
    let reply = async move {
        while let Some(msg) = rx.recv().await {
            if sender.send(msg).await.is_err() {
                break;
            }
        }
    };

    // 转发 task：从 WebSocket 读，写 TCP
    let forward = async move {
        while let Ok(Some(Ok(msg))) =
            timeout(Duration::from_secs(300), receiver.next()).await
        {
            match msg {
                Message::Binary(data) => {
                    if tcp_write.write_all(&data).await.is_err() {
                        break;
                    }
                }
                Message::Text(data) => {
                    if tcp_write.write_all(data.as_bytes()).await.is_err() {
                        break;
                    }
                }
                Message::Ping(data) => {
                    let _ = tx.send(Message::Pong(data)).await;
                }
                Message::Pong(_) => {}
                Message::Close(_) => break,
            }
        }
        let _ = tcp_write.shutdown().await;
    };

    // TCP→WS 转发 task：读 TCP 字节，通过通道发给 WS
    let tcp_to_ws = async move {
        let mut buf = vec![0u8; 65536];
        loop {
            match tcp_read.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    if tx2.send(Message::Binary(buf[..n].to_vec())).await.is_err() {
                        break;
                    }
                }
                Err(e) => {
                    println!("DEBUG - TCP read error: {}", e);
                    break;
                }
            }
        }
    };

    // 两个方向并行跑；TCP 回包通过 mpsc 通道送给 WS sender
    let _ = tokio::join!(forward, tcp_to_ws, reply);

    // 连接结束（reply 持有 sender，此时已 drop）
}

// ==================== WebSocket Handler ====================

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let (sender, mut receiver) = socket.split();

    let mut buf: Vec<u8> = Vec::with_capacity(8192);
    let first_msg_timeout = Duration::from_secs(5);
    let next_msg_timeout = Duration::from_millis(200);

    'outer: loop {
        let next = match timeout(
            if buf.is_empty() {
                first_msg_timeout
            } else {
                next_msg_timeout
            },
            receiver.next(),
        )
        .await
        {
            Ok(Some(Ok(Message::Binary(data)))) => data,
            _ => break,
        };
        buf.extend_from_slice(&next);

        let total_len = buf.len();

        // VLESS: 首字节 0
        if total_len >= 19 && buf[0] == 0 {
            if let Some((host, port, consumed)) = parse_vless_request(&buf, &state.config.uuid) {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - VLESS auth OK, target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }

        // VMESS: 首字节 1
        if total_len >= 25 {
            if let Some((host, port, consumed)) =
                parse_vmess_request(&buf, &state.config.uuid)
            {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - VMESS auth OK, target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }

        // Trojan: 56 字节 hex hash
        if total_len >= 58 {
            if let Some((host, port, consumed)) =
                parse_trojan_request(&buf, &state.config.uuid)
            {
                let rest = buf[consumed..].to_vec();
                println!(
                    "DEBUG - Trojan auth OK, target={}:{}",
                    host, port
                );
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }

        // Shadowsocks: 首字节 1/3/4（仅当以上都不匹配时）
        if !buf.is_empty() && [1u8, 3, 4].contains(&buf[0]) {
            if let Some((host, port, consumed)) = parse_shadowsocks_request(&buf) {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - SS target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }

        if total_len >= 32768 {
            println!("DEBUG - WS payload too large, aborting");
            break 'outer;
        }
    }

    // 最终判定
    if !buf.is_empty() {
        let total_len = buf.len();
        if total_len >= 19 && buf[0] == 0 {
            if let Some((host, port, consumed)) = parse_vless_request(&buf, &state.config.uuid) {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - VLESS auth OK, target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }
        if total_len >= 25 {
            if let Some((host, port, consumed)) =
                parse_vmess_request(&buf, &state.config.uuid)
            {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - VMESS auth OK, target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }
        if total_len >= 58 {
            if let Some((host, port, consumed)) =
                parse_trojan_request(&buf, &state.config.uuid)
            {
                let rest = buf[consumed..].to_vec();
                println!(
                    "DEBUG - Trojan auth OK, target={}:{}",
                    host, port
                );
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }
        if !buf.is_empty() && [1u8, 3, 4].contains(&buf[0]) {
            if let Some((host, port, consumed)) = parse_shadowsocks_request(&buf) {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - SS target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest).await;
                return;
            }
        }
    }

    println!(
        "DEBUG - Unknown protocol, head={:?}",
        String::from_utf8_lossy(&buf.iter().take(60).copied().collect::<Vec<u8>>())
    );
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    uri: Uri,
) -> Response {
    let path = uri.path();
    if !path.contains(&state.config.ws_path) {
        return (axum::http::StatusCode::NOT_FOUND, "Not Found\n").into_response();
    }
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

// ==================== HTTP Handler ====================

async fn http_handler(State(state): State<Arc<AppState>>, uri: Uri) -> impl IntoResponse {
    let path = uri.path();

    // 伪装首页
    if path == "/" || path == "/index.html" {
        if let Ok(content) = tokio::fs::read_to_string("index.html").await {
            return Html(content).into_response();
        }
        return Html(FAKE_HTML).into_response();
    }

    // 订阅接口
    if path == format!("/{}", state.config.sub_path) {
        let isp = get_isp().await;
        let pub_ip = get_public_ip(&state.config).await;

        // 有域名 → tls + 443；无域名 → none + 实际端口
        let (domain, tls_param, port) = if !state.config.domain.is_empty()
            && state.config.domain != "your-domain.com"
        {
            (
                state.config.domain.clone(),
                "tls",
                443u16,
            )
        } else {
            (pub_ip, "none", state.config.port)
        };

        let name_part = if state.config.name.is_empty() {
            isp
        } else {
            format!("{}-{}", state.config.name, isp)
        };

        let ss_tls_param = if tls_param == "tls" { "tls;" } else { "" };

        // VLESS WS
        let vless_url = format!(
            "vless://{}@{}:{}?encryption=none&security={}&sni={}&fp=chrome&alpn=http%2F1.1&type=ws&host={}&path=%2F{}#{}",
            state.config.uuid,
            domain,
            port,
            tls_param,
            domain,
            domain,
            state.config.ws_path,
            name_part
        );

        // Trojan WS
        let trojan_url = format!(
            "trojan://{}@{}:{}?security={}&sni={}&fp=chrome&type=ws&host={}&path=%2F{}#{}",
            state.config.uuid,
            domain,
            port,
            tls_param,
            domain,
            domain,
            state.config.ws_path,
            name_part
        );

        // Shadowsocks (v2ray-plugin + websocket)
        let ss_method_password = BASE64.encode(format!("none:{}", state.config.uuid));
        let ss_url = format!(
            "ss://{}@{}:{}?plugin=v2ray-plugin;mode%3Dwebsocket;host%3D{};path%3D%2F{};{}sni%3D{};skip-cert-verify%3Dtrue;mux%3D0#{}",
            ss_method_password,
            domain,
            port,
            domain,
            state.config.ws_path,
            ss_tls_param,
            domain,
            name_part
        );

        // VMESS WS
        let vmess_json = serde_json::json!({
            "v": "2",
            "ps": name_part,
            "add": &domain,
            "port": port.to_string(),
            "id": &state.config.uuid,
            "aid": "0",
            "scy": "auto",
            "net": "ws",
            "type": "none",
            "host": &domain,
            "path": format!("/{}", state.config.ws_path),
            "tls": tls_param,
            "sni": &domain
        });
        let vmess_url = format!("vmess://{}", BASE64.encode(vmess_json.to_string()));

        let node_list = vec![vless_url, trojan_url, ss_url, vmess_url];
        let subscription = node_list.join("\n");

        return BASE64.encode(subscription).into_response();
    }

    (axum::http::StatusCode::NOT_FOUND, "Not Found\n").into_response()
}

// ==================== Main ====================

#[tokio::main]
async fn main() {
    let config = Config::from_env();

    if config.debug {
        let subscriber = FmtSubscriber::builder()
            .with_max_level(Level::DEBUG)
            .finish();
        tracing::subscriber::set_global_default(subscriber).ok();
    } else {
        let subscriber = FmtSubscriber::builder()
            .with_max_level(LevelFilter::OFF)
            .finish();
        tracing::subscriber::set_global_default(subscriber).ok();
    }

    // 自动检测可用端口，写回 config 使订阅接口使用实际端口
    let mut config = config;
    if !is_port_available(config.port) {
        if let Some(p) = find_available_port(config.port + 1) {
            println!(
                "INFO - Port {} unavailable, using {}",
                config.port, p
            );
            config.port = p;
        } else {
            println!("ERROR - No available ports found");
            std::process::exit(1);
        }
    }
    let actual_port = config.port;

    let state = Arc::new(AppState { config });

    // 探测公网 IP
    let pub_ip = get_public_ip(&state.config).await;
    println!("INFO - Public address: {}", pub_ip);
    println!("INFO - Listening port: {}", actual_port);
    println!(
        "INFO - WS path: /{}",
        state.config.ws_path
    );
    println!(
        "INFO - Subscription: /{}",
        state.config.sub_path
    );

    let app = Router::new()
        .route("/", get(http_handler))
        .route(&format!("/{}", state.config.sub_path), get(http_handler))
        .route(&format!("/{}", state.config.ws_path), get(ws_handler))
        .with_state(state.clone());

    // 双栈绑定（IPv4 + IPv6）
    let listener = match tokio::net::TcpListener::bind(format!(
        "[::]:{}",
        actual_port
    ))
    .await
    {
        Ok(l) => {
            println!(
                "INFO - Server on [::]:{} (dual-stack)",
                actual_port
            );
            l
        }
        Err(e) => {
            println!(
                "WARN - IPv6 bind failed ({}), fallback to IPv4",
                e
            );
            let addr = format!("0.0.0.0:{}", actual_port)
                .parse::<std::net::SocketAddr>()
                .unwrap();
            tokio::net::TcpListener::bind(addr)
                .await
                .expect("bind failed")
        }
    };

    // 优雅退出：Ctrl-C 时关闭服务
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            tokio::signal::ctrl_c().await.ok();
            println!("INFO - Received Ctrl-C, shutting down...");
        })
        .await
        .ok();
}
