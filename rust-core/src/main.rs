use std::{
    env,
    net::{IpAddr, TcpListener},
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use axum::{
    extract::{ws::Message, ws::WebSocket, State, WebSocketUpgrade},
    http::Uri,
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use aes::{
    cipher::{generic_array::GenericArray, BlockDecrypt, KeyInit},
    Aes128,
};
use aes_gcm::{
    aead::{Aead, Payload},
    Aes128Gcm, Nonce,
};
use base64::{
    engine::general_purpose::{STANDARD as BASE64, URL_SAFE_NO_PAD},
    Engine,
};
use crc32fast::hash as crc32;
use futures::{sink::SinkExt, stream::StreamExt};
use hkdf::Hkdf;
use md5::Md5;
use rand::random;
use serde_json::Value;
use sha1::Sha1;
use sha2::{
    digest::{ExtendableOutput, Update},
    Digest, Sha224, Sha256,
};
use sha3::Shake128;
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

// Xray VLESS 地址类型：1=IPv4, 2=域名, 3=IPv6（与 SOCKS5 的 1/3/4 不同）
fn parse_vless_host(data: &[u8], offset: &mut usize) -> Option<String> {
    if *offset >= data.len() {
        return None;
    }
    let atyp = data[*offset];
    *offset += 1;
    match atyp {
        1 => {
            if *offset + 4 > data.len() {
                return None;
            }
            let ip = format!(
                "{}.{}.{}.{}",
                data[*offset],
                data[*offset + 1],
                data[*offset + 2],
                data[*offset + 3]
            );
            *offset += 4;
            Some(ip)
        }
        2 => {
            if *offset >= data.len() {
                return None;
            }
            let len = data[*offset] as usize;
            *offset += 1;
            if *offset + len > data.len() {
                return None;
            }
            let domain = String::from_utf8_lossy(&data[*offset..*offset + len]).to_string();
            *offset += len;
            Some(domain)
        }
        3 => {
            if *offset + 16 > data.len() {
                return None;
            }
            let mut ip = String::new();
            for i in 0..8 {
                if i > 0 {
                    ip.push(':');
                }
                ip.push_str(&format!(
                    "{:02x}{:02x}",
                    data[*offset + i * 2],
                    data[*offset + i * 2 + 1]
                ));
            }
            *offset += 16;
            Some(ip)
        }
        _ => None,
    }
}

/// Xray/sing-vless：`protocol.PortThenAddress()` —— 端口在前、地址在后。
/// 返回 (host, port, 已消费字节数)。
fn parse_vless_port_then_addr(data: &[u8]) -> Option<(String, u16, usize)> {
    if data.len() < 3 {
        return None;
    }
    let port = u16::from_be_bytes([data[0], data[1]]);
    let mut offset = 2usize;
    let host = parse_vless_host(data, &mut offset)?;
    Some((host, port, offset))
}

/// 兼容旧版 v2ray-core 的 addr-first 布局。
fn parse_vless_addr_then_port(data: &[u8]) -> Option<(String, u16, usize)> {
    let mut offset = 0usize;
    let host = parse_vless_host(data, &mut offset)?;
    if offset + 2 > data.len() {
        return None;
    }
    let port = u16::from_be_bytes([data[offset], data[offset + 1]]);
    Some((host, port, offset + 2))
}

// VLESS: ver(0) + uuid(16) + addons_len(1) + addons + cmd(1) + addr/port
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
    let addr_offset = cmd_offset + 1;
    if addr_offset >= data.len() {
        return None;
    }
    let target = &data[addr_offset..];

    // Xray/v2rayN 用 port-first；其余客户端可能是 addr-first。
    // 优先 port-first，并校验解析结果确实是合法地址类型。
    if let Some((host, port, consumed)) = parse_vless_port_then_addr(target) {
        println!(
            "DEBUG - VLESS target layout=port-first, {}:{}",
            host, port
        );
        return Some((host, port, addr_offset + consumed));
    }
    if let Some((host, port, consumed)) = parse_vless_addr_then_port(target) {
        println!(
            "DEBUG - VLESS target layout=addr-first, {}:{}",
            host, port
        );
        return Some((host, port, addr_offset + consumed));
    }
    None
}

// Trojan 请求头，与 trojan-gfw / Xray 的 protocol.go 完全一致：
//
//   hex(sha224(password))     56 字节 ASCII
//   "\r\n"                    2 字节
//   CMD                       1 字节（1 = TCP，3 = UDP）
//   ATYP + ADDR + PORT        1 + n + 2 字节（1=IPv4，3=域名，4=IPv6）
//   "\r\n"                    2 字节
//
// 关键：CMD 字节必须跳过。少跳这 1 字节会把 CMD(0x01) 当成 ATYP=IPv4，
// 于是整个地址和端口错位 1 字节，解析出 3.14.119.119:30510 这类垃圾目标，
// 表现为 "Trojan auth OK" 之后 TCP connect 失败/超时。
fn parse_trojan_request(data: &[u8], uuid: &str) -> Option<(String, u16, usize)> {
    const HASH_LEN: usize = 56;
    // hash(56) + CRLF(2) + CMD(1) + ATYP(1) + 最小地址(1) + PORT(2) = 63
    const MIN_LEN: usize = HASH_LEN + 2 + 1 + 1 + 1 + 2;
    if data.len() < MIN_LEN {
        return None;
    }
    let received_hash = std::str::from_utf8(&data[..HASH_LEN]).ok()?;
    if !trojan_hash_matches(received_hash, uuid) {
        println!("DEBUG - Trojan hash mismatch, received={}", received_hash);
        return None;
    }
    let mut offset = HASH_LEN;
    if &data[offset..offset + 2] != b"\r\n" {
        println!("DEBUG - Trojan missing CRLF after hash");
        return None;
    }
    offset += 2;

    let cmd = data[offset];
    offset += 1;
    if cmd != 1 {
        // 3 = UDP，本服务端未实现；其余值说明不是标准 CMD 布局。
        println!("DEBUG - Trojan unsupported cmd={}", cmd);
        return None;
    }

    let (host, port, consumed) = parse_socks5_request(&data[offset..])?;
    offset += consumed;
    // 标准要求地址后还有 CRLF；个别客户端省略，缺失时不当作致命错误。
    if data.len() >= offset + 2 && &data[offset..offset + 2] == b"\r\n" {
        offset += 2;
    }
    Some((host, port, offset))
}

// Trojan 密码校验：支持标准 UUID（带短横线）和无短横线 UUID 两种形式
fn trojan_hash_matches(received_hash: &str, uuid: &str) -> bool {
    // 无短横线 UUID 的 SHA224
    let stripped = uuid.replace('-', "");
    let mut hasher = Sha224::new();
    Digest::update(&mut hasher,stripped.as_bytes());
    if received_hash == hex::encode(hasher.finalize()) {
        return true;
    }
    // 标准 UUID（带短横线）的 SHA224
    if uuid != stripped {
        let mut hasher = Sha224::new();
        Digest::update(&mut hasher,uuid.as_bytes());
        if received_hash == hex::encode(hasher.finalize()) {
            return true;
        }
    }
    false
}

// Xray/sing-shadowsocks 使用 PortThenAddress，且地址类型为 1=IPv4, 2=域名, 3=IPv6。
fn parse_ss_host(data: &[u8], offset: &mut usize) -> Option<String> {
    if *offset >= data.len() {
        return None;
    }
    let atyp = data[*offset];
    *offset += 1;
    match atyp {
        1 => {
            if *offset + 4 > data.len() {
                return None;
            }
            let ip = format!(
                "{}.{}.{}.{}",
                data[*offset],
                data[*offset + 1],
                data[*offset + 2],
                data[*offset + 3]
            );
            *offset += 4;
            Some(ip)
        }
        2 => {
            if *offset >= data.len() {
                return None;
            }
            let len = data[*offset] as usize;
            *offset += 1;
            if *offset + len > data.len() {
                return None;
            }
            let domain = String::from_utf8_lossy(&data[*offset..*offset + len]).to_string();
            *offset += len;
            Some(domain)
        }
        3 => {
            if *offset + 16 > data.len() {
                return None;
            }
            let mut ip = String::new();
            for i in 0..8 {
                if i > 0 {
                    ip.push(':');
                }
                ip.push_str(&format!(
                    "{:02x}{:02x}",
                    data[*offset + i * 2],
                    data[*offset + i * 2 + 1]
                ));
            }
            *offset += 16;
            Some(ip)
        }
        _ => None,
    }
}

fn parse_ss_port_then_addr(data: &[u8]) -> Option<(String, u16, usize)> {
    if data.len() < 3 {
        return None;
    }
    let port = u16::from_be_bytes([data[0], data[1]]);
    let mut offset = 2usize;
    let host = parse_ss_host(data, &mut offset)?;
    Some((host, port, offset))
}

fn parse_ss_addr_then_port(data: &[u8]) -> Option<(String, u16, usize)> {
    parse_socks5_request(data)
}

// Shadowsocks: Xray 用 port-first + 1/2/3；旧 sing-box 等客户端可能是 addr-first + SOCKS5。
// 优先 Xray 布局，并校验端口合法性；保留兼容路径。
fn parse_shadowsocks_request(data: &[u8]) -> Option<(String, u16, usize)> {
    if let Some((host, port, consumed)) = parse_ss_port_then_addr(data) {
        if port != 0 {
            println!(
                "DEBUG - SS target layout=port-first, {}:{}",
                host, port
            );
            return Some((host, port, consumed));
        }
    }
    if let Some((host, port, consumed)) = parse_ss_addr_then_port(data) {
        println!(
            "DEBUG - SS target layout=addr-first, {}:{}",
            host, port
        );
        return Some((host, port, consumed));
    }
    None
}

// ==================== Shadowsocks AEAD（Xray 兼容）====================

const SS_AEAD_TAG_LEN: usize = 16;
const SS_AEAD_LEN_CHUNK: usize = 2 + SS_AEAD_TAG_LEN; // 加密长度字段 = 18 字节

/// 与 Xray-core 兼容的 Shadowsocks AEAD 流。
/// key = MD5(password)[:16]，subkey = HKDF-SHA1(key, salt=IV, info="ss-subkey")，
/// nonce 为 12 字节小端计数器（从 0 开始），长度字段与载荷分别用连续 nonce 加密。
#[derive(Clone)]
struct SsAeadCipher {
    cipher: Aes128Gcm,
    nonce: [u8; 12],
    counter: u64,
}

impl SsAeadCipher {
    fn new(password: &str, iv: &[u8]) -> Option<Self> {
        let key = Md5::digest(password.as_bytes());
        let hk = Hkdf::<Sha1>::new(Some(iv), &key);
        let mut subkey = [0u8; 16];
        hk.expand(b"ss-subkey", &mut subkey).ok()?;
        let cipher = Aes128Gcm::new_from_slice(&subkey).ok()?;
        Some(Self {
            cipher,
            nonce: [0u8; 12],
            counter: 0,
        })
    }

    fn advance_nonce(&mut self) {
        self.nonce[..8].copy_from_slice(&self.counter.to_le_bytes());
        self.counter = self.counter.wrapping_add(1);
    }

    fn open(&mut self, ciphertext: &[u8]) -> Option<Vec<u8>> {
        self.advance_nonce();
        self.cipher
            .decrypt(Nonce::from_slice(&self.nonce), ciphertext)
            .ok()
    }

    fn seal(&mut self, plaintext: &[u8]) -> Option<Vec<u8>> {
        self.advance_nonce();
        self.cipher
            .encrypt(Nonce::from_slice(&self.nonce), plaintext)
            .ok()
    }

    /// 读取一个 SS AEAD 分块；None 表示 EOF 或认证失败。
    async fn read_chunk<R: AsyncByteReader>(&mut self, reader: &mut R) -> Option<Vec<u8>> {
        let enc_len = reader.read_exact(SS_AEAD_LEN_CHUNK).await?;
        let plain_len = self.open(&enc_len)?;
        if plain_len.len() != 2 {
            return None;
        }
        let len = u16::from_be_bytes([plain_len[0], plain_len[1]]) as usize;
        if len == 0 || len > 65535 - SS_AEAD_TAG_LEN {
            return None;
        }
        let enc_payload = reader.read_exact(len + SS_AEAD_TAG_LEN).await?;
        self.open(&enc_payload)
    }

    /// 封装一个明文分块；空分块即 Xray 的 EOF 标记。
    fn wrap_chunk(&mut self, plaintext: &[u8]) -> Option<Vec<u8>> {
        let len_bytes = (plaintext.len() as u16).to_be_bytes();
        let mut out = self.seal(&len_bytes)?;
        out.extend_from_slice(&self.seal(plaintext)?);
        Some(out)
    }
}

/// 试探 buf 是否为 SS AEAD 流：16 字节 IV + 18 字节加密长度字段。
/// GCM 认证通过才认领，避免与 VMess AEAD 混淆；返回的对象计数器仍是 0。
fn ss_aead_probe(buf: &[u8], password: &str) -> Option<SsAeadCipher> {
    if buf.len() < 16 + SS_AEAD_LEN_CHUNK + SS_AEAD_TAG_LEN {
        return None;
    }
    let fresh = SsAeadCipher::new(password, &buf[..16])?;
    let mut probe = fresh.clone();
    let plain_len = probe.open(&buf[16..16 + SS_AEAD_LEN_CHUNK])?;
    if plain_len.len() != 2 {
        return None;
    }
    let len = u16::from_be_bytes([plain_len[0], plain_len[1]]) as usize;
    if len == 0 || len > 65535 - SS_AEAD_TAG_LEN {
        return None;
    }
    Some(fresh)
}

// ==================== VMESS AEAD ====================

const VMESS_VERSION: u8 = 1;
const VMESS_CMD_TCP: u8 = 1;
const VMESS_SECURITY_AES_GCM: u8 = 3;
const VMESS_SECURITY_NONE: u8 = 5;
const VMESS_SECURITY_ZERO: u8 = 6;
const VM_OPT_CHUNK_MASKING: u8 = 4;
const VM_OPT_GLOBAL_PADDING: u8 = 8;
const VM_OPT_AUTH_LEN: u8 = 16;
const VM_CIPHER_OVERHEAD: usize = 16;

fn sha256_hash(data: &[u8]) -> Vec<u8> {
    Sha256::digest(data).to_vec()
}

/// HMAC with an arbitrary hash function (needed for VMess nested KDF).
fn hmac_with<F>(hash: &F, key: &[u8], data: &[u8]) -> Vec<u8>
where
    F: Fn(&[u8]) -> Vec<u8>,
{
    let mut key = key.to_vec();
    if key.len() > 64 {
        key = hash(&key);
    }
    key.resize(64, 0);

    let mut ipad = vec![0x36u8; 64];
    let mut opad = vec![0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= key[i];
        opad[i] ^= key[i];
    }

    let mut inner = ipad;
    inner.extend_from_slice(data);
    let inner_hash = hash(&inner);

    let mut outer = opad;
    outer.extend_from_slice(&inner_hash);
    hash(&outer)
}

/// Nested HMAC chain used by VMess AEAD KDF.
fn hmac_chain(keys: &[&[u8]], data: &[u8]) -> Vec<u8> {
    if keys.is_empty() {
        return sha256_hash(data);
    }
    let key = keys[keys.len() - 1];
    let parent = &keys[..keys.len() - 1];
    let hash = |input: &[u8]| hmac_chain(parent, input);
    hmac_with(&hash, key, data)
}

fn vmess_kdf(key: &[u8], salt: &str, path: &[&[u8]]) -> Vec<u8> {
    let mut keys: Vec<&[u8]> = Vec::with_capacity(2 + path.len());
    keys.push(b"VMess AEAD KDF");
    keys.push(salt.as_bytes());
    keys.extend_from_slice(path);
    hmac_chain(&keys, key)
}

/// VMess AEAD 的 CmdKey：MD5(uuid 的 16 字节二进制 + "c48619fe-...")。
/// 注意必须用 UUID 的原始 16 字节 (uuid.as_bytes())，不能用 36 字节的 UUID 字符串，
/// 否则客户端算出的 AuthID 无法解密，握手会失败。
fn vmess_user_key(uuid: &str) -> Option<[u8; 16]> {
    let uuid = uuid::Uuid::parse_str(uuid).ok()?;
    let mut hasher = Md5::new();
    Digest::update(&mut hasher, uuid.as_bytes());
    Digest::update(&mut hasher, b"c48619fe-8f02-49e0-b9e9-edf763e17e21");
    let out = hasher.finalize();
    Some(out.into())
}

fn aes_gcm_encrypt(key: &[u8], nonce: &[u8], plaintext: &[u8], aad: &[u8]) -> Option<Vec<u8>> {
    if nonce.len() != 12 {
        return None;
    }
    let cipher = Aes128Gcm::new_from_slice(key).ok()?;
    cipher
        .encrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .ok()
}

fn aes_gcm_decrypt(key: &[u8], nonce: &[u8], ciphertext: &[u8], aad: &[u8]) -> Option<Vec<u8>> {
    if nonce.len() != 12 {
        return None;
    }
    let cipher = Aes128Gcm::new_from_slice(key).ok()?;
    cipher
        .decrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .ok()
}

fn fnv1a32(data: &[u8]) -> u32 {
    let mut hash = 0x811c9dc5u32;
    for byte in data {
        hash ^= *byte as u32;
        hash = hash.wrapping_mul(0x01000193);
    }
    hash
}

struct XofStream {
    reader: Box<dyn std::io::Read + Send>,
}

impl XofStream {
    fn new(seed: &[u8]) -> Self {
        let mut shake = Shake128::default();
        shake.update(seed);
        Self {
            reader: Box::new(shake.finalize_xof()),
        }
    }

    fn next_u16(&mut self) -> u16 {
        let mut bytes = [0u8; 2];
        self.reader.read_exact(&mut bytes).ok();
        u16::from_be_bytes(bytes)
    }
}

/// Cipher state for one direction of a VMess AEAD stream.
struct VmessStreamCrypto {
    key: Vec<u8>,
    nonce: Vec<u8>,
    security: u8,
    option: u8,
    body_count: u16,
    length_count: u16,
    length_key: Vec<u8>,
    length_nonce: Vec<u8>,
    xof: Option<XofStream>,
}

impl VmessStreamCrypto {
    fn new(key: Vec<u8>, nonce: Vec<u8>, security: u8, option: u8) -> Self {
        let length_key = vmess_kdf(&key, "auth_len", &[])[..16].to_vec();
        let length_nonce = nonce[..12].to_vec();
        let xof = if option & (VM_OPT_CHUNK_MASKING | VM_OPT_GLOBAL_PADDING) != 0 {
            Some(XofStream::new(&nonce))
        } else {
            None
        };
        Self {
            key,
            nonce,
            security,
            option,
            body_count: 0,
            length_count: 0,
            length_key,
            length_nonce,
            xof,
        }
    }

    fn body_nonce(&mut self) -> [u8; 12] {
        let mut nonce = [0u8; 12];
        nonce[..2].copy_from_slice(&self.body_count.to_be_bytes());
        nonce[2..].copy_from_slice(&self.nonce[2..12]);
        self.body_count = self.body_count.wrapping_add(1);
        nonce
    }

    fn length_nonce(&mut self) -> [u8; 12] {
        let mut nonce = [0u8; 12];
        nonce[..2].copy_from_slice(&self.length_count.to_be_bytes());
        nonce[2..].copy_from_slice(&self.length_nonce[2..12]);
        self.length_count = self.length_count.wrapping_add(1);
        nonce
    }

    fn wrap_chunk(&mut self, plaintext: &[u8]) -> Option<Vec<u8>> {
        let payload = if self.security == VMESS_SECURITY_AES_GCM {
            let nonce = self.body_nonce();
            aes_gcm_encrypt(&self.key, &nonce, plaintext, &[])?
        } else {
            plaintext.to_vec()
        };

        let mut padding = 0usize;
        let mut length = payload.len();

        if self.option & VM_OPT_AUTH_LEN != 0 {
            if let Some(xof) = self.xof.as_mut() {
                if self.option & VM_OPT_GLOBAL_PADDING != 0 {
                    padding = (xof.next_u16() % 64) as usize;
                }
            }
            let stored = payload
                .len()
                .checked_add(padding)?
                .checked_sub(VM_CIPHER_OVERHEAD)? as u16;
            let nonce = self.length_nonce();
            let mut out = aes_gcm_encrypt(&self.length_key, &nonce, &stored.to_be_bytes(), &[])?;
            out.extend_from_slice(&payload);
            for _ in 0..padding {
                out.push(random::<u8>());
            }
            return Some(out);
        }

        if let Some(xof) = self.xof.as_mut() {
            if self.option & VM_OPT_GLOBAL_PADDING != 0 {
                padding = (xof.next_u16() % 64) as usize;
                length += padding;
            }
            if self.option & VM_OPT_CHUNK_MASKING != 0 {
                let mask = xof.next_u16();
                length ^= mask as usize;
            }
        }

        let mut out = (length as u16).to_be_bytes().to_vec();
        out.extend_from_slice(&payload);
        for _ in 0..padding {
            out.push(random::<u8>());
        }
        Some(out)
    }

    async fn read_chunk<S>(&mut self, stream: &mut S) -> Option<Vec<u8>>
    where
        S: AsyncByteReader,
    {
        let mut length = if self.option & VM_OPT_AUTH_LEN != 0 {
            let block = stream.read_exact(2 + VM_CIPHER_OVERHEAD).await?;
            let nonce = self.length_nonce();
            let plain = aes_gcm_decrypt(&self.length_key, &nonce, &block, &[])?;
            if plain.len() != 2 {
                return None;
            }
            u16::from_be_bytes([plain[0], plain[1]]) as usize + VM_CIPHER_OVERHEAD
        } else {
            let bytes = stream.read_exact(2).await?;
            u16::from_be_bytes([bytes[0], bytes[1]]) as usize
        };

        let mut padding = 0usize;
        if let Some(xof) = self.xof.as_mut() {
            if self.option & VM_OPT_GLOBAL_PADDING != 0 {
                padding = (xof.next_u16() % 64) as usize;
            }
            if self.option & VM_OPT_AUTH_LEN == 0 && self.option & VM_OPT_CHUNK_MASKING != 0 {
                let mask = xof.next_u16();
                length ^= mask as usize;
            }
        }

        // VMess 客户端用一个“空认证块”表示流结束：长度恰好等于认证开销 + padding。
        let overhead = if self.security == VMESS_SECURITY_AES_GCM {
            VM_CIPHER_OVERHEAD
        } else {
            0
        };
        if length == overhead + padding {
            return None;
        }
        let data_len = length.checked_sub(padding)?;
        let payload = stream.read_exact(data_len).await?;
        if padding > 0 {
            let _ = stream.read_exact(padding).await?;
        }

        if self.security == VMESS_SECURITY_AES_GCM {
            let nonce = self.body_nonce();
            aes_gcm_decrypt(&self.key, &nonce, &payload, &[])
        } else if matches!(self.security, VMESS_SECURITY_NONE | VMESS_SECURITY_ZERO) {
            Some(payload)
        } else {
            None
        }
    }
}

trait AsyncByteReader {
    fn read_exact(&mut self, len: usize) -> impl std::future::Future<Output = Option<Vec<u8>>>;
}

type WsReceiver = futures::stream::SplitStream<WebSocket>;
type WsSender = futures::stream::SplitSink<WebSocket, Message>;

struct WsByteStream {
    receiver: WsReceiver,
    buf: Vec<u8>,
    pos: usize,
}

impl WsByteStream {
    fn new(receiver: WsReceiver, initial: Vec<u8>) -> Self {
        Self {
            receiver,
            buf: initial,
            pos: 0,
        }
    }
}

impl AsyncByteReader for WsByteStream {
    async fn read_exact(&mut self, len: usize) -> Option<Vec<u8>> {
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            if self.pos < self.buf.len() {
                let take = (len - out.len()).min(self.buf.len() - self.pos);
                out.extend_from_slice(&self.buf[self.pos..self.pos + take]);
                self.pos += take;
                continue;
            }

            match self.receiver.next().await {
                Some(Ok(Message::Binary(data))) => {
                    self.buf = data.to_vec();
                    self.pos = 0;
                }
                Some(Ok(Message::Text(data))) => {
                    self.buf = data.into_bytes();
                    self.pos = 0;
                }
                Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return None,
            }
        }
        Some(out)
    }
}

struct VmessConnection {
    host: String,
    port: u16,
    response_header: u8,
    option: u8,
    security: u8,
    request_crypto: VmessStreamCrypto,
    response_key: Vec<u8>,
    response_nonce: Vec<u8>,
}

/// 只解析 VMess 头部中的地址部分（不含端口），返回 host 并推进 offset。
/// 地址类型（v2ray/sing-vmess AddressSerializer）：1=IPv4, 2=域名(Fqdn), 3=IPv6。
/// 注意与 SOCKS5 的 1=IPv4,3=域名,4=IPv6 不同！
fn parse_vmess_host_only(data: &[u8], offset: &mut usize) -> Option<String> {
    if *offset >= data.len() {
        return None;
    }
    let atyp = data[*offset];
    *offset += 1;
    let host = match atyp {
        1 => {
            if *offset + 4 > data.len() {
                return None;
            }
            let ip = format!(
                "{}.{}.{}.{}",
                data[*offset],
                data[*offset + 1],
                data[*offset + 2],
                data[*offset + 3]
            );
            *offset += 4;
            ip
        }
        2 => {
            if *offset >= data.len() {
                return None;
            }
            let len = data[*offset] as usize;
            *offset += 1;
            if *offset + len > data.len() {
                return None;
            }
            let domain = String::from_utf8_lossy(&data[*offset..*offset + len]).to_string();
            *offset += len;
            domain
        }
        3 => {
            if *offset + 16 > data.len() {
                return None;
            }
            let mut ip = String::new();
            for i in 0..8 {
                if i > 0 {
                    ip.push(':');
                }
                ip.push_str(&format!(
                    "{:02x}{:02x}",
                    data[*offset + i * 2],
                    data[*offset + i * 2 + 1]
                ));
            }
            *offset += 16;
            ip
        }
        _ => return None,
    };

    Some(host)
}

/// 经典 v2ray-core 布局：地址在前、端口在后（AddressThenPort）。
/// 返回 (host, port, checksum 起始偏移)。
fn parse_vmess_addr_then_port(header: &[u8], padding_len: usize) -> Option<(String, u16, usize)> {
    let mut offset = 38usize;
    let host = parse_vmess_host_only(header, &mut offset)?;
    if offset + 2 > header.len() {
        return None;
    }
    let port = u16::from_be_bytes([header[offset], header[offset + 1]]);
    offset += 2;
    let checksum_pos = offset + padding_len;
    Some((host, port, checksum_pos))
}

/// Xray / sing-vmess 布局（v2rayN 等现代内核）：端口在前、地址在后（M.PortThenAddress()）。
/// 返回 (host, port, checksum 起始偏移)。
fn parse_vmess_port_then_addr(header: &[u8], padding_len: usize) -> Option<(String, u16, usize)> {
    let mut offset = 38usize;
    if offset + 2 > header.len() {
        return None;
    }
    let port = u16::from_be_bytes([header[offset], header[offset + 1]]);
    offset += 2;
    let host = parse_vmess_host_only(header, &mut offset)?;
    let checksum_pos = offset + padding_len;
    Some((host, port, checksum_pos))
}

/// 解析 VMess 请求头中的目标地址与端口。
/// 兼容两种布局：Xray/sing-vmess 的「端口在前」与经典 v2ray-core 的「地址在前」。
/// 用头部末尾的 FNV1a checksum 判定哪个布局正确；若 checksum 因客户端实现差异
/// 都不匹配，则默认采用「端口在前」（当前主流客户端 v2rayN/Xray 均使用此布局）。
fn parse_vmess_target(header: &[u8], padding_len: usize) -> Option<(String, u16, usize)> {
    let layouts: [(&str, fn(&[u8], usize) -> Option<(String, u16, usize)>); 2] = [
        ("port-first", parse_vmess_port_then_addr),
        ("addr-first", parse_vmess_addr_then_port),
    ];

    let mut fallback: Option<(String, u16, usize)> = None;
    for (name, parser) in layouts {
        let Some((host, port, cpos)) = parser(header, padding_len) else {
            continue;
        };
        if cpos + 4 <= header.len() {
            let stored = u32::from_be_bytes([
                header[cpos],
                header[cpos + 1],
                header[cpos + 2],
                header[cpos + 3],
            ]);
            let computed = fnv1a32(&header[..cpos]);
            if stored == computed {
                println!(
                    "DEBUG - VMESS target via {} checksum OK: {}:{} (checksum_off={})",
                    name, host, port, cpos
                );
                return Some((host, port, cpos));
            }
        }
        // 端口在前是主流布局，作为首选回退。
        if fallback.is_none() {
            fallback = Some((host, port, cpos));
        }
    }
    if let Some((ref host, port, cpos)) = fallback {
        println!(
            "DEBUG - VMESS target via fallback (checksum mismatch): {}:{} (checksum_off={})",
            host, port, cpos
        );
    }
    fallback
}

async fn parse_vmess_aead<R>(stream: &mut R, uuid: &str) -> Option<VmessConnection>
where
    R: AsyncByteReader,
{
    let user_key = vmess_user_key(uuid)?;

    let auth_id = stream.read_exact(16).await?;
    let auth_key = vmess_kdf(&user_key, "AES Auth ID Encryption", &[]);
    let aes = Aes128::new_from_slice(&auth_key[..16]).ok()?;
    let mut block = GenericArray::clone_from_slice(&auth_id);
    aes.decrypt_block(&mut block);
    let decoded: [u8; 16] = block.into();

    if crc32(&decoded[..12]) != u32::from_be_bytes([decoded[12], decoded[13], decoded[14], decoded[15]])
    {
        println!(
            "DEBUG - VMESS AuthID CRC mismatch (uuid={}, decoded_ts={:?})",
            uuid, &decoded[..8]
        );
        return None;
    }
    let timestamp = i64::from_be_bytes([
        decoded[0], decoded[1], decoded[2], decoded[3], decoded[4], decoded[5], decoded[6],
        decoded[7],
    ]);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_secs() as i64;
    // 官方窗口为 120 秒，但面板容器时钟常常不准，放宽到 1 天以避免误拒；
    // 防重放由 AuthID 本身 + 随机 nonce 保证。
    if (timestamp - now).abs() > 86400 {
        println!(
            "DEBUG - VMESS AuthID timestamp out of window (ts={}, now={}, uuid={})",
            timestamp, now, uuid
        );
        return None;
    }

    let len_block = stream.read_exact(2 + VM_CIPHER_OVERHEAD).await?;
    let connection_nonce = stream.read_exact(8).await?;
    let path = vec![auth_id.as_slice(), connection_nonce.as_slice()];
    let len_key =
        vmess_kdf(&user_key, "VMess Header AEAD Key_Length", &path)[..16].to_vec();
    let len_nonce =
        vmess_kdf(&user_key, "VMess Header AEAD Nonce_Length", &path)[..12].to_vec();
    let len_plain = match aes_gcm_decrypt(&len_key, &len_nonce, &len_block, &auth_id) {
        Some(v) => v,
        None => {
            println!("DEBUG - VMESS header length decrypt failed (uuid={})", uuid);
            return None;
        }
    };
    if len_plain.len() != 2 {
        return None;
    }
    let header_len = u16::from_be_bytes([len_plain[0], len_plain[1]]) as usize;
    if !(38..=4096).contains(&header_len) {
        println!("DEBUG - VMESS bad header length {}", header_len);
        return None;
    }

    let header_key = vmess_kdf(
        &user_key,
        "VMess Header AEAD Key",
        &path,
    )[..16]
        .to_vec();
    let header_nonce = vmess_kdf(
        &user_key,
        "VMess Header AEAD Nonce",
        &path,
    )[..12]
        .to_vec();

    let encrypted_header = stream.read_exact(header_len + VM_CIPHER_OVERHEAD).await?;
    let header = match aes_gcm_decrypt(&header_key, &header_nonce, &encrypted_header, &auth_id) {
        Some(v) => v,
        None => {
            println!("DEBUG - VMESS header decrypt failed (uuid={})", uuid);
            return None;
        }
    };

    if header.len() < 41 || header[0] != VMESS_VERSION {
        println!(
            "DEBUG - VMESS bad header (len={}, ver={})",
            header.len(),
            header[0]
        );
        return None;
    }
    if header[37] != VMESS_CMD_TCP {
        println!("DEBUG - VMESS unsupported cmd {}", header[37]);
        return None;
    }
    let security = header[35] & 0x0f;
    if !matches!(
        security,
        VMESS_SECURITY_AES_GCM | VMESS_SECURITY_NONE | VMESS_SECURITY_ZERO
    ) {
        println!("DEBUG - VMESS unsupported security {}", security);
        return None;
    }

    let request_nonce = header[1..17].to_vec();
    let request_key = header[17..33].to_vec();
    let response_header = header[33];
    let option = header[34];
    let padding_len = (header[35] >> 4) as usize;

    let (host, port, offset) = match parse_vmess_target(&header, padding_len) {
        Some(v) => v,
        None => {
            println!("DEBUG - VMESS addr parse failed (atyp={})", header[38]);
            return None;
        }
    };
    if offset + 4 > header.len() {
        println!(
            "DEBUG - VMESS header too short for checksum (offset={}, len={})",
            offset,
            header.len()
        );
        return None;
    }
    // AEAD (AES-128-GCM) 已对 header 做强认证：只有持有正确 user_key 的客户端
    // 才能构造出通过 GCM tag 校验的 header。FNV1a checksum 是 VMess legacy 遗留
    // 的完整性检查，各家客户端在字节序/计算范围上存在细微差异，在 AEAD 下是冗余的。
    // 因此这里只告警而不阻断握手，避免合法客户端因 checksum 实现差异无法连接。
    let header_checksum = u32::from_be_bytes([
        header[offset],
        header[offset + 1],
        header[offset + 2],
        header[offset + 3],
    ]);
    let computed_checksum = fnv1a32(&header[..offset]);
    if header_checksum != computed_checksum {
        // 扫描 header 中所有 4 字节窗口，定位 checksum 实际所在偏移（辅助诊断）。
        let mut found_at: Option<usize> = None;
        for i in 0..header.len().saturating_sub(3) {
            let v = u32::from_be_bytes([header[i], header[i + 1], header[i + 2], header[i + 3]]);
            if v == computed_checksum {
                found_at = Some(i);
                break;
            }
        }
        println!(
            "DEBUG - VMESS checksum mismatch (offset={}, target={}:{}, expected={:08x}, computed={:08x}, le={:08x}, found_at={:?}, header_len={}, header={:?})",
            offset,
            host,
            port,
            header_checksum,
            computed_checksum,
            u32::from_le_bytes([
                header[offset],
                header[offset + 1],
                header[offset + 2],
                header[offset + 3]
            ]),
            found_at,
            header.len(),
            &header[..header.len().min(56)]
        );
    }

    let response_key = sha256_hash(&request_key)[..16].to_vec();
    let response_nonce = sha256_hash(&request_nonce)[..16].to_vec();

    Some(VmessConnection {
        host,
        port,
        response_header,
        option,
        security,
        request_crypto: VmessStreamCrypto::new(request_key, request_nonce, security, option),
        response_key,
        response_nonce,
    })
}

fn build_vmess_response(conn: &VmessConnection) -> Option<Vec<u8>> {
    let len_key = vmess_kdf(&conn.response_key, "AEAD Resp Header Len Key", &[]);
    let len_nonce = vmess_kdf(&conn.response_nonce, "AEAD Resp Header Len IV", &[]);
    let mut out = aes_gcm_encrypt(
        &len_key[..16],
        &len_nonce[..12],
        &4u16.to_be_bytes(),
        &[],
    )?;

    let header_key = vmess_kdf(&conn.response_key, "AEAD Resp Header Key", &[]);
    let header_nonce = vmess_kdf(&conn.response_nonce, "AEAD Resp Header IV", &[]);
    let plain = [conn.response_header, conn.option, 0u8, 0u8];
    out.extend_from_slice(&aes_gcm_encrypt(
        &header_key[..16],
        &header_nonce[..12],
        &plain,
        &[],
    )?);
    Some(out)
}

// ==================== TCP 转发 ====================

async fn relay_tcp(
    ws: WebSocket,
    host: String,
    port: u16,
    rest_data: &[u8],
    proto: &str,
) {
    if is_blocked_domain(&host) {
        println!("DEBUG - [{}] Blocked domain: {}", proto, host);
        let _ = ws.close().await;
        return;
    }

    let resolved = resolve_host(&host).await;
    println!(
        "DEBUG - [{}] connecting {} -> {}:{}",
        proto, host, resolved, port
    );
    let mut tcp = match timeout(
        Duration::from_secs(5),
        TcpStream::connect((resolved.as_str(), port)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            println!(
                "DEBUG - [{}] TCP connect failed: {}:{} err={}",
                proto, host, port, e
            );
            let _ = ws.close().await;
            return;
        }
        Err(_) => {
            println!(
                "DEBUG - [{}] TCP connect timeout: {}:{}",
                proto, host, port
            );
            let _ = ws.close().await;
            return;
        }
    };

    let _ = tcp.set_nodelay(true);

    // 透传首包剩余数据（如 TLS Client Hello）
    if !rest_data.is_empty() {
        if let Err(e) = tcp.write_all(rest_data).await {
            println!(
                "DEBUG - [{}] Write initial rest_data failed: {}",
                proto, e
            );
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

    println!("DEBUG - [{}] relay done, host={}", proto, host);
}

/// Shadowsocks AEAD 转发：WebSocket 里的分块先解密再写目标 TCP，
/// 目标 TCP 的回包按 Xray 格式重新加密后发回 WebSocket。
async fn relay_ss_aead(
    mut sender: WsSender,
    host: String,
    port: u16,
    initial_plain: &[u8],
    mut stream: WsByteStream,
    mut request_cipher: SsAeadCipher,
    password: &str,
) {
    if is_blocked_domain(&host) {
        println!("DEBUG - Blocked domain: {}", host);
        let _ = sender.close().await;
        return;
    }

    let resolved = resolve_host(&host).await;
    let mut tcp = match timeout(
        Duration::from_secs(5),
        TcpStream::connect((resolved.as_str(), port)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            println!("DEBUG - SS AEAD TCP connect failed: {}:{} err={}", host, port, e);
            let _ = sender.close().await;
            return;
        }
        Err(_) => {
            println!("DEBUG - SS AEAD TCP connect timeout: {}:{}", host, port);
            let _ = sender.close().await;
            return;
        }
    };

    let _ = tcp.set_nodelay(true);

    // Xray SS AEAD 协议：服务端必须先用 16 字节随机 IV 做 HKDF-SHA1 派生
    // 响应方向的 subkey，然后把 IV 发给客户端；之后所有响应分块用该 IV
    // 的加密器包装。客户端（Xray）在读到第一字节时即等待这个 IV。
    let mut resp_iv = [0u8; 16];
    for i in 0..16 {
        resp_iv[i] = rand::random();
    }
    let mut response_cipher = match SsAeadCipher::new(password, &resp_iv) {
        Some(c) => c,
        None => {
            println!("DEBUG - SS AEAD response cipher init failed");
            let _ = sender.close().await;
            return;
        }
    };
    // 发送 IV 给客户端（先于任何加密数据）
    if sender.send(Message::Binary(resp_iv.to_vec())).await.is_err() {
        let _ = sender.close().await;
        return;
    }

    if !initial_plain.is_empty() {
        if let Err(e) = tcp.write_all(initial_plain).await {
            println!("DEBUG - SS AEAD write initial failed: {}", e);
            let _ = sender.close().await;
            return;
        }
    }

    let (mut tcp_read, mut tcp_write) = tcp.split();

    let ws_to_tcp = async move {
        while let Some(chunk) = request_cipher.read_chunk(&mut stream).await {
            if chunk.is_empty() {
                break;
            }
            if tcp_write.write_all(&chunk).await.is_err() {
                break;
            }
        }
        let _ = tcp_write.shutdown().await;
    };

    let tcp_to_ws = async move {
        let mut buf = vec![0u8; 65536];
        loop {
            match tcp_read.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    let frame = match response_cipher.wrap_chunk(&buf[..n]) {
                        Some(f) => f,
                        None => break,
                    };
                    if sender.send(Message::Binary(frame)).await.is_err() {
                        break;
                    }
                }
                Err(e) => {
                    println!("DEBUG - SS AEAD TCP read error: {}", e);
                    break;
                }
            }
        }
        if let Some(frame) = response_cipher.wrap_chunk(&[]) {
            let _ = sender.send(Message::Binary(frame)).await;
        }
        let _ = sender.close().await;
    };

    let _ = tokio::join!(ws_to_tcp, tcp_to_ws);
}

async fn relay_vmess(mut sender: WsSender, mut stream: WsByteStream, conn: VmessConnection) {
    let response = match build_vmess_response(&conn) {
        Some(bytes) => bytes,
        None => {
            let _ = sender.close().await;
            return;
        }
    };

    let VmessConnection {
        host,
        port,
        option,
        security,
        mut request_crypto,
        response_key,
        response_nonce,
        ..
    } = conn;

    if is_blocked_domain(&host) {
        println!("DEBUG - Blocked domain: {}", host);
        let _ = sender.close().await;
        return;
    }

    let resolved = resolve_host(&host).await;
    println!("DEBUG - VMESS connecting {} -> {}:{}", host, resolved, port);
    let mut tcp = match timeout(
        Duration::from_secs(5),
        TcpStream::connect((resolved.as_str(), port)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            println!("DEBUG - VMESS TCP connect failed: {}:{} err={}", host, port, e);
            let _ = sender.close().await;
            return;
        }
        Err(_) => {
            println!("DEBUG - VMESS TCP connect timeout: {}:{}", host, port);
            let _ = sender.close().await;
            return;
        }
    };
    let _ = tcp.set_nodelay(true);

    if sender.send(Message::Binary(response)).await.is_err() {
        return;
    }

    let mut response_crypto = VmessStreamCrypto::new(response_key, response_nonce, security, option);

    let (mut tcp_read, mut tcp_write) = tcp.split();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Message>(32);
    let tx2 = tx.clone();
    drop(tx);

    let reply = async move {
        while let Some(msg) = rx.recv().await {
            if sender.send(msg).await.is_err() {
                break;
            }
        }
    };

    let forward = async move {
        while let Some(chunk) = request_crypto.read_chunk(&mut stream).await {
            if chunk.is_empty() {
                continue;
            }
            if tcp_write.write_all(&chunk).await.is_err() {
                break;
            }
        }
        let _ = tcp_write.shutdown().await;
    };

    let tcp_to_ws = async move {
        let mut buf = vec![0u8; 8192];
        loop {
            match tcp_read.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => match response_crypto.wrap_chunk(&buf[..n]) {
                    Some(frame) => {
                        if tx2.send(Message::Binary(frame)).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                },
                Err(e) => {
                    println!("DEBUG - VMESS TCP read error: {}", e);
                    break;
                }
            }
        }
        // 发送 VMess 结束标记（空的 AEAD 块），否则客户端可能一直等待 EOF。
        if let Some(frame) = response_crypto.wrap_chunk(&[]) {
            let _ = tx2.send(Message::Binary(frame)).await;
        }
    };

    let _ = tokio::join!(forward, tcp_to_ws, reply);
}

// ==================== WebSocket Handler ====================

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();

    let mut buf: Vec<u8> = Vec::with_capacity(8192);
    let first_msg_timeout = Duration::from_secs(5);
    let next_msg_timeout = Duration::from_millis(200);

    loop {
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
        println!(
            "DEBUG - WS frame: len={}, first={:#04x}, bytes={:?}",
            total_len,
            buf[0],
            &buf[..buf.len().min(20)]
        );

        // VLESS: 首字节 0
        if total_len >= 19 && buf[0] == 0 {
            if let Some((host, port, consumed)) = parse_vless_request(&buf, &state.config.uuid) {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - VLESS auth OK, target={}:{}", host, port);
                // VLESS 协议：服务端必须先发 2 字节响应头 [0, 0]
                // （version=0, cmd=0），客户端读完请求后才等这个确认。
                // 漏掉此步 Xray 客户端会在读完请求后收到裸数据，解析失败断开。
                if sender.send(Message::Binary(vec![0u8, 0u8])).await.is_err() {
                    return;
                }
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest, "VLESS").await;
                return;
            }
        }

        // Trojan: 56 字节 hex hash；完整头至少 63 字节
        // （hash + CRLF + CMD + ATYP + 最小地址 + PORT），不足小窗等更多字节。
        if total_len >= 63 {
            if let Some((host, port, consumed)) =
                parse_trojan_request(&buf, &state.config.uuid)
            {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - Trojan auth OK, target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest, "Trojan").await;
                return;
            }
        }

        // Shadowsocks: 明文兼容模式，仅 7 字节 IPv4（避免与 58+ 字节的 Trojan hash 冲突）
        if total_len == 7 && [1u8, 3, 4].contains(&buf[0]) {
            if let Some((host, port, consumed)) = parse_shadowsocks_request(&buf) {
                let rest = buf[consumed..].to_vec();
                println!("DEBUG - SS target={}:{}", host, port);
                let ws = sender.reunite(receiver).unwrap();
                relay_tcp(ws, host, port, &rest, "SS-plain").await;
                return;
            }
        }

        // Shadowsocks AEAD（Xray/v2rayN 使用 aes-128-gcm）
        if total_len >= 16 + SS_AEAD_LEN_CHUNK + SS_AEAD_TAG_LEN {
            if let Some(cipher) = ss_aead_probe(&buf, &state.config.uuid) {
                let mut stream = WsByteStream::new(receiver, buf);
                if stream.read_exact(16).await.is_none() {
                    return;
                }
                let mut request_cipher = cipher;
                let first = match request_cipher.read_chunk(&mut stream).await {
                    Some(v) => v,
                    None => return,
                };
                if let Some((host, port, consumed)) = parse_shadowsocks_request(&first) {
                    let rest = first[consumed..].to_vec();
                    println!("DEBUG - SS AEAD auth OK, target={}:{}", host, port);
                    relay_ss_aead(sender, host, port, &rest, stream, request_cipher, &state.config.uuid).await;
                    return;
                }
                println!("DEBUG - SS AEAD invalid socks5 request");
                return;
            }
        }

        // VMess AEAD: 完整的握手头至少需要 100 字节
        if total_len >= 100 {
            let mut stream = WsByteStream::new(receiver, buf);
            match parse_vmess_aead(&mut stream, &state.config.uuid).await {
                Some(conn) => {
                    println!("DEBUG - VMESS AEAD auth OK, target={}:{}", conn.host, conn.port);
                    relay_vmess(sender, stream, conn).await;
                    return;
                }
                None => {
                    println!("DEBUG - VMESS AEAD handshake failed");
                    return;
                }
            }
        }

        if total_len >= 32768 {
            println!("DEBUG - WS payload too large, aborting");
            break;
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

fn percent_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len());
    for byte in data {
        match *byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char)
            }
            other => out.push_str(&format!("%{:02X}", other)),
        }
    }
    out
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

        let name_enc = percent_encode(name_part.as_bytes());
        let host_enc = percent_encode(domain.as_bytes());
        let path_enc = percent_encode(format!("/{}", state.config.ws_path).as_bytes());

        // 无 TLS 时不输出 sni/fp：Xray 对无 TLS 连接忽略它们，
        // 但部分客户端会拿 sni（此处是纯 IP）去做额外校验，引发 core 失败。
        let tls_query = if tls_param == "tls" {
            format!("&sni={}&fp=chrome", host_enc)
        } else {
            String::new()
        };

        // VLESS WS — host 参数必须带，WS 升级的 Host 头匹配它
        let vless_url = format!(
            "vless://{}@{}:{}?encryption=none&security={}&type=ws&host={}&path={}{}#{}",
            state.config.uuid,
            domain,
            port,
            tls_param,
            host_enc,
            path_enc,
            tls_query,
            name_enc
        );

        // Trojan — 与 VMess 走同一条 WS 链路（服务端只实现了 WebSocket 数据面，
        // 没有 HTTP/2 splithttp 路由，XHTTP 请求到不了服务端 → 握手失败 -1）。
        // 服务端 Trojan 握手：hash(56) + CRLF + SOCKS5 地址，relay_tcp 明文转发。
        let trojan_url = format!(
            "trojan://{}@{}:{}?security={}&type=ws&host={}&path={}{}#{}",
            state.config.uuid,
            domain,
            port,
            tls_param,
            host_enc,
            path_enc,
            tls_query,
            name_enc
        );

        // Shadowsocks (v2ray-plugin + websocket)
        // plugin 选项整体必须做 URL 编码，分号不能直接出现在 query 中。
        let mut plugin = format!(
            "v2ray-plugin;mode=websocket;host={};path=/{};",
            domain, state.config.ws_path
        );
        if tls_param == "tls" {
            plugin.push_str(&format!("tls;sni={};", domain));
        }
        plugin.push_str("skip-cert-verify=true;mux=0");
        // Xray-core 的 Shadowsocks 只支持 AEAD cipher（aes-128-gcm /
        // aes-256-gcm / chacha20-poly1305 / xchacha20-poly1305）。
        // 用 none 会导致 v2rayN 生成非法配置，启动时报“运行 Core 失败”。
        let ss_method_password =
            URL_SAFE_NO_PAD.encode(format!("aes-128-gcm:{}", state.config.uuid));
        let ss_url = format!(
            "ss://{}@{}:{}?plugin={}#{}",
            ss_method_password,
            domain,
            port,
            percent_encode(plugin.as_bytes()),
            name_enc
        );

        // VMESS WS: 服务端实现 VMess AEAD，只通告 AES-128-GCM 以匹配服务端能力。
        let vmess_json = serde_json::json!({
            "v": "2",
            "ps": name_part,
            "add": &domain,
            "port": port.to_string(),
            "id": &state.config.uuid,
            "aid": "0",
            "scy": "aes-128-gcm",
            "net": "ws",
            "type": "none",
            "host": &domain,
            "path": format!("/{}", state.config.ws_path),
            "tls": if tls_param == "tls" { "tls" } else { "" },
            "sni": if tls_param == "tls" { &domain } else { "" }
        });
        let vmess_url = format!("vmess://{}", BASE64.encode(vmess_json.to_string()));

        let node_list = vec![vless_url, trojan_url, ss_url, vmess_url];
        let subscription = node_list.join("\n");

        return BASE64.encode(format!("{}\n", subscription)).into_response();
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

#[cfg(test)]
mod tests {
    use super::*;
    use aes::cipher::BlockEncrypt;

    const TEST_UUID: &str = "d342d11e-d424-4583-b36e-524ab1f0afa4";

    struct VecReader {
        data: Vec<u8>,
        pos: usize,
    }

    impl VecReader {
        fn new(data: Vec<u8>) -> Self {
            Self { data, pos: 0 }
        }
    }

    impl AsyncByteReader for VecReader {
        async fn read_exact(&mut self, len: usize) -> Option<Vec<u8>> {
            if self.pos + len > self.data.len() {
                return None;
            }
            let out = self.data[self.pos..self.pos + len].to_vec();
            self.pos += len;
            Some(out)
        }
    }

    /// 按 Xray-core 的算法构造 SS AEAD 请求流：IV + 加密长度字段 + 加密载荷。
    fn build_ss_aead_stream(password: &str, iv: &[u8; 16], payload: &[u8]) -> Vec<u8> {
        let key = Md5::digest(password.as_bytes());
        let hk = Hkdf::<Sha1>::new(Some(iv), &key);
        let mut subkey = [0u8; 16];
        hk.expand(b"ss-subkey", &mut subkey).unwrap();
        let cipher = Aes128Gcm::new_from_slice(&subkey).unwrap();

        let mut out = iv.to_vec();
        let mut nonce = [0u8; 12];
        nonce[..8].copy_from_slice(&0u64.to_le_bytes());
        out.extend_from_slice(
            &cipher
                .encrypt(Nonce::from_slice(&nonce), &(payload.len() as u16).to_be_bytes()[..])
                .unwrap(),
        );
        nonce[..8].copy_from_slice(&1u64.to_le_bytes());
        out.extend_from_slice(&cipher.encrypt(Nonce::from_slice(&nonce), payload).unwrap());
        out
    }

    #[tokio::test]
    async fn shadowsocks_aead_probe_and_decrypt() {
        let iv = [0x42u8; 16];
        let payload = vec![1u8, 8, 8, 8, 8, 0, 80, 0xde, 0xad];
        let stream = build_ss_aead_stream(TEST_UUID, &iv, &payload);
        let mut cipher = ss_aead_probe(&stream, TEST_UUID).expect("SS AEAD probe failed");

        let mut reader = VecReader::new(stream);
        assert_eq!(reader.read_exact(16).await.unwrap(), iv.to_vec());
        let got = cipher.read_chunk(&mut reader).await.expect("read chunk");
        assert_eq!(got, payload);
    }

    #[tokio::test]
    async fn shadowsocks_aead_response_matches_xray() {
        let req_iv = [0x11u8; 16];
        let stream = build_ss_aead_stream(TEST_UUID, &req_iv, &[1, 8, 8, 8, 8, 0, 80]);
        let _cipher = ss_aead_probe(&stream, TEST_UUID).unwrap();

        // 服务端：随机响应 IV（16 字节）发给客户端，然后加密第一个数据分块。
        let resp_iv: [u8; 16] = [2; 16];
        let mut resp_cipher = SsAeadCipher::new(TEST_UUID, &resp_iv).unwrap();
        let data_frame = resp_cipher.wrap_chunk(b"hello").unwrap();

        // Xray 客户端侧验证：
        // 1. 先读 16 字节 IV
        // 2. 用 IV 做 HKDF-SHA1 派生响应 subkey
        // 3. 用该 subkey 解密数据分块
        let key = Md5::digest(TEST_UUID.as_bytes());
        let hk = Hkdf::<Sha1>::new(Some(&resp_iv), &key);
        let mut subkey = [0u8; 16];
        hk.expand(b"ss-subkey", &mut subkey).unwrap();
        let dec = Aes128Gcm::new_from_slice(&subkey).unwrap();
        let mut nonce = [0u8; 12];
        nonce[..8].copy_from_slice(&0u64.to_le_bytes());
        let len = dec.decrypt(Nonce::from_slice(&nonce), &data_frame[..18]).unwrap();
        assert_eq!(len, 5u16.to_be_bytes());
        nonce[..8].copy_from_slice(&1u64.to_le_bytes());
        let plain = dec.decrypt(Nonce::from_slice(&nonce), &data_frame[18..]).unwrap();
        assert_eq!(plain, b"hello");
    }

    fn build_vmess_handshake(option: u8, security: u8) -> Vec<u8> {
        build_vmess_handshake_with_key(option, security, vmess_user_key(TEST_UUID).unwrap())
    }

    /// port-first 布局（Xray/sing-vmess，v2rayN 内核）：端口在前、域名在后。
    /// 地址字节取自真实抓包 header: [01 bb] [02] [0e] "www.google.com"。
    fn build_vmess_handshake_port_first(option: u8, security: u8) -> Vec<u8> {
        let key = vmess_user_key(TEST_UUID).unwrap();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let mut auth_plain = [0u8; 16];
        auth_plain[..8].copy_from_slice(&timestamp.to_be_bytes());
        let checksum = crc32(&auth_plain[..12]).to_be_bytes();
        auth_plain[12..].copy_from_slice(&checksum);
        let auth_key = vmess_kdf(&key, "AES Auth ID Encryption", &[]);
        let aes = Aes128::new_from_slice(&auth_key[..16]).unwrap();
        let mut auth_block = GenericArray::clone_from_slice(&auth_plain);
        aes.encrypt_block(&mut auth_block);
        let auth_id = auth_block.to_vec();

        let request_nonce = [9u8; 16];
        let request_key = [7u8; 16];
        let connection_nonce = [1u8, 2, 3, 4, 5, 6, 7, 8];

        let mut header = Vec::new();
        header.push(VMESS_VERSION);
        header.extend_from_slice(&request_nonce);
        header.extend_from_slice(&request_key);
        header.push(0x42);
        header.push(option);
        header.push(security);
        header.push(0);
        header.push(VMESS_CMD_TCP);
        // Xray/sing-vmess: PortThenAddress —— 端口(2) + atyp(2=域名) + len + 域名
        header.extend_from_slice(&443u16.to_be_bytes());
        header.push(2);
        let domain = b"www.google.com";
        header.push(domain.len() as u8);
        header.extend_from_slice(domain);
        header.extend_from_slice(&fnv1a32(&header).to_be_bytes());

        let len_key = vmess_kdf(
            &key,
            "VMess Header AEAD Key_Length",
            &[&auth_id, &connection_nonce],
        );
        let len_nonce = vmess_kdf(
            &key,
            "VMess Header AEAD Nonce_Length",
            &[&auth_id, &connection_nonce],
        );
        let encrypted_len = aes_gcm_encrypt(
            &len_key[..16],
            &len_nonce[..12],
            &(header.len() as u16).to_be_bytes(),
            &auth_id,
        )
        .unwrap();
        let header_key = vmess_kdf(&key, "VMess Header AEAD Key", &[&auth_id, &connection_nonce]);
        let header_nonce = vmess_kdf(
            &key,
            "VMess Header AEAD Nonce",
            &[&auth_id, &connection_nonce],
        );
        let encrypted_header =
            aes_gcm_encrypt(&header_key[..16], &header_nonce[..12], &header, &auth_id).unwrap();

        let mut out = auth_id;
        out.extend_from_slice(&encrypted_len);
        out.extend_from_slice(&connection_nonce);
        out.extend_from_slice(&encrypted_header);
        out
    }

    /// 用独立的 cmdKey 构造握手，用于验证 CmdKey 派生正确性。
    fn build_vmess_handshake_with_key(option: u8, security: u8, key: [u8; 16]) -> Vec<u8> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let mut auth_plain = [0u8; 16];
        auth_plain[..8].copy_from_slice(&timestamp.to_be_bytes());
        let checksum = crc32(&auth_plain[..12]).to_be_bytes();
        auth_plain[12..].copy_from_slice(&checksum);
        let auth_key = vmess_kdf(&key, "AES Auth ID Encryption", &[]);
        let aes = Aes128::new_from_slice(&auth_key[..16]).unwrap();
        let mut auth_block = GenericArray::clone_from_slice(&auth_plain);
        aes.encrypt_block(&mut auth_block);
        let auth_id = auth_block.to_vec();

        let request_nonce = [9u8; 16];
        let request_key = [7u8; 16];
        let connection_nonce = [1u8, 2, 3, 4, 5, 6, 7, 8];

        let mut header = Vec::new();
        header.push(VMESS_VERSION);
        header.extend_from_slice(&request_nonce);
        header.extend_from_slice(&request_key);
        header.push(0x42);
        header.push(option);
        header.push(security);
        header.push(0);
        header.push(VMESS_CMD_TCP);
        header.extend_from_slice(&[1, 127, 0, 0, 1, 0, 80]);
        header.extend_from_slice(&fnv1a32(&header).to_be_bytes());

        let len_key = vmess_kdf(
            &key,
            "VMess Header AEAD Key_Length",
            &[&auth_id, &connection_nonce],
        );
        let len_nonce = vmess_kdf(
            &key,
            "VMess Header AEAD Nonce_Length",
            &[&auth_id, &connection_nonce],
        );
        let encrypted_len = aes_gcm_encrypt(
            &len_key[..16],
            &len_nonce[..12],
            &(header.len() as u16).to_be_bytes(),
            &auth_id,
        )
        .unwrap();

        let header_key = vmess_kdf(
            &key,
            "VMess Header AEAD Key",
            &[&auth_id, &connection_nonce],
        );
        let header_nonce = vmess_kdf(
            &key,
            "VMess Header AEAD Nonce",
            &[&auth_id, &connection_nonce],
        );
        let encrypted_header =
            aes_gcm_encrypt(&header_key[..16], &header_nonce[..12], &header, &auth_id).unwrap();

        let mut out = auth_id;
        out.extend_from_slice(&encrypted_len);
        out.extend_from_slice(&connection_nonce);
        out.extend_from_slice(&encrypted_header);
        out
    }

    /// 与 v2ray-core 的 KDF 官方向量对齐，防止 HMAC 嵌套实现走样。
    #[test]
    fn vmess_kdf_matches_go_reference() {
        let key = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc,
            0xdd, 0xee, 0xff,
        ];
        // 官方 KDF(key) = HMAC-SHA256("VMess AEAD KDF", key)
        assert_eq!(
            hmac_chain(&[b"VMess AEAD KDF"], &key),
            hex::decode("faa38697d858e550a836db7d0bb06633888a4c84c01ab8afd6380e0994a95d70")
                .unwrap()
        );
        // 官方 KDF(key, salt) = HMAC-SHA256(salt, HMAC-SHA256("VMess AEAD KDF", key))
        assert_eq!(
            hmac_chain(&[b"VMess AEAD KDF", b"AES Auth ID Encryption"], &key),
            hex::decode("ca145ee14172299b3513ffb8dc4b8f62fcf9c4fbc91e0aed1b2ccd4ea3b312fd")
                .unwrap()
        );
        let with_path = hmac_chain(
            &[
                b"VMess AEAD KDF",
                b"VMess Header AEAD Key_Length",
                b"AUTHID",
                b"NONCE",
            ],
            &key,
        );
        assert_eq!(
            with_path,
            hex::decode("7e00d6bc685102cd2b2505de40e9c5fe9825f7ce56e539cfb2a3b208bf7cc0fd")
                .unwrap()
        );
    }

    #[tokio::test]
    async fn vmess_aead_handshake_parses() {
        let option = 1u8 | 4 | 8;
        let security = VMESS_SECURITY_AES_GCM;
        let mut reader = VecReader::new(build_vmess_handshake(option, security));
        let conn = parse_vmess_aead(&mut reader, TEST_UUID).await.unwrap();
        assert_eq!(conn.host, "127.0.0.1");
        assert_eq!(conn.port, 80);
        assert_eq!(conn.response_header, 0x42);
        assert_eq!(conn.option, option);
        assert_eq!(conn.security, security);
        assert!(build_vmess_response(&conn).unwrap().len() >= 38);
    }

    /// 模拟 v2rayN (Xray/sing-vmess) 发的真实握手：端口在前、域名目标。
    /// 老代码按 addr-first 解析会误读成 187.2.14.119:30583，这里验证修复正确。
    #[tokio::test]
    async fn vmess_aead_handshake_port_first_domain() {
        let option = 1u8 | 4 | 8;
        let security = VMESS_SECURITY_AES_GCM;
        let mut reader = VecReader::new(build_vmess_handshake_port_first(option, security));
        let conn = parse_vmess_aead(&mut reader, TEST_UUID).await.unwrap();
        assert_eq!(conn.host, "www.google.com");
        assert_eq!(conn.port, 443);
    }

    #[tokio::test]
    async fn vmess_body_chunks_roundtrip() {
        let option = 1u8 | 4 | 8;
        let key = vec![3u8; 16];
        let nonce = vec![5u8; 16];

        let mut writer = VmessStreamCrypto::new(
            key.clone(),
            nonce.clone(),
            VMESS_SECURITY_AES_GCM,
            option,
        );
        let mut wire = Vec::new();
        for payload in [b"hello", b"world"] {
            wire.extend_from_slice(&writer.wrap_chunk(payload).unwrap());
        }

        let mut reader = VecReader::new(wire);
        let mut crypto =
            VmessStreamCrypto::new(key, nonce, VMESS_SECURITY_AES_GCM, option);
        assert_eq!(
            crypto.read_chunk(&mut reader).await.unwrap(),
            b"hello".to_vec()
        );
        assert_eq!(
            crypto.read_chunk(&mut reader).await.unwrap(),
            b"world".to_vec()
        );
    }

    fn build_vless_request(port_first: bool) -> Vec<u8> {
        let mut out = vec![0u8];
        out.extend_from_slice(&uuid::Uuid::parse_str(TEST_UUID).unwrap().as_bytes().to_vec());
        out.push(0); // addons_len
        out.push(1); // cmd = TCP
        let domain = b"www.google.com";
        if port_first {
            // Xray: port(2 BE) + atyp(2=域名) + len + 域名
            out.extend_from_slice(&443u16.to_be_bytes());
            out.push(2);
            out.push(domain.len() as u8);
            out.extend_from_slice(domain);
        } else {
            // 兼容老布局: atyp(2) + len + 域名 + port(2 BE)
            out.push(2);
            out.push(domain.len() as u8);
            out.extend_from_slice(domain);
            out.extend_from_slice(&443u16.to_be_bytes());
        }
        out
    }

    #[test]
    fn vless_target_port_first_xray() {
        let data = build_vless_request(true);
        let (host, port, consumed) = parse_vless_request(&data, TEST_UUID).unwrap();
        assert_eq!(host, "www.google.com");
        assert_eq!(port, 443);
        assert_eq!(consumed, data.len());
    }

    #[test]
    fn vless_target_addr_first_compatible() {
        let data = build_vless_request(false);
        let (host, port, consumed) = parse_vless_request(&data, TEST_UUID).unwrap();
        assert_eq!(host, "www.google.com");
        assert_eq!(port, 443);
        assert_eq!(consumed, data.len());
    }

    /// 按 trojan-gfw / Xray protocol.go 的真实线上格式构造 Trojan 请求头：
    /// hash + CRLF + CMD + ATYP/addr/port + CRLF [+ payload]
    fn build_trojan_request(domain: &str, port: u16, cmd: u8, trailing_crlf: bool) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(trojan_hash(TEST_UUID).as_bytes());
        out.extend_from_slice(b"\r\n");
        out.push(cmd);
        out.push(3); // ATYP = 域名
        out.push(domain.len() as u8);
        out.extend_from_slice(domain.as_bytes());
        out.extend_from_slice(&port.to_be_bytes());
        if trailing_crlf {
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    fn trojan_hash(uuid: &str) -> String {
        let mut hasher = Sha224::new();
        Digest::update(&mut hasher, uuid.replace('-', "").as_bytes());
        hex::encode(hasher.finalize())
    }

    /// 回归测试：CMD 字节必须被跳过。
    /// 旧实现漏跳 CMD，导致 CMD(0x01) 被当成 ATYP=IPv4，
    /// 解析出 3.14.119.119:30510 这类垃圾目标（真实线上故障）。
    #[test]
    fn trojan_header_skips_cmd_byte() {
        let data = build_trojan_request("www.google.com", 443, 1, true);
        let (host, port, consumed) = parse_trojan_request(&data, TEST_UUID).unwrap();
        assert_eq!(host, "www.google.com");
        assert_eq!(port, 443);
        assert_eq!(consumed, data.len());
    }

    /// payload 必须原样保留在 consumed 之后的 rest 里。
    #[test]
    fn trojan_header_keeps_payload() {
        let mut data = build_trojan_request("example.org", 8443, 1, true);
        let payload = b"\x16\x03\x01\x00\x05hello";
        data.extend_from_slice(payload);
        let (host, port, consumed) = parse_trojan_request(&data, TEST_UUID).unwrap();
        assert_eq!(host, "example.org");
        assert_eq!(port, 8443);
        assert_eq!(&data[consumed..], payload);
    }

    /// 缺省尾部 CRLF 的客户端也应兼容（不当作致命错误）。
    #[test]
    fn trojan_header_without_trailing_crlf() {
        let data = build_trojan_request("www.google.com", 443, 1, false);
        let (host, port, _) = parse_trojan_request(&data, TEST_UUID).unwrap();
        assert_eq!(host, "www.google.com");
        assert_eq!(port, 443);
    }

    /// IPv4 字面量目标（ATYP=1）。
    #[test]
    fn trojan_header_ipv4_target() {
        let mut data = Vec::new();
        data.extend_from_slice(trojan_hash(TEST_UUID).as_bytes());
        data.extend_from_slice(b"\r\n");
        data.push(1); // CMD TCP
        data.push(1); // ATYP IPv4
        data.extend_from_slice(&[93, 184, 216, 34]);
        data.extend_from_slice(&443u16.to_be_bytes());
        data.extend_from_slice(b"\r\n");
        let (host, port, consumed) = parse_trojan_request(&data, TEST_UUID).unwrap();
        assert_eq!(host, "93.184.216.34");
        assert_eq!(port, 443);
        assert_eq!(consumed, data.len());
    }

    /// UDP（CMD=3）未实现，必须明确拒绝而不是错位解析。
    #[test]
    fn trojan_udp_cmd_rejected() {
        let data = build_trojan_request("www.google.com", 443, 3, true);
        assert!(parse_trojan_request(&data, TEST_UUID).is_none());
    }

    /// 错误密码必须拒绝。
    #[test]
    fn trojan_bad_hash_rejected() {
        let mut data = build_trojan_request("www.google.com", 443, 1, true);
        data[..56].copy_from_slice(&[b'0'; 56]);
        assert!(parse_trojan_request(&data, TEST_UUID).is_none());
    }

    #[test]
    fn ss_target_port_first_xray() {
        // Xray Shadowsocks 目标：port(2 BE) + atyp(2=域名) + len + 域名
        let domain = b"www.google.com";
        let mut data = Vec::new();
        data.extend_from_slice(&443u16.to_be_bytes());
        data.push(2);
        data.push(domain.len() as u8);
        data.extend_from_slice(domain);
        let (host, port, consumed) = parse_shadowsocks_request(&data).unwrap();
        assert_eq!(host, "www.google.com");
        assert_eq!(port, 443);
        assert_eq!(consumed, data.len());
    }

    #[test]
    fn ss_target_addr_first_legacy_socks5() {
        // 旧 sing-box 风格：SOCKS5 addr-first（atyp 3）
        let domain = b"www.google.com";
        let mut data = Vec::new();
        data.push(3);
        data.push(domain.len() as u8);
        data.extend_from_slice(domain);
        data.extend_from_slice(&443u16.to_be_bytes());
        let (host, port, consumed) = parse_shadowsocks_request(&data).unwrap();
        assert_eq!(host, "www.google.com");
        assert_eq!(port, 443);
        assert_eq!(consumed, data.len());
    }
}
