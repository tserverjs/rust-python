1: use std::{
2:     env,
3:     net::{IpAddr, TcpListener},
4:     sync::{Arc, OnceLock},
5:     time::Duration,
6: };
7: use axum::{
8:     extract::{ws::Message, ws::WebSocket, State, WebSocketUpgrade},
9:     http::Uri,
10:     response::{Html, IntoResponse, Response},
11:     routing::get,
12:     Router,
13: };
14: use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
15: use futures::{sink::SinkExt, stream::StreamExt};
16: use reqwest;
17: use serde_json::Value;
18: use sha2::{Digest, Sha224};
19: use tokio::{
20:     io::{AsyncReadExt, AsyncWriteExt},
21:     net::TcpStream,
22:     time::timeout,
23: };
24: use tracing::Level;
25: use tracing_subscriber::{FmtSubscriber, filter::LevelFilter};
26: 
27: // ==================== 伪装页面 ====================
28: 
29: const FAKE_HTML: &str = r#"<!DOCTYPE html>
30: <html lang="zh-CN">
31: <head>
32:     <meta charset="UTF-8">
33:     <meta name="viewport" content="width=device-width, initial-scale=1.0">
34:     <title>Alex's Tech Blog - 记录技术与生活</title>
35:     <style>
36:         * { margin: 0; padding: 0; box-sizing: border-box; }
37:         body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; background: #f5f5f5; color: #333; line-height: 1.6; }
38:         header { background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 2rem 0; text-align: center; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
39:         header h1 { font-size: 2rem; margin-bottom: 0.5rem; }
40:         header p { opacity: 0.9; font-size: 1.1rem; }
41:         nav { background: white; box-shadow: 0 2px 5px rgba(0,0,0,0.05); position: sticky; top: 0; z-index: 100; }
42:         nav ul { list-style: none; display: flex; justify-content: center; flex-wrap: wrap; max-width: 800px; margin: 0 auto; }
43:         nav li { margin: 0; }
44:         nav a { display: block; padding: 1rem 1.5rem; text-decoration: none; color: #555; font-weight: 500; transition: color 0.3s; }
45:         nav a:hover { color: #667eea; }
46:         .container { max-width: 800px; margin: 2rem auto; padding: 0 1rem; }
47:         .post { background: white; border-radius: 12px; padding: 2rem; margin-bottom: 2rem; box-shadow: 0 2px 15px rgba(0,0,0,0.05); transition: transform 0.2s; }
48:         .post:hover { transform: translateY(-3px); box-shadow: 0 5px 25px rgba(0,0,0,0.1); }
49:         .post h2 { color: #333; margin-bottom: 0.5rem; font-size: 1.5rem; }
50:         .meta { color: #999; font-size: 0.9rem; margin-bottom: 1rem; }
51:         .post p { color: #555; margin-bottom: 1rem; }
52:         .tag { display: inline-block; background: #f0f0f0; color: #666; padding: 0.2rem 0.8rem; border-radius: 20px; font-size: 0.85rem; margin-right: 0.5rem; }
53:         footer { text-align: center; padding: 2rem; color: #999; font-size: 0.9rem; margin-top: 3rem; border-top: 1px solid #eee; }
54:         @media (max-width: 600px) { header h1 { font-size: 1.5rem; } .post { padding: 1.5rem; } }
55:     </style>
56: </head>
57: <body>
58:     <header>
59:         <h1>Alex's Tech Blog</h1>
60:         <p>分享编程、开源与数码生活</p>
61:     </header>
62:     <nav>
63:         <ul>
64:             <li><a href="/">首页</a></li>
65:             <li><a href="/">文章</a></li>
66:             <li><a href="/">项目</a></li>
67:             <li><a href="/">关于</a></li>
68:         </ul>
69:     </nav>
70:     <div class="container">
71:         <article class="post">
72:             <h2>使用 Python 构建高性能异步服务</h2>
73:             <div class="meta">2026-08-10 · 阅读 2,341 · Python</div>
74:             <p>在现代 Web 开发中，异步编程已经成为提升并发能力的关键技术。本文将深入探讨 asyncio 与 aiohttp 的最佳实践...</p>
75:             <span class="tag">Python</span>
76:             <span class="tag">Async</span>
77:             <span class="tag">Backend</span>
78:         </article>
79:         <article class="post">
80:             <h2>我的 Homelab 搭建日记：从 0 到 All-in-One</h2>
81:             <div class="meta">2026-07-28 · 阅读 4,128 · 数码</div>
82:             <p>最近把家里闲置的 NUC 改造成了 All-in-One 服务器，跑了 Docker、NAS、智能家居中枢...</p>
83:             <span class="tag">Homelab</span>
84:             <span class="tag">Docker</span>
85:             <span class="tag">NAS</span>
86:         </article>
87:         <article class="post">
88:             <h2>Git 工作流进阶：Rebase 还是 Merge？</h2>
89:             <div class="meta">2026-07-15 · 阅读 1,892 · 工具</div>
90:             <p>团队协作中，分支管理策略往往决定了代码历史的整洁程度。今天我们来聊聊什么时候该用 rebase...</p>
91:             <span class="tag">Git</span>
92:             <span class="tag">DevOps</span>
93:         </article>
94:     </div>
95:     <footer>
96:         <p>Alex's Tech Blog · Powered by Rust</p>
97:     </footer>
98: </body>
99: </html>"#;
100: 
101: const BLOCKED_DOMAINS: &[&str] = &[
102:     "speedtest.net", "fast.com", "speedtest.cn", "speed.cloudflare.com", "speedof.me",
103:     "testmy.net", "bandwidth.place", "speed.io", "librespeed.org", "speedcheck.org",
104: ];
105: 
106: /// 全局复用的 HTTP Client，自带连接池
107: fn http_client() -> &'static reqwest::Client {
108:     static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
109:     CLIENT.get_or_init(|| {
110:         reqwest::Client::builder()
111:             .timeout(Duration::from_secs(10))
112:             .pool_idle_timeout(Duration::from_secs(90))
113:             .tcp_keepalive(Duration::from_secs(30))
114:             .build()
115:             .unwrap_or_else(|_| reqwest::Client::new())
116:     })
117: }
118: 
119: // ==================== 配置 ====================
120: 
121: struct Config {
122:     uuid: String,
123:     domain: String,
124:     sub_path: String,
125:     name: String,
126:     ws_path: String,
127:     port: u16,
128:     debug: bool,
129: }
130: 
122: impl Config {
123:     fn from_env() -> Self {
124:         let uuid = env::var("UUID")
125:             .unwrap_or_else(|_> "d342d11e-d424-4583-b36e-524ab1f0afa4".to_string());
126:         let domain = env::var("DOMAIN").unwrap_or_default();
127:         let sub_path = env::var("SUB_PATH").unwrap_or_else(|_> "sub".to_string());
128:         let name = env::var("NAME").unwrap_or_else(|_> "rust-ws".to_string());
129: 
130:         let raw_ws = env::var("WSPATH")
131:             .unwrap_or_else(|_> uuid[..8.min(uuid.len())].to_string());
132:         let ws_path = raw_ws.trim_matches('/').to_string();
133: 
134:         let mut port = 3000u16;
135:         for key in ["SERVER_PORT", "PORT"] {
136:             if let Ok(v) = env::var(key) {
137:                 let v = v.trim();
138:                 if !v.is_empty() && v != "0" {
139:                     if let Ok(p) = v.parse::<u16>() {
140:                         if p > 0 {
141:                             port = p;
142:                             break;
143:                         }
144:                     }
145:                 }
146:             }
147:         }
148:         let debug = env::var("DEBUG").unwrap_or_default().to_lowercase() == "true";
149: 
150:         Self {
151:             uuid,
152:             domain,
153:             sub_path,
154:             name,
155:             ws_path,
156:             port,
157:             debug,
158:         }
159:     }
160: }
161: 
162: struct AppState {
163:     config: Config,
164: }
165: 
166: // ==================== 端口检测 ====================
167: 
168: fn is_port_available(port: u16) -> bool {
169:     TcpListener::bind(("0.0.0.0", port)).is_ok()
170: }
171: 
172: fn find_available_port(start: u16) -> Option<u16> {
173:     for p in start..=65535 {
174:         if is_port_available(p) {
175:             return Some(p);
176:         }
177:     }
178:     None
179: }
180: 
181: // ==================== 域名屏蔽 ====================
182: 
183: fn is_blocked_domain(host: &str) -> bool {
184:     let host_bytes = host.as_bytes();
185:     BLOCKED_DOMAINS.iter().any(|blocked| {
186:         let b = blocked.as_bytes();
187:         if host_bytes.len() == b.len()
188:             && host_bytes
189:                 .iter()
190:                 .zip(b)
191:                 .all(|(h, d)| h.eq_ignore_ascii_case(d))
192:         {
193:             return true;
194:         }
195:         let prefix_len = b.len() + 1;
196:         if host_bytes.len() > prefix_len
197:             && host_bytes[host_bytes.len() - prefix_len] == b'.'
198:             && host_bytes[host_bytes.len() - b.len()..]
199:                 .iter()
200:                 .zip(b)
201:                 .all(|(h, d)| h.eq_ignore_ascii_case(d))
202:         {
199:             return true;
200:         }
201:         false
202:     })
203: }
204: 
205: // ==================== IP / ISP 探测 ====================
206: 
207: async fn resolve_host(host: &str) -> String {
208:     if host.parse::<IpAddr>().is_ok() {
209:         return host.to_string();
210:     }
211:     let client = http_client();
212:     let url = format!("https://dns.google/resolve?name={}&type=A", host);
213:     if let Ok(Ok(resp)) = timeout(Duration::from_secs(5), client.get(&url).send()).await {
214:         if resp.status().is_success() {
215:             if let Ok(json) = resp.json::<Value>().await {
216:                 if let Some(answers) = json.get("Answer").and_then(|a| a.as_array()) {
217:                     for ans in answers {
218:                         if ans.get("type").and_then(|t| t.as_i64()) == Some(1) {
219:                             if let Some(ip) = ans.get("data").and_then(|d| d.as_str()) {
220:                                 return ip.to_string();
221:                             }
222:                         }
223:                     }
224:                 }
225:             }
226:         }
227:     }
228:     host.to_string()
229: }
230: 
231: async fn get_isp() -> String {
232:     let client = http_client();
233:     if let Ok(Ok(resp)) = timeout(
234:         Duration::from_secs(3),
235:         client
236:             .get("https://api.ip.sb/geoip")
237:             .header("User-Agent", "Mozilla/5.0")
238:             .send(),
239:     )
240:     .await
241:     {
242:         if resp.status().is_success() {
243:             if let Ok(json) = resp.json::<Value>().await {
244:                 let cc = json.get("country_code").and_then(|v| v.as_str()).unwrap_or("");
245:                 let isp = json.get("isp").and_then(|v| v.as_str()).unwrap_or("");
246:                 return format!("{}-{}", cc, isp.replace(' ', "_"));
247:             }
248:         }
249:     }
250:     if let Ok(Ok(resp)) = timeout(
251:         Duration::from_secs(3),
252:         client
253:             .get("http://ip-api.com/json")
254:             .header("User-Agent", "Mozilla/5.0")
255:             .send(),
256:     )
257:     .await
258:     {
259:         if resp.status().is_success() {
260:             if let Ok(json) = resp.json::<Value>().await {
261:                 let cc = json.get("countryCode").and_then(|v| v.as_str()).unwrap_or("");
262:                 let org = json.get("org").and_then(|v| v.as_str()).unwrap_or("");
263:                 return format!("{}-{}", cc, org.replace(' ', "_"));
264:             }
265:         }
266:     }
267:     "Unknown".to_string()
268: }
269: 
270: /// 获取公网 IP。无域名时自动探测，有域名时直接使用域名。
271: async fn get_public_ip(config: &Config) -> String {
272:     if !config.domain.is_empty() && config.domain != "your-domain.com" {
273:         // Resolve the domain to get the actual IP address
274:         let ip = resolve_host(&config.domain).await;
275:         return ip;
276:     }
277:     
278:     let client = http_client();
279:     // 尝试多个 IP 探测服务
280:     let endpoints = [
281:         "https://api-ipv4.ip.sb/ip",
282:         "https://ifconfig.me/ip",
283:         "https://api.ipify.org",
284:     ];
285:     for url in &endpoints {
286:         if let Ok(Ok(resp)) = timeout(Duration::from_secs(5), client.get(*url).send()).await {
287:             if resp.status().is_success() {
288:                 if let Ok(ip) = resp.text().await {
289:                     let ip = ip.trim().to_string();
290:                     if !ip.is_empty() {
291:                         return ip;
292:                     }
293:                 }
294:             }
295:         }
296:     }
297:     "127.0.0.1".to_string()
298: }
299: 
300: // ==================== 协议解析 ====================
301: 
302: // SOCKS5 风格地址解析：ATYP + Host + Port(2 BE)
303: // 返回 offset 为相对 data 的已消费字节数
304: fn parse_socks5_request(data: &[u8]) -> Option<(String, u16, usize)> {
305:     if data.is_empty() {
306:         return None;
307:     }
308:     let atyp = data[0];
309:     let mut offset = 1usize;
310:     let (host, new_offset) = match atyp {
311:         1 => {
312:             // IPv4
313:             if offset + 4 > data.len() {
314:                 return None;
315:             }
316:             let ip = format!(
317:                 "{}.{}.{}.{}",
318:                 data[offset],
319:                 data[offset + 1],
320:                 data[offset + 2],
321:                 data[offset + 3]
322:             );
323:             (ip, offset + 4)
324:         }
325:         3 => {
326:             // 域名
327:             if offset >= data.len() {
328:                 return None;
329:             }
330:             let len = data[offset] as usize;
331:             offset += 1;
332:             if offset + len > data.len() {
333:                 return None;
334:             }
335:             let domain = String::from_utf8_lossy(&data[offset..offset + len]).to_string();
336:             (domain, offset + len)
337:         }
338:         4 => {
339:             // IPv6
340:             if offset + 16 > data.len() {
341:                 return None;
342:             }
343:             let mut ip = String::new();
344:             for i in 0..8 {
345:                 if i > 0 {
346:                     ip.push(':');
347:                 }
348:                 ip.push_str(&format!(
349:                     "{:02x}{:02x}",
350:                     data[offset + i * 2],
351:                     data[offset + i * 2 + 1]
352:                 ));
353:             }
354:             (ip, offset + 16)
355:         }
356:         _ => return None,
357:     };
358:     offset = new_offset;
359:     if offset + 2 > data.len() {
360:         return None;
361:     }
361:     let port = u16::from_be_bytes([data[offset], data[offset + 1]]);
362:     offset += 2;
363:     Some((host, port, offset))
364: }
365: 
366: // VLESS: ver(0) + uuid(16) + addons_len(1) + addons + cmd(1) + socks5_addr
367: fn parse_vless_request(data: &[u8], uuid: &str) -> Option<(String, u16, usize)> {
368:     if data.len() < 19 || data[0] != 0 {
369:         return None;
370:     }
371:     let uuid_bytes = match uuid::Uuid::parse_str(uuid) {
372:         Ok(u) => *u.as_bytes(),
373:         Err(_) => return None,
374:     };
375:     if data[1..17] != uuid_bytes {
376:         return None;
377:     }
378:     let addons_len = data[17] as usize;
379:     let cmd_offset = 18 + addons_len;
380:     if cmd_offset >= data.len() {
381:         return None;
382:     }
383:     if data[cmd_offset] != 1 {
384:         // cmd=1 TCP
385:         return None;
386:     }
387:     let socks5_offset = cmd_offset + 1;
388:     if socks5_offset >= data.len() {
389:         return None;
390:     }
391:     parse_socks5_request(&data[socks5_offset..])
392:         .map(|(host, port, socks5_off)| (host, port, socks5_off + socks5_off))
393: }
394: 
367: // Trojan WS: sha224(uuid)(56) + \r\n + socks5_addr
368: fn parse_trojan_request(data: &[u8], uuid: &str) -> Option<(String, u16, usize)> {
369:     if data.len() < 58 {
370:         return None;
371:     }
372:     let received_hash = std::str::from_utf8(&data[..56]).ok()?;
373:     let expected = trojan_uuid_hash(uuid);
374:     if received_hash != expected {
375:         return None;
376:     }
377:     let mut offset = 56usize;
378:     if data.len() >= offset + 2 && &data[offset..offset + 2] == b"\r\n" {
379:         offset += 2;
380:     }
380:     if offset >= data.len() {
381:         return None;
382:     }
382:     parse_socks5_request(&data[offset..])
383:         .map(|(host, port, socks5_off)| (host, port, offset + socks5_off))
384: }
390: 
391: fn trojan_uuid_hash(uuid: &str) -> String {
392:     let mut hasher = Sha224::new();
393:     hasher.update(uuid.replace('-', "").as_bytes());
394:     hex::encode(hasher.finalize())
394:     }
395: 
396: // Shadowsocks: 直接 socks5_addr（无加密变体）
397: fn parse_shadowsocks_request(data: &[u8]) -> Option<(String, u16, usize)> {
398:     parse_socks5_request(data)
399: }
400: 
401: // VMESS: ver(1) + uuid(16) + aid(4) + cmd(1) + socks5_addr
402: fn parse_vmess_request(data: &[u8], uuid: &str) -> Option<(String, u16, usize)> {
403:     if data.len() < 25 || data[0] != 1 {
404:         return None;
404:     }
405:     let uuid_bytes = match uuid::Uuid::parse_str(uuid) {
406:         Ok(u) => *u.as_bytes(),
407:         Err(_) => return None;
408:     };
409:     if data[1..17] != uuid_bytes {
410:         return None;
411:     }
412:     let cmd_offset = 21;
413:     if cmd_offset >= data.len() {
413:         return None;
414:     }
415:     if data[cmd_offset] != 1 {
415:         // cmd=1 TCP
416:         return None;
417:     }
418:     let socks5_offset = cmd_offset + 1;
419:     if socks5_offset >= data.len() {
419:         return None;
420:     }
420:     parse_socks5_request(&data[socks5_offset..])
421:         .map(|(host, port, socks5_off)| (host, port, socks5_off + socks5_off))
422: }
423: 
424: // ==================== TCP 转发 ====================
425: 
426: async fn relay_tcp(ws: WebSocket, host: String, port: u16, rest_data: &[u8]) {
427:     if is_blocked_domain(&host) {
428:         println!("DEBUG - Blocked domain: {}", host);
429:         let _ = ws.close().await;
430:         return;
431:     }
432: 
433:     let resolved = resolve_host(&host).await;
434:     let mut tcp = match timeout(
435:         Duration::from_secs(5),
436:         TcpStream::connect((resolved.as_str(), port)),
437:     )
438:     .await
439:     {
440:         Ok(Ok(s)) => s,
441:         Ok(Err(e)) => {
442:             println!("DEBUG - TCP connect failed: {}:{} err={}", host, port, e);
443:             let _ = ws.close().await;
444:             return;
445:         }
446:         Err(_) => {
447:             println!("DEBUG - TCP connect timeout: {}:{}", host, port);
448:             let _ = ws.close().await;
449:             return;
449:         }
449:     };
450: 
451:     let _ = tcp.set_nodelay(true);
452: 
453:     // 透传首包剩余数据（如 TLS Client Hello）
454:     if !rest_data.is_empty() {
455:         if let Err(e) = tcp.write_all(rest_data).await {
456:             println!("DEBUG - Write initial rest_data failed: {}", e);
457:             let _ = ws.close().await;
458:             return;
459:         }
460:     }
461: 
462:     let (mut tcp_read, mut tcp_write) = tcp.split();
463:     let (mut sender, mut receiver) = ws.split();
464: 
465:     // 用 mpsc 通道安全共享 sender，避免两个 async block 同时持有
466:     let (tx, mut rx) = tokio::sync::mpsc::channel::<Message>(32);
467:     let tx2 = tx.clone();
468: 
469:     let ws_to_tcp = async move {
470:         // 回包 task：从通道取出消息，发给 WebSocket
471:         let reply = async {
472:             while let Some(msg) = rx.recv().await {
473:                 if sender.send(msg).await.is_err() {
474:                     break;
475:                 }
476:             }
477:         };
478: 
479:         // 转发 task：从 WebSocket 读，写 TCP
480:         let forward = async {
481:             while let Ok(Some(Ok(msg))) =
482:                 timeout(Duration::from_secs(300), receiver.next()).await
483:             {
484:                 match msg {
485:                     Message::Binary(data) => {
486:                         if tcp_write.write_all(&data).await.is_err() {
487:                             break;
488:                         }
489:                     }
489:                     Message::Text(data) => {
490:                         if tcp_write.write_all(data.as_bytes()).await.is_err() {
491:                             break;
492:                         }
493:                     }
494:                     Message::Ping(data) => {
495:                         let _ = tx.send(Message::Pong(data)).await;
496:                     }
497:                     Message::Pong(_) => {}
498:                     Message::Close(_) => break,
499:                 }
490:             }
491:             let _ = tcp_write.shutdown().await;
500:         };
501: 
502:         // 等 forward 结束后再 flush reply
503:         let _ = forward.await;
504:         let _ = tx.send(Message::Close(Some(
505:             axum::extract::ws::CloseFrame {
506:                 code: axum::extract::ws::CloseCode::from(1011u16),
507:                 reason: "tcp-closed".into(),
508:             },
509:         ))).await;
510:         drop(tx);
511:         let _ = reply.await;
512:     };
513: 
514:     let tcp_to_ws = async move {
515:         let mut buf = vec![0u8; 65536];
516:         loop {
517:             match tcp_read.read(&mut buf).await {
518:                 Ok(0) => break,
519:                 Ok(n) => {
520:                     if tx2.send(Message::Binary(buf[..n].to_vec())).await.is_err() {
521:                         break;
522:                     }
523:                 }
524:                 Err(e) => {
525:                     println!("DEBUG - TCP read error: {}", e);
526:                     break;
527:                 }
528:             }
529:         }
530:     };
531: 
532:     let _ = tokio::join!(ws_to_tcp, tcp_to_ws);
533: }
534: 
535: // ==================== WebSocket Handler ====================
536: 
537: async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
538:     let (sender, mut receiver) = socket.split();
539: 
539:     let mut buf: Vec<u8> = Vec::with_capacity(8192);
540:     let first_msg_timeout = Duration::from_secs(5);
541:     let next_msg_timeout = Duration::from_millis(200);
542: 
543:     'outer: loop {
544:         let next = match timeout(
545:             if buf.is_empty() {
546:                 first_msg_timeout
547:             } else {
548:                 next_msg_timeout
549:             },
550:             receiver.next(),
551:         )
552:         .await
553:         {
554:             Ok(Some(Ok(Message::Binary(data)))) => data,
555:             _ => break,
556:         };
557:         buf.extend_from_slice(&next);
558: 
559:         let total_len = buf.len();
560: 
561:         // VLESS: 首字节 0
562:         if total_len >= 19 && buf[0] == 0 {
563:             if let Some((host, port, consumed)) = parse_vless_request(&buf, &state.config.uuid) {
564:                 let rest = buf[consumed..].to_vec();
565:                 println!("DEBUG - VLESS auth OK, target={}:{}", host, port);
566:                 let ws = sender.reunite(receiver).unwrap();
567:                 relay_tcp(ws, host, port, &rest).await;
568:                 return;
569:             }
570:         }
571: 
572:         // VMESS: 首字节 1
573:         if total_len >= 25 {
574:             if let Some((host, port, consumed)) = parse_vmess_request(&buf, &state.config.uuid) {
575:                 let rest = buf[consumed..].to_vec();
576:                 println!("DEBUG - VMESS auth OK, target={}:{}", host, port);
577:                 let ws = sender.reunite(receiver).unwrap();
578:                 relay_tcp(ws, host, port, &rest).await;
579:                 return;
580:             }
581:         }
582: 
583:         // Trojan: 56 字节 hex hash
584:         if total_len >= 58 {
585:             if let Some((host, port, consumed)) = parse_trojan_request(&buf, &state.config.uuid) {
586:                 let rest = buf[consumed..].to_vec();
587:                 println!("DEBUG - Trojan auth OK, target={}:{}", host, port);
588:                 let ws = sender.reunite(receiver).unwrap();
589:                 relay_tcp(ws, host, port, &rest).await;
590:                 return;
591:             }
592:         }
593: 
594:         // Shadowsocks: 首字节 1/3/4（仅当以上都不匹配时）
595:         if !buf.is_empty() && [1u8, 3, 4].contains(&buf[0]) {
596:             if let Some((host, port, consumed)) = parse_shadowsocks_request(&buf) {
597:                 let rest = buf[consumed..].to_vec();
598:                 println!("DEBUG - SS target={}:{}", host, port);
599:                 let ws = sender.reunite(receiver).unwrap();
599:                 relay_tcp(ws, host, port, &rest).await;
600:                 return;
601:             }
602:         }
603: 
604:         if total_len >= 32768 {
605:             println!("DEBUG - WS payload too large, aborting");
606:             break 'outer;
607:         }
608:     }
609: 
610:     println!(
611:         "DEBUG - Unknown protocol, head={:?}",
612:         String::from_utf8_lossy(&buf.iter().take(60).copied().collect::<Vec<u8>>())
613:     );
614: }
615: 
616: async fn ws_handler(
617:     ws: WebSocketUpgrade,
618:     State(state): State<Arc<AppState>>,
619:     uri: Uri,
620: ) -> Response {
621:     let path = uri.path();
622:     if !path.contains(&state.config.ws_path) {
623:         return (axum::http::StatusCode::NOT_FOUND, "Not Found\n").into_response();
624:     }
625:     ws.on_upgrade(move |socket| handle_socket(socket, state))
626: }
627: 
628: // ==================== HTTP Handler ====================
629: 
629: async fn http_handler(State(state): State<Arc<AppState>>, uri: Uri) -> impl IntoResponse {
630:     let path = uri.path();
631: 
632:     // 伪装首页
633:     if path == "/" || path == "/index.html" {
634:         if let Ok(content) = tokio::fs::read_to_string("index.html").await {
635:             return Html(content).into_response();
636:         }
637:         return Html(FAKE_HTML).into_response();
638:     }
639: 
639:     // 订阅接口
640:     if path == format!("/{}", state.config.sub_path) {
641:         let isp = get_isp().await;
642:         let pub_ip = get_public_ip(&state.config).await;
643: 
644:         // 有域名 → tls + 443；无域名 → none + 实际端口
645:         let (domain, tls_param, port) = if !state.config.domain.is_empty()
646:             && state.config.domain != "your-domain.com"
647:         {
648:             (state.config.domain.clone(),
649:              "tls",
650:              443u16,
651:             )
652:         } else {
653:             (pub_ip, "none", state.config.port)
654:         };
655: 
656:         let name_part = if state.config.name.is_empty() {
657:             isp
658:         } else {
659:             format!("{}-{}", state.config.name, isp)
660:         };
661: 
662:         let ss_tls_param = if tls_param == "tls" { "tls;" } else { "" };
663: 
664:         // VLESS WS
665:         let vless_url = format!(
666:             "vless://{}@{}:{}?encryption=none&security={}&sni={}&fp=chrome&alpn=http%2F1.1&type=ws&host={}&path=%2F{}#{}",
667:             state.config.uuid, domain, port, tls_param, domain, domain, state.config.ws_path, name_part
668:         );
669: 
670:         // Trojan WS
671:         let trojan_url = format!(
672:             "trojan://{}@{}:{}?security={}&sni={}&fp=chrome&type=ws&host={}&path=%2F{}#{}",
673:             state.config.uuid, domain, port, tls_param, domain, domain, state.config.ws_path, name_part
674:         );
675: 
675:         // Shadowsocks
675:         let ss_method_password = BASE64.encode(format!("none:{}", state.config.uuid));
676:         let ss_url = format!(
676:             "ss://{}@{}:{}?plugin=v2ray-plugin;mode%3Dwebsocket;host%3D{};path%3D%2F{};{}sni%3D{};skip-cert-verify%3Dtrue;mux%3D0#{}",
677:             ss_method_password, domain, port, domain, state.config.ws_path, ss_tls_param, domain, name_part
678:         );
679: 
680:         // VMESS WS
681:         let vmess_json = serde_json::json!({
682:             "v": "2",
683:             "ps": name_part,
684:             "add": &domain,
685:             "port": port.to_string(),
685:             "id": &state.config.uuid,
686:             "aid": "0",
687:             "scy": "auto",
688:             "net": "ws",
689:             "type": "none",
690:             "host": &domain,
691:             "path": format!("/{}", state.config.ws_path),
692:             "tls": tls_param,
693:             "sni": &domain
694:         });
694:         let vmess_url = format!("vmess://{}", BASE64.encode(vmess_json.to_string()));
695: 
696:         let node_list = vec![vless_url, trojan_url, ss_url, vmess_url];
697:         let subscription = node_list.join("\n");
698: 
699:         return BASE64.encode(subscription).into_response();
700:     }
701: 
702:     (axum::http::StatusCode::NOT_FOUND, "Not Found\n").into_response()
703: }
704: 
705: // ==================== Main ====================
706: 
706: #[tokio::main]
707: async fn main() {
708:     let config = Config::from_env();
709: 
709:     if config.debug {
710:         let subscriber = FmtSubscriber::builder().with_max_level(Level::DEBUG).finish();
711:         tracing::subscriber::set_global_default(subscriber).ok();
712:     } else {
713:         let subscriber = FmtSubscriber::builder()
714:             .with_max_level(LevelFilter::OFF)
715:             .finish();
716:         tracing::subscriber::set_global_default(subscriber).ok();
717:     }
718: 
719:     // 自动检测可用端口，写回 config 使订阅接口使用实际端口
720:     let mut config = config;
721:     if !is_port_available(config.port) {
722:         if let Some(p) = find_available_port(config.port + 1) {
723:             println!("INFO - Port {} unavailable, using {}", config.port, p);
724:             config.port = p;
725:         } else {
726:             println!("ERROR - No available ports found");
727:             std::process::exit(1);
728:         }
729:     }
730:     let actual_port = config.port;
731: 
732:     let state = Arc::new(AppState { config });
733: 
734:     // 探测公网 IP
735:     let pub_ip = get_public_ip(&state.config).await;
736:     println!("INFO - Public address: {}", pub_ip);
737:     println!("INFO - Listening port: {}", actual_port);
738:     println!("INFO - WS path: /{}", state.config.ws_path);
739:     println!("INFO - Subscription: /{}", state.config.sub_path);
740: 
741:     let app = Router::new()
742:         .route("/", get(http_handler))
743:         .route(&format!("/{}", state.config.sub_path), get(http_handler))
743:         .route(&format!("/{}", state.config.ws_path), get(ws_handler))
744:         .with_state(state.clone());
744: 
745:     // 双栈绑定（IPv4 + IPv6）
746:     let listener = match tokio::net::TcpListener::bind(format!("[::]:{}", actual_port)).await {
747:         Ok(l) => {
748:             println!("INFO - Server on [::]:{} (dual-stack)", actual_port);
749:             l
750:         }
751:         Err(e) => {
752:             println!("WARN - IPv6 bind failed ({}), fallback to IPv4", e);
753:             let addr = format!("0.0.0.0:{}", actual_port)
754:                 .parse::<std::net::SocketAddr>()
755:                 .unwrap();
756:             tokio::net::TcpListener::bind(addr)
757:                 .await
758:                 .expect("bind failed")
759:         }
760:     };
761: 
762:     // 优雅退出：Ctrl-C 时关闭服务
763:     axum::serve(listener, app)
764:         .with_graceful_shutdown(async {
765:             tokio::signal::ctrl_c()
766:                 .await
767:                 .ok();
767:             println!("INFO - Received Ctrl-C, shutting down...");
768:         })
769:         .await
770:         .ok();
771: }