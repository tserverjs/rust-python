# rust-ws-tunnel

基于 Rust 的 WebSocket 代理服务，支持 VLESS / VMESS / Trojan / Shadowsocks 四种协议。

**不依赖 cloudflared argo 隧道**，直接利用 Pterodactyl 面板开放的端口运行，自动探测公网 IP 生成节点信息。

## 部署流程

```
GitHub Actions 编译二进制 → 手动下载 → 上传到面板 /home/container/ → Python 脚本赋权运行
```

### 第 1 步：GitHub Actions 编译

推送 tag 触发编译：

```bash
git tag v0.2.0
git push origin v0.2.0
```

或去仓库 **Actions** 页面 → **Build Release** → **Run workflow** 手动触发。

编译完成后，打开仓库 **Releases** 页面（[https://github.com/tserverjs/rust-python/releases](https://github.com/tserverjs/rust-python/releases)），下载对应架构的文件：

| zip 文件名 | 适用 |
|-----------|------|
| `web-x86_64-unknown-linux-gnu.zip` | Linux 64位（面板常用） |
| `web-aarch64-unknown-linux-gnu.zip` | Linux ARM64 |

> **重要**：请从 **Releases** 下载，不要从 Actions artifacts 下载。Actions artifacts 需要 GitHub 登录才能下载，未登录时下载到的是错误页面（保存成 `.zip` 后解压会报"数据无效"错误）。Releases 是公开的，无需登录。

每个 zip 包含完整部署包，解压后直接是面板所需的文件：

```
├── web          # Rust 二进制（已编译）
├── main.py      # Python 启动脚本
├── index.html   # 伪装页面
└── README.md
```

### 第 2 步：上传到面板

把 zip 解压后，将里面的全部文件上传到 Pterodactyl 面板 **File Manager** 的 `/home/container/`：

```
/home/container/
├── web
├── main.py
├── index.html   # 可选
└── README.md    # 可选
```

> 如果只下载了单独的二进制 `web-x86_64-unknown-linux-gnu`，上传后需重命名为 `web`（去掉后缀）。推荐直接下载 zip 部署包，文件名已经是正确的。

### 第 3 步：配置环境变量

在面板的 **Startup** / **Variables** 页面设置：

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `UUID` | `8e085da7-1524-4fbd-8675-8a80aafcddbd` | 节点 UUID / 密码 |
| `SERVER_PORT` | `3000` | 面板分配的端口 |
| `SUB_PATH` | `hello-word` | 订阅路径 |
| `WSPATH` | UUID 前 8 位 | WebSocket 路径 |
| `NAME` | `rust` | 节点名称前缀 |
| `DOMAIN` | （空） | 域名，留空自动探测公网 IP |
| `DEBUG` | `false` | 调试日志 |

### 第 4 步：设置启动命令

面板服务器类型选 **Python**，启动命令设为：

```
python main.py
```

### 第 5 步：启动

面板启动后，`main.py` 会自动：
1. 找到 `web` 二进制
2. `chmod +x` 赋予可执行权限
3. 启动二进制，转发所有环境变量和信号

### 第 6 步：获取订阅

```bash
curl http://你的服务器地址:端口/sub
```

返回 Base64 编码的节点列表，导入 V2rayN / Clash / Shadowrocket 即可。

## 工作原理

```
面板启动 → python main.py → chmod +x web → 启动 web → Rust 服务运行
```

```
客户端 ──WS──→ 面板(:PORT) ──TCP──→ 目标网站
                 │
                 ├── VLESS  解析 → 转发
                 ├── VMESS  解析 → 转发
                 ├── Trojan 解析 → 转发
                 └── SS      解析 → 转发
```

## 路由说明

| 路径 | 用途 |
|------|------|
| `/` | 伪装博客页面 |
| `/{SUB_PATH}` | Base64 订阅接口 |
| `/{WSPATH}` | WebSocket 代理入口 |

## 本地编译

```bash
cd rust-core
cargo build --release
# 产物在 rust-core/target/release/web
```

## 注意事项

- 面板需开放 **HTTP 端口**，WS 和订阅共用同一端口
- 上传二进制后确保文件名为 `web`（无扩展名）
- 如果面板限制出站 TCP，代理转发无法工作（订阅页面仍可访问）
- macOS 二进制需要 `chmod +x` 后才能运行

## License

MIT
