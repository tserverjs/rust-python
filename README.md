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
| `web-x86_64-unknown-linux-musl.zip` | **推荐**：Linux 64位静态版，任何容器都能跑 |
| `web-aarch64-unknown-linux-musl.zip` | **推荐**：Linux ARM64 静态版，任何容器都能跑 |
| `web-x86_64-unknown-linux-gnu.zip` | Linux 64位动态链接版（依赖宿主 glibc） |
| `web-aarch64-unknown-linux-gnu.zip` | Linux ARM64 动态链接版（依赖宿主 glibc） |

> **重要**：请从 **Releases** 下载，不要从 Actions artifacts 下载。Actions artifacts 需要 GitHub 登录才能下载，未登录时下载到的是错误页面（保存成 `.zip` 后解压会报"数据无效"错误）。Releases 是公开的，无需登录。

#### 选 musl 还是 gnu？

- **musl 版本是静态链接的**，二进制里自带 C 库，不依赖宿主机的 `glibc` / `ld-linux`。
  Alpine、Distroless、scratch、老版本 Debian/CentOS 镜像、以及宿主机 glibc 版本过低的
  容器（典型报错 `version 'GLIBC_2.xx' not found`、`No such file or directory`）都能正常运行。
  **没有特殊理由就选 musl 版本。**
- **gnu 版本是动态链接的**，体积略小，但要求容器的 glibc 版本不低于编译机（Ubuntu latest）。
  Alpine 这类 musl 发行版**无法**运行 gnu 版本。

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

> 如果只下载了单独的二进制 `web-x86_64-unknown-linux-musl`，上传后需重命名为 `web`（去掉后缀）。推荐直接下载 zip 部署包，文件名已经是正确的。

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

macOS / Linux 本机：

```bash
cd rust-core
# 动态链接版（产物只在本机同类系统可用）
cargo build --release
# 产物在 rust-core/target/release/web
```

**编译静态 musl 版**（推荐，产物可在任意 Linux 容器运行）。

Linux 主机（与 CI 一致，最省事）：

```bash
cd rust-core
rustup target add x86_64-unknown-linux-musl
sudo apt-get install -y musl-tools
cargo build --release --target x86_64-unknown-linux-musl
# 产物在 rust-core/target/x86_64-unknown-linux-musl/release/web
file rust-core/target/x86_64-unknown-linux-musl/release/web  # 应为 statically linked / static-pie linked
```

macOS 或没有 musl 工具链的机器，直接用官方 Docker 镜像编译（不需要装任何交叉编译器）：

```bash
cd rust-core
docker run --rm -v "$PWD":/src -w /src \
  rust:alpine \
  sh -c 'apk add --no-cache musl-dev && cargo build --release'
# 产物在 rust-core/target/release/web（Linux musl 静态链接）
```

> macOS 上直接 `cargo build --target x86_64-unknown-linux-musl` 通常会失败：
> `ring` 等依赖要编译 C 代码，需要 `x86_64-linux-musl-gcc` 这一套交叉编译器。
> 走 Docker 或直接用 GitHub Actions 编译最稳。

> 注意：`rust:alpine` 的产物落在容器内的 `target/release`，与宿主 `target/release` 目录同名，
> 在 macOS 上编译本机版本后混用容易拿错文件，用 `file` 确认一下即可。

## 注意事项

- 面板需开放 **HTTP 端口**，WS 和订阅共用同一端口
- 上传二进制后确保文件名为 `web`（无扩展名）
- 如果面板限制出站 TCP，代理转发无法工作（订阅页面仍可访问）
- macOS 二进制需要 `chmod +x` 后才能运行
- **容器起不来看这里**：
  - `No such file or directory`（文件明明在）、`GLIBC_2.xx not found`、`version 'GLIBC_2.28' not found`
    → 下错架构，或用了 gnu 动态版而容器 glibc 太老/是 musl 发行版（Alpine）。
    换成 `web-<架构>-unknown-linux-musl` 静态版即可。
  - `Exec format error` → 架构不匹配（把 x86_64 版放到了 ARM 容器，或反之）。
    用 `uname -m` 确认：`x86_64` 选 x86_64，`aarch64` / `arm64` 选 aarch64。
  - `Permission denied` → 没有执行权限，`chmod +x web`（`main.py` 会自动处理）。

## License

MIT
