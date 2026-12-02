#!/usr/bin/env python3
"""
rust-ws-tunnel Python 启动脚本
适用于 Pterodactyl 面板（Python 服务器类型）

功能：
  1. 查找 Rust 二进制文件 web
  2. 赋予可执行权限
  3. 启动二进制，转发所有环境变量和信号
"""

import os
import sys
import stat
import signal
import subprocess

# 二进制文件名（Windows 下加 .exe，但 Pterodactyl 面板通常运行 Linux）
BINARY_NAME = "web"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def find_binary():
    """查找二进制文件路径"""
    # 优先使用当前脚本目录下的 web 文件
    bin_path = os.path.join(SCRIPT_DIR, BINARY_NAME)
    if os.path.isfile(bin_path):
        return bin_path

    # 兼容不带扩展名的 .exe
    exe_path = os.path.join(SCRIPT_DIR, BINARY_NAME + ".exe")
    if os.path.isfile(exe_path):
        return exe_path

    print(f"ERROR - Binary '{BINARY_NAME}' not found in {SCRIPT_DIR}")
    print(f"ERROR - Please download it from GitHub Releases and upload to /home/container/")
    sys.exit(1)


def chmod_binary(bin_path):
    """赋予可执行权限"""
    current_mode = os.stat(bin_path).st_mode
    os.chmod(bin_path, current_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)
    print(f"INFO - chmod +x {bin_path}")


def main():
    print(f"INFO - Python launcher starting...")
    print(f"INFO - Working dir: {SCRIPT_DIR}")

    bin_path = find_binary()
    chmod_binary(bin_path)
    print(f"INFO - Launching: {bin_path}")

    # 启动二进制，继承所有环境变量，输出直接打印到控制台
    proc = subprocess.Popen(
        [bin_path],
        env=os.environ,        # 转发所有环境变量
        cwd=SCRIPT_DIR,        # 工作目录设为 /home/container/
        stdout=None,           # 继承 stdout（直接输出到面板）
        stderr=None,           # 继承 stderr
    )

    # 转发信号给子进程
    def forward_signal(signum, frame):
        proc.send_signal(signum)

    signal.signal(signal.SIGTERM, forward_signal)
    signal.signal(signal.SIGINT, forward_signal)

    # 等待子进程退出
    exit_code = proc.wait()
    print(f"INFO - Binary exited with code: {exit_code}")
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
