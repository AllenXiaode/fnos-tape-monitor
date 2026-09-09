# FnOS Tape Monitor

面向 IBM/LTO 磁带机的 Web 管理、LTFS 归档与 SHA-256 校验服务，包含暂存导入、目录检索、后台任务、完整回读和媒体播放功能。

当前仓库是运行版本的初始源码整理，保留 FnOS / Linux / systemd 部署结构。**Docker 镜像、统一设备选择和首次启动设置向导尚未实现。**

## 当前能力

- 磁带机状态、LTFS 挂载与受控退带、格式化、磁带目录管理。
- 浏览器上传、服务器目录导入和 ZIP 打包，持久暂存队列。
- 归档、独立 O_DIRECT / SHA-256 完整回读、校验后清理和任务恢复。
- 基于磁盘 catalog 的目录检索、分享目录、磁带盒封面打印。
- 磁盘播放缓存、局域网播放与 HLS；现有转码后端为 NVIDIA NVENC。

## 配置与后续部署体验

目标体验为：启动服务 → 自动检测设备 → 确认磁带机与数据目录 → 进入主界面。驱动器单台自动预选，多台列出清单；高级参数使用默认值。

- [简化配置清单](docs/minimal-configuration.md)
- [首次启动向导设计](docs/first-run-setup.md)
- [当前部署参考与限制](deploy/README.md)
- [完整技术盘点](docs/configuration-checklist.md)
- [88 项环境变量索引](docs/environment-reference.md)
- [高级环境变量示例](config/tape-monitor.advanced.env.example)

## 仓库结构

| 目录 | 内容 |
| --- | --- |
| `app/` | Python 服务、worker、静态资源及相应测试；保持原来的同目录导入结构 |
| `deploy/` | 宿主机 helper、systemd 与 LTFS 脱敏配置参考 |
| `config/` | 环境变量示例 |
| `docs/` | 配置盘点、设计、验证和来源记录 |
| `scripts/` | 不访问磁带的本地检查入口 |

## 本地检查

需要 Python 3.11 或更高版本；静态 UI 检查需要 Node.js。应用 Python 部分使用标准库和仓库内模块，不需要通过 pip 安装应用框架。

```sh
bash scripts/check.sh
```

也可用 `PYTHON=/path/to/python3 NODE=/path/to/node bash scripts/check.sh` 指定解释器。检查脚本不会启动 Web 服务或访问真实磁带（部分测试会使用本地模拟 HTTP 服务）。检查结果及当前限制见 [验证记录](docs/validation.md)。

## 版本与数据边界

源码依据 2026-09-09 已部署的 `tape_capacity_release_20260908` 整理。部署域名、服务器地址、驱动器序列号和封面品牌已替换；应用及 unit 默认仅允许 loopback。复制到新机器前仍须按部署参考核对设备与路径。

[初始版本指纹](docs/initial-release-manifest.json) 区分源文件与整理后文件；[盘点基线指纹](docs/source-manifest.json) 对应原始技术盘点，因此两份记录职责不同。

仓库不包含媒体 payload、实际 catalog、任务记录、分享密钥、播放缓存、诊断日志、LTFS 二进制或 IBM vendor 安装包。第三方前端库的来源与许可见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。项目自身许可证尚未选定。
