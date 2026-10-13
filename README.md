# FnOS Tape Monitor

面向 IBM/LTO 磁带机的 Web 管理、LTFS 归档与 SHA-256 校验服务，包含暂存导入、目录检索、后台任务、完整回读和媒体播放功能。

当前仓库保留 FnOS / Linux / systemd 部署结构，并提供[独立 Docker 硬件测试版](deploy/docker/README.md)。**已提供网页名称、二维码地址和单文件上限的首次配置页及常驻设置页；统一多机管理和驱动安装向导尚未实现；Docker 版已验证写保护数据带读取，写入验收尚未通过。**

## 当前能力

- Docker 默认仅配置 `HOME_DIR` 和 `STAGING_DIR` 两条数据目录映射，支持独立暂存盘。
- 首次独立配置页与常驻“设置”：网页名称、二维码地址和单文件上限。
- 磁带机状态、LTFS 挂载与受控退带、格式化、磁带目录管理。
- 磁带回带维护页：按已登记磁带记录年度回带日期和到期提示；执行前核对双分区，选择容量较大的分区完成一次带头→逻辑末端→带头行程。
- 浏览器上传、服务器目录导入和 ZIP 打包，持久暂存队列。
- 归档、独立 O_DIRECT / SHA-256 完整回读、校验后清理和任务恢复。
- 基于磁盘 catalog 的目录检索、分享目录、磁带盒封面打印。
- 离线影视墙：海报分页、影片详情、豆瓣/IMDb 评分、磁带和类型筛选，以及多盘文件位置展示；资料来源及存储方式见 [电影资料说明](docs/movie-library.md)。
- 磁盘播放缓存、局域网播放与 HLS；现有转码后端为 NVIDIA NVENC。

## 配置与后续部署体验

目标体验为：启动服务 → 自动检测设备 → 确认磁带机与数据目录 → 进入主界面。驱动器单台自动预选，多台列出清单；高级参数使用默认值。

- [简化配置清单](docs/minimal-configuration.md)
- [首次启动向导设计](docs/first-run-setup.md)
- [当前部署参考与限制](deploy/README.md)
- [完整技术盘点](docs/configuration-checklist.md)
- [90 项环境变量索引](docs/environment-reference.md)
- [高级环境变量示例](config/tape-monitor.advanced.env.example)

## 仓库结构

| 目录 | 内容 |
| --- | --- |
| `app/` | Python 服务、worker 与共用模块；保留现有同目录导入和 worker 启动方式 |
| `app/web/` | 管理页、播放页、公开目录页及播放器脚本 |
| `app/web/vendor/` | 第三方前端库及对应许可证 |
| `tests/` | 按归档、目录、权限、播放等功能划分的 Python 回归测试 |
| `tests/ui/` | 前端进度、归档侧栏与批量工作流检查 |
| `deploy/` | 宿主机 helper、systemd 与 LTFS 脱敏配置参考 |
| `config/` | 环境变量示例 |
| `docs/` | 配置、设计、目录说明和当前验证记录；原始指纹与旧验证记录放在 `docs/history/` |
| `scripts/` | 不访问磁带的本地检查入口 |

目录职责和测试合并说明见 [文件管理约定](docs/project-layout.md)。本机的 `local/`、`outputs/`、`.audit/` 为本地资料和运行证据，已从 Git 排除。

## 本地检查

需要 Python 3.11 或更高版本；静态 UI 检查需要 Node.js。应用 Python 部分使用标准库和仓库内模块，不需要通过 pip 安装应用框架。

```sh
bash scripts/check.sh
```

也可用 `PYTHON=/path/to/python3 NODE=/path/to/node bash scripts/check.sh` 指定解释器。默认检查会自动发现全部 `tests/test_*.py`，并执行 `tests/ui/` 的全部检查。测试使用临时目录和本地 HTTP 服务，不启动生产后台循环，也不访问真实磁带。Linux 专用能力在不支持的平台上明确跳过。检查结果及边界见 [验证记录](docs/validation.md)。

## 版本与数据边界

初始源码依据 2026-09-09 已部署的 `tape_capacity_release_20260908` 整理。2026-09-19 的目录整理保留了工作区已有的后续生产修复；历史脱敏记录不代表后续修改已经完成公开发布检查。复制到新机器前仍须按部署参考核对设备与路径。

[初始版本指纹](docs/history/initial-release-manifest.json) 区分源文件与初次整理后的文件；[盘点基线指纹](docs/history/source-manifest.json) 对应原始技术盘点。它们是历史快照，里面的路径与哈希不用于描述当前目录。

仓库不包含媒体 payload、实际 catalog、任务记录、分享密钥、播放缓存、诊断日志、LTFS 二进制或 IBM vendor 安装包。第三方前端库的来源与许可见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。项目自身许可证尚未选定。
