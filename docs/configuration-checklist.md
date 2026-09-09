# 磁带机服务配置清单

首次了解部署配置请看 [简化清单：3 项必填、3 项可选](minimal-configuration.md)。本文保留完整技术盘点供维护者使用，不代表用户需要逐项填写。

> 盘点日期：2026-09-09，时区 Asia/Shanghai。当前目标为 FnOS 上的 `fnos-tape-monitor.service` 和 `fnos-tape-ltfs.service`。本文中的真实域名、网段和设备序列号已替换为说明或占位符。

## 1. 盘点范围和结论

已读取生产源码、两个常驻 systemd 单元、主服务全部 5 个 drop-in、主进程显式环境变量、LTFS 挂载脚本及插件配置、内核模块配置、相关二进制和目录权限。没有执行挂载、卸载、退带、格式化、读带、写带或服务重启。

- 当前运行代码的 `tape_monitor.py` 和 `index.html` 与已部署的 `tape_capacity_release_20260908` 一致；不是尚未部署的可编辑格式化卷标候选版本。
- 23 个应用 Python 模块共读取 **88 个不同的环境变量**，主进程当前显式设置其中 **40 个**。其余走源码默认值；并非 88 项都需要用户填写。
- 主服务仍有环境变量之外的硬编码。LTFS 挂载脚本没有读取上述环境变量；修改 Web 配置不会同步修改它。
- 当前源码导入的是 Python 标准库和项目内部模块；运行依赖主要在 Linux、LTFS 和系统命令层。不能据此把镜像依赖写成只有 Python。
- 现有生产 `README.md` 中“Web 不支持格式化/删除”等描述已经落后于源码。发布时应重写，不应直接复制为新仓库的能力说明。

## 2. 系统组成

| 组件 | 当前入口 / 位置 | 配置要点 |
| --- | --- | --- |
| Web、API、任务编排 | `tape_monitor.py`；`fnos-tape-monitor.service` | 网络、路径、配额、功能开关；通过 systemd 启动后台任务 |
| LTFS 常驻挂载 | `fnos-tape-ltfs.service` | 挂载点、驱动器识别、挂载参数、启动等待及安全停止 |
| LTFS 辅助脚本 | `/usr/local/sbin/fnos-ltfs-mount.py`、`fnos-ltfs-wait.py` | 目前写死序列号、路径和工作目录 |
| 后台任务 | archive / verify / format / eject / reload / delete / register / import / staging-cleanup worker | 临时 systemd 单元、任务状态文件、锁和各自的读写权限 |
| Archive 初始化 | `tape_archive_root_worker.py`、`archive_root.py` | 限权 helper 在 LTFS 挂载完成后初始化 `Archive` |
| 独立回读证明 | `proof_namespace_runtime.py`、`tape_namespace_probe.py`、`ltfs_physical_read.py` | 挂载命名空间、cgroup/PID 身份、O_DIRECT、路径和介质绑定 |
| 校验目录、分享目录 | `tape_catalog.py`、`tape_label.py` | 磁盘上的 JSON catalog、SHA-256、清理证明、分享密钥及公开 URL |
| 播放与转码 | 主服务内播放器逻辑、FFmpeg/FFprobe、`play.html`、`play.js` | 磁盘缓存、Range、ISO/BDMV、HLS、NVIDIA 编码和代理 |
| 静态页面 | `index.html`、`tape_directory.html`、ArtPlayer、HLS.js、QRCode | 静态资源路径、第三方许可、封面品牌与格式 |

现有代码面向单驱动器，磁带操作依靠跨进程锁协调。暂存登记等纯磁盘任务有自己的协调方式；不可把整个应用配置为多副本来提高吞吐量。

## 3. 新部署必须确认的配置

| 项目 | 当前实现 / 值 | 新部署需要填写或检查什么 |
| --- | --- | --- |
| Linux 平台 | Debian 12 基础系统；Python 3.11.2；x86_64；FnOS 内核 `6.18.18.c1032-trim` | 先以 Linux/Python 3.11 为复现基线，其他版本另行验证 |
| 磁带机 | IBM ULTRIUM-HH6；按驱动器序列号确认 | 填写目标驱动器序列号；目前不能只改这一项就更换设备 |
| 设备节点 | 当前对应 `/dev/sg4`、`/dev/nst0`，有 `/dev/st0` | 确认 sg 与非回卷磁带节点属于同一台设备；编号会因硬件枚举改变 |
| 内核与 HBA | `mpt3sas`、`sg`、`st` 已加载；存在 `/dev/fuse` | 实际 HBA 驱动、SCSI generic、tape、FUSE 支持；不能把 `mpt3sas` 当成所有机器通用驱动 |
| 应用根目录 | `/vol2/1000/APP/tape-monitor` | 代码安装位置；更改后要同步 worker 路径、工作目录和 unit 权限 |
| LTFS 根目录 | `/mnt/tape-ltfs`，数据归档到其下 `Archive/` | 全部组件必须使用一致的挂载路径；不能给不同 worker 配不同路径 |
| 磁盘数据目录 | staging / jobs / checksums / playback-cache | 分配磁盘、容量和权限；这些目录不是镜像内代码的一部分 |
| 导入来源白名单 | 默认 `/vol1/1000:/vol2/1000:/vol3/1000` | 换成实际允许的来源根目录；冒号分隔；容器内也要可见 |
| HTTP | `0.0.0.0:19092` | 监听地址、端口、允许访问的实际来源 CIDR |
| 公网访问（启用时） | 已配置一个 HTTPS 可信 Origin | 域名、HTTPS、管理认证、可信 Origin、公开目录 URL、代理转发语义 |
| 服务身份 | Web、LTFS 为 `root:root`，结合 systemd 限制 | 权限模型需明确；不能假设只改 UID/GID 后所有 helper 仍能工作 |
| 开机与停机 | 两个常驻 unit 均已启用 | 开机无带/换带场景、等待挂载成功、长时间卸载及安全停止 |

当前 `/etc/modules-load.d/fnos-tape.conf` 包含 `mpt3sas`、`sg`、`st`。磁带当前使用内核 `st` 驱动；`lin_tape.service` 未启用且没有加载 `lin_tape`。生产目录中的 IBM ITDT、lin_tape vendor 包不应被误列为当前基本运行必需品。

## 4. 现有应用环境变量中的重点项

以下名称均已有源码支持；完整 88 项见 [环境变量索引](environment-reference.md)。

| 分组 | 配置名（统一前缀 `TAPE_MONITOR_`） | 当前配置与注意事项 |
| --- | --- | --- |
| 监听 | `HOST`、`PORT` | `0.0.0.0`、`19092` |
| 访问限制 | `ALLOWED_NETWORKS` | 当前为 loopback 和部署所在局域网；逗号分隔 CIDR，校验 TCP 对端地址 |
| 代理来源 | `TRUSTED_ORIGINS` | 精确的 `https://域名[:端口]`，逗号分隔，不带路径或末尾 `/`；当前仅一个 |
| 公开目录 | `PUBLIC_BASE_URL` | 当前未显式设置，使用源码里的部署域名；发布前必须替换默认值 |
| 路径 | `APP_DIR`、`STAGING_DIR`、`JOBS_DIR`、`CHECKSUM_DIR`、`FAULT_STATE` | 建议显式配置，不能只改 `APP_DIR`：catalog 和故障文件部分默认路径独立写死 |
| 挂载与识别 | `LTFS_MOUNT`、`MOUNT_DIR`、`LTFS_SERVICE`、`EXPECTED_DRIVE_SERIAL` | `MOUNT_DIR` 为归档及初始化 worker 使用的另一个名字；挂载脚本还需单独同步 |
| 导入边界 | `IMPORT_ROOTS` | 只允许根目录下的合法子目录，不能直接导入允许根、应用目录、staging 或 LTFS 树 |
| 上传及暂存容量 | `MAX_FILE_BYTES`、`MAX_TOTAL_BYTES`、`MIN_FREE_BYTES` | 实际为 800 GiB / 1 TiB / 10 GiB；数值单位为字节 |
| 自动挂载 | `AUTO_MOUNT_KNOWN_MEDIA`、`AUTO_MOUNT_RETRY_SECONDS` | 默认开启，重试 60 秒（最小 15 秒）；仅对已知且符合 catalog 条件的介质 |
| 状态刷新 | `CACHE_SECONDS`、`PREMOUNT_CACHE_SECONDS`、`COMMAND_TIMEOUT` | 8 / 4 / 5 秒；命令超时不是所有后台任务的运行超时 |
| 清洁观察 | `CLEANING_INTERVAL_SECONDS`、`CLEANING_STATE` | 默认 5 秒（最小 2 秒），清洁记录存在 jobs |
| 浏览限制 | `BROWSE_LIMIT` | 1000 条；与导入文件数量、单批写带上限是不同限制 |
| 任务状态与 worker | 各 `*_STATE`、`*_WORKER`、`NAMESPACE_PROBE` | 多数从应用/任务目录派生；无需让普通用户逐项配置，但打包时必须覆盖完整依赖 |
| 锁及隔离 | `START_LOCK`、`OPERATION_LOCK`、`STAGING_OPERATION_LOCK`、`REGISTER_LOCK`、`MAINTENANCE_FLAG`、`PROOF_HIDDEN_ROOT` | 同一驱动器的所有进程必须引用同一套真实锁与路径；不是用户界面的开关 |

### 配置优先级必须保留

当前为 `源码默认值 → systemd 主 unit 的 Environment → drop-in 覆盖 → 启动时进入进程的环境`。主程序不会自动加载 `.env` 或 YAML；示例文件需要由部署层导入。

| 当前 drop-in | 作用 |
| --- | --- |
| `90-directory-delete-v2-state.conf` | 把删除状态改为 `tape-delete-v2.json` |
| `91-directory-delete-v3-state.conf` | 再覆盖为实际使用的 `tape-delete-v3.json` |
| `92-trusted-origin.conf` | 配置 HTTPS 代理 Origin |
| `93-upload-limit.conf` | 把主 unit 的 200 GiB 改为当前 800 GiB |
| `94-playback-cache.conf` | 开启且强制使用磁盘缓存，设置容量、保留时间、分块，并增加对应 `ReadWritePaths` |

不能仅复制主 unit；会丢失上述实际行为。后台 worker 的环境也不是 Web 进程的完整自动副本：各启动命令分别传入 `--setenv`。例如格式化启动目前只显式传操作锁，删除启动部分没有传入应用路径等变量；这会阻碍直接改安装路径或设备序列号。

## 5. LTFS 和系统工具

| 配置/依赖 | 当前状态 | 打包或迁移要保留的内容 |
| --- | --- | --- |
| `ltfs` / `mkltfs` / `ltfsck` | `/usr/local/bin/` 链接到 `/opt/ltfs/bin/` | 程序、共享库、插件、配置与构建版本；仅复制可执行文件不够 |
| LTFS 主配置 | `/opt/ltfs/etc/ltfs.conf` | 默认 `tape=sg`、`iosched=unified`、`kmi=none` |
| LTFS 本地覆盖 | `/opt/ltfs/etc/ltfs.conf.local` | 当前只有注释，没有额外生效设置 |
| LTFS 库依赖 | `ldd` 可解析全部依赖 | 包括 `libltfs`、FUSE 2、UUID、XML2、ICU、SNMP 等；应从可复现构建生成清单 |
| 挂载参数 | 前台 `-f`；`devname` 按序列号解析；`sync_type=close`；`umask=022`；`uid=0`、`gid=0` | 索引提交时机、访问身份不能因打包而被隐式改变 |
| LTFS 工作目录 | `/var/lib/fnos-tape-ltfs/work` | 独立于应用目录；一并纳入持久化/恢复方案 |
| 挂载状态文件 | `/var/lib/fnos-tape-ltfs/device.json`、`mount.json` | 运行状态，不应作为新安装静态配置复制 |
| 启动与停止 | wait helper 300 秒；unit 启动超时 330 秒、停止 900 秒；SIGINT、`KillMode=mixed`、`Restart=no` | 保留完成卸载与索引同步的时间；不能套用 Web 容器的短停止窗口 |
| SCSI 工具 | `sg_inq`、`sg_logs`、`sg_read_attr`、`sg_turs`、`sg_start`、`lsscsi`、`mt` | 设备识别、状态、MAM 与受控退带使用 |
| Linux 工具 | systemd/systemctl/systemd-run、journalctl、nsenter、setpriv、flock、mount/umount、fusermount、losetup | 后台任务、日志、隔离、设备/ISO 操作使用；按功能配置 |

本轮没有执行 LTFS 设备枚举或版本命令来打扰活动任务。挂载脚本注释提到 OpenLTFS 2.4.8.4，但本清单不把该注释当作已核实的二进制版本；发布镜像前需要补齐 LTFS 来源、构建版本和校验值。

## 6. 存储、权限和备份

| 位置 | 内容 | 处理方式 |
| --- | --- | --- |
| 应用源码和静态资源 | Python、HTML、JS、第三方许可 | 进入 Git 和镜像；应用代码尽量只读 |
| `staging/` | 上传/导入 payload、sidecar、隐藏批次与事务中间状态 | 可写持久卷；当前普通权限 0770，UID/GID 1000:0；保留来源访问权限 |
| `jobs/` | job spec、进度、暂停点、任务历史、清理 journal、人工复核状态 | 可写持久卷；当前 0750、0:0；升级/恢复时不可当临时文件随意清空 |
| `checksums/` | catalog、文件 SHA-256、介质身份、代际、回读/清理证明、公开目录分享密钥 | 关键可写持久卷；当前 0700、0:0；必须备份 |
| `checksums/.catalog-share-secret` | 打印目录链接的 HMAC 密钥 | 单独识别为秘密；不要上传；恢复时保留可维持旧链接，轮换会撤销旧链接；本轮没有读取其内容 |
| `diagnostics/` | 故障状态及诊断输出 | 私有数据；当前 0700、0:0；实际生产者需另行补齐，主服务读取 `FAULT_STATE` |
| `playback-cache/` | 磁带顺序缓存、私有播放缓存、转码输出等 | 独立可写缓存卷；当前 0700、0:0；无需发布到 Git；仅在无活动会话时按策略回收 |
| `/var/lib/fnos-tape-ltfs/` | LTFS 工作文件和挂载诊断状态 | 工作文件持久保留；状态按真实挂载生命周期重建 |
| `/mnt/tape-ltfs/` | 实际磁带 FUSE 文件系统 | 设备挂载，不能把它当成普通 Docker 空数据卷初始化 |
| `/run/fnos-tape-*` 等 | 锁、维护标志、限权 helper 临时代码、命名空间状态 | 同一运行域共享；重启按实际状态恢复，不打包旧 PID/锁状态 |
| 服务器导入来源 | 用户的磁盘数据 | 只读来源 bind mount，并与允许路径相符；不要复制到镜像 |

这里的权限值来自普通 `stat`，不是 FnOS ACL 全量导出。数据迁移还需检查 ACL、父目录可遍历性、文件系统设备号、inode、原子 rename 和 fsync 语义。

回读证明及清理授权还绑定挂载会话、路径和暂存身份。即使复制了 catalog 和 jobs，跨盘/跨主机迁移也不能声称旧任务与旧清理证明仍可直接继续；应在空闲边界迁移并重新验证，必要时重新回读。不能通过修改证明文件绕过绑定。

`PROOF_HIDDEN_ROOT` 默认从应用目录的第一层推导（现部署为 `/vol2`），用于限制回读环境接触磁盘副本；不是任意缓存路径。未来把代码改到 `/app`、数据放到 `/data` 时，必须连同隔离设计核对，不能机械替换字符串。

## 7. 可选播放配置

| 项目 | 当前值 / 行为 |
| --- | --- |
| 磁盘缓存 | `PLAYBACK_DISK_CACHE=1`、`PLAYBACK_DISK_CACHE_REQUIRED=1`；源码默认均为 0 |
| 缓存容量与保留空间 | 512 GiB 上限、保留 20 GiB |
| 读取粒度 | 8 MiB 分块、64 MiB seek 阈值 |
| 缓存时间 | 空闲 21600 秒（6 小时）、私有缓存最大年龄 172800 秒（48 小时） |
| 播放令牌 | `PLAYBACK_TOKEN_TTL_SECONDS=172800`；这是生命周期参数，不是实际令牌 |
| 内存及 HTTP | 默认内存缓存 128 MiB、stream chunk 256 KiB、socket timeout 300 秒；完整项见索引 |
| 转码 | 默认 `WEB_TRANSCODE=1`；FFmpeg/FFprobe 当前为 `/usr/bin/` 下的 `8.1.1-mediasrv` 构建 |
| GPU | 当前代码硬编码 `h264_nvenc`，观察到 NVIDIA 设备；不是已经支持任意 GPU 后端的通用实现 |
| HLS | 4 秒分片；局域网可用 H.264/HEVC remux，公网路径要求 GPU 转码 |
| 码率 | 公网视频 6.2 Mbps、音频 320 kbps，代码按开销估算强制低于 8 Mbps；局域网视频默认 12 Mbps |
| 音频默认值细节 | `LAN_AUDIO_BITRATE` 原始默认是 256000，但 `max(公网音频, 配置值)` 在当前配置下使实际值为 320000 |
| ISO/BDMV | loop 设备、mount/umount、只读文件系统视图、元数据和准备超时；不需要此功能时应设计明确的功能开关 |

暂存上限与播放缓存上限分别为 1 TiB 和 512 GiB，不是同一个共享总配额；部署前要按所在文件系统的实际可用空间规划。播放缓存与作业目录也需要保留各自的写权限。

## 8. 反向代理与网络清单

- 配置 HTTP 监听、允许 CIDR、管理域名、HTTPS、管理页面和 API 的认证。
- 配置 `TRUSTED_ORIGINS` 和 `PUBLIC_BASE_URL`；两者职责不同，一个控制可信来源，一个生成二维码链接。
- 匿名目录只应放行带分享令牌的 `/catalog/`。管理接口、播放授权等不能因公开目录需求被一并匿名暴露。
- 登记/清理的特定可信代理路径要求 TCP 对端为 loopback，并核对 Host、Origin 等；仅向 CIDR 白名单加一个 Docker 网段不能替代这个条件。
- 部分播放访问范围判断仅在 loopback 代理路径下解释转发地址；不能把旧 README 的“完全不信任 X-Forwarded-*”泛化成当前全部端点行为。
- 代理要支持大文件上传、流式响应、Range/206、HLS 和长连接超时；具体请求体大小、缓冲和超时要与上述配额及客户端实测对齐。
- Docker 网络会改变应用看到的来源地址；需要明确代理是在同一网络命名空间、宿主机还是另一容器，并验证认证/同源/播放路径。

本轮核实了应用侧网络配置，未读取公网代理、FRP、证书及认证提供方配置；其实际部署位置、认证方案和具体超时值仍属于待补充项目。

## 9. Docker 化前必须处理的硬编码和耦合

| 优先级 | 当前问题 | 后续工作 |
| --- | --- | --- |
| P0 | Web 格式化预检和 format worker 使用 `/dev/sg4`、`/dev/nst0`；其他设备发现也包含固定 fallback | 统一按期望序列号识别设备，格式化继续校验双节点身份；增加受控设备配置 |
| P0 | Web、format worker、LTFS 脚本分别保存驱动器序列号，挂载脚本写死 | 单一配置来源；主进程、所有 worker 与挂载服务一致读取 |
| P0 | worker 的 `--setenv` 不完整 | 统一子任务配置传递及启动前校验；特别核对 format/delete |
| P0 | 原生 systemd transient unit、服务名、cgroup/PID 和 mount namespace 身份参与校验 | 先选定宿主机 agent 或容器内任务运行模型；不能直接替换为普通 subprocess |
| P0 | 路径、独立挂载视图和 O_DIRECT 回读证明绑定 | 映射代码、数据、LTFS、`/run` 时保持隔离语义，迁移后重做完整验证 |
| P1 | `APP_DIR`、catalog 默认根、故障文件默认路径和 unit `ReadWritePaths` 分散 | 整理统一的路径结构并区分代码/配置/数据/缓存/runtime |
| P1 | 格式化使用固定 `/usr/local/bin/mkltfs`；nsenter/setpriv/Python 等命令路径固定 | 明确镜像内标准路径，或配置并在启动时检查 |
| P1 | GPU 编码器及选项固定为 NVIDIA NVENC | 提供明确 NVIDIA 部署档；以后再实现 CPU/其他 GPU 后端，不能用环境变量假装已有支持 |
| P1 | 品牌名、封面 `Allen`、公开域名、默认卷名前缀和单驱动器选择存在硬编码 | 发布前脱敏并提取 UI/品牌参数；盘点基线的卷名仍由服务自动生成 |
| P2 | 任务日志保留 30 天、任务配额/超时/队列上限和 HLS 分片长度等为代码常量 | 区分稳定安全合同和可调运维策略，不必把所有常量变为用户配置 |

任务的“是否完整回读、是否自动清理/退带、导入压缩等级、选择哪些文件”等属于**每次操作的业务参数**，保存在请求和任务状态中；当前不应混入全局部署环境变量清单。

### 建议的容器化路线（设计建议，尚未实现）

第一阶段保留宿主机 LTFS 和受控任务执行端，先完成配置统一、源码整理与安装文档。随后再拆分 Web 与宿主机任务 agent，通过受控接口协调磁带操作。这与现有依赖结构较接近，但仍需要接口和进程边界改造，不是只改 compose 文件。

如果选择把 LTFS 和任务执行一起放入容器，就必须另行验证设备映射、FUSE、mount/PID/cgroup 命名空间、systemd、capabilities、seccomp、挂载传播、停机信号和数据卷权限。不能把挂载宿主机整个 `/run`、system bus 或默认 `privileged` 当成已经审查完毕的方案。

Docker 的 bind mount 默认传播模式为 `rprivate`；是否需要 `rslave`/`rshared` 取决于 LTFS 在哪一侧挂载及卸载，宿主机也要具备匹配的传播设置。这个项目必须验证换带/重新挂载后的可见性。[Docker bind mounts 文档](https://docs.docker.com/engine/storage/bind-mounts/)

设备与 Linux capabilities 是独立配置；应按目标功能列出所需设备和权限，再做验证。[Docker 容器运行文档](https://docs.docker.com/engine/containers/run/)

## 10. GitHub 整理清单

应纳入仓库：

- 应用 Python 模块和 worker、全部静态资源、第三方库许可。
- 两个常驻 unit、必要 helper、内核模块配置示例、LTFS 配置示例；脱敏后再复制。
- `.env.example`、配置校验规则、依赖/版本清单、安装/升级/卸载说明。
- 测试与无用户数据的 fixture；区分 Linux 必测项和 macOS 上不适用的验证。
- README、配置清单、备份/恢复文档；选择项目许可证并记录第三方依赖来源和许可。

应排除：真实环境文件、私钥/密码/令牌、catalog 分享密钥、实际 catalog 和媒体文件名、jobs/proof/journal、staging、播放缓存、诊断日志、历史发布备份、临时候选目录以及未经确认可再分发的 vendor 安装包。`.gitignore` 只是防止误加新文件，不能清理已经提交的历史；正式发布前仍需检查待提交内容。

## 11. 后续补齐与验收

- [ ] 确定仓库名、许可证、正式源码布局，选取已部署版本作为起点。
- [ ] 补齐 LTFS 的来源、构建版本、插件/共享库依赖和可复现安装方式。
- [ ] 补齐公网代理/认证/FRP（如有）的脱敏模板与部署位置。
- [ ] 查清诊断/故障文件的生成方及日志轮转策略。
- [ ] 统一硬件和路径配置，并对每类 worker 的实际配置传递做验证。
- [ ] 确定 GPU、ISO、播放是否为独立可选功能；补齐资源需求和停止行为。
- [ ] 在 Linux 测试目标上验证空载启动、设备身份、未知/已知磁带、挂载、归档、独立完整回读、清理、暂停恢复和安全退出。
- [ ] 容器阶段另测重启/换带挂载传播、来源地址、权限限制、磁盘空间不足、校验失败保护和备份恢复。

本轮完成的是配置发现与文档核对；没有执行上述涉及磁带或部署变更的验收操作。
