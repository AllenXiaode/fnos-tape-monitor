# 现有环境变量完整索引

Docker 当前配置以 [`.env.example`](../deploy/docker/.env.example) 和 [Docker 说明](../deploy/docker/README.md) 为准。`READ_ONLY=1` 映射为 `TAPE_MONITOR_READ_ONLY=1`，适用于物理写保护的专用读盘实例；容器内部路径固定，宿主机目录通过 Compose bind mount 配置。默认只映射 `HOME_DIR`（home）与 `STAGING_DIR`（暂存盘）两个宿主机目录，均须填写；其他持久化目录由 home 下的子目录承载。下面的 90 项表是当前原生部署参考，不是当前 Docker 配置表。

独立首次配置页 `/setup` 和常驻设置页 `/#settings` 提供网页名称、二维码域名和单文件大小上限。`SITE_NAME` → `TAPE_MONITOR_SITE_NAME`，默认 `FnOS 磁带归档中心`；`PUBLIC_BASE_URL` → `TAPE_MONITOR_PUBLIC_BASE_URL`，默认 `http://BIND_IP:WEB_PORT`；`MAX_FILE_BYTES` → `TAPE_MONITOR_MAX_FILE_BYTES`。页面保存值优先于环境变量默认值，存放在持久化校验目录的 `.installation-settings.json`。修改 Docker 默认变量需要重建容器；页面保存立即用于新操作。已有旧配置的实例升级后直接进入主界面，旧 `/#install` 书签自动转到设置页。


本文记录盘点时的生产基线；初始 GitHub 源码曾将网络默认值收紧为 loopback，并替换域名/序列号。参见历史 [初始版本指纹](history/initial-release-manifest.json)。

基线：2026-09-09 部署源码并补充回带维护配置；**90 个唯一变量，主 Web 进程显式设置 40 个**。源文件位置对应历史 [源码指纹](history/source-manifest.json)。这不是建议用户填写 90 项配置的表单。

“源码默认表达式”是 AST 提取的 `os.environ.get()` 第二个参数；“主进程显式值”来自主服务进程环境，`未设置` 表示由该模块按默认表达式计算。二者都不等于已经完成 `min/max`、类型转换后的最终数值；表中注明主要约束。其他 worker 的进程环境未按此表假定相同。

`APP_DIR` / `JOBS_DIR` 指源码中已解析的相应路径变量；`shutil.which` 依赖运行进程 PATH。所有 `_BYTES` 为字节、`_SECONDS` 为秒、`_BITRATE` 为 bit/s。布尔变量把 `0/false/no/off`（忽略大小写和两端空格）视为关闭。

域名、网段与设备序列号已脱敏：`<LAN_CIDR>`、`<DRIVE_SERIAL>`、`tape.example.com` 均不是应直接照抄的真实部署值。

## 1. 网络与公开目录

| 完整环境变量 | 源码默认表达式 | 主进程显式值 | 用途 / 约束 | 源码位置 |
| --- | --- | --- | --- | --- |
| `TAPE_MONITOR_ALLOWED_NETWORKS` | `'127.0.0.0/8,::1/128,<LAN_CIDR>'` | `127.0.0.0/8,::1/128,<LAN_CIDR>` | 逗号分隔 CIDR；按 TCP 对端限制。 | `tape_monitor.py:104` |
| `TAPE_MONITOR_HOST` | `'0.0.0.0'` | `0.0.0.0` | 监听地址。 | `tape_monitor.py:100` |
| `TAPE_MONITOR_PLAYBACK_LOCAL_HOSTS` | `'localhost,fnos,fnos.local'` | 未设置 | 逗号分隔本地主机名，用于播放范围判断。 | `tape_monitor.py:596` |
| `TAPE_MONITOR_PORT` | `'19092'` | `19092` | HTTP 端口。 | `tape_monitor.py:101` |
| `TAPE_MONITOR_PUBLIC_BASE_URL` | `'https://tape.example.com'` | 未设置 | 公开 catalog/二维码基址。 | `tape_label.py:21` |
| `TAPE_MONITOR_TRUSTED_ORIGINS` | `''` | `https://tape.example.com` | 逗号分隔精确 Origin，不含路径；不能代替认证。 | `tape_monitor.py:110` |

## 2. 路径、设备身份和导入边界

| 完整环境变量 | 源码默认表达式 | 主进程显式值 | 用途 / 约束 | 源码位置 |
| --- | --- | --- | --- | --- |
| `TAPE_MONITOR_APP_DIR` | `'/vol2/1000/APP/tape-monitor'` | `/vol2/1000/APP/tape-monitor` | 代码与静态资源根；不能单独改这一项完成迁移。 | `tape_monitor.py:119`<br>`tape_format_worker.py:17`<br>`tape_archive_worker.py:37`<br>`tape_verify_worker.py:31`<br>`tape_staging_cleanup_worker.py:26`<br>`tape_stage_register_worker.py:30`<br>`tape_folder_import_worker.py:34`<br>`tape_eject_worker.py:18`<br>`tape_reload_worker.py:18`<br>`tape_delete_worker.py:19` |
| `TAPE_MONITOR_CHECKSUM_DIR` | `str(APP_DIR / 'checksums')`<br>`'/vol2/1000/APP/tape-monitor/checksums'` | `/vol2/1000/APP/tape-monitor/checksums` | catalog、证明、分享密钥根；其他模块还有独立固定默认。 | `tape_monitor.py:236`<br>`tape_catalog.py:29`<br>`tape_format_worker.py:20`<br>`tape_archive_worker.py:47`<br>`tape_verify_worker.py:38`<br>`tape_staging_cleanup_worker.py:32`<br>`tape_stage_register_worker.py:34`<br>`tape_folder_import_worker.py:37`<br>`tape_eject_worker.py:23`<br>`tape_delete_worker.py:24` |
| `TAPE_MONITOR_EXPECTED_DRIVE_SERIAL` | `'<DRIVE_SERIAL>'` | `<DRIVE_SERIAL>` | 设备身份，不是磁带介质身份；LTFS helper 仍写死此值。 | `tape_monitor.py:237`<br>`tape_format_worker.py:23` |
| `TAPE_MONITOR_FAULT_STATE` | `'/vol2/1000/APP/tape-monitor/diagnostics/current-fault.json'` | `/vol2/1000/APP/tape-monitor/diagnostics/current-fault.json` | 读取故障 JSON；默认不从 APP_DIR 派生。 | `tape_monitor.py:283` |
| `TAPE_MONITOR_IMPORT_ROOTS` | `'/vol1/1000:/vol2/1000:/vol3/1000'` | 未设置 | Linux 冒号分隔来源根白名单。 | `tape_monitor.py:233` |
| `TAPE_MONITOR_JOBS_DIR` | `str(APP_DIR / 'jobs')` | `/vol2/1000/APP/tape-monitor/jobs` | 任务 spec/state/journal 根。 | `tape_monitor.py:135`<br>`tape_format_worker.py:18`<br>`tape_archive_worker.py:39`<br>`tape_verify_worker.py:34`<br>`tape_staging_cleanup_worker.py:30`<br>`tape_stage_register_worker.py:32`<br>`tape_folder_import_worker.py:36`<br>`tape_eject_worker.py:19`<br>`tape_reload_worker.py:19`<br>`tape_delete_worker.py:20` |
| `TAPE_MONITOR_LTFS_MOUNT` | `'/mnt/tape-ltfs'` | `/mnt/tape-ltfs` | Web 和多数 worker 的磁带挂载点。 | `tape_monitor.py:132`<br>`tape_verify_worker.py:37`<br>`tape_staging_cleanup_worker.py:33`<br>`tape_reload_worker.py:24`<br>`tape_delete_worker.py:23` |
| `TAPE_MONITOR_LTFS_SERVICE` | `'fnos-tape-ltfs.service'` | `fnos-tape-ltfs.service` | 宿主机 LTFS unit 名称。 | `tape_monitor.py:238`<br>`tape_format_worker.py:24`<br>`tape_verify_worker.py:41`<br>`tape_staging_cleanup_worker.py:36`<br>`tape_reload_worker.py:25` |
| `TAPE_MONITOR_MOUNT_DIR` | `'/mnt/tape-ltfs'` | 未设置 | 归档及 Archive 初始化 worker 的挂载点；应与 LTFS_MOUNT 一致。 | `tape_archive_worker.py:40`<br>`tape_archive_root_worker.py:15` |
| `TAPE_MONITOR_STAGING_DIR` | `str(APP_DIR / 'staging')` | `/vol2/1000/APP/tape-monitor/staging` | 磁盘暂存根。 | `tape_monitor.py:128`<br>`tape_archive_worker.py:38`<br>`tape_verify_worker.py:39`<br>`tape_staging_cleanup_worker.py:29`<br>`tape_stage_register_worker.py:31`<br>`tape_folder_import_worker.py:35` |

## 3. 容量、轮询和自动行为

| 完整环境变量 | 源码默认表达式 | 主进程显式值 | 用途 / 约束 | 源码位置 |
| --- | --- | --- | --- | --- |
| `TAPE_MONITOR_AUTO_MOUNT_KNOWN_MEDIA` | `'1'` | 未设置 | 布尔；仅自动挂载符合 catalog 条件的已知带。 | `tape_monitor.py:189` |
| `TAPE_MONITOR_AUTO_MOUNT_RETRY_SECONDS` | `'60'` | 未设置 | 秒；代码最小 15。 | `tape_monitor.py:194` |
| `TAPE_MONITOR_BROWSE_LIMIT` | `'1000'` | `1000` | 单次浏览条目限制。 | `tape_monitor.py:134` |
| `TAPE_MONITOR_CACHE_SECONDS` | `'8'` | `8` | 状态缓存秒数。 | `tape_monitor.py:112` |
| `TAPE_MONITOR_CLEANING_INTERVAL_SECONDS` | `'5'` | 未设置 | 秒；代码最小 2。 | `tape_monitor.py:186` |
| `TAPE_MONITOR_COMMAND_TIMEOUT` | `'5'` | `5` | 通用命令超时秒数，各流程可能另设超时。 | `tape_monitor.py:118` |
| `TAPE_MONITOR_MAX_FILE_BYTES` | `str(800 * 1024 ** 3)` | `858993459200` | 字节；单文件上限。 | `tape_monitor.py:129` |
| `TAPE_MONITOR_MAX_TOTAL_BYTES` | `str(1024 * 1024 ** 3)` | `1099511627776` | 字节；暂存总配额。 | `tape_monitor.py:130` |
| `TAPE_MONITOR_MIN_FREE_BYTES` | `str(10 * 1024 ** 3)` | `10737418240` | 字节；暂存最低空闲。 | `tape_monitor.py:131` |
| `TAPE_MONITOR_PREMOUNT_CACHE_SECONDS` | `'4'` | 未设置 | 挂载前缓存秒数。 | `tape_monitor.py:113` |
| `TAPE_MONITOR_RETENSION_INTERVAL_DAYS` | `'365'` | 未设置 | 回带周期天数；代码限制为 1–3650。 | `tape_maintenance.py:21` |
| `TAPE_MONITOR_RETENSION_WARNING_DAYS` | `'30'` | 未设置 | 提前提醒天数；不能大于回带周期。 | `tape_maintenance.py:25` |

## 4. 锁、helper 和回读隔离

| 完整环境变量 | 源码默认表达式 | 主进程显式值 | 用途 / 约束 | 源码位置 |
| --- | --- | --- | --- | --- |
| `TAPE_MONITOR_ARCHIVE_ROOT_RUNTIME_DIR` | `'/run/fnos-tape-archive-root-runtime'` | 未设置 | 限权 Archive 初始化 helper 的暂存位置。 | `tape_monitor.py:141` |
| `TAPE_MONITOR_MAINTENANCE_FLAG` | `'/run/fnos-tape-monitor.maintenance'` | `/run/fnos-tape-monitor.maintenance` | 维护状态文件。 | `tape_monitor.py:239`<br>`tape_format_worker.py:21`<br>`tape_eject_worker.py:22`<br>`tape_reload_worker.py:23` |
| `TAPE_MONITOR_NAMESPACE_PROBE` | `str(APP_DIR / 'tape_namespace_probe.py')` | 未设置 | 挂载命名空间探测模块。 | `tape_monitor.py:214` |
| `TAPE_MONITOR_OPERATION_LOCK` | `'/run/fnos-tape-operation.lock'` | `/run/fnos-tape-operation.lock` | 磁带操作锁。 | `tape_monitor.py:240`<br>`tape_format_worker.py:22`<br>`tape_archive_worker.py:42`<br>`tape_verify_worker.py:36`<br>`tape_staging_cleanup_worker.py:34`<br>`tape_stage_register_worker.py:36`<br>`tape_folder_import_worker.py:39`<br>`tape_eject_worker.py:21`<br>`tape_reload_worker.py:21`<br>`tape_delete_worker.py:22` |
| `TAPE_MONITOR_PROOF_HIDDEN_ROOT` | `str(_DEFAULT_PROOF_HIDDEN_ROOT)` | 未设置 | 默认是 APP_DIR 的第一层路径；与隔离策略一起配置。 | `tape_monitor.py:228`<br>`tape_verify_worker.py:33`<br>`tape_staging_cleanup_worker.py:28` |
| `TAPE_MONITOR_PROOF_NAMESPACE_RUNTIME` | `str(APP_DIR / 'proof_namespace_runtime.py')` | 未设置 | 独立回读证明运行时模块。 | `tape_monitor.py:218` |
| `TAPE_MONITOR_REGISTER_LOCK` | `'/run/fnos-tape-staging-register.lock'` | 未设置 | 登记任务锁。 | `tape_monitor.py:242`<br>`tape_stage_register_worker.py:35` |
| `TAPE_MONITOR_STAGING_CLEANUP_RUNTIME_DIR` | `'/run/fnos-tape-staging-cleanup-runtime'` | 未设置 | 限权清理 helper 的暂存位置。 | `tape_monitor.py:200` |
| `TAPE_MONITOR_STAGING_OPERATION_LOCK` | `'/run/fnos-tape-staging.lock'` | 未设置 | 暂存协调锁。 | `tape_monitor.py:241`<br>`tape_archive_worker.py:43`<br>`tape_verify_worker.py:40`<br>`tape_staging_cleanup_worker.py:35`<br>`tape_stage_register_worker.py:37`<br>`tape_folder_import_worker.py:40`<br>`tape_reload_worker.py:22` |
| `TAPE_MONITOR_START_LOCK` | `'/run/fnos-tape-start.lock'` | 未设置 | 跨进程任务启动锁。 | `tape_monitor.py:243` |

## 5. 后台 worker 和任务状态

| 完整环境变量 | 源码默认表达式 | 主进程显式值 | 用途 / 约束 | 源码位置 |
| --- | --- | --- | --- | --- |
| `TAPE_MONITOR_ARCHIVE_ROOT_WORKER` | `str(APP_DIR / 'tape_archive_root_worker.py')` | 未设置 | 后台 worker 脚本路径。 | `tape_monitor.py:137` |
| `TAPE_MONITOR_ARCHIVE_WORKER` | `str(APP_DIR / 'tape_archive_worker.py')` | `/vol2/1000/APP/tape-monitor/tape_archive_worker.py` | 后台 worker 脚本路径。 | `tape_monitor.py:136` |
| `TAPE_MONITOR_BATCH_STATE` | `str(JOBS_DIR / 'staging-register-batch-workflow.json')` | 未设置 | 任务状态文件路径。 | `tape_monitor.py:159` |
| `TAPE_MONITOR_CLEANING_STATE` | `str(JOBS_DIR / 'cleaning-use.json')` | 未设置 | 任务状态文件路径。 | `tape_monitor.py:180` |
| `TAPE_MONITOR_DELETE_STATE` | `str(JOBS_DIR / 'tape-delete-v3.json')` | `/vol2/1000/APP/tape-monitor/jobs/tape-delete-v3.json` | 任务状态文件路径。 | `tape_monitor.py:156`<br>`tape_delete_worker.py:21` |
| `TAPE_MONITOR_DELETE_WORKER` | `str(APP_DIR / 'tape_delete_worker.py')` | `/vol2/1000/APP/tape-monitor/tape_delete_worker.py` | 后台 worker 脚本路径。 | `tape_monitor.py:155` |
| `TAPE_MONITOR_EJECT_STATE` | `str(JOBS_DIR / 'tape-eject.json')` | 未设置 | 任务状态文件路径。 | `tape_monitor.py:146`<br>`tape_eject_worker.py:20` |
| `TAPE_MONITOR_EJECT_WORKER` | `str(APP_DIR / 'tape_eject_worker.py')` | `/vol2/1000/APP/tape-monitor/tape_eject_worker.py` | 后台 worker 脚本路径。 | `tape_monitor.py:145` |
| `TAPE_MONITOR_FORMAT_STATE` | `str(JOBS_DIR / 'tape-format.json')` | `/vol2/1000/APP/tape-monitor/jobs/tape-format.json` | 任务状态文件路径。 | `tape_monitor.py:150`<br>`tape_format_worker.py:19` |
| `TAPE_MONITOR_FORMAT_WORKER` | `str(APP_DIR / 'tape_format_worker.py')` | `/vol2/1000/APP/tape-monitor/tape_format_worker.py` | 后台 worker 脚本路径。 | `tape_monitor.py:149` |
| `TAPE_MONITOR_IMPORT_STATE` | `str(JOBS_DIR / 'staging-import.json')` | 未设置 | 任务状态文件路径。 | `tape_monitor.py:171`<br>`tape_folder_import_worker.py:38` |
| `TAPE_MONITOR_IMPORT_WORKER` | `str(APP_DIR / 'tape_folder_import_worker.py')` | 未设置 | 后台 worker 脚本路径。 | `tape_monitor.py:170` |
| `TAPE_MONITOR_REGISTER_STATE` | `str(JOBS_DIR / 'staging-register.json')` | `/vol2/1000/APP/tape-monitor/jobs/staging-register.json` | 任务状态文件路径。 | `tape_monitor.py:158`<br>`tape_stage_register_worker.py:33` |
| `TAPE_MONITOR_REGISTER_WORKER` | `str(APP_DIR / 'tape_stage_register_worker.py')` | `/vol2/1000/APP/tape-monitor/tape_stage_register_worker.py` | 后台 worker 脚本路径。 | `tape_monitor.py:157` |
| `TAPE_MONITOR_STAGING_CLEANUP_STATE` | `str(JOBS_DIR / 'staging-cleanup.json')` | 未设置 | 任务状态文件路径。 | `tape_monitor.py:204`<br>`tape_staging_cleanup_worker.py:31` |
| `TAPE_MONITOR_STAGING_CLEANUP_WORKER` | `str(APP_DIR / 'tape_staging_cleanup_worker.py')` | 未设置 | 后台 worker 脚本路径。 | `tape_monitor.py:196` |
| `TAPE_MONITOR_VERIFY_STATE` | `str(JOBS_DIR / 'tape-verify.json')` | `/vol2/1000/APP/tape-monitor/jobs/tape-verify.json` | 任务状态文件路径。 | `tape_monitor.py:152`<br>`tape_verify_worker.py:35` |
| `TAPE_MONITOR_VERIFY_WORKER` | `str(APP_DIR / 'tape_verify_worker.py')` | `/vol2/1000/APP/tape-monitor/tape_verify_worker.py` | 后台 worker 脚本路径。 | `tape_monitor.py:151` |

## 6. 播放、缓存和 ISO

| 完整环境变量 | 源码默认表达式 | 主进程显式值 | 用途 / 约束 | 源码位置 |
| --- | --- | --- | --- | --- |
| `TAPE_MONITOR_INFUSE_ISO_HEAD_BYTES` | `str(48 * 1024 * 1024)` | 未设置 | 字节；2–64 MiB。 | `tape_monitor.py:437` |
| `TAPE_MONITOR_INFUSE_ISO_READY_BYTES` | `str(1024 * 1024)` | 未设置 | 字节；64 KiB–4 MiB。 | `tape_monitor.py:451` |
| `TAPE_MONITOR_INFUSE_ISO_TAIL_BYTES` | `str(8 * 1024 * 1024)` | 未设置 | 字节；1–16 MiB。 | `tape_monitor.py:444` |
| `TAPE_MONITOR_LOSETUP` | `shutil.which('losetup') or '/usr/sbin/losetup'` | 未设置 | ISO loop 工具路径。 | `tape_monitor.py:417` |
| `TAPE_MONITOR_MOUNT` | `shutil.which('mount') or '/usr/bin/mount'` | 未设置 | ISO mount 工具路径；不是 LTFS_MOUNT。 | `tape_monitor.py:420` |
| `TAPE_MONITOR_PLAYBACK_ACTIVITY_GRACE_SECONDS` | `'30'` | 未设置 | 秒；至少 5。 | `tape_monitor.py:380` |
| `TAPE_MONITOR_PLAYBACK_CACHE_CHUNK_BYTES` | `str(8 * 1024 * 1024)` | `8388608` | 字节；限制为 1–64 MiB。 | `tape_monitor.py:486` |
| `TAPE_MONITOR_PLAYBACK_CACHE_DIR` | `str(APP_DIR / 'playback-cache')` | `/vol2/1000/APP/tape-monitor/playback-cache` | 磁盘缓存路径，需要读写权限。 | `tape_monitor.py:474` |
| `TAPE_MONITOR_PLAYBACK_CACHE_IDLE_SECONDS` | `'21600'` | `21600` | 秒；至少 30。 | `tape_monitor.py:480` |
| `TAPE_MONITOR_PLAYBACK_CACHE_MAX_BYTES` | `str(512 * 1024 ** 3)` | `549755813888` | 字节；代码至少 1 GiB。 | `tape_monitor.py:501` |
| `TAPE_MONITOR_PLAYBACK_CACHE_RESERVE_BYTES` | `str(20 * 1024 ** 3)` | `21474836480` | 字节；代码至少 1 GiB。 | `tape_monitor.py:508` |
| `TAPE_MONITOR_PLAYBACK_CACHE_SEEK_THRESHOLD_BYTES` | `str(64 * 1024 * 1024)` | `67108864` | 字节；至少等于缓存块大小。 | `tape_monitor.py:494` |
| `TAPE_MONITOR_PLAYBACK_DISC_RUNTIME_ROOT` | `'/run'` | 未设置 | 光盘准备运行目录，默认 /run。 | `tape_monitor.py:415` |
| `TAPE_MONITOR_PLAYBACK_DISC_TIMEOUT_SECONDS` | `'900'` | 未设置 | 秒；ISO/光盘准备至少允许 120。 | `tape_monitor.py:406` |
| `TAPE_MONITOR_PLAYBACK_DISK_CACHE` | `'0'` | `1` | 布尔；生产启用，源码默认关闭。 | `tape_monitor.py:468` |
| `TAPE_MONITOR_PLAYBACK_DISK_CACHE_REQUIRED` | `'0'` | `1` | 布尔；生产要求缓存，避免回退为直接读带。 | `tape_monitor.py:471` |
| `TAPE_MONITOR_PLAYBACK_MEMORY_BYTES` | `str(128 * 1024 * 1024)` | 未设置 | 字节；内存缓存 16–512 MiB。 | `tape_monitor.py:458` |
| `TAPE_MONITOR_PLAYBACK_OPEN_RANGE_BYTES` | `str(8 * 1024 * 1024)` | 未设置 | 字节；1–64 MiB。 | `tape_monitor.py:401` |
| `TAPE_MONITOR_PLAYBACK_PREPARE_BYTES` | `str(2 * 1024 * 1024)` | 未设置 | 字节；64 KiB–8 MiB。 | `tape_monitor.py:430` |
| `TAPE_MONITOR_PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS` | `str(48 * 3600)` | `172800` | 秒；至少 300。 | `tape_monitor.py:359` |
| `TAPE_MONITOR_PLAYBACK_SMALL_RANGE_BYTES` | `str(8 * 1024 * 1024)` | 未设置 | 字节；64 KiB–16 MiB。 | `tape_monitor.py:465` |
| `TAPE_MONITOR_PLAYBACK_SOCKET_TIMEOUT_SECONDS` | `'300'` | 未设置 | 秒；至少 30。 | `tape_monitor.py:388` |
| `TAPE_MONITOR_PLAYBACK_STREAM_CHUNK_BYTES` | `str(256 * 1024)` | 未设置 | 字节；64 KiB–1 MiB。 | `tape_monitor.py:394` |
| `TAPE_MONITOR_PLAYBACK_TOKEN_TTL_SECONDS` | `str(PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS)` | `172800` | 秒；最终至少等于私有缓存最大年龄且不少于 300；不是秘密。 | `tape_monitor.py:369` |
| `TAPE_MONITOR_UMOUNT` | `shutil.which('umount') or '/usr/bin/umount'` | 未设置 | ISO umount 工具路径。 | `tape_monitor.py:423` |

## 7. 转码

| 完整环境变量 | 源码默认表达式 | 主进程显式值 | 用途 / 约束 | 源码位置 |
| --- | --- | --- | --- | --- |
| `TAPE_MONITOR_LAN_AUDIO_BITRATE` | `'256000'` | 未设置 | bit/s；不低于公网音频码率且不超过 320,000；当前最终为 320000。 | `tape_monitor.py:573` |
| `TAPE_MONITOR_LAN_VIDEO_BITRATE` | `'12000000'` | 未设置 | bit/s；不低于公网视频码率且不超过 16,000,000。 | `tape_monitor.py:566` |
| `TAPE_MONITOR_PUBLIC_AUDIO_BITRATE` | `'320000'` | 未设置 | bit/s；限制为 64,000–320,000。 | `tape_monitor.py:548` |
| `TAPE_MONITOR_PUBLIC_VIDEO_BITRATE` | `'6200000'` | 未设置 | bit/s；限制为 1,000,000–6,200,000。 | `tape_monitor.py:539` |
| `TAPE_MONITOR_WEB_TRANSCODE` | `'1'` | 未设置 | 布尔；代码默认开启，当前 NVENC。 | `tape_monitor.py:513` |
| `TAPE_MONITOR_WEB_TRANSCODE_FFMPEG` | `shutil.which('ffmpeg') or '/usr/bin/ffmpeg'` | 未设置 | 可执行路径；有属主及不可被组/其他用户写入等检查。 | `tape_monitor.py:516` |
| `TAPE_MONITOR_WEB_TRANSCODE_FFPROBE` | `shutil.which('ffprobe') or '/usr/bin/ffprobe'` | 未设置 | 媒体分析可执行路径；同样有身份/权限检查。 | `tape_monitor.py:520` |
| `TAPE_MONITOR_WEB_TRANSCODE_IDLE_SECONDS` | `'1800'` | 未设置 | 秒；至少 60。 | `tape_monitor.py:526` |
| `TAPE_MONITOR_WEB_TRANSCODE_MAX_SECONDS` | `str(48 * 3600)` | 未设置 | 秒；至少 300。 | `tape_monitor.py:530` |

## 表外的配置边界

- LTFS 挂载脚本、systemd unit/drop-in、模块加载配置、代理/认证和设备权限不在 90 项变量里。
- `tape_reload_worker.py` 的脚本位置、reload 状态文件名等仍由其他路径派生或固定，不能据此假定存在同名环境变量。
- 当前没有统一的 SG/NST 设备、GPU 编码器、日志保留天数、任务超时等环境变量。配置未实现的变量不会自动生效。
- 默认表达式、全部 worker 环境传播、systemd 路径授权和 LTFS helper 应作为一个整体迁移，详见 [配置清单](configuration-checklist.md)。
