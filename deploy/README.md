# 当前部署参考

这些文件用于保存现有原生部署方式，不是自动安装程序。目标环境为有磁带设备访问权限的 Linux 宿主机；FnOS 当前基线使用 Python 3.11、systemd、内核 SCSI tape/generic 驱动和 FUSE 2。

| 文件 | 用途 |
| --- | --- |
| `host/fnos-ltfs-mount.py` | 按驱动器序列号寻找设备并前台运行 LTFS |
| `host/fnos-ltfs-wait.py` | 等待真实挂载就绪 |
| `host/fnos-tape.modules.conf` | 当前 SAS HBA / sg / st 模块示例；须按实际 HBA 调整 |
| `systemd/fnos-tape-monitor.service.example` | 主 unit 与 5 个现有覆盖片段的脱敏组合参考，后面的同名 Environment 值覆盖前面 |
| `systemd/fnos-tape-ltfs.service.example` | LTFS 启停、挂载等待与安全停止参考 |
| `ltfs/ltfs.conf.example`、`ltfs/ltfs.conf.local.example` | 当前 `/opt/ltfs` 插件布局及本地覆盖示例 |

## 新机器适配前提

1. 安装与硬件匹配的驱动、LTFS、sg3_utils、lsscsi、`mt-st`、FUSE 和 systemd / util-linux 工具。回带页会先启用并核验 Linux `st` 的 `can-partitions` 选项，读取两个分区的容量并选择较大的分区执行物理行程；LTFS 构建来源与版本仍需补齐，本仓库不携带安装二进制。
2. 将 `app/` 内容递归复制到选定应用根目录，包含 `web/` 和 `web/vendor/` 子目录；不要复制 `tests/`。现有示例仍使用 `/vol2/1000/APP/tape-monitor`；Python 模块和 worker 的相对位置未变。服务会优先从 `web/` 读取页面，并兼容旧版本静态资源与 worker 同目录的布局。页面 URL 不变。
3. 核对目标驱动器的 sg 和非回卷磁带节点。序列号占位值必须替换；格式化预检和 worker 当前仍固定使用 `/dev/sg4` 与 `/dev/nst0`，换机器前须先适配代码。
4. 同步应用环境、LTFS helper、unit 工作目录和读写白名单。主程序不会自动读取 `.env`，部分 worker 的环境传递也尚未统一。
5. 建立持久数据目录，检查父目录权限及 FnOS ACL。参见 [存储和权限盘点](../docs/configuration-checklist.md)。
6. 先完成无带/只读就绪验证，再在合适测试介质上验证完整流程。

不要在已有活动任务时覆盖服务文件或重启 LTFS。此处没有提供自动执行的安装、格式化或数据迁移脚本。

## 可选媒体功能

播放转码需要 FFmpeg/FFprobe，现有 GPU 命令使用 `h264_nvenc`；ISO 路径还需要 loop、mount/umount 等能力。不启用这些功能时，后续统一配置层应明确关闭对应入口。
