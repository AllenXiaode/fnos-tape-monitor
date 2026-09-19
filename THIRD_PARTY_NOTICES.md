# Third-party notices

以下前端资源从当前部署版本原样收录，未重新压缩或改写。相应许可文件与源文件一起保留。

| 组件 | 版本 / 来源 | 许可及仓库文件 |
| --- | --- | --- |
| ArtPlayer | 5.4.0；资源头部及部署许可文件标注；[上游](https://github.com/zhw2590582/ArtPlayer) | MIT；[许可](app/web/vendor/artplayer.LICENSE.txt)，`app/web/vendor/artplayer.js` |
| HLS.js | 1.7.2；资源内版本常量标注；[上游](https://github.com/video-dev/hls.js) | Apache-2.0；[部署版权说明](app/web/vendor/hls.LICENSE.txt)、[完整许可](app/web/vendor/Apache-2.0.txt)，`app/web/vendor/hls.min.js` |
| QRCode generator | Kazuhiko Arase；[上游](https://github.com/kazuhikoarase/qrcode-generator) | MIT；[许可](app/web/vendor/qrcode-LICENSE.txt)，`app/web/vendor/qrcode.js`、`app/web/vendor/qrcode_UTF8.js` |

仓库不包含 LTFS、FFmpeg、驱动或系统工具二进制，也不包含 IBM vendor 安装包。Docker 构建定义和补丁位于 `deploy/docker/`：

- OpenLTFS 从 [上游源码](https://github.com/LinearTapeFileSystem/ltfs) 的固定提交 `7d0de7c0a71296353160f4c5bc082fec9af04e5c` 编译，构建步骤见 `Dockerfile`。应用 `ltfs-protected-read.patch`，仅用于经过限定检查的物理写保护读取。镜像在 `/opt/ltfs/share/licenses/ltfs/` 保留上游 `LICENSE`、`NOTICES`、源码提交和补丁。
- FFmpeg、FUSE、systemd、sg3-utils、mt-st 等由 Debian Bookworm 软件源安装，其软件包许可保留在镜像的 `/usr/share/doc/`。Python 基础镜像为 `python:3.12-slim-bookworm`。

以上记录说明构建来源；尚未在 GitHub 发布预构建容器镜像。
