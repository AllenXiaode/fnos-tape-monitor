# 初始版本验证记录

日期：2026-09-09。执行环境为本地 macOS、Python 3.12、Node.js；未操作真实磁带，也未修改生产服务。

## 已完成

- Python 应用、worker、helper、测试语法编译通过。
- `scripts/check.sh` 的 19 个 Python 测试模块执行 **362 项：359 通过，3 项按平台跳过，0 失败**。
- 三组静态 UI 检查通过：归档侧栏/容量、回读进度、批量工作流。
- 对照原始源码完成域名、服务器地址、序列号和封面品牌替换；原测试中的大小写域名和局域网地址 fixture 已同步调整。
- 检查发布文件清单、配置示例键名、文档链接和敏感数据排除范围。

## 已知边界

- 这不是全部测试 discovery 通过的声明。旧的 `test_directory_staging.py`、`test_tape_playback.py` 和 `test_force_gpu_fallback.py` 保留在仓库，但不在当前默认检查入口中，后续需继续整理旧 fixture / 前端合同及平台差异。
- `test_force_gpu_fallback.ForceGpuFrontendContractTests.test_frontend_falls_back_for_hls_or_native_codec_rejection_once` 对旧 `play.js` 字符串顺序有假设，当前无法找到对应 `await attempt.promise`。在完整、未脱敏的生产源码副本上同样复现此错误，不是此次源码整理引入。
- 没有纳入与一次性生产操作脚本绑定的 `test_deploy_guard.py`、`test_legacy_boundary_pause.py`，也没有复制这些生产操作脚本或 live 浏览器脚本。
- 尚未在新的 Linux 主机、真实磁带或 Docker 环境上验证安装、设备映射、换带、回读证明恢复与安全停止。
- 首次启动向导和 Docker 封装仍为设计，不能从本地检查通过推断这些功能已经可用。
