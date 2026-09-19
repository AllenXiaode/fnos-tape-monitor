# 文件管理约定

## 运行、开发和本地资料

```text
app/                    Python 服务、worker、共用模块
  web/                  HTML 页面和播放器脚本
    vendor/             第三方前端库及许可证
tests/                  按功能组织的 Python 测试
  support.py            测试共用的源码与资源路径
  ui/                   Node.js 前端检查
config/                 可提交的配置示例
deploy/                 宿主机、systemd、LTFS 部署参考
scripts/                开发检查入口
docs/                   配置、设计、当前验证与目录说明
  history/              初始源码指纹和历史验证记录
local/                  本机资料，不进入 Git
  creative/             与磁带应用无关的动画页面
  movie-publisher-cleanup-20260918/  电影整理脚本和资料
outputs/                本机生成结果，不进入 Git
.audit/                 本机历史盘点证据，不进入 Git
```

生产部署只需要递归复制 `app/` 和按实际环境配置的部署文件。测试代码不随应用部署。Python worker 之间有直接导入、按文件路径启动和受限运行时复制关系，本轮保持它们同目录，避免改动磁带任务执行机制。

网页资源改放 `app/web/`，第三方资源和许可证放 `app/web/vendor/`。服务兼容原来的平铺部署结构，`/play`、`/play.js` 等 URL 不变；新部署必须保留 `web/` 子目录结构。

## 测试精简规则

- `test_lan_remux.py`、`test_fmp4_remux.py` 和 `test_force_gpu_fallback.py` 的有效后端测试合并为 `tests/test_transcoding.py`。
- 只有一个容量 worker 场景的 `test_tape_capacity_worker.py` 并入 `tests/test_tape_capacity.py`，继续验证暂停恢复后不会重复扣减容量。
- 删除 GPU 回退中依赖旧 `await attempt.promise` 实现顺序的过时字符串测试；保留 GPU 会话、回退请求和幂等性测试。
- 删除回读 UI 对更新函数调用次数、播放 UI 对局部变量命名的过时约束。保留进度计算、DOM 状态、播放权限和 HTTP 行为检查。
- 被其他测试引用的测试类改为通过模块引用，避免 `unittest` 将引入的类再次收集；实际定义的有效测试继续收集。
- 归档、回读、清理、权限、路径安全及恢复测试继续保留。修复临时路径、任务标识和媒体模拟信息，使默认入口能够执行原先未纳入的目录与播放测试。

执行 `bash scripts/check.sh` 自动发现全部测试，无需维护易过期的测试文件白名单。平台不具备 `O_DIRECT`、`renameat2` 时明确跳过对应检查，并在隔离 Linux 环境补验。

## 后续文件放置

- 新增后端回归放进对应功能测试模块，避免为一个小修复单独增加文件。
- 前端行为检查放入 `tests/ui/`；不要依赖源码变量名、函数出现次数或非必要的文本排列。
- 新增系统适配放进 `deploy/`，不要把本机绝对路径或设备序列号放入公共示例。
- 运行日志、真实配置、媒体、密钥、任务记录和临时资料不能提交。`local/`、`outputs/`、`.audit/` 已在忽略规则中。
- `docs/history/` 是历史证据，保留原始内容；当前验证结果更新到 `docs/validation.md`。

Docker 环境变量示例位于 `deploy/docker/.env.example`，Web 配置的验证与持久化逻辑位于 `app/tape_settings.py`，对应测试为 `tests/test_installation_settings.py`。首次页面为 `app/web/setup.html`，主界面常驻“设置”；共享表单和网页名称逻辑位于 `app/web/settings.js`。
