# 离线影视墙

“文件搜索”提供影视墙和文件搜索两种视图。影视墙每页显示 24 部电影，支持片名、年份、盘号、路径搜索，磁带和类型筛选，以及豆瓣评分、IMDb 评分、年份、片名排序。影片详情显示简介、资料来源、所属磁带和文件位置。

`/#movies` 打开影视墙，`/#movies?view=files` 打开原文件搜索；旧 `/#search` 链接自动转到文件搜索。影片详情使用 `/#movies?id=...`。现有设置页和首次配置流程保持可用。

## 数据来源

`GET /api/movies` 从已同步到磁盘的磁带 catalog 生成列表，浏览时不访问 LTFS、不执行设备命令，也不请求外部评分或海报服务。电影名称和年份首先从目录和文件名推断；剧集、花絮及非视频文件会按规则过滤。同一影片可以显示多个磁带位置。

可选资料存放在校验索引目录下，与 SHA-256 校验记录分开：

```text
checksums/movie-library/
  metadata.json
  posters/
    <64 位十六进制文件名>.jpg
```

`metadata.json` 的顶层包含 `movies` 对象和可选 `updated_at`。`movies` 按 `movie_library.inventory()` 返回的电影 `key` 索引，可提供 `title`、`year`、`original_title`、`directors`、`actors`、`genres`、`countries`、`languages`、`release_date`、`runtime`、`synopsis`，以及豆瓣/IMDb 的评分、人数、ID、来源 URL 和更新时间。相同 `douban_id` 的条目合并展示；`kind: "tv"` 可排除误识别的剧集。

海报通过 `poster_file` 引用，支持 jpg、png、webp、avif，文件名必须是 64 位小写十六进制值加扩展名。海报接口只读取本地普通文件，拒绝符号链接、硬链接和超过 4 MiB 的文件。不提供任意路径下载或远程图片代理。

没有补充资料时仍可显示从 catalog 推断的电影和磁带位置；缺失海报、评分和简介显示占位信息。本次同步的是展示代码，不包含线上影片资料、海报或自动抓取工具。

## Docker 持久化

Docker 中资料位于 `${HOME_DIR}/checksums/movie-library/`，由现有 home 映射持久化。无需增加环境变量、目录映射或端口。镜像构建会包含 `movie_library.py`、`web/movies.js` 和 `web/movies.css`；升级源码后需重新构建镜像并安全重建容器。
