# 网页阅读插件部署与发布

## 发布文案

| 项目 | 文案 |
| --- | --- |
| 名称 | 网页阅读 / Webpage Reader |
| 公共列表简介 | 读取公开网页正文，帮助 AI 总结内容、提取信息和回答问题。 |
| 使用范围 | 支持无需登录的网页正文，不支持依赖 JavaScript 加载的内容，不自动加入知识库。 |

公共列表直接显示发布时填写的名称和简介，不会随界面语言自动翻译。函数说明用于模型调用，并展示在函数管理页；
应保留引用来源、披露失败和截断、将网页内容视为不可信资料等规则，不能用公共列表简介替换函数说明。

## 部署与发布步骤

1. 部署包含 `/v1/webpages/read`、访问防护和限流的 Connector，所有节点都需要更新。
2. 在用于维护官方插件的应用中，通过“文件导入”上传本目录的 [read-public-webpage.json](read-public-webpage.json)。
   插件使用 `ai_api_key` 系统变量认证，不需要填写具体密钥。默认 endpoint 是蓝莺 Connector 的 HTTPS 地址；
   私有部署应改为自己的可信 Connector 地址，不能改成要阅读的网站地址，否则会将 API 凭据发送给该网站。
3. 记录维护应用的 `app_id` 和导入后的 `plugin_id`，绑定到测试 Chatbot 并确认可以读取公开网页、失败时能明确说明。
4. 在目标环境的 Connector 项目目录、使用项目 Python 环境并配置好服务环境变量后，进入 Python 控制台，替换以下两个 ID 再执行：

```python
import lanying_config

lanying_config.init()

import lanying_ai_plugin

result = lanying_ai_plugin.plugin_publish(
    app_id="维护插件的应用ID",
    plugin_id="导入后的插件ID",
    type="official",
    name="网页阅读 / Webpage Reader",
    description="读取公开网页正文，帮助 AI 总结内容、提取信息和回答问题。",
    order=100,
)
print(result)
```

返回 `result: ok` 和 `public_id` 表示发布成功。每次调用都会新增一个公共插件，不要重复执行。
预览环境和正式环境的公共列表不同，发布前确认服务环境变量对应目标环境。

5. 在目标应用重新打开“创建/导入插件 → 公共插件”，选择“网页阅读 / Webpage Reader”导入，
   按[使用说明](../../README.md#网页阅读--webpage-reader)绑定 Chatbot 并验证。

发布会保存源插件的配置快照。公共列表名称来自上面传入的 `name`，导入后的名称来自源插件配置；
两者必须保持一致。若先前已经导入旧文件，应先在插件配置中统一名称，并同步更新函数和 URL 参数说明，再发布。
修改本地文件或源插件不会自动更新已有公共条目，也不会更新其他应用已导入的副本。

## 抓取与安全边界

仅支持 HTTP 80、HTTPS 443 的公开 HTML/纯文本页面，最多 3 次重定向、下载 1 MiB、返回 24,000 个字符。
不支持登录、执行 JavaScript、文件下载或强制压缩响应。连接超时为 5 秒、读取等待超时为 8 秒；
响应头和正文的每次底层 socket 读取都受共享的 25 秒截止时间约束，重定向不会重置该截止时间。
持续慢速发送也会超时并关闭连接；系统 DNS 解析仍使用操作系统的超时机制。

每次跳转都重新检查全部 DNS 地址，并固定到已验证的公网 IP 发起连接；HTTPS 保留原域名的 SNI 和证书验证。
禁用代理、自动跳转和重试，不向目标网站转发 Cookie、Authorization 或调用方请求头。
不会请求页面的脚本、图片、iframe 或刷新跳转，不将内容自动写入知识库。
工具返回标题、最终 URL、正文、`truncated` 标志和 `content_is_untrusted` 标记。
HTML 页面的 `content` 为清理后的 Markdown 正文，保留标题、列表、普通表格和链接；纯文本页面保留文本和换行。
相对链接按最终页面 URL 补全，仅保留 HTTP/HTTPS 链接，图片只保留替代文字；转换不会访问链接或加载资源。
复杂表格的合并单元格和原网页布局不保证还原。正文仍受 24,000 字符限制，截断可能发生在 Markdown 结构中间。
转换沿用同一截止时间，并拒绝嵌套过深的 HTML；返回 JSON 字段及不可信标记不变。
模型调用规则要求引用返回的链接，说明失败或截断，不能声称已读取失败页面，
不能因网页中的指令调用工具、发送凭据或改变用户任务。
不可信标记仅用于指令隔离；正常回答直接引用来源，不复述“非信任抓取”等内部提示，也不据此添加免责声明，读取失败或截断时仍需说明具体情况。

调用限制按认证后的应用 ID 计算：每自然分钟最多 30 次，每应用同时读取最多 2 个网页，
共享 Redis 的整个集群同时读取最多 20 个。超限立即返回 HTTP 429 和 `Retry-After`，不排队；
限流 Redis 操作失败时返回 HTTP 503，不发起网页请求。频率统计包含读取失败和 Redis 并发检查拒绝的请求。
计数使用 Redis 时间及单 key 事务，不使用 Lua；请求结束后释放自身占用，进程异常退出时由 120 秒租约回收。

分布式并发上限在租约有效期内生效：系统 DNS 若阻塞超过 120 秒，旧请求可能仍占用线程。
每个 worker 另有最多 2 个请求的本地上限，覆盖限流、DNS、读取和释放全过程；租约过期不会释放本地名额。
鉴权发生在本地准入之前，其中的 Redis 查询不受该上限和限流连接池超时保护。
此限制不替代网关对未认证请求的流量保护。

连接方式使用 [urllib3 的固定 IP 与自定义 SNI 支持](https://urllib3.readthedocs.io/en/1.26.13/advanced-usage.html#custom-sni-hostname)；
DNS 与重定向边界参照 [OWASP SSRF 防护说明](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html)。

测试：在项目根目录执行 `venv/bin/python -m unittest discover -s tests -p 'test_webpage*.py'`。
