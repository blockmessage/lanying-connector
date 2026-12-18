# 蓝莺连接器 Lanying Connector

将蓝莺IM与其他服务连接起来，可以接收来自蓝莺IM回调服务的消息，与被连接服务如AI引擎交互，并可以将后者的回复发回到蓝莺IM。

蓝莺IM，是由[美信拓扑](https://www.lanyingim.com/)团队研发的新一代即时通讯云服务，SDK设计简单集成方便，服务采用云原生技术和多云架构，私有云也可按月付费。

当前已有模板（欢迎补充&PR）:

1. openai：通过调用[OpenAI API](https://beta.openai.com)来实现一个ChatGPT Chatbot。
2. openai-xiaolan：蓝莺IM中的小蓝AI设置，仅为演示智能客服功能用；

### 网页阅读 / Webpage Reader

读取公开网页正文，帮助 AI 总结内容、提取信息和回答问题。

支持无需登录的网页正文，不支持依赖 JavaScript 加载的内容，不自动加入知识库。

1. 在“创建/导入插件 → 公共插件”中选择“网页阅读 / Webpage Reader”导入；也可以通过“文件导入”上传
   [`read-public-webpage.json`](configs/plugins/read-public-webpage.json)。公共列表需由管理员先完成发布。
2. 将插件绑定到需要读取网页的 Chatbot，确认所选模型支持工具调用，并等待函数索引完成。
   使用 Paige 模板胶囊时，将插件绑定到该胶囊的源 Chatbot。
3. 发送“阅读这个网页，提取主要观点并注明来源：https://example.com/”，将示例地址换成需要阅读的链接。

每应用每自然分钟最多请求 30 次，单次最多返回 24,000 个字符；服务繁忙或调用过于频繁时，请稍后重试。
读取失败或内容截断时，AI 应说明情况。需要登录或动态加载的内容，可直接提供需要分析的文字。

管理员的部署要求、统一发布文案、发布示例和安全边界见[网页阅读插件部署与发布](configs/plugins/README.md)。

### 系统要求

[Python 3.7](https://www.python.org/downloads/)

### 安装与运行

1. 克隆本工程并进入工程目录
   ```bash
   $ cd lanying-connector
   ```

2. 激活虚拟环境

   ```bash
   $ python3 -m venv venv
   $ . venv/bin/activate
   ```

3. 安装依赖

   ```bash
   $ pip install -r requirements.txt
   ```

4. 复制环境变量模板文件，并进行配置

   ```bash
   $ cp .env.example .env
   ```
   其中：
   
   ```LANYING_USER_ID``` 是提供Chatbot服务的用户ID；
   
   ```LANYING_ADMIN_TOKEN``` 是蓝莺IM[管理员Token](https://console.lanyingim.com/#/home/token);
   
   ```LANYING_CONNECTOR_SERVICE``` 选择交互引擎，这里默认是 openai;
   
   ```LANYING_API_ENDPOINT``` 仅私有云需要，是应用所在API服务的地址，可从蓝莺IM控制台"应用信息"页面获取;

   ```LANYING_CONNECTOR_REDIS_SERVER``` redis的地址， 格式如：redis://:@redis:6379/0

   `LANYING_AI_VOICE_SIGNING_KEY` 可选，用于在 AI 助手合成的 MP3 中保存加密的朗读原文。
   用 `openssl rand -hex 32` 生成一次独立密钥，通过密钥管理服务给所有 Connector 节点注入同一值。
   已部署 V1 的节点可沿用原密钥。未配置或不足 32 字节时不写入、不采信文件中的语音标签。

   V2 使用 HKDF-SHA256 派生专用密钥，使用 AES-256-GCM 加密朗读文本，每次生成随机 nonce。
   认证覆盖版本、应用、语言、音频内容和原有 ID3 标签。指定翻译朗读时，保存翻译后用于朗读的文本。
   开头的一行 `[pause]` 不计入原文。支持普通 ID3v2.3 和 v2.4，遇到扩展头等不支持的格式或写入后超过大小限制时原样返回音频。

   AI 助手自动转写和机器人语音转文字会验证标签。应用内有权读取该语音的人可通过自动转写取得完整原文，
   包括合成时可能漏读的字。音频本身仍可正常播放。机器人直接向多模态模型传送音频的路径不变。

   - V2 认证成功时直接还原原文，日志事件为 `voice_transcript_restored`。该步骤不扣转写点数、不占用户月配额。
     应用欠费、服务停用或订阅暂停时，机器人不会回写原文。合成以及后续翻译、回复等模型调用按原规则计费。
     机器人将语音中的 `/reset`、`/reset_prompt` 作为对话内容处理，需发送文本消息才能执行这些命令。
   - V1 验签成功时继续使用已签名的语种调用转写模型。手动指定转写语言时优先按指定语言调用模型。
   - 普通语音、跨应用、转码丢失标签或认证失败时沿用语音识别流程。

   **密钥轮换**时同步更新所有节点。新密钥无法验证旧文件，重新转写时会恢复语音识别。
   旧版节点无法还原 V2 原文。Ratel 会在请求 Connector 前查找转写缓存，同一应用内对相同文件的自动转写
   可能在缓存写入后 24 小时内复用旧结果。相同 `request_id` 的重放也会复用已完成的结果。
   验证时请等所有 Connector 节点更新完成，使用新请求和新合成的语音。

5. 配置服务
   
   如果```LANYING_CONNECTOR_SERVICE```选择了 openai，就对应修改 configs/openai.json 对其进行配置,
   具体配置可参照[OpenAI文档](https://beta.openai.com/docs/api-reference/authentication)。

6. 运行

   ```bash
   $ flask run
   ```
   注：每次重新运行需要激活虚拟环境，别忘了操作第2步。

### Chat Completions 回放验证（新旧协议）

用于回放 `/v1/chat/completions` 的典型场景（旧 `functions/function_call`、新 `tools/tool_calls`、`stream`、`content` list）：

```bash
# 查看内置用例
python3 scripts/replay_chat_completions.py --list

# 执行全部用例
LANYING_CONNECTOR_BASE_URL=http://127.0.0.1:5000 \
LANYING_CONNECTOR_API_KEY='YOUR_BEARER_TOKEN' \
LANYING_CONNECTOR_MODEL='gpt-4o-mini' \
python3 scripts/replay_chat_completions.py

# 只跑单个用例
python3 scripts/replay_chat_completions.py --api-key 'YOUR_BEARER_TOKEN' --only new_tools_stream_forced_tool

# 跑“多 tool_calls 历史链路”专项用例
LANYING_CONNECTOR_BASE_URL=http://127.0.0.1:5000 \
LANYING_CONNECTOR_API_KEY='YOUR_BEARER_TOKEN' \
LANYING_CONNECTOR_MODEL='gpt-4o-mini' \
python3 scripts/replay_chat_completions.py --cases scripts/chat_replay_cases_multi_tools.json
```

### 灰度联调脚本与验收模板

```bash
# 1) 拷贝一份灰度用例模板（按你的业务场景改造）
cp scripts/gray_replay_cases.template.json scripts/gray_replay_cases.json

# 2) 执行灰度联调（自动产出日志到 scripts/reports/）
LANYING_CONNECTOR_BASE_URL='http://127.0.0.1:5000' \
LANYING_CONNECTOR_API_KEY='YOUR_BEARER_TOKEN' \
LANYING_CONNECTOR_MODEL='gpt-4o-mini' \
LANYING_CONNECTOR_GRAY_CASES='scripts/gray_replay_cases.json' \
./scripts/run_gray_validation.sh

# 3) 批量模型灰度（逗号分隔，一次跑完）
LANYING_CONNECTOR_BASE_URL='http://127.0.0.1:5000' \
LANYING_CONNECTOR_API_KEY='YOUR_BEARER_TOKEN' \
LANYING_CONNECTOR_MODELS='gpt-4o-mini,deepseek-chat,claude-3-5-haiku-20241022' \
LANYING_CONNECTOR_GRAY_CASES='scripts/gray_replay_cases.json' \
./scripts/run_gray_validation.sh
```

- 日志文件：`scripts/reports/gray_validation_YYYYMMDD_HHMMSS.log`
- 批量模式会额外输出按模型拆分日志：`scripts/reports/gray_validation_YYYYMMDD_HHMMSS_<model>.log`
- 验收记录模板：`scripts/gray_acceptance_template.md`
- 建议每个厂商灰度批次单独留一份日志与模板记录（便于回溯）

可选：把多次灰度日志汇总成一份 Markdown 报告

```bash
# 汇总全部灰度日志
python3 scripts/summarize_gray_reports.py

# 只汇总最近 5 次，并指定输出文件
python3 scripts/summarize_gray_reports.py --latest 5 --output scripts/reports/gray_summary_latest5.md
```

### 可上线检查清单（Model API 升级）

- 协议兼容：
  - 新请求格式 `tools/tool_choice` 可正常调用；
  - 旧请求格式 `functions/function_call` 仍可调用；
  - `messages[].content` 支持 `str | list`（至少验证 text + image_url 组合）。
- 响应契约：
  - 非流式优先返回 `message.tool_calls`，并使用 `finish_reason=tool_calls`；
  - 流式 `delta.tool_calls[*].function.arguments` 能正确增量拼接；
  - 多 `tool_calls` 在同一轮可顺序执行并继续对话。
- 历史兼容：
  - 旧历史中的 `assistant.function_call` / `role=function` 可被运行时兼容加载；
  - 新历史写入为 `assistant.tool_calls` / `role=tool` 语义。
- 厂商适配：
  - 目标厂商至少覆盖一次工具调用场景（baidu/minimax/azure/claude/aws + openai-like）；
  - 工具调用关闭模型不会错误透传 `tools/tool_choice`。
- 观测与统计：
  - token 统计与配额扣减在 `content=list` 下无异常；
  - 错误日志中能区分厂商响应异常与协议转换异常。

### 回归命令清单

报价实测脚本用 Mistune 校验译文里的 Markdown 链接。在已有 Connector 测试容器中运行脚本前，执行一次 `python -m pip install 'mistune==3.4.0'`。从源码运行报价回归时，使用下面的测试依赖清单。

```bash
# 1) 协议转换与桥接单测
python3 -m unittest tests/test_openai_compat.py
python3 -m unittest tests/test_vendor_protocol_contract.py

# 2) 全量 tests 目录回归
python3 -m pip install -r tests/requirements.txt
python3 -m unittest discover -s tests -p 'test_*.py'

# 3) 关键文件语法检查
python3 -m py_compile \
  services/openai_service.py \
  lanying_openai_compat.py \
  lanying_vendor.py \
  lanying_vendor_openai.py \
  lanying_vendor_aliyun.py \
  lanying_vendor_moonshot.py \
  lanying_vendor_volcengine.py \
  lanying_vendor_siliconflow.py \
  lanying_vendor_zhipuai.py \
  lanying_vendor_deepseek.py \
  lanying_vendor_azure.py \
  lanying_vendor_baidu.py \
  lanying_vendor_minimax.py \
  lanying_vendor_claude.py \
  lanying_vendor_aws.py

# 4) 端到端回放（需服务与 token）
LANYING_CONNECTOR_BASE_URL=http://127.0.0.1:5000 \
LANYING_CONNECTOR_API_KEY='YOUR_BEARER_TOKEN' \
LANYING_CONNECTOR_MODEL='gpt-4o-mini' \
python3 scripts/replay_chat_completions.py
```

服务启动成功，就可以在页面上看到收发消息的基本情况了：[http://127.0.0.1:5000](http://127.0.0.1:5000)，祝玩得开心~🚀


## AI 排障日志

Connector 默认将通过校验的文本消息回调、同步消息、普通 Chatbot 及 AI 助手调用写入
`log/<主机名>/info.log` 和容器标准日志（`kubectl logs`）。本地文件按天轮转，保留 365 份压缩归档，新文件和压缩归档权限为 `0600`。
日志包含对话正文，请限制容器日志和集中采集系统的访问权限。旧独立日志不会迁移或自动删除。
普通 Chatbot 按 IM 消息 ID 查 `"source":"chatbot"` 的记录，`call_id` 区分重试和工具续问。
`requested_model` 是请求模型，`model` 是实际调用模型。流式回复在结束时记录 IM 选中的完整回答、工具调用、耗时及用量（可能为估算值），中断时记录已接收的部分。

AI 助手模型输入含提示词、消息正文和有序前文。OpenAI 和万界聊天适配器记录实际发送的消息角色、输出预算和推理档位。
聊天类工具记录模型回答、`finish_reason` 和解析结果。OpenAI 返回拒答说明时，记录在同一请求的 `model_output.refusal`。
聊天供应商调用失败时，可用同一请求的 `model_error` 查错误类别及可用的上游 HTTP 状态码。转写和朗读也通过 `model_error` 记录上游非 200 状态码。
日志保留普通正文的空白和标点，遮盖可识别的凭据和内嵌媒体。
语音和图片只记文本及元信息。鉴权成功且已取得请求 ID 后，限流、参数校验和执行失败均记录 `assist_error`。
按客户端 `request_id` 查 AI 调用，按 `call_id` 区分步骤，按 `message_id` 查消息。
例如在日志目录执行 `zgrep -hF '<request_id>' info.log*`。
Ratel 缓存命中时不会产生新的 Connector 模型调用记录。
