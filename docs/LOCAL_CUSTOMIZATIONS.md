# 本地定制化与上游补丁记录 (Local Customizations & Patches)

本文档是本仓库（Fork）对比上游官方仓库（`ZhuLinsen/daily_stock_analysis`）所做的**全部本地优化、绕开方案（Workarounds）与定制功能**的唯一持久化索引。

> [!IMPORTANT]
> **开发与合并准则**：
> 1. 在开启新会话、进行代码重构或同步上游（Upstream Merge）时，**必须严格对照本文档**，严禁误删或随意精简本地定制逻辑。
> 2. 当上游合并发生代码冲突时，以本文档中的“设计初衷与上游追踪”为准进行冲突判定与决策。
> 3. 若上游后续原生支持了某个临时绕开方案的功能，需对照“移除/下线条件”进行完整验证后再做清理。

---

## 目录索引

- [1. 临时绕开方案 (Upstream Workarounds)](#1-临时绕开方案-upstream-workarounds)
  - [1.1 非 A 股（美股/港股）资金流与风控校准跳过](#11-非-a-股美股港股资金流与风控校准跳过)
  - [1.2 yfinance 日期索引安全提取](#12-yfinance-日期索引安全提取)
  - [1.3 美股大盘复盘统一语言配置](#13-美股大盘复盘统一语言配置)
  - [1.4 LiteLLM / Router 默认超时兜底与全局超时继承](#14-litellm--router-默认超时兜底与全局超时继承)
- [2. 业务策略与分析引擎增强 (Engine & Strategies)](#2-业务策略与分析引擎增强-engine--strategies)
  - [2.1 仓位策略三种风险偏好（稳健/激进/保守）差异化推导与 Schema 支持](#21-仓位策略三种风险偏好稳健激进保守差异化推导与-schema-支持)
  - [2.2 大盘环境防护栏“软化”与徽章提示机制](#22-大盘环境防护栏软化与徽章提示机制)
- [3. 静态看板与数据持久化 (Dashboard & Historical Data)](#3-静态看板与数据持久化-dashboard--historical-data)
  - [3.1 独立静态 Web 看板 (Vue 3 + Tailwind CSS)](#31-独立静态-web-看板-vue-3--tailwind-css)
  - [3.2 非线性多维度综合评分算法](#32-非线性多维度综合评分算法)
  - [3.3 历史评分走势图表与 60 天数据持久化](#33-历史评分走势图表与-60-天数据持久化)
- [4. CI/CD 与自动化部署 (Workflows & Cloudflare Pages)](#4-cicd-与自动化部署-workflows--cloudflare-pages)
  - [4.1 GitHub Actions 交易日跳过标记 (`GITHUB_OUTPUT`)](#41-github-actions-交易日跳过标记-github_output)
  - [4.2 数据库脱敏导出与 Cloudflare Pages 自动部署](#42-数据库脱敏导出与-cloudflare-pages-自动部署)
- [5. 本地定制全景清单速查表](#5-本地定制全景清单速查表)
- [6. 上游同步临时观察点清单 (Upstream Sync Observation Checklist)](#6-上游同步临时观察点清单-upstream-sync-observation-checklist)

---

## 1. 临时绕开方案 (Upstream Workarounds)

### 1.1 非 A 股（美股/港股）资金流与风控校准跳过
* **核心文件**：[`src/analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/analyzer.py) (`stabilize_decision_with_structure` 函数)
* **类型**：`临时绕开`
* **问题背景**：非 A 股市场（美股 / 港股）无 A 股特有的逐笔资金流与大单博弈数据。上游主干在调用风控校准时，会因缺失资金流而将正常的看多/持有决策错误降级。
* **本地实现**：
  ```python
  from src.market_context import detect_market
  if detect_market(result.code) != "cn":
      dashboard["decision_stability"] = {
          "applied": False,
          "reason": "非 A 股市场暂不启用资金流及价格区间风控校准",
          "capital_flow_status": "not_supported",
          ...
      }
      return
  ```
* **上游追踪 / 移除条件**：若上游未来在 `stabilize_decision_with_structure` 中原生支持了海外市场的非资金流降级规则或多市场风控分流，方可评估移除此绕开。

### 1.2 yfinance 日期索引安全提取
* **核心文件**：[`data_provider/yfinance_fetcher.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/data_provider/yfinance_fetcher.py) (`_normalize_data` 函数)
* **类型**：`兼容性修复`
* **问题背景**：新旧版本 `yfinance`（尤其是 0.2.54+）以及不同 pandas 版本下，返回的 DataFrame 索引名称可能是 `Date`、`Datetime`、`None` 或 MultiIndex 列，常规 `df.reset_index()` 加重命名容易导致 `date` 列缺失。
* **本地实现**：
  ```python
  if not isinstance(df.index, pd.RangeIndex):
      df['date'] = df.index
  df = df.reset_index(drop=True)
  ```
* **上游追踪 / 移除条件**：作为长期的防御性代码永久保留，防止三方库升级带来的日线解析故障。

### 1.3 美股大盘复盘统一语言配置
* **核心文件**：[`src/market_analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/market_analyzer.py)
* **类型**：`配置遵循修复`
* **问题背景**：上游早期代码硬编码了 `if self.region == "us": return "en"`，导致配置为中文的用户在分析美股大盘时依然被强制输出英文报告。
* **本地实现**：移除该硬编码判断，统一通过全局 `REPORT_LANGUAGE` 配置决定复盘语言。
* **上游追踪 / 移除条件**：永久生效。

### 1.4 LiteLLM / Router 默认超时兜底与全局超时继承
* **核心文件**：
  - [`src/analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/analyzer.py) (`_init_litellm`, `_dispatch_litellm_completion`, `_call_litellm_impl`)
  - [`src/agent/llm_adapter.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/agent/llm_adapter.py) (`_init_litellm`, `_call_litellm_model`)
  - [`tests/test_litellm_timeout.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/tests/test_litellm_timeout.py)
* **类型**：`防御性修复 / 健壮性增强`
* **问题背景**：
  - LiteLLM 内部默认请求超时为 `litellm.request_timeout = 6000.0` 秒（100 分钟）。
  - 当上游调用 Gemini / OpenAI / Anthropic 等 API 遇到网络异常、服务端单向挂起（例如 Google API 在 `receive_response_headers` 时无响应头且不关闭 TCP 握手）时，若未显式指定 `timeout`，底层 `httpcore` / socket 会在此连接上死等数十分钟。
  - 在 GitHub Actions 或定时任务中，这会导致任务直接运行达到 60 分钟上限被 CI 强制杀掉，无法触发 fallback 模型降级或重试机制。
* **本地实现**：
  1. **全局默认超时绑定**：在 `GeminiAnalyzer` 与 `LLMToolAdapter` 初始化时，将 `litellm.request_timeout` 设置为 `config.generation_backend_timeout_seconds`（默认 60.0s），并在构造 `Router(..., timeout=default_timeout)` 时显式传入。
  2. **单次调用兜底透传**：在 `_call_litellm_impl`、`_dispatch_litellm_completion` 与 `_call_litellm_model` 中，若未指定单次调用的 `timeout`，自动继承 `config.generation_backend_timeout_seconds`。
  3. **自动化测试守卫**：配套 `tests/test_litellm_timeout.py` 验证超时在初始化、单次调用及 Agent 工具调用中的全链路透传。
* **上游追踪 / 移除条件**：防御性代码长期保留。若上游未来在配置加载层统一对所有 LiteLLM / Router 调用强制注入超时控制，可对照上游实现评估合并。

---

## 2. 业务策略与分析引擎增强 (Engine & Strategies)

### 2.1 仓位策略三种风险偏好（稳健/激进/保守）差异化推导与 Schema 支持
* **核心文件**：
  - [`src/agent/risk_override.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/agent/risk_override.py) (`build_risk_style_options`)
  - [`src/analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/analyzer.py) (Prompt 模板与兜底挂载)
  - [`src/schemas/report_schema.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/schemas/report_schema.py) (`RiskStyleItem` 与 `PositionStrategy.styles`)
  - [`tests/test_report_schema.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/tests/test_report_schema.py)
* **类型**：`核心功能增强`
* **设计初衷**：单一的仓位建议无法满足不同交易风格的用户需求。本优化实现了：
  1. **Prompt 引导**：在 Gemini/LLM 分析模板中增加 `styles: {balanced, aggressive, conservative}` 输出字段规范。
  2. **规则引擎兜底**：当模型未输出 styles 结构时，`build_risk_style_options` 会结合个股多空趋势（得分、买卖建议）、关键阻力突破位及止损线，自动演算出三类风险偏好的建议仓位、进场条件、容忍止损点与风控纪律。
  3. **数据契约保障**：Pydantic Schema 完整支持并校验该字段。

### 2.2 大盘环境防护栏“软化”与徽章提示机制
* **核心文件**：[`src/daily_market_context_guardrail.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/daily_market_context_guardrail.py), [`src/market_analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/market_analyzer.py)
* **类型**：`风控体验优化 & 算法校准`
* **设计初衷**：
  - 上游原始防护栏在大盘偏弱时会一刀切重写个股的核心结论和计划，丢失了个股独立的 Alpha 研判逻辑。
  - **大盘打分权重自适应归一化**（`src/market_analyzer.py`）：非 A 股市场（如美股/港股）缺失涨跌家数与涨跌停统计时，避免固定默认 50 分拉低 65% 权重导致大盘永远死锁在 50~58 分的数学死循环，而是动态自适应将权重归一化至可用维度（如指数维度），让美股普涨日正常达到绿灯（≥60分）。
  - **剔除 VIX 波动率对股指平均涨跌幅的污染**（`src/market_analyzer.py`）：在计算“主要指数平均涨跌幅”及大盘综合指数得分时，显式排除 `VIX`/`^VIX`，防止恐慌指数大幅回落（市场避险降温利好）被错误混入股指均值算作大跌，避免误触发 35 分红灯高风险风控。
  - **防风控误杀机制精细化**（`src/daily_market_context_guardrail.py`）：仅在真正发生系统性高风险、退潮（`high_risk`, `market_cooling`）或明确限仓（`low_position_cap`, `position_cap`）时才执行强制软化；普通震荡/温和保守大盘不再一刀切将个股强行抹杀为“观望/52分”，保留个股真实买入建议与评分梯度，由各标的内置的“稳健、激进、保守”三风格仓位策略（`styles`）承担差异化风控职责。
  - 本地优化后：**保留 LLM 原有个股深度研判与策略**，仅对极端追高进行软化约束，并在 dashboard 中显式注入 `market_guardrail_applied = True`，同时保护 `position_strategy.styles` 结构不被冲掉。

---

## 3. 静态看板与数据持久化 (Dashboard & Historical Data)

### 3.1 独立静态 Web 看板 (Vue 3 + Tailwind CSS)
* **核心文件**：[`public/index.html`](file:///c:/Users/Admin/Project/daily_stock_analysis/public/index.html)
* **类型**：`前端应用`
* **设计初衷**：提供一个无需后端复杂服务即可单文件部署、在任意静态托管（如 GitHub Pages / Cloudflare Pages）上运行的精美股票日报看板。
* **特性**：
  - 响应式侧边栏与大盘复盘全景；
  - 股票卡片支持多维度指标展开、阻力支撑区间仪表盘；
  - 风险警报红点与高亮；
  - 交互式切换“稳健 / 激进 / 保守”三种风险偏好策略视图；
  - 核心操作建议徽章底色语义化对齐（买入绿、观望灰、减仓橙、卖出红），防止出现“绿色观望”视觉撕裂；
  - 大盘防护栏生效时的“防护栏软化”状态徽章。

### 3.2 非线性多维度综合评分算法
* **核心文件**：[`public/index.html`](file:///c:/Users/Admin/Project/daily_stock_analysis/public/index.html) & [`export_to_json.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/export_to_json.py)
* **类型**：`算法与排序`
* **设计初衷**：单纯的加权平均无法体现技术形态的决定性作用。本地实现了非线性阶梯综合评分：
  - **空头排列（趋势 ≤ 30）**：趋势一票否决，大幅压低情绪权重（`Trend*0.8 + Sentiment*0.2`），严防抄底被套。
  - **多头排列（趋势 ≥ 60）**：释放情绪弹性（`Trend*0.45 + Sentiment*0.55`），放大催化剂乘数效应，对盘后爆雷高敏。
  - **震荡修复**：平衡分配权重（`Trend*0.55 + Sentiment*0.45`）。
  - 看板默认按该综合得分降序排列，快速聚焦高胜率标的。

### 3.3 历史评分走势图表与 60 天数据持久化
* **核心文件**：[`export_to_json.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/export_to_json.py), [`public/score_history.json`](file:///c:/Users/Admin/Project/daily_stock_analysis/public/score_history.json), [`public/index.html`](file:///c:/Users/Admin/Project/daily_stock_analysis/public/index.html)
* **类型**：`数据服务与可视化`
* **设计初衷**：
  - 每次分析完成后，`export_to_json.py` 自动提炼历史数据，滚动维护每只股票过去 60 天的趋势分、情绪分与综合分；
  - 看板内置 Canvas 图表引擎，点击任意个股即可展示近期评分变动趋势，直观追踪多空形态演变。

---

## 4. CI/CD 与自动化部署 (Workflows & Cloudflare Pages)

### 4.1 GitHub Actions 交易日跳过标记 (`GITHUB_OUTPUT`)
* **核心文件**：
  - [`main.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/main.py)
  - [`.github/workflows/00-daily-analysis.yml`](file:///c:/Users/Admin/Project/daily_stock_analysis/.github/workflows/00-daily-analysis.yml)
* **类型**：`自动化流控`
* **设计初衷**：
  - 当非交易日运行分析跳过时，`main.py` 向 `$GITHUB_OUTPUT` 写入 `skipped=true`（正常执行写入 `skipped=false`）；
  - Workflow 根据 `steps.analysis.outputs.skipped` 决定是否跳过后续的通知推送与 Cloudflare Pages 部署步骤，避免在休市日推送重复或空白报告。

### 4.2 数据库脱敏导出与 Cloudflare Pages 自动部署
* **核心文件**：
  - [`export_to_json.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/export_to_json.py)
  - [`.github/workflows/00-daily-analysis.yml`](file:///c:/Users/Admin/Project/daily_stock_analysis/.github/workflows/00-daily-analysis.yml)
* **类型**：`自动化发布`
* **设计初衷**：
  - 分析结束后运行 `export_to_json.py`，从 SQLite 数据库提取最新 7 天内各标的最新分析结果，剥离 `raw_result`、`news_content` 等冗余文本，输出精简高效的 `public/daily_report.json`；
  - 配合 Cloudflare Wrangler Action (`cloudflare/wrangler-action`)，自动将 `public/` 目录同步部署至 CDN 全球加速节点（需配置 `CLOUDFLARE_API_TOKEN`）。

---

## 5. 本地定制全景清单速查表

| 序号 | 功能 / 补丁名称 | 所属模块 / 文件 | 改动类型 | 是否为临时 Workaround |
| :--- | :--- | :--- | :--- | :--- |
| **1** | 非 A 股跳过资金流风控校准 | `src/analyzer.py` | 算法风控 | 是（待上游完善海外风控） |
| **2** | yfinance 多格式日期索引提取 | `data_provider/yfinance_fetcher.py` | 数据源兼容 | 否（防御性代码长期保留） |
| **3** | 美股大盘复盘遵循中文配置 | `src/market_analyzer.py` | 语言与国际化 | 否（长期保留） |
| **4** | 三种风险风格策略全链路演算 | `src/agent/risk_override.py`, `src/schemas/report_schema.py`, `src/analyzer.py` | 策略与 Schema | 否（核心定制特性） |
| **5** | 大盘环境防护栏软化与徽章 | `src/daily_market_context_guardrail.py` | 风控与交互 | 否（核心定制特性） |
| **6** | Vue 3 + Tailwind 独立静态看板 | `public/index.html` | 前端看板 | 否（独立应用） |
| **7** | 非线性多维度综合评分 | `public/index.html`, `export_to_json.py` | 排序算法 | 否（核心定制特性） |
| **8** | 60 天评分走势持久化与图表 | `export_to_json.py`, `public/score_history.json` | 数据与可视化 | 否（核心定制特性） |
| **9** | 交易日流控与 Cloudflare 部署 | `main.py`, `export_to_json.py`, `.github/workflows/00-daily-analysis.yml` | CI/CD 与部署 | 否（基础设施扩展） |
| **10** | LiteLLM / Router 默认超时兜底与全局超时继承 | `src/analyzer.py`, `src/agent/llm_adapter.py` | 异常防护 / 网络健壮性 | 是（已切换上游原生 HTTPX，观察中） |

---

## 6. 上游同步临时观察点清单 (Upstream Sync Observation Checklist)

> [!NOTE]
> **同步基线**：`upstream/main` (`22b11ea4`, v3.36.0+)
> 以下 4 项在本次上游同步中决定**先采纳上游原生实现**，并在代码中埋入了统一可检索的英文日志标记 **`[UPSTREAM_SYNC_OBSERVE]`**。
> 请在下一次实际运行（本地或 GitHub Actions）后，在日志中检索 `[UPSTREAM_SYNC_OBSERVE]` 逐项核验；全部确认无异常后，可移除对应临时观察日志并将相关历史绕开方案正式标记为下线。

| 编号 | 原本地定制项 | 埋点日志标记 & 位置 | 下次运行验收标准 | 异常处理预案 |
| :--- | :--- | :--- | :--- | :--- |
| **O1** | **1.1 非 A 股资金流风控跳过** | `[UPSTREAM_SYNC_OBSERVE] capital_flow_stability`<br>位置：[`src/analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/analyzer.py) (`stabilize_decision_with_structure`) | 1. 美股（`us`）及 ETF 出现 `flow_reason=not_supported` 时 `flow_not_covered=True` 且 `downgraded=False`，买入结论与评分被保留。<br>2. **重点关注港股（`hk`）**：上游 `_UNCOVERED_CAPITAL_FLOW_MARKETS` 未包含 `hk`，观察港股是否因无资金流源被误降级（`downgraded=True`）。 | 若港股被误降级，在 `src/analyzer.py` 的 `_UNCOVERED_CAPITAL_FLOW_MARKETS` 中追加 `"hk"`。 |
| **O2** | **1.4 LiteLLM / Router 超时兜底** | `[UPSTREAM_SYNC_OBSERVE] analyzer_native_transport_init` / `agent_native_router_init`<br>位置：[`src/analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/analyzer.py)、[`src/agent/llm_adapter.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/agent/llm_adapter.py) | 1. 上游原生 HTTPX + SSE 传输引擎正常初始化并完成整轮分析，无 `litellm` 缺失报错。<br>2. `default_timeout` 正确继承 `GENERATION_BACKEND_TIMEOUT_SECONDS`，无单股长时间挂死拖垮整轮 CI 的情况。 | 若原生引擎某渠道出现挂起或兼容问题，可在 `dispatch_completion` / `src/llm/` 层针对性收紧 `read` 超时或补充兜底。 |
| **O3** | **1.3 美股大盘复盘语言遵循配置** | `[UPSTREAM_SYNC_OBSERVE] market_review_language`<br>位置：[`src/market_analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/market_analyzer.py) (`_build_review_prompt`) | 美股大盘复盘日志输出 `region=us review_language=zh`（在 `REPORT_LANGUAGE=zh` 配置下），且最终复盘报告为中文。 | 若再次被强行切为英文，恢复 `_get_review_language()` 的强制中文覆盖。 |
| **O4** | **2.2 Market Light 排除 VIX 污染** | `[UPSTREAM_SYNC_OBSERVE] market_light_vix_exclusion`<br>位置：[`src/market_analyzer.py`](file:///c:/Users/Admin/Project/daily_stock_analysis/src/market_analyzer.py) (`_build_market_light_scores`) | 当美股指数包含 `VIX`/`^VIX` 时，日志显示 `directional_count < total_indices`（VIX 已被上游 `_get_directional_index_changes` 排除），且本地权重归一化仍正常生效（美股普涨日可正常绿灯）。 | 若上游变更 `_get_directional_index_changes` 过滤规则导致 VIX 混入，恢复本地 `_is_equity_index` 过滤。 |
