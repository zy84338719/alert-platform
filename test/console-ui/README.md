# 控制台浏览器测试（test-only）

给 `internal/adapter/inbound/http/console/app.js` 建的最小浏览器测试。**只用于测试**：
发布的控制台仍然是零依赖静态文件，由 `go:embed` 原样打进二进制，没有构建步骤。
这里引入的 node 工程不会进入镜像，也不参与 `make build`。

## 为什么用桩 API

浏览器测试必须能在 CI 里跑：没有集群、没有令牌、没有外网。所以：

- **页面文件是真的** —— `index.html` / `app.js` / `theme.js` / `style.css` 每次请求从
  `internal/adapter/inbound/http/console/` 现读，测的是将要发布的那份代码；
- **API 是桩，但会校验令牌** —— `harness.mjs` 起一个本地 HTTP 服务，按路径返回平台信封
  `{code,data,message}` 的固定数据，支持把任意路径切成 `fail`（500）或 `empty`（结构不变、
  数组清空）；除 `/version` 外都要求 `Bearer <TEST_TOKEN>`，否则 401。这样登录失败分支
  才能被真正测到，而不是桩无条件放行。
- **登录走真实表单** —— 每个用例先 `fill` 令牌框、点「登录」，等页头出现"已登录"再继续；
  没有任何地方直接往 `sessionStorage` 写令牌。

`/console` 响应带**与生产完全一致的 CSP**（`script-src 'self'; style-src 'self'` …）。
这样一来，谁再把逻辑写成内联 `<script>` 或内联 `style`，测试环境会和线上一样静默失效——
`styles that used to be inline still apply under the real CSP` 这条就是守着它的。

## 目录

```
test/console-ui/
  harness.mjs        静态服务 + 桩 API + 浏览器启动/导航助手
  fixtures.mjs       与真实 DTO 同形的固定数据（含 200 条通知，用于虚拟列表）
  degrade.test.mjs   12 条用例：各视图按块降级 + 虚拟列表 + CSP 样式回归
  package.json       唯一依赖 playwright-core（无 postinstall 下载）
```

## 本地运行

```bash
cd test/console-ui
npm ci                 # 只装 playwright-core
npm test               # node --test
```

浏览器来自 `playwright-core` 的缓存目录（`~/Library/Caches/ms-playwright/chromium-<rev>`），
`playwright-core@1.65.2` 对应 **chromium 1255**。想用系统浏览器就设 `CHROME_PATH`。

## 覆盖的路径

| 用例 | 断言的核心行为 |
|---|---|
| home 全通 | 5 张 KPI 都是真实值 |
| home 单接口 500 | 该块显示"接口不可用"，其余 KPI 不变，无整页"加载失败" |
| system / edge 挂 | 来源清单仍在（按内容断言），Edge 块报错 |
| system / sources 挂 | 来源块报错，Edge 卡仍在 |
| edges / edge 挂 | 表格仍在 + 横幅 |
| edges / sources 挂 | **整页显式报错**（没有替代内容，必须失败而非装作正常） |
| routes / channels 挂 | 路由列表仍在，下拉说明"渠道列表不可用" |
| quality / noise 挂 | 日滚存仍在，降噪块报错 |
| governance | 接口 500 显示"列表不可用"，真正为空才显示"当前没有可查" |
| alertDetail / transitions 挂 | 告警本体正常，时间线报错 |
| 虚拟列表 | 200 条只渲染窗口内的行，滚到底能取到第 200 条 |
| CSP 样式 | `.cell-msg` 的 `white-space` 仍是 `nowrap`（class 生效） |
| 登录 · 空提交 | 只提示"输入框是空的"，**一个 API 请求都不发**，也不写存储 |
| 登录 · 错令牌（48 位） | 401 错误 + "本次提交 48 位"，且不落盘 |
| 登录 · 短令牌 | 报出实际位数（"本次提交 3 位"） |
| 登录 · 成功 | 显示"已登录"、写入 sessionStorage，**刷新后仍登录**并能打开视图 |
| 登录 · 令牌到达 API | 桩记录到的 Bearer 长度是 48，且登录后授权计数增加 |
| 主题 · 无存储偏好 | OS 深色→`dark`、OS 浅色→`light`（守住内联脚本被 CSP 丢弃那次回归） |
| 主题 · 显式选择 | 点切换后 `localStorage` 落盘，刷新仍是深色（存储优先于 OS） |
| 轮询 · 健康 | 推进时钟一个周期后「更新于」前进，绿点亮 |
| 轮询 · 故障→恢复 | 全失败时「刷新失败 · 上次成功 hh:mm:ss」且绿点熄灭；恢复后自动回到「更新于」 |
| 动作 · 7 个 data-act 按钮 | 撤销静默／停用路由／渠道启停／灰度预览·回滚·转正／重算昨日，逐个点击并要求请求真的到达 API |
| 写操作失败 · 路由创建 | 必须弹「创建失败」且不跳走（原先是未捕获拒绝，点了没反应） |
| 写操作失败 · 渠道启停 | 必须弹「更新失败」 |

> 轮询相关的用例用 `page.clock` 冻结时间后 `fastForward` 推进一个周期，避免真的等 30 秒。
> 冻结时钟后 Playwright 的 `waitFor*` 会在页面内轮询而卡住，所以这些用例改为在 Node 侧
> 轮询 + `evaluate` 读 DOM；并且视图要在 `clock.install()` 之后重新渲染一次，否则它的
> `setInterval` 建在打补丁之前，`fastForward` 推不动它。

## 怎么证明测试是有效的

把行为改回坏的，测试必须红。已用两处变异验证过：

| 变异 | 结果 |
|---|---|
| `views.system` 的 `settle()` 换回裸 `api()` | `system: edge down keeps the source inventory` 变红 |
| 删掉 `.cell-msg` 的 `white-space: nowrap` | `styles that used to be inline …` 变红 |
| `api()` 不再因 401 抛错 | `login: a wrong 48-hex token is rejected …` 变红 |
| `setWho()` 不再写 sessionStorage | `login: the accepted token logs in and survives a reload` 变红 |
| 主题脚本改回内联（CSP 会丢弃） | **两条**主题用例同时变红 |
| `stampRefreshFailed` 退回只写"刷新失败" | `auto-refresh: a failing poll keeps the last success time …` 变红 |
| 某个动作改回内联 `onclick` | Go 的 `TestNoInlineEventHandlers` 变红，浏览器用例也变红 |
| 去掉 `toggleChannel` 的 `try/catch` | `channels: a failed toggle reports the failure` 变红 |

还原后 34 条全绿，且发布件与备份字节一致。

## CI

`.github/workflows/contract-ci.yml` 的 `console-ui` job：`npm ci` → 装 chromium → `npm test`。
`playwright-core` 不自带浏览器，所以用 `npx -y playwright@1.65.2 install --with-deps chromium`
装同一版本对应的 chromium；**两个版本号必须一起改**，否则会去下另一份内核。

## 不覆盖什么

- 像素/布局回归（这是 DOM 行为测试，不是视觉回归）；
- 真实后端契约（那是 Go 侧的 IDL + 契约测试）；
- 真实凭据（测试用一个桩认可的假令牌走完整表单路径，不需要平台令牌）。
