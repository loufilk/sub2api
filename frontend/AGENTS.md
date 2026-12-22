# frontend/AGENTS.md — Sub2API 前端工程、新功能徽标与多语言规范

> **前置关联阅读**：本文件涵盖 `frontend/` 全部 Vue 3 / TypeScript 工程规范。跨模块仓库谱系、安全红线与提交纪律见根目录 [`../AGENTS.md`](../AGENTS.md)，公开社区贡献细则见 [`../CONTRIBUTING.md`](../CONTRIBUTING.md)。**严禁在前端源码、测试夹具或本地配置中硬编码任何真实 API Key、JWT 或生产节点私有密钥**。

---

## 1. 技术栈、目录结构与构建嵌入契约

- **核心技术栈**：
  - **框架与状态**：Vue `3.5.x`（Composition API + `<script setup lang="ts">`）、TypeScript `~5.6.0`（`vue-tsc`）、Vite `5`、Vue Router `4`、Pinia `2`。
  - **样式与可视化**：Tailwind CSS `3.4`、Chart.js / `vue-chartjs`、`@tanstack/vue-virtual`、`@lobehub/icons`、`driver.js`、`dompurify`。
  - **国际化与测试**：`vue-i18n` `11.4.25` + `@intlify/message-compiler` `11.4.25`、Vitest `2.1` + `@vue/test-utils` + `jsdom`、ESLint `8.57`。
- **Node 与包管理器硬约束**：
  - 运行环境要求 **Node.js `>=22`**（CI 使用 Node.js `22` + `pnpm 9` 并设置 `NODE_OPTIONS=--max-old-space-size=6144`；Docker 前端构建阶段使用 Node.js `24`）。
  - **本地开发与联调**：默认开发端口 `3000`，默认后端代理目标 `http://localhost:8080`（可通过 `frontend/vite.config.ts` 中的 `VITE_DEV_PORT` 与 `VITE_DEV_PROXY_TARGET` 覆盖；禁止指向生产环境）。
  - **单二进制嵌入产物**：`pnpm --dir frontend run build` 产物在生产单二进制构建时嵌入 `backend/internal/web/dist/`（配合 `go build -tags embed`）；注意保持 `backend/internal/web/dist/.keep` 占位文件受 Git 跟踪，切勿误把生成的静态构建产物提交入库。
- **关键源码目录（`frontend/src/`）**：
  - `api/`（及 `api/admin/`）：强类型 Axios HTTP 客户端与领域接口封装。
  - `components/`（含 `components/common/` 通用组件与 `README.md`）、`features/`（按业务域聚合的功能模块，如 `channel-monitor-v2/v3`、`ip-risk`、`security-penalties`、`support-tickets`）、`views/`（`admin/`、`user/`、`auth/` 路由页面）。
  - `constants/`：全局常量与**管理员新功能提示 ID 注册表 `newFeatureNotices.ts`**（注意仓库内只有 `src/constants/`，不存在 `src/config/`）。
  - `i18n/`：按路由作用域懒加载的多语言加载器与 `locales/{en,zh}/` 词典。
  - `stores/`（Pinia 状态）、`router/`、`composables/`、`types/`、`utils/`、`theme/`。

---

## 2. `pnpm` 严格锁文件纪律

1. **唯一包管理器**：前端**只能使用 `pnpm`**，严禁混用 `npm` 或 `yarn`（避免生成 `package-lock.json` / `yarn.lock` 或破坏 `pnpm.overrides` 安全补丁锁定）。
2. **`--frozen-lockfile` 门禁**：安装依赖统一执行 `pnpm --dir frontend install --frozen-lockfile`。任何对 `frontend/package.json`（含 `dependencies`、`devDependencies`、`engines`、`pnpm.overrides`）的修改，**必须在同一提交同步更新并提交 `frontend/pnpm-lock.yaml`**，否则 CI 直接失败。

---

## 3. 管理员新功能提示必选门禁（`NewFeatureBadge`）

根据 `CONTRIBUTING.md`（沿用 PR `#622` 机制），**凡新增管理员可见的功能、导航菜单、设置页签或表单设置项，必须在同一个 PR 中完成登记与接入，严禁留到 Release 后补录**：

1. **唯一登记位置**：在 `frontend/src/constants/newFeatureNotices.ts` 的 `NEW_FEATURE_NOTICES` 中登记稳定、语义化且全局唯一的提示 ID（如 `'feature-name-v1'` 或 `'feature-name-YYYYMMDD'`）。
2. **多入口共享与生命周期规则**：
   - **同功能多入口共用同一 `noticeId`**：侧边栏菜单、顶部 Tab 与具体设置卡片接入同一个 ID，管理员点击任一处关闭后，所有关联入口同步隐藏（持久化于当前浏览器当前管理员账号的 `localStorage`）。
   - **不同功能严格隔离 ID**：不同新功能必须使用不同 ID，避免关闭旧提示时连带隐藏新提示。
   - **禁止无故轮换 ID**：普通 Bug 修复、文案调整、样式优化或重复发版**不更换已有 ID**；仅当确需向已关闭提示的管理员重新公告重大变更时，才登记新 ID 并在 PR 说明原因。
3. **组件接入与排版红线（`frontend/src/components/common/NewFeatureBadge.vue`）**：
   - 传入 `noticeId`、`userId`（当前管理员 ID）及折叠导航可选的 `compact` 属性（详见 `frontend/src/components/common/README.md#newfeaturebadgevue`）。
   - **文档流正常排布**：必须将 `NewFeatureBadge` 作为标题、页签或链接的正常平级兄弟节点放入弹性/常规布局流中；**严禁预留固定 `padding` 后对徽标使用 `position: absolute` 悬浮覆盖**（否则徽标关闭后会留下空白占位，且无法适配中英文不同文案宽度）。
4. **回归测试与 PR 说明**：PR 正文必须列出 `noticeId`、全部展示位置与关闭行为，并补充/运行 `src/stores/__tests__/newFeatureNotices.spec.ts` 与 `src/components/common/__tests__/NewFeatureBadge.spec.ts` 及对应视图测试验证 4 项验收顺序（旧 ID 保持隐藏、多入口联动关闭、刷新后保持隐藏、后续新 ID 正常显示）。

---

## 4. i18n 多语言完整性、强类型 API 客户端与业务防呆

1. **i18n 双语严格对齐与按作用域懒加载（`frontend/src/i18n/`）**：
   - 项目支持 `en` 与 `zh` 两套语言，按路由角色拆分为 `core`（公开页）、`console`（登录用户台）与 `admin`（管理后台 `adminLazy`）三个懒加载作用域（`src/i18n/scopes.ts`）。
   - 新增或修改任何 UI 文案时，**必须同时在 `src/i18n/locales/en/` 与 `src/i18n/locales/zh/` 对应作用域模块中补齐完全对称的键路径与插值占位符**。
   - `pnpm --dir frontend run build` 第一步会自动运行 `pnpm run check:i18n`（`src/i18n/__tests__/localeKeyCompleteness.spec.ts`），任何单侧缺键都会直接阻断构建。
2. **统一强类型 API 客户端（`frontend/src/api/`）**：
   - 所有后端请求必须复用 `src/api/client.ts` 导出的 `apiClient` 并在 `src/api/` 或 `src/api/admin/` 下按领域封装强类型函数，请求/响应类型统一定义在 `src/types/` 或对应 API 模块中（禁止在 `.vue` 组件内裸建 `axios.create` / 裸调未封装 `fetch` 或滥用 `any`）。
   - 保持 `apiClient` 拦截器链路完整（`Authorization: Bearer` 注入、`tokenRefresh.ts` 自动续期、时区/语言头、`adminUIRequest.ts` 的 `ADMIN_UI_REQUEST_HEADER` / `USER_UI_REQUEST_HEADER` 标记，以及面板 `429` `parseRetryAfterSeconds` 解析）。
3. **管理台业务交互防呆**：
   - **禁止跨平台账号混选批量编辑**：账号管理批量编辑 UI 必须遵守单平台边界（严禁允许同时混选 OpenAI 与 Antigravity/Gemini 等不同平台账号批量覆盖白名单/映射，否则会擦除 OpenAI Codex 模型映射）。
   - **新模型前端联动**：接入新模型或推理强度档位（effort）时，模型广场价卡、渠道同步/映射弹窗、分组策略（如 OpenAI Fast 模式开关）与计费明细展示须与后端能力同步并补充定向 Vitest。

---

## 5. 前端本地验证命令与截图规范

从仓库根目录按改动范围执行以下验证：

```bash
# 1. 严格按锁文件安装依赖
pnpm --dir frontend install --frozen-lockfile

# 2. i18n 多语言键完整性检查、TypeScript 类型检查与 ESLint 检查
pnpm --dir frontend run check:i18n
pnpm --dir frontend run typecheck
pnpm --dir frontend run lint:check

# 3. 根 Makefile 关键前端门禁（含 lint + typecheck + FRONTEND_CRITICAL_VITEST 关键用例集）
make test-frontend

# 4. 定向组件/视图单测或全量 Vitest 测试集
pnpm --dir frontend exec vitest run src/views/admin/__tests__/AccountsView.bulkEdit.spec.ts
pnpm --dir frontend run test:run

# 5. 生产构建校验（串联执行 check:i18n && vue-tsc -b && vite build）
pnpm --dir frontend run build
```

- **UI 变更截图规范**：涉及界面布局或交互改动时，准备中英文可复核的前后截图直接上传至 GitHub PR 附件；**严禁将 PR 对比截图提交进源码仓库**（`docs/images/` 仅存放长期复用的教程配图）。
