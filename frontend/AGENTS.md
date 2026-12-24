# frontend/AGENTS.md — Sub2API 前端工程、新功能徽标与多语言规范

> **前置关联**：涵盖 `frontend/` Vue 3 + TypeScript 规范。谱系、安全红线与提交纪律见 [`../AGENTS.md`](../AGENTS.md) 与 [`../CONTRIBUTING.md`](../CONTRIBUTING.md)。**严禁在源码、夹具或配置中硬编码真实 API Key、JWT 或生产密钥**。

## 1. 环境、`pnpm` 锁文件与嵌入契约

- **技术栈与 Node**：Vue 3.5（`<script setup lang="ts">`）+ TS（`vue-tsc`）+ Vite 5 + Vue Router 4 + Pinia 2 + Tailwind + `vue-i18n` + Vitest；要求 **Node.js `>=22`**（CI Node 22 + `pnpm 9` `NODE_OPTIONS=--max-old-space-size=6144`；Docker 构建 Node 24）。
- **`pnpm` 唯一锁文件纪律**：**严禁 `npm` / `yarn`**（防杂散锁文件或破坏 `pnpm.overrides`）。安装统一跑 `pnpm --dir frontend install --frozen-lockfile`；改 `frontend/package.json`（含 `dependencies`、`devDependencies`、`engines`、`pnpm.overrides`）**必须同提交同步更新 `frontend/pnpm-lock.yaml`**。
- **联调与嵌入产物**：默认端口 `3000`、代理 `http://localhost:8080`（`frontend/vite.config.ts` `VITE_DEV_PORT` / `VITE_DEV_PROXY_TARGET`，**禁指向生产环境**）。`pnpm --dir frontend run build` 嵌入 `backend/internal/web/dist/`（配合 `go build -tags embed`）；保留 `backend/internal/web/dist/.keep` 受跟踪，**严禁提交构建产物**。

## 2. 管理员新功能提示门禁（`NewFeatureBadge`）

按 `CONTRIBUTING.md`（PR `#622`），**新增管理员可见功能、菜单、设置页签或表单项，必须在同一 PR 登记并接入，禁延后补录**：

1. **唯一注册表**：在 `frontend/src/constants/newFeatureNotices.ts` 的 `NEW_FEATURE_NOTICES` 登记唯一语义 ID（如 `'feature-name-v1'` 或 `'feature-name-YYYYMMDD'`；仅 `src/constants/`，**无 `src/config/`**）。
2. **共享与隔离**：**同功能多入口共用同一 `noticeId`**（侧栏、Tab、卡片任一关闭后经管理员级 `localStorage` 同步隐藏）；**跨功能隔离 ID**；Bug 修复、文案/样式微调或重发版**禁轮换 ID**（仅重大变更重提示已关闭管理员时换新 ID 并在 PR 说明）。
3. **文档流排版（`frontend/src/components/common/NewFeatureBadge.vue`）**：传 `noticeId`、`userId`（折叠导航可选 `compact`，见 `frontend/src/components/common/README.md#newfeaturebadgevue`）。须作标题/页签/链接的**常规 flex/文档流平级兄弟节点**，**严禁固定 `padding` + `position: absolute` 悬浮**（关闭留白且不适配 `en`/`zh` 宽度）。
4. **测试与 PR 披露**：PR 列出 `noticeId`、位置与关闭行为；运行/补充 `src/stores/__tests__/newFeatureNotices.spec.ts`、`src/components/common/__tests__/NewFeatureBadge.spec.ts` 及视图单测，覆盖 4 项验收（旧 ID 隐藏、多入口联动关闭、刷新隐藏、新 ID 显示）。

## 3. i18n 对齐、`apiClient` 与管理台防呆

- **i18n 三作用域对齐（`frontend/src/i18n/`）**：支持 `en`、`zh`，按 `core`（公开）、`console`（用户台）、`admin`（`adminLazy`）懒加载（`src/i18n/scopes.ts`）。增改文案在 `src/i18n/locales/en/` 与 `src/i18n/locales/zh/` 对称补齐键与占位符；`build` 首步跑 `pnpm run check:i18n`（`src/i18n/__tests__/localeKeyCompleteness.spec.ts`），缺键即失败。
- **强类型 `apiClient`（`frontend/src/api/`）**：复用 `src/api/client.ts` `apiClient`，在 `src/api/`（`src/api/admin/`）封装函数并在 `src/types/` 定类型（禁组件自建 `axios.create`、裸 `fetch` 或 `any`）；保留拦截器（`Authorization: Bearer`、`tokenRefresh.ts`、时区/语言头、`adminUIRequest.ts` `ADMIN_UI_REQUEST_HEADER`/`USER_UI_REQUEST_HEADER`、面板 `429` `parseRetryAfterSeconds`）。
- **管理台防呆**：账号批量编辑强制单平台边界（禁 OpenAI 与 Antigravity/Gemini 混选覆盖白名单/映射擦除 OpenAI Codex 模型映射）；新增模型或 effort 时同步更新价卡、渠道同步/映射弹窗、分组策略（如 OpenAI Fast 模式）、计费明细与 Vitest。

## 4. 验证命令与截图规范

```bash
pnpm --dir frontend install --frozen-lockfile
pnpm --dir frontend run check:i18n && pnpm --dir frontend run typecheck && pnpm --dir frontend run lint:check
make test-frontend
pnpm --dir frontend exec vitest run src/views/admin/__tests__/AccountsView.bulkEdit.spec.ts && pnpm --dir frontend run test:run
pnpm --dir frontend run build
```

- **截图规范**：UI 改动上传 `en`/`zh` 前后截图至 PR 附件，**严禁将 PR 截图提交入库**（`docs/images/` 仅存长期教程图）。
