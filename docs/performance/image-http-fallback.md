# 生图自动转接

管理员从「系统设置 → 生图转接」打开 `/admin/settings?tab=image-fallback`。适用于 OpenAI 分组的 Images 生成和编辑。主请求仍发给原模型，只有在收到指定的上游 HTTP 错误且尚未交付内容时，网关才向同组的备用 API Key 账号尝试一次。请仅绑定有权接收该组提示词和图片的供应商。

## 配置分组与模型

先在账号管理中创建或选择兼容 Images API 的账号，加入对应分组，确认已启用调度。分组允许源模型和目标模型。备用账号使用目标模型的同名映射。把下面的示例合并到现有配置的 `gateway` 下，替换编号和地址后重新加载服务。密钥保留在账号管理中。

```yaml
gateway:
  image_http_fallback:
    group_id: 10
    account_id: 20
    base_url: "https://provider.example/v1"
    status_codes: [400, 429, 502, 503]
    routes:
      - from: "gpt-image-2.6-flare"
        to: "gpt-image-2.6-flare-超分"
      - from: "gpt-image-2.6-sunburst"
        to: "gpt-image-2.6-sunburst-超分"
      - from: "gpt-image-2.5-flare"
        to: "gpt-image-2.5-flare-超分"
      - from: "gpt-image-2.5-sunburst"
        to: "gpt-image-2.5-sunburst-超分"
```

未配置时不启用。兼容 `image_http_400_fallback`，未设置状态码时沿用 400。两段同时存在时，优先使用 `image_http_fallback`。目标账号 ID、服务地址及模型对由部署配置限定。页面只展示主机名，不能将上传的图片转发到任意输入的网址。

## 日常操作

- 后台通过管理员接口 `GET /api/v1/admin/settings/image-fallback` 获取当前设置。修改总开关、HTTP 状态码或源模型后点击保存。关闭总开关会保留选项。
- `PUT` 到同一路径，发送当前 `group_id`、`account_id`、`enabled`、`status_codes` 和 `models`。启用时必须至少选一个可用状态码和一个源模型。配置保存在现有 settings 表中，以分组和备用账号区分。本机立即更新，其他实例的缓存有效期为 10 秒。
- 该开关只控制额外的供应商转接。关掉某个状态码后，原有的账号调度、限流和错误处理仍生效。只有原生图片请求的上游 HTTP 响应可触发转接。连接中断、本地校验错误、部分出图、200 响应流里的错误和备用账号再次报错不会触发第二次转接。
- 备用请求仍受分组模型权限、密钥账号范围、用户禁用模型、调度资格、并发及本地审核限制。429 和服务端错误仍会进入原账号健康管理。上游返回错误并不保证供方未产生费用，尤其是 502 或 503。网关内部复用一个请求和预留，最终成功结果只执行一次结算。
- 通过运维日志查看 `openai.images.http_fallback`，并在用量记录核对请求模型、上游模型、映射链与扣款。变更供应商、组或映射后请复核配置。

## 回归验证

```sh
cd backend
go test -tags unit,distill -run '^Test(ImageHTTPFallback|ImageFallback|AdminRoutePolicy)' ./internal/handler ./internal/service ./internal/server/routes ./internal/server
cd ../frontend
pnpm exec vitest run src/components/settings/ImageFallbackSettings.spec.ts src/utils/__tests__/settingsSearch.spec.ts src/views/admin/__tests__/SettingsView.spec.ts
```
