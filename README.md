# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 校验报告发布

`POST /api/pipeline/publish`（或 `/api/pipeline/run-task`）以“发布回执”为锚点发布报告：

- 报告、异常明细、任务进度在同一事务中落库；发布中的报告与明细对外不可见，也无法导出。
- 发布回执单独持久化（`/api/receipt`、`/api/pipeline/publish/receipt`），冻结本次规则执行结果。
- 发布请求编号 `request_key` 是幂等键：重复提交取回原回执，不重复写异常明细。
- `POST /api/pipeline/publish/resume` 用原回执续办中断的发布，只读冻结结果（中断期间调整阈值不会改写已算出的失败依据）。
- `GET /api/pipeline/report-check` 返回报告、明细、进度逐项核对结果，三处一致才 `reviewable`。
- `POST /api/pipeline/publish/revoke` 用同一回执撤销；原报告与明细仍可按报告编号回查，但导出排除。
- `POST /api/pipeline/publish/replace` 从有效执行结果发起替代发布，报告记录被撤销的回执编号。

一行同时违反多条规则时，失败行数只计一行，异常明细按规则逐条保留。

