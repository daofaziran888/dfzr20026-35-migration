# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 旧投递迁移到业务任务队列

旧入口 `POST /api/dispatch/jobs` 与业务队列 `POST /api/business/dispatch` 共享同一份 SQLite 状态，迁移后任务以业务队列为准。

```sh
# 把旧 deliveries 迁入业务 tasks；同一批次可安全重送
curl -X POST http://127.0.0.1:8000/api/dispatch/migrate \
  -H 'Content-Type: application/json' -d '{"batch":"legacy-deliveries-v1"}'
# 按旧 reference 找回实际业务任务与迁移时领取端
curl http://127.0.0.1:8000/api/dispatch/migrations/RADIO-017
curl 'http://127.0.0.1:8000/api/business/tasks?reference=RADIO-017'
# 回到旧入口（不删除任何历史）
curl -X POST http://127.0.0.1:8000/api/dispatch/migrate/rollback \
  -H 'Content-Type: application/json' -d '{"batch":"legacy-deliveries-v1"}'
```

- 迁移在单事务内同时写入任务、引用链接与迁移快照；崩溃后重送同一批次会复用原任务，不会重复办理。
- 旧客户端可继续用原 token 确认旧租约；新端 `POST /api/business/renew-lease` 续约同一凭证，现场无需丢弃已合法领取的租约。
- 已完成任务不可再次领取；同消息不同 reference 是不同任务，需分别查询、分别续办。
- 回退只切换入口，新端独有记录仍保留在历史与列表中。

