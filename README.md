# 物流承运商招标调度服务

货主发布运输需求，承运商参与竞标报价，系统根据报价时效和运力评分自动匹配中标方并生成调度指令，衔接电子运单和签收对账。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 关联协议 v2

v1 投递的 `reference` 只是一段编号，消费端无法核验实际运单。v2 在同一受理编号上同时表达三层身份：原编号（`reference`）、运单身份（`waybill_no`）和可签收的交接动作（`handoff_action`，默认「签收交接」）。旧客户端无需改造即可过渡：

- `POST /api/dispatch/migrate`：幂等迁移，可中断后重复执行；返回已领/未领/已送达统计。已送达任务不会重新派发，`GET /api/dispatch/protocol` 查询协议台账。
- v2 投递：`POST /api/dispatch/jobs` 增加可选 `waybill_no`、`handoff_action`；不传则仍按 v1 处理。
- 运单绑定：`POST /api/dispatch/jobs/{id}/bindings`（`worker`、`waybill_no`）。每个投递至多一个绑定，即新旧入口只有一个可执行身份；绑定错运单或运单已属其他投递返回 409，不产生签收资格。
- 签收交接：`POST /api/dispatch/jobs/{id}/handoff`，`Authorization: Bearer <凭证>`。旧租约 token 与新绑定 `bind_token` 均可，交接时读取调度关联凭证核验实际货单并生成回执（`HND-xxxx`）；重复交接返回同一张回执。
- 查询：`GET /api/dispatch/jobs/reference/{reference}` 按原编号找回同一受理编号；`GET /api/dispatch/handoffs?waybill_no=...&reference=...` 按实际货单/原编号查完成交接的那票；`GET /api/dispatch/jobs/{id}/handoff` 查交接回执，旧 `ack` 完成的记录仍可在 `jobs` 中查询。
- `POST /api/dispatch/claim` 支持可选 `waybill_no` 定向领取；同员工重复领取返回同一租约。

```sh
curl -X POST http://127.0.0.1:8000/api/dispatch/migrate
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs/1/bindings -H 'Content-Type: application/json' -d '{"worker":"node-02","waybill_no":"WB-017"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs/1/handoff -H 'Authorization: Bearer <bind_token>' -H 'Content-Type: application/json' -d '{"receiver":"收货方赵"}'
curl 'http://127.0.0.1:8000/api/dispatch/handoffs?waybill_no=WB-017'
```
