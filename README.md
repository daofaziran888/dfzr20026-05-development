# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期","target_endpoints":["node-01","node-02"]}'
curl -X POST http://127.0.0.1:8000/api/dispatch/eligibility -H 'Content-Type: application/json' -d '{"worker":"node-01","business_date":"2026-12-07"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01","receipt":"<资格回执令牌>"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

领取前先向 `POST /api/dispatch/eligibility`（或 `POST /api/business/eligibility`）申请接收资格回执：按接收端与业务日检查配额配置中的每日限额与并发上限，任一触顶时回执返回 `eligible=false`，并用 `limit_type`（`daily`/`concurrent`）、`actual_limit`、`limit_used` 等字段指出实际限制。随后把回执中的 `receipt` 令牌放进领取请求；领取会在同一写事务里按当前任务表重新核对实际并发占用，所以同时到达的完成回执与领取请求不会沿用过期快照。

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

配额占用按接收端分别计算：并发占用只数仍在租约有效期内的已领取任务，任务完成或租约过期即释放；每日用量按「接收端 + 业务日 + 任务」记入独立台账，同一任务租约失效后重领不会重复占用日额度，而给不同任务分配租约仍逐笔计入。领取请求可带 `wait_rounds`/`wait_seconds` 短等一轮再取结果：若等待期间同一接收端有任务完成并释放名额，本次请求可获得原本被并发上限挡住的任务。任务可用 `target_endpoints` 声明多个可执行端，同一笔任务只会被一个端领走；期望任务若已被别的端领走，同一请求可改领另一笔合资格任务并消耗自己的名额。

