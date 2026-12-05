# 采购团队交付目标

仅在采购团队题包被采纳、获准催审/合入或同步题池时读取。本文件承接原手册中的部署标识，不是凭据，也不授予向群外发送消息、合入或改表的权限。执行前用对应 Lark / Codebase Skill 现场核验名称、身份、字段和访问范围。

| 用途 | 当前目标 |
| --- | --- |
| 催审群 | 采购训练数据供给干活 |
| chat_id | oc_49722347221a96e700301c5b7d5ecda7 |
| 审阅人 | 任昊 |
| 审阅人 open_id | ou_0d4e7a5a9769620d1dd90299e1bcfd5d |
| 题池 | [采购&垂直场景提供训练题目池](https://bytedance.larkoffice.com/wiki/SgpawrWnDiDu9JkMU6Rc1z4QnWT) |
| base_token | YAmkb8zqBa3h8As1s60cl4WJnBf |
| table_id | tblfxi8U8LNVDHLV |

## 审阅与合入

CI 全绿且在预批准范围内，向上述群发送 MR 链接、改动摘要和 CI 状态，并 @ 已核验的审阅人。通过 `bytedcli codebase mr status` 以 30–60 秒间隔跟进，Review: passed 且 Mergeable: true 后按授权合入；依赖顺序为 CLI main → Mock main → RL main。未获授权或审阅未通过不能代批。

## 题池同步

RL 题包合入后按真实表结构同步：题号、标题、题面、Workflow、三级品类、Rubric 条数、强弱模型得分、passrate、平均步骤数、题包链接与状态。历史步骤数字段名为“gpt 6.1 sol 模型步骤”和“Seed 7B 模型步骤数”，使用前读取 schema 并确认当前模型映射，不能仅凭旧字段名误填。

按题号/题包标识查重再更新，完成后回读逐项核验无漏列、无重复。表 token 仅为资源定位符；API Key、用户访问 Token、飞书应用 Secret 等授权材料不得写入本文件。
