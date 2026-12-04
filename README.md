# 光缆熔接、双向事件测试与波分通路实绩簿

这是使用 Python 3.11+ 标准库和 SQLite 的离线纤路训练站。缆芯、观测、端口和限值均为虚构数据。接续班、测试班和开通班共用一份实绩簿。

## 本地运行

```sh
python3 -B -m fiber_spectrum --help
scratch=$(mktemp -d /tmp/fiber-ledger.XXXXXX)
python3 -B -m fiber_spectrum init --db "$scratch/ledger.sqlite"
python3 -B -m fiber_spectrum rules --db "$scratch/ledger.sqlite"
python3 -B -m fiber_spectrum show --db "$scratch/ledger.sqlite"
python3 -B -m unittest
```

每班都可以在空库运行正常或失败夹具。省略 `--db` 时，命令使用自动清理的临时库。传入 `--db` 可保留结果，供下一班续办。

```sh
python3 -B -m fiber_spectrum splice --fixture normal
python3 -B -m fiber_spectrum trace --fixture failure
python3 -B -m fiber_spectrum spectrum --fixture normal --db "$scratch/spectrum.sqlite"
python3 -B -m fiber_spectrum show --db "$scratch/spectrum.sqlite" --service subscriber
python3 -B -m fiber_spectrum demo --scenario offset-retest
python3 -B -m fiber_spectrum demo --scenario short-tail
python3 -B -m fiber_spectrum demo --scenario last-port
```

演示按分支列出回执和实绩簿。`offset-retest` 展示 9m 错位、重新采集和开通。`short-tail` 展示割接失光、2m 恰好扣完和余长不足后的备用芯改接。`last-port` 展示独立发端争用同一收端、终端收光不足、中间收端过强，以及改用第二条实路后的续办。

## 写入与查询

所有写入子命令使用 `--db PATH --input FILE`。文件内容是单个 JSON 对象。命令退出码 0 表示接收，2 表示输入或业务拒绝，3 表示 SQLite 存储异常。原始采集接收后回执为 `qualification: "unassessed"`。测试轮回执用 `qualified` 和 `eligible` 分别描述配对结果和当前开通资格。

每个请求包含 `event_id` 和非负整数 `minute`。`join`、`cut`、`break`、`capture`、`open`、`restore` 还需要 `physical_key`。重传时复用原键和载荷，成功提交的原回执可按事件键或物理键查询。修正拒绝时提供新的键并用 `retry_of` 指向旧事件，沿用原业务或接续工单。带物理动作的业务拒绝也保留原业务结果。尚未提交的存储失败可以原键再试。

| 命令族 | 子命令及业务字段 |
|---|---|
| `splice` | `core` 用 `core`、`length` 与两项 `ends`（`id`、`site`、`tail`）登记缆芯。`plan` 保存 `work`、`a`、`b` 和可选的 `expected_joint`。`join` 使用 `joint`、`a`、`b`。`cut` 使用 `joint`。`break` 使用 `core` 和从该芯登记的第一端起算的 `distance`。实作可附 `work`。 |
| `splice` | `path` 使用 `path`、`source`、`target`，三者标识命名实路及两端。`candidate` 使用 `candidate`、`source`、`target`、`edges`，候选边包含 `id`、`kind`（`core` 或 `joint`）、`a`、`b`、`length`。 |
| `trace` | `capture` 使用 `capture`、`revision`、`direction`（`forward` 或 `reverse`）、`length`、`source`、`target`、`events`（每项含 `id`、`distance`、`loss`）及 `blind`（区间数组）。`assess` 使用 `round`、`revision`、`forward`、`reverse`。`retest` 追加 `previous`，可省略两个采集键以先暂停资格并登记补测请求。 |
| `spectrum` | `publish` 使用 `version`、`ports`（以端口名为键，各含 `allowed`、`exclusive`）及 `paths`（以路径名为键，值为端口配置数组）。配置项含 `port`、`anchor`、`role`（`tx`、`rx` 或 `through`）、`order`；选填 `loss` 与 `anchor_kind`（`end` 或 `joint`）。`rx` 还需 `limits`。 |
| `spectrum` | `plan` 和 `replan` 使用 `service`、`path`、`version`、`slot`、`transmit`，可附 `ports`、`revision`、`work`。`open` 与 `restore` 使用 `service`，可附 `plan`、`revision`、`round`、`slot`、`port_slots`。`close` 使用 `service`，在 `lit` 状态还需当前 `opening`。 |
| `spectrum` | `open_group` 使用 `members`（至少两项），整组共用一个 `event_id` 与 `physical_key`，原子开通。每项含 `service`、当前签出 `round`、可选的 `plan` 与非空 `slots` 清单；计划槽必须在清单内，其余槽是本次明确授权的临场替代。替代只改变实际占用的槽，整条通路仍用同一槽，计划槽、实路、发射设定和验收依据照旧。 |

例如，初始化后可将下列内容保存到 `$scratch/core.json`，用 `python3 -B -m fiber_spectrum splice core --db "$scratch/ledger.sqlite" --input "$scratch/core.json"` 登记一根芯。

```json
{"event_id":"stock-01","minute":0,"core":"demo-core","length":800,"ends":[{"id":"demo.west","site":"west","tail":2},{"id":"demo.bay","site":"bay","tail":2}]}
```

`show` 支持 `--endpoint`、`--path`、`--revision`、`--round`、`--service`、`--work`、`--key`、`--opening`。`--opening` 可重算某次开通的实路、配对、收光和失光依赖，并查询该业务的当前路径与开通版本。`--before N` 查看提交序号 `N` 之前已可见的记录与状态，如 `show --db PATH --endpoint left.out --before 20`。

## 合成规则与单位

- 距离、裁切和盲区端点均为整数米。每次实接两端各裁 2m，芯长与端余长同步更新。芯长保持正值。熔接边长为零，实切结束其有效区间。
- 反向读数 `r` 换算为 `L−r`，半开盲区 `[a,b)` 在反向归一后为 `[L−b+1,L−a+1)`。双向共同盲米、目标熔接被覆盖或测点落入本方向盲区均要求补测。正反点彼此及各自距目标熔接的误差上限均为 8m。正点、反点和熔接边各自只能进入一个候选组。
- 原始损耗使用带符号整数 mdB。熔接合成损耗为两向平均值，线路传播损耗为每千米 40mdB。2400m 示例的熔接损耗是 70mdB，传播损耗是 96mdB。
- 槽为 0 至 15 的整数。端口使用当前规则版的允许槽和互斥表，同槽恒互斥。收发功率单位为 mdBm。沿路逐段扣除 mdB 损耗，各接收端依据自己的闭区间核定。同里程先计熔接损耗，再按设备次序计入插损和接收读数。示例发端 −4000mdBm，终端设备插损 6mdB，终端收光 −4172mdBm。
- 派生损耗和功率以约分后的 `numerator`、`denominator` 保存并输出。输入禁用浮点数。已生效的变更按 `(minute, seq)` 排列。拓扑、合格测试和占槽采用半开有效区间，同分钟先切后测读取切后状态。迟到输入保留拒绝回执及原始分钟。

## 整组开通

`open_group` 把同一交付窗的多条波分通路当作一笔业务，要么整组同时点亮，要么整组拒绝：

- 每个成员先逐条通过与单路 `open` 完全相同的门槛——当前实路、签出轮未被正常补测封存、按当前实路核定全部收端功率、按设备实际落到的物理端口查当前规则版与占用。任一成员的签出轮已封存，整组都不能亮。
- 槽位核定在实际落账时进行，并把同组其他成员即将占用的槽算进冲突。同槽恒互斥，明列的相邻互斥对也按物理端口判定。即使每条单查都能开，只要找不到让全组同时成立的分配，回执即拒绝（`GROUP_SLOT_CONFLICT`），所有成员仍是待开通，端口上没有这笔新增占用。
- 值班台默认规则在等价分配间保持稳定：成员按申请顺序处理，每个成员取其 `slots` 清单中仍能让后续成员全部落位的最靠前候选，即尽量少动现场预设。回执的 `assignment` 列出每个业务的计划槽与最终实际槽，`members` 给出各自独立的开通实绩编号（`opening`）。
- 成组只约束开通这一刻。成功后每条业务由自己的开通实绩承载，可照常逐条 `close` 停用，或经熔接点实切、断纤进入逐路失光（`dark`）。整组事件只有一个提交序号，`show --before` 看不到只点亮其中一条的中间状态。
- 重开账簿后用原键和原载荷重送，取回原回执；已结束的占用不会因此重新出现。单路开通编号在既有账簿中仍可查、仍可用于原有操作；开通编号改由独立的 `opening_seq` 计数器发放，旧编号保持不变。
