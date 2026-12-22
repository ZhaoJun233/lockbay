import { useUsageLedger } from "../hooks/useUsageLedger";
import { exactUsageCounts, type UsageSummary } from "../types/usageLedger";
import {
  ChooseWorkspace,
  RequestStatus,
  type SecondaryContext,
  SecondaryStage,
} from "./SecondaryStage";
import { AmountCells, Costs, UsageGoalRow } from "./UsageGoalRow";

function AgentLedger({
  agent,
  byModel,
}: {
  readonly agent: UsageSummary["agent_os"];
  readonly byModel: boolean;
}) {
  const { totals } = agent;
  const exact = exactUsageCounts(totals);
  return (
    <section aria-label="Agent OS Goals 账本">
      <h2>
        Agent OS Goals 账本 <small>当前工作区汇总 · {agent.goals_count} 个 Goal</small>
      </h2>
      <dl className="summary-strip">
        <div>
          <dt>已知 Token</dt>
          <dd>{totals.tokens ?? "未上报"}</dd>
          <dt>
            请求 {totals.requests} · 缺报 {totals.missing_tokens} 笔
          </dt>
          <dt>
            精确 {exact.exact_tokens_count ?? "—"} · 估算 {totals.estimated_tokens_count} · 待结算{" "}
            {totals.pending}
          </dt>
        </div>
        <div>
          <dt>实报费用 · 分币种</dt>
          <dd>
            <Costs usage={totals} />
          </dd>
          <dt>费用缺报 {totals.missing_cost} 笔</dt>
          <dt>
            费用精确 {exact.exact_cost_count ?? "—"} · 估算 {totals.estimated_cost_count}
          </dt>
        </div>
        <div>
          <dt>进程累计执行时长</dt>
          <dd>{agent.process_exec_ms === null ? "未知" : `${agent.process_exec_ms} ms`}</dd>
          <dt>
            覆盖 {agent.execution_measured_goals} · 未覆盖 {agent.execution_unmeasured_goals}
          </dt>
        </div>
        <div>
          <dt>已耗尽预算</dt>
          <dd>{agent.exhausted_count} 个 Goal</dd>
          <dt>仅统计已知用量</dt>
        </div>
      </dl>
      <p title={agent.execution_scope}>
        仅累计当前守护进程内非终态 Goal 的进程时钟，不是墙钟时间。终态 Goal 未覆盖，不跨重启累计。
      </p>
      {(totals.missing_cost > 0 || totals.missing_tokens > 0) && (
        <p className="warning">stdout 路径会过滤零 Token，数据可能缺报，无法保证对账外消费封顶。</p>
      )}
      <div className="secondary-table">
        <table>
          <thead>
            <tr>
              <th>{byModel ? "Provider" : "Goal / 进程"}</th>
              <th>{byModel ? "模型" : "Root 模型 / 时长"}</th>
              <th>Token</th>
              <th>费用</th>
              <th>请求</th>
            </tr>
          </thead>
          <tbody>
            {byModel
              ? agent.by_provider_model.map((group) => (
                  <tr key={JSON.stringify([group.preset_id, group.model_name])}>
                    <td>{group.preset_id === "unknown" ? "未知 / 其他" : group.preset_id}</td>
                    <td>{group.model_name}</td>
                    <AmountCells usage={group.usage} />
                  </tr>
                ))
              : agent.goals.map((goal) => <UsageGoalRow key={goal.goal_id} goal={goal} />)}
          </tbody>
        </table>
      </div>
      {byModel ? (
        <p>按各进程实际预设和模型汇总全部页面，非官方或缺失的模型归入未知。</p>
      ) : (
        !agent.goals.length && <p>本页无 Goal 记录。</p>
      )}
    </section>
  );
}

function TaskLedger({ ledger }: { readonly ledger: UsageSummary["task_ledger"] }) {
  return (
    <section aria-label="手动 PTY 账本">
      <h2>
        手动 PTY · Task 网关账本 <small>独立计量 · {ledger.tasks_count} 个任务</small>
      </h2>
      <p>
        网关租约 {ledger.lease_ms} ms，仅反映 Task；不代表 Goal 在线。在线 {ledger.online_count} ·
        暂停 {ledger.paused_count} · 耗尽 {ledger.exhausted_count}
      </p>
      <div className="secondary-table">
        <table>
          <thead>
            <tr>
              <th>任务</th>
              <th>网关 / 预算</th>
              <th>Token</th>
              <th>费用</th>
              <th>请求</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <th colSpan={2}>全量合计</th>
              <AmountCells usage={ledger.totals} />
            </tr>
            {ledger.tasks.map((task) => (
              <tr key={task.task_id}>
                <td>{task.task_id}</td>
                <td>
                  {task.online ? "在线" : "未在线"}
                  {task.paused && " · 暂停"}
                  {task.exhausted && " · 耗尽"}
                </td>
                <AmountCells usage={task.usage} limits={task.usage_limits} />
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {!ledger.tasks.length && <p>本页无手动任务记录。</p>}
    </section>
  );
}

export function UsageBudgetsPage(props: SecondaryContext) {
  const { request, offset, byModel, setByModel, hasMore, previous, next } = useUsageLedger(
    props.baseUrl,
    props.workspaceId,
  );
  const { data } = request;
  return (
    <SecondaryStage
      title="用量与预算"
      description="两个账本独立统计，分币种展示实报费用。存量限额只读。"
      actions={
        <div className="segments">
          <button type="button" aria-pressed={!byModel} onClick={() => setByModel(false)}>
            按 Goal
          </button>
          <button type="button" aria-pressed={byModel} onClick={() => setByModel(true)}>
            按 Provider / 模型
          </button>
        </div>
      }
    >
      {!props.workspaceId && <ChooseWorkspace {...props} />}
      <RequestStatus request={request} />
      {data && (
        <>
          <AgentLedger agent={data.agent_os} byModel={byModel} />
          <TaskLedger ledger={data.task_ledger} />
          <div className="secondary-tools">
            <button type="button" disabled={request.loading || offset === 0} onClick={previous}>
              上一页
            </button>
            <span>
              第 {Math.floor(offset / data.limit) + 1} 页 · 每个账本最多 {data.limit} 项
            </span>
            <button type="button" disabled={request.loading || !hasMore} onClick={next}>
              下一页
            </button>
            <button type="button" disabled={request.loading} onClick={request.reload}>
              刷新
            </button>
          </div>
        </>
      )}
    </SecondaryStage>
  );
}
