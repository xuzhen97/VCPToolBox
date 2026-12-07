# OneRingBridge — OneRing 跨端短期记忆桥

将原生 OneRing（消息预处理器）的短期记忆以 HumanTool 接口暴露给外部 Agent
（如 vcp-agent-studio / Antigravity），实现跨端消息同步。

- 来源：[atmyrx/vcp-agent-studio](https://github.com/atmyrx/vcp-agent-studio) `vcp-plugins/OneRingBridge` (v1.3.0)
- 作者：瑶序@冬竹子（翔）
- 许可：MIT（见同目录 LICENSE）

## 机制

进程内直接 `require` 原生 `../OneRing/OneRingDB.js` 与 `../OneRing/OneRingMemo.js`，
复用 OneRing 的 SQLite 单例连接缓存，零跨进程锁竞争。

## 命令

| command | 说明 |
|---|---|
| `list` | 列出 OneRing 中已有记忆的 Agent |
| `read`  | 读取指定 agentName 的 Memo 摘要与最近消息（`limit` 可选） |
| `record`| 写入一条消息（`agentName` / `role` / `content`，`frontendSource` 默认 Antigravity） |

## 依赖

- 同级目录 `Plugin/OneRing` 必须存在（VCPToolBox 自带）。
