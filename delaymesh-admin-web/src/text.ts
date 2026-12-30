// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import type { Problem } from "./api/client";

/** All texts of the console. The type of the English ones applies to every other language. */
const en = {
  title: "DelayMesh",
  none: "—",
  loading: "Loading…",
  close: "Close",
  back: "Back",
  retry: "Try again",
  updatedAt: "Last update:",
  navigation: {
    label: "Pages",
    messages: "Messages",
    timeWheels: "Time wheels",
    cluster: "Cluster",
  },
  messages: (count: number) => (count === 1 ? "1 message" : `${count} messages`),

  token: {
    title: "Token of the admin API",
    explanation:
      "The server requires one of the tokens in DELAYMESH_ADMIN_TOKENS. It is kept until this tab is closed.",
    label: "Token",
    submit: "Continue",
    invalid: "A token consists of visible ASCII characters, without space.",
  },

  problem: {
    title: "The data could not be loaded",
    unreadable: "The answer does not come from DelayMesh, or is incomplete.",
    timeout: "The server has not answered in time.",
    network: "The server cannot be reached.",
  },

  filter: {
    label: "Filters",
    from: "Due from",
    to: "Due before",
    status: "Status",
    sinkType: "Sink type",
    businessTag: "Business tag",
    limit: "Per page",
    all: "All",
    search: "Search",
    open: "Open a message by its ID",
    rangeHint: "Without times: messages due in the past 24 hours and in the next 24 hours.",
    errors: {
      format: "Enter times that exist, as YYYY-MM-DD HH:mm:ss.",
      incomplete: "Enter both times, or none.",
      order: "The first time has to be before the second one.",
      span: "There can be at most 7 days between the times.",
    },
  },

  list: {
    label: "Messages",
    delayHint: "New messages can appear in this list a moment later.",
    continueHint: "Nothing has been found so far. Go to the next page to continue the search.",
    empty: "No messages.",
    unsupported:
      "The storage plugin of the server does not support lists of messages. A message can still be opened by its ID.",
    select: (id: string) => `Select ${id}`,
    selected: (count: number) => `${count} selected`,
    page: (page: number) => `Page ${page}`,
    previous: "Previous page",
    next: "Next page",
  },

  message: {
    id: "Message ID",
    status: "Status",
    sinkType: "Sink type",
    businessTag: "Business tag",
    createdAt: "Created",
    deliverAt: "Due",
    nextAttemptAt: "Next delivery due",
    deliveredAt: "Delivered",
    retryCount: "Retries",
    lastError: "Last error",
    actions: "Actions",
    notFound: "This message does not exist, or its retention time is over.",
  },

  attempts: {
    title: "Most recent deliveries",
    number: "Delivery",
    startedAt: "Started",
    finishedAt: "Finished",
    result: "Result",
    duration: "Duration",
    error: "Error",
    empty: "This message has not been delivered yet.",
    unsupported: "The storage plugin of the server does not support records of deliveries.",
    results: {
      success: "Success",
      retry: "To be retried",
      failed: "Failed",
      interrupted: "Interrupted",
    },
  },

  timeWheels: {
    title: "Time wheels",
    id: "Time wheel",
    leader: "Leader",
    follower: "Follower",
    status: "Status",
    lifecycle: "Lifecycle",
    pending: "Pending",
    inflight: "Being delivered",
    empty: "There are no time wheels.",
  },

  cluster: {
    title: "Cluster",
    controller: "Controller:",
    node: "Node",
    host: "Host",
    status: "Status",
    startedAt: "Started",
    leaders: "Leader of",
    followers: "Follower of",
    empty: "There are no nodes.",
  },

  stale: "The server is not connected to ETCD, so this may be outdated.",
  autoRefresh: "Refresh every 10 seconds",

  actions: {
    cancel: "Cancel",
    cancelOne: (id: string) => `Cancel ${id}`,
    redeliver: "Redeliver",
    redeliverOne: (id: string) => `Redeliver ${id}`,
    redeliverSelected: "Redeliver selected",
  },
  confirm: {
    cancelTitle: "Cancel this message?",
    cancel: (id: string) => `${id} will not be delivered. This cannot be undone.`,
    cancelButton: "Cancel the message",
    redeliverTitle: "Redeliver the selected messages?",
    redeliver: (messages: string) => `${messages} will be delivered again.`,
    redeliverButton: "Redeliver",
  },
  shrink: {
    title: "Reduce time wheels",
    explanation:
      "Only do this after nodes have been removed for good. Surplus time wheels deliver their remaining messages and are deleted afterwards.",
    readyCount: "Nodes that are ready now:",
    nodeCount: "How many nodes is the cluster supposed to have?",
    submit: "Reduce",
    invalid: "Enter a whole number of at least 1.",
  },

  running: {
    cancel: (id: string) => `Cancelling ${id}…`,
    redeliver: (subject: string) => `Redelivering ${subject}…`,
    shrink: "Reducing the time wheels…",
  },
  /** What has become of an operation. */
  outcome: {
    cancelled: (id: string) => `${id} has been cancelled.`,
    redelivered: (id: string) => `${id} will be delivered again.`,
    answered: (messages: string) => `Results for ${messages}:`,
    retiring: (ids: string) => `These time wheels are being taken out of service: ${ids}.`,
    unauthorized: (subject: string) =>
      `${subject}: not executed, because the server requires a valid token. Repeat it if necessary.`,
    unknown: (subject: string) =>
      `${subject}: the result is unknown. The operation may have been executed, so check the present state before you repeat it.`,
    "not-executed": (subject: string) => `${subject}: not executed. Try again later.`,
    conflict: (subject: string) => `${subject}: not executed, because the state has changed.`,
    "not-found": (subject: string) => `${subject}: does not exist, or its retention time is over.`,
    noSurplus: "There are no surplus time wheels.",
    error: (subject: string) => `${subject}: refused by the server.`,
  },

  messageStatus: {
    pending: "Pending",
    delivering: "Delivering",
    delivered: "Delivered",
    failed: "Failed",
    cancelled: "Cancelled",
  },
  timeWheelStatus: { running: "Running", switching: "Switching", unassigned: "Unassigned" },
  lifecycle: {
    creating: "Creating",
    active: "Active",
    retiring: "Retiring",
    deleting: "Deleting",
  },
  nodeStatus: {
    starting: "Starting",
    ready: "Ready",
    not_ready: "Not ready",
    draining: "Draining",
  },
};

const zh: typeof en = {
  title: "DelayMesh",
  none: "—",
  loading: "加载中…",
  close: "关闭",
  back: "返回",
  retry: "重试",
  updatedAt: "更新时间：",
  navigation: { label: "页面", messages: "消息", timeWheels: "时间轮", cluster: "集群" },
  messages: (count) => `${count} 条消息`,

  token: {
    title: "管理 API 的 Token",
    explanation: "服务端要求提供 DELAYMESH_ADMIN_TOKENS 中的一个 Token。关闭当前标签页后不再保留。",
    label: "Token",
    submit: "继续",
    invalid: "Token 由可见的 ASCII 字符组成，不含空格。",
  },

  problem: {
    title: "无法加载数据",
    unreadable: "响应不是来自 DelayMesh，或者不完整。",
    timeout: "服务端没有及时响应。",
    network: "无法连接服务端。",
  },

  filter: {
    label: "筛选条件",
    from: "到期时间从",
    to: "到期时间早于",
    status: "状态",
    sinkType: "Sink 类型",
    businessTag: "业务标签",
    limit: "每页条数",
    all: "全部",
    search: "查询",
    open: "按 message_id 打开消息",
    rangeHint: "没有填写时间时，查询过去 24 小时到未来 24 小时到期的消息。",
    errors: {
      format: "请填写存在的时间，格式为 YYYY-MM-DD HH:mm:ss。",
      incomplete: "起止时间必须同时填写，或同时为空。",
      order: "开始时间必须早于结束时间。",
      span: "起止时间的跨度不能超过 7 天。",
    },
  },

  list: {
    label: "消息",
    delayHint: "列表可能有短暂延迟。",
    continueHint: "目前没有找到消息，请到下一页继续查找。",
    empty: "没有消息。",
    unsupported: "服务端的存储插件不支持消息列表。仍可以按 message_id 打开消息。",
    select: (id) => `选择 ${id}`,
    selected: (count) => `已选中 ${count} 条`,
    page: (page) => `第 ${page} 页`,
    previous: "上一页",
    next: "下一页",
  },

  message: {
    id: "message_id",
    status: "状态",
    sinkType: "Sink 类型",
    businessTag: "业务标签",
    createdAt: "创建时间",
    deliverAt: "到期时间",
    nextAttemptAt: "下一次投递的到期时间",
    deliveredAt: "送达时间",
    retryCount: "重试次数",
    lastError: "最近一次错误",
    actions: "操作",
    notFound: "消息不存在，或已超过保留期。",
  },

  attempts: {
    title: "最近的投递",
    number: "序号",
    startedAt: "开始时间",
    finishedAt: "结束时间",
    result: "结果",
    duration: "耗时",
    error: "错误",
    empty: "这条消息还没有投递过。",
    unsupported: "服务端的存储插件不支持投递记录。",
    results: { success: "成功", retry: "等待重试", failed: "失败", interrupted: "中断" },
  },

  timeWheels: {
    title: "时间轮",
    id: "时间轮",
    leader: "Leader",
    follower: "Follower",
    status: "状态",
    lifecycle: "生命周期",
    pending: "待投递",
    inflight: "投递中",
    empty: "没有时间轮。",
  },

  cluster: {
    title: "集群",
    controller: "Controller：",
    node: "节点",
    host: "主机",
    status: "状态",
    startedAt: "启动时间",
    leaders: "Leader 数",
    followers: "Follower 数",
    empty: "没有节点。",
  },

  stale: "服务端没有连接到 ETCD，数据可能过时。",
  autoRefresh: "每 10 秒刷新",

  actions: {
    cancel: "取消",
    cancelOne: (id) => `取消 ${id}`,
    redeliver: "重新投递",
    redeliverOne: (id) => `重新投递 ${id}`,
    redeliverSelected: "重新投递选中的消息",
  },
  confirm: {
    cancelTitle: "取消这条消息？",
    cancel: (id) => `${id} 将不会投递，并且无法恢复。`,
    cancelButton: "取消消息",
    redeliverTitle: "重新投递选中的消息？",
    redeliver: (messages) => `将重新投递 ${messages}。`,
    redeliverButton: "重新投递",
  },
  shrink: {
    title: "减少时间轮",
    explanation: "只在节点永久减少后执行。多余的时间轮会继续投递剩余的消息，之后被删除。",
    readyCount: "当前就绪的节点数：",
    nodeCount: "集群应有多少个节点？",
    submit: "减少",
    invalid: "请填写不小于 1 的整数。",
  },

  running: {
    cancel: (id) => `正在取消 ${id}…`,
    redeliver: (subject) => `正在重新投递 ${subject}…`,
    shrink: "正在减少时间轮…",
  },
  outcome: {
    cancelled: (id) => `${id} 已取消。`,
    redelivered: (id) => `${id} 将重新投递。`,
    answered: (messages) => `${messages}的结果：`,
    retiring: (ids) => `以下时间轮将要退出：${ids}。`,
    unauthorized: (subject) =>
      `${subject}：没有执行，因为服务端要求提供有效的 Token。需要时请重新操作。`,
    unknown: (subject) =>
      `${subject}：结果不明，操作可能已经执行。再次操作之前，请先查看当前的状态。`,
    "not-executed": (subject) => `${subject}：没有执行，请稍后再试。`,
    conflict: (subject) => `${subject}：没有执行，因为状态已经改变。`,
    "not-found": (subject) => `${subject}：不存在，或已超过保留期。`,
    noSurplus: "没有多余的时间轮。",
    error: (subject) => `${subject}：被服务端拒绝。`,
  },

  messageStatus: {
    pending: "待投递",
    delivering: "投递中",
    delivered: "已送达",
    failed: "失败",
    cancelled: "已取消",
  },
  timeWheelStatus: { running: "运行中", switching: "切换中", unassigned: "未分配" },
  lifecycle: { creating: "创建中", active: "使用中", retiring: "退出中", deleting: "删除中" },
  nodeStatus: { starting: "启动中", ready: "就绪", not_ready: "未就绪", draining: "排空中" },
};

/** The first language that the reader has chosen in the browser decides. */
export const language = navigator.language.toLowerCase().startsWith("zh") ? "zh-CN" : "en";
export const text = language === "en" ? en : zh;

/** The word for a value of the API, or the value itself if it is a new one. */
export function labelOf(labels: Record<string, string>, value: string): string {
  return Object.hasOwn(labels, value) ? (labels[value] ?? value) : value;
}

/** What helps to find a request in the logs of the server. */
export function describeAnswer({ status, code, requestId }: Partial<Problem>): string {
  return [
    code ?? (status === undefined ? undefined : `HTTP ${status}`),
    requestId === undefined ? undefined : `X-Request-Id: ${requestId}`,
  ]
    .filter((part) => part !== undefined)
    .join(" · ");
}
