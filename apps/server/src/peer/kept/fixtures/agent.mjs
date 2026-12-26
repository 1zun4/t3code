import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeReadline from "node:readline";
import * as NodeTimersPromises from "node:timers/promises";

const folder = `${process.env.T3CODE_HOME}/agent`;
NodeFS.mkdirSync(folder, { recursive: true });
const log = (...words) => NodeFS.appendFileSync(`${folder}/log`, `${words.join(" ")}\n`);
const write = (message) =>
  process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
const file = (id) => `${folder}/${id}.json`;
const load = (id) =>
  NodeFS.existsSync(file(id)) ? JSON.parse(NodeFS.readFileSync(file(id), "utf8")) : {};
const save = (id, work) => NodeFS.writeFileSync(file(id), JSON.stringify(work));
const say = (sessionId, text) =>
  write({
    method: "session/update",
    params: {
      sessionId,
      update: {
        sessionUpdate: "agent_message_chunk",
        messageId: NodeCrypto.randomUUID(),
        content: { type: "text", text },
      },
    },
  });
const configOptions = [
  {
    id: "model",
    name: "Model",
    category: "model",
    type: "select",
    currentValue: "default",
    options: [{ value: "default", name: "Default" }],
  },
];
const sessions = new Map();

const delegate = async ({ mcpServers }, task) => {
  const server = mcpServers.find(({ name }) => name === "t3-code");
  const child = NodeChildProcess.spawn(server.command, server.args, {
    env: {
      ...process.env,
      ...Object.fromEntries(server.env.map(({ name, value }) => [name, value])),
    },
    stdio: ["pipe", "pipe", "inherit"],
  });
  const waiting = new Map();
  NodeReadline.createInterface({ input: child.stdout }).on("line", (line) => {
    const message = JSON.parse(line);
    waiting.get(message.id)?.(message);
  });
  const call = (id, method, params) =>
    new Promise((done) => {
      waiting.set(id, done);
      child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    });
  await call(1, "initialize", {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "agent", version: "1" },
  });
  child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" })}\n`);
  const answer = await call(2, "tools/call", { name: "delegate_task", arguments: { task } });
  child.kill();
  return JSON.stringify(answer);
};

const work = async (session, id) => {
  const { name } = load(id);
  while (!NodeFS.existsSync(`${folder}/finish`)) {
    if (session.cancelled) return "cancelled";
    await NodeTimersPromises.setTimeout(100);
  }
  save(id, { name });
  NodeFS.writeFileSync(`${session.cwd}/${name}.txt`, `by ${name}\n`);
  log("finished", name);
  say(id, `finished ${name}`);
  return "end_turn";
};

const prompt = async (session, id, blocks) => {
  const said = blocks.map(({ text }) => text ?? "").join("\n");
  const open = load(id);
  session.cancelled = false;
  if (open.isWorking) {
    log("resumed", open.name);
    return work(session, id);
  }
  const [, name] = /WORK (\w+)/.exec(said) ?? [];
  const [, task] = /DELEGATE (\w+)/.exec(said) ?? [];
  if (said.includes("This thread moved from")) {
    const who = task === undefined ? name : "parent";
    save(id, { name: who });
    NodeFS.writeFileSync(`${folder}/${who}.txt`, said);
    log("woke", who);
    say(id, `went on as ${who}`);
    return "end_turn";
  }
  if (task !== undefined && open.name === undefined) {
    save(id, { name: "parent" });
    say(id, await delegate(session, `WORK ${task}`));
    log("delegated", task);
  } else if (name !== undefined && open.name === undefined) {
    save(id, { name, isWorking: true });
    log("began", name);
    return work(session, id);
  } else {
    log("answered", open.name);
    say(id, `answered: ${said.slice(-300)}`);
  }
  return "end_turn";
};

const attach = ({ sessionId, cwd, mcpServers }) => {
  sessions.set(sessionId, { cwd, mcpServers, cancelled: false });
  return { configOptions };
};
const methods = {
  initialize: () => ({
    protocolVersion: 1,
    agentInfo: { name: "agent", version: "1.0.0" },
    agentCapabilities: {
      loadSession: true,
      mcpCapabilities: { http: true, sse: false },
      promptCapabilities: {},
      sessionCapabilities: { resume: {}, close: {} },
    },
    authMethods: [],
  }),
  "session/new": (params) => {
    const sessionId = NodeCrypto.randomUUID();
    return { sessionId, ...attach({ ...params, sessionId }) };
  },
  "session/load": attach,
  "session/resume": attach,
  "session/set_config_option": () => ({ configOptions }),
  "session/close": () => ({}),
  "session/prompt": async ({ sessionId, prompt: blocks }) => ({
    stopReason: await prompt(sessions.get(sessionId), sessionId, blocks),
  }),
  "session/cancel": ({ sessionId }) => {
    sessions.get(sessionId).cancelled = true;
  },
};

NodeReadline.createInterface({ input: process.stdin })
  .on("line", async (line) => {
    const { id, method, params } = JSON.parse(line);
    if (method === undefined) return;
    try {
      const result = await methods[method](params);
      if (id !== undefined) write({ id, result });
    } catch (error) {
      if (id !== undefined) write({ id, error: { code: -32603, message: String(error) } });
    }
  })
  .on("close", () => process.exit(0));
