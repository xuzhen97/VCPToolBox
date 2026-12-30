'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { Readable } = require('node:stream');
const StreamHandler = require('../modules/handlers/streamHandler');
const ToolCallParser = require('../modules/vcpLoop/toolCallParser');

const pluginManagerPath = require.resolve('../Plugin.js');
require.cache[pluginManagerPath] = {
    id: pluginManagerPath,
    filename: pluginManagerPath,
    loaded: true,
    exports: {
        updatePluginPlaceholder() {},
        getPlugin() { return null; }
    }
};

const qqbot = require('../Plugin/VCPQQBotServer/VCPQQBotServer.js');

function createTask() {
    return {
        abortController: new AbortController(),
        abortReason: null,
        startedAt: Date.now(),
        lastActivityAt: Date.now(),
        leadTextSent: false,
        leadText: '',
        handoffNotified: false,
        toolRounds: 0,
        toolHistory: [],
        currentStage: '思考中'
    };
}

test('buildVcpChatPayload attaches qqbot requestId for disconnect tracking', () => {
    qqbot._private.setConfig({ PORT: 6005, Key: 'test-key' });
    const { payload } = qqbot._private.buildVcpChatPayload('openid-1', 'hello', true);
    assert.match(payload.requestId, /^qqbot_/);
    assert.equal(payload.stream, true);
});

test('callVcpChatStream does not abort long SSE streams when pause exceeds connectTimeoutMs', async () => {
    const srv = http.createServer((req, res) => {
        req.resume();
        req.on('end', () => {
            res.writeHead(200, { 'Content-Type': 'text/event-stream' });
            res.write(': vcp-keepalive\n\n');
            setTimeout(() => {
                if (res.writableEnded || res.destroyed) return;
                res.write(`data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: '长流正常完成' }, finish_reason: 'stop' }] })}\n\n`);
                res.write('data: [DONE]\n\n');
                res.end();
            }, 350);
        });
    });

    await new Promise(resolve => srv.listen(0, '127.0.0.1', resolve));
    const { port } = srv.address();
    try {
        qqbot._private.setConfig({
            PORT: port,
            Key: 'test-key',
            QQBotStreamConnectTimeoutMs: 120
        });
        const task = createTask();
        const result = await qqbot._private.callVcpChatStream('openid-long', 'hi', task);
        assert.equal(result.fullText, '长流正常完成');
        assert.match(task.requestId, /^qqbot_/);
    } finally {
        await new Promise(resolve => srv.close(resolve));
    }
});

test('callVcpChatStream still times out when response headers never arrive within connectTimeoutMs', async () => {
    const sockets = new Set();
    const srv = http.createServer((req, res) => {
        sockets.add(res.socket);
        req.resume();
        // 故意不返回任何响应头
    });

    await new Promise(resolve => srv.listen(0, '127.0.0.1', resolve));
    const { port } = srv.address();
    try {
        qqbot._private.setConfig({
            PORT: port,
            Key: 'test-key',
            QQBotStreamConnectTimeoutMs: 120
        });
        const task = createTask();
        await assert.rejects(
            () => qqbot._private.callVcpChatStream('openid-timeout', 'hi', task),
            /响应头超时/
        );
    } finally {
        for (const s of sockets) {
            try { s.destroy(); } catch (_) {}
        }
        await new Promise(resolve => srv.close(resolve));
    }
});

test('StreamHandler emits keepalive during archery error continuation fetch', async () => {
    const controller = new AbortController();
    const writes = [];
    let activityTouches = 0;
    const res = {
        headersSent: true,
        writableEnded: false,
        destroyed: false,
        write(data, done) {
            writes.push(String(data));
            done?.();
            return true;
        },
        end() {
            this.writableEnded = true;
        }
    };

    const archeryReq = [
        '<<<[TOOL_REQUEST]>>>',
        'tool_name:「始」DailyNote「末」,',
        'command:「始」create「末」,',
        'archery:「始」true「末」',
        '<<<[END_TOOL_REQUEST]>>>'
    ].join('\n');

    const firstBody = Readable.from([
        Buffer.from(`data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: archeryReq }, finish_reason: 'stop' }] })}\n\n`),
        Buffer.from('data: [DONE]\n\n')
    ]);

    const secondBody = Readable.from([
        Buffer.from(`data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: '重试后正常收尾' }, finish_reason: 'stop' }] })}\n\n`),
        Buffer.from('data: [DONE]\n\n')
    ]);

    const context = {
        apiUrl: 'http://upstream.invalid',
        apiKey: 'test',
        originalBody: { model: 'test', requestId: 'r-archery', messages: [{ role: 'user', content: '你好' }] },
        abortController: controller,
        pluginManager: {
            messagePreprocessors: new Map(),
            getPlugin: () => ({ name: 'DailyNote' })
        },
        ToolCallParser,
        apiRetries: 1,
        apiRetryDelay: 0,
        clientIp: '127.0.0.1',
        maxVCPLoopStream: 3,
        touchRequestActivity: () => { activityTouches += 1; },
        handoffGate: { isReady: () => false, wait: async () => {} },
        toolExecutor: {
            execute: async () => ({
                success: false,
                raw: { plugin_error: 'Missing maid' },
                content: [{ type: 'text', text: '{"plugin_error":"Missing maid"}' }]
            }),
            executeAll: async () => []
        },
        isToolResultError: () => true,
        fetchWithRetry: async () => {
            await new Promise(resolve => setTimeout(resolve, 5200));
            return { ok: true, status: 200, body: secondBody };
        },
        writeChatLog() {}
    };

    const outcome = await new StreamHandler(context).handle({}, res, { ok: true, status: 200, body: firstBody });
    const fullText = writes.join('');
    assert.match(fullText, /: vcp-tool-keepalive/);
    assert.match(fullText, /重试后正常收尾/);
    assert.ok(activityTouches >= 2);
    assert.equal(outcome.completed, true);
    assert.equal(res.writableEnded, true);
});

test('formatToolTrail, formatTaskStatusText and filter.snapshot preserve partial context on abort', async () => {
    qqbot._private.setConfig({ PORT: 6005, Key: 'test-key', QQBotHardTimeoutMs: 900000 });
    const filter = qqbot._private.createStreamProtocolFilter();
    filter.push('先说明思路再动手。\n');
    filter.push('<<<[TOOL_REQUEST]>>>tool_name:「始」A「末」<<<[END_TOOL_REQUEST]>>>');
    filter.push('[本轮工具调用摘要:]A 调用失败。[本轮工具调用摘要结束]');
    filter.push('第一段阶段结论已整理好。');
    const snap = filter.snapshot();
    assert.match(snap.remainderText, /第一段阶段结论已整理好/);

    const task = createTask();
    task.startedAt = Date.now() - 12000;
    task.toolRounds = 2;
    task.toolHistory = [
        { name: 'ToolA', status: '调用成功' },
        { name: 'ToolB', status: '调用失败' }
    ];
    const statusText = qqbot._private.formatTaskStatusText(task);
    assert.match(statusText, /\/ 900 秒/);
    assert.match(statusText, /ToolA\(调用成功\) → ToolB\(调用失败\)/);

    const sockets = new Set();
    const srv = http.createServer((req, res) => {
        sockets.add(res.socket);
        req.resume();
        req.on('end', () => {
            res.writeHead(200, { 'Content-Type': 'text/event-stream' });
            res.write(`data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: '中断前已保留的文字' } }] })}\n\n`);
        });
    });
    await new Promise(resolve => srv.listen(0, '127.0.0.1', resolve));
    const { port } = srv.address();
    try {
        qqbot._private.setConfig({ PORT: port, Key: 'test-key', QQBotStreamConnectTimeoutMs: 1000 });
        const abortTask = createTask();
        setTimeout(() => {
            abortTask.abortReason = 'hard_timeout';
            abortTask.abortController.abort();
        }, 120);
        await assert.rejects(
            () => qqbot._private.callVcpChatStream('openid-abort', 'hi', abortTask),
            /ABORTED:hard_timeout/
        );
        assert.match(abortTask.partialReplyText, /中断前已保留的文字/);
    } finally {
        for (const s of sockets) {
            try { s.destroy(); } catch (_) {}
        }
        await new Promise(resolve => srv.close(resolve));
    }
});
