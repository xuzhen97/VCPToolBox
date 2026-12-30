'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const contextBudget = require('../modules/contextBudget');
const { buildInputAudit } = require('../modules/inputAudit');

test('contextBudget: 真图片保持固定视觉 token，不按 base64 字符数估算', () => {
    const bigPng = {
        type: 'image_url',
        image_url: { url: 'data:image/png;base64,' + 'A'.repeat(400000) }
    };
    assert.equal(contextBudget.classifyMediaPart(bigPng).kind, 'image');
    assert.equal(contextBudget.estimatePartTokens(bigPng), 765);
});

test('contextBudget: 视频与音频（含装在 image_url 里的 data URI）按解码体积估算，远程视频使用高保底值', () => {
    // 约 1MB 二进制对应约 1.33MB base64
    const oneMbBase64 = 'A'.repeat(Math.ceil((1024 * 1024 * 4) / 3));
    const disguisedVideo = {
        type: 'image_url',
        image_url: { url: `data:video/mp4;base64,${oneMbBase64}` }
    };
    assert.equal(contextBudget.classifyMediaPart(disguisedVideo).kind, 'video');
    assert.ok(contextBudget.estimatePartTokens(disguisedVideo) >= 65536);

    const remoteVideo = {
        type: 'video_url',
        video_url: { url: 'https://example.invalid/clip.mp4' }
    };
    assert.equal(contextBudget.estimatePartTokens(remoteVideo), 8192);

    const disguisedAudio = {
        type: 'image_url',
        image_url: { url: `data:audio/mpeg;base64,${oneMbBase64}` }
    };
    assert.equal(contextBudget.classifyMediaPart(disguisedAudio).kind, 'audio');
    assert.ok(contextBudget.estimatePartTokens(disguisedAudio) >= 32768);
});

test('inputAudit: 误塞进 image_url 的视频/音频不计为图片，且计入 other 估算而不泄露 base64', () => {
    const videoBase64 = 'A'.repeat(65536);
    const body = {
        messages: [
            {
                role: 'user',
                content: [
                    { type: 'image_url', image_url: { url: 'data:image/gif;base64,R0lGODlhAQACAA==' } },
                    { type: 'image_url', image_url: { url: `data:video/mp4;base64,${videoBase64}` } },
                    { type: 'video_url', video_url: { url: 'https://example.invalid/video.mp4' } }
                ]
            }
        ]
    };

    const audit = buildInputAudit(body);
    const images = audit.items.filter(item => item.kind === 'image');
    const other = audit.items.find(item => item.kind === 'other' && typeof item.tokensEstimate === 'number');

    assert.equal(images.length, 1);
    assert.equal(images[0].width, 1);
    assert.equal(images[0].height, 2);
    assert.ok(other);
    assert.ok(other.tokensEstimate >= 8192 + 3072);
    assert.doesNotMatch(JSON.stringify(audit), /base64|AAAA|example\.invalid/);
});
