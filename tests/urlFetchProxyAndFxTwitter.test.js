const test = require('node:test');
const assert = require('node:assert/strict');

const {
    parseXStatusUrl,
    formatDraftJsBlocks,
    formatFxTwitterResponse
} = require('../Plugin/UrlFetch/xStatusFetcher.js');
const {
    isDomainBypassed,
    normalizeProxyPort,
    resolvePreferredBrowserProxyPort
} = require('../Plugin/UrlFetch/proxyPolicy.js');

test('parseXStatusUrl matches x.com and twitter.com status URLs only', () => {
    assert.deepEqual(parseXStatusUrl('https://x.com/karpathy/status/1899999999999999999?s=20'), {
        tweetId: '1899999999999999999',
        apiUrl: 'https://api.fxtwitter.com/i/status/1899999999999999999',
        originalUrl: 'https://x.com/karpathy/status/1899999999999999999?s=20'
    });
    assert.deepEqual(parseXStatusUrl('https://mobile.twitter.com/i/web/status/1234567890/photo/1'), {
        tweetId: '1234567890',
        apiUrl: 'https://api.fxtwitter.com/i/status/1234567890',
        originalUrl: 'https://mobile.twitter.com/i/web/status/1234567890/photo/1'
    });
    assert.equal(parseXStatusUrl('https://x.com/karpathy'), null);
    assert.equal(parseXStatusUrl('https://example.com/user/status/123456'), null);
});

test('formatDraftJsBlocks renders headings, lists, blockquotes, code blocks and links', () => {
    const blocks = [
        { type: 'header-one', text: 'AI 视频运镜词典' },
        { type: 'unstyled', text: '参考资料见官网示例。', entityRanges: [{ offset: 5, length: 4, key: 0 }] },
        { type: 'unordered-list-item', text: '推镜头', depth: 0 },
        { type: 'ordered-list-item', text: '第一步', depth: 0 },
        { type: 'ordered-list-item', text: '第二步', depth: 0 },
        { type: 'blockquote', text: '镜头语言决定叙事节奏。' },
        { type: 'code-block', text: 'dolly_in --speed slow' },
        { type: 'atomic', text: '' }
    ];
    const entityMap = {
        0: { type: 'LINK', data: { url: 'https://example.com/guide' } }
    };

    const md = formatDraftJsBlocks(blocks, entityMap);
    assert.match(md, /# AI 视频运镜词典/);
    assert.match(md, /参考资料见\[官网示例\]\(https:\/\/example\.com\/guide\)。/);
    assert.match(md, /- 推镜头/);
    assert.match(md, /1\. 第一步\n\n2\. 第二步/);
    assert.match(md, /> 镜头语言决定叙事节奏。/);
    assert.match(md, /```\ndolly_in --speed slow\n```/);
});

test('formatFxTwitterResponse renders X Article and quoted tweet', () => {
    const formatted = formatFxTwitterResponse({
        code: 200,
        tweet: {
            url: 'https://x.com/alice/status/42',
            created_at: 'Mon Dec 29 06:00:00 +0000 2026',
            text: '长文总结请看正文',
            author: { name: 'Alice', screen_name: 'alice' },
            likes: 120,
            retweets: 30,
            replies: 5,
            article: {
                title: '长文标题',
                content: {
                    blocks: [{ type: 'unstyled', text: '第一段核心内容。' }],
                    entityMap: {}
                }
            },
            quote: {
                author: { screen_name: 'bob' },
                text: '原推重点'
            }
        }
    }, 'https://x.com/alice/status/42');

    assert.match(formatted, /^# 长文标题/m);
    assert.match(formatted, /作者: Alice \(@alice\)/);
    assert.match(formatted, /第一段核心内容。/);
    assert.match(formatted, /推文附言: 长文总结请看正文/);
    assert.match(formatted, /> 引用 @bob:\n> 原推重点/);
    assert.match(formatted, /互动数据: 点赞 120 · 转发 30 · 回复 5/);
});

test('proxyPolicy respects FETCH_PROXY_PORT validation and FETCH_PROXY_BYPASS', () => {
    const bypass = 'bilibili.com,zhihu.com';
    assert.equal(isDomainBypassed('https://www.bilibili.com/video/BV1xx', bypass), true);
    assert.equal(isDomainBypassed('https://x.com/alice/status/42', bypass), false);

    assert.equal(normalizeProxyPort('7891'), '7891');
    assert.equal(normalizeProxyPort('not-a-port'), null);
    assert.equal(normalizeProxyPort('70000'), null);

    assert.equal(resolvePreferredBrowserProxyPort('https://x.com/alice/status/42', '7891', bypass), '7891');
    assert.equal(resolvePreferredBrowserProxyPort('https://www.bilibili.com/video/BV1xx', '7891', bypass), null);
    assert.equal(resolvePreferredBrowserProxyPort('https://x.com/alice/status/42', '', bypass), null);
});
