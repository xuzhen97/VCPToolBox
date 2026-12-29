/**
 * x.com / twitter.com 单条状态页识别与 fxtwitter JSON → Markdown 格式化工具（零外部依赖）。
 */

function parseXStatusUrl(targetUrl) {
    let urlObj;
    try {
        urlObj = new URL(targetUrl);
    } catch {
        return null;
    }
    if (!['http:', 'https:'].includes(urlObj.protocol)) return null;
    const hostname = urlObj.hostname.toLowerCase();
    if (!/^(?:www\.|mobile\.)?(?:x|twitter)\.com$/.test(hostname)) return null;
    const match = urlObj.pathname.match(/^\/(?:[^/]+\/status|i\/status|i\/web\/status)\/(\d+)(?:\/.*)?$/i);
    if (!match) return null;
    const tweetId = match[1];
    return {
        tweetId,
        apiUrl: `https://api.fxtwitter.com/i/status/${tweetId}`,
        originalUrl: targetUrl
    };
}

function applyDraftEntityLinks(text, entityRanges = [], entityMap = {}) {
    if (!text || !Array.isArray(entityRanges) || entityRanges.length === 0) return text;
    const lookupEntity = (key) => {
        if (!entityMap) return null;
        if (Array.isArray(entityMap)) return entityMap[Number(key)] || null;
        return entityMap[String(key)] || null;
    };
    const linkEdits = entityRanges
        .map(range => {
            const entity = lookupEntity(range.key);
            const url = entity?.data?.url || entity?.data?.href;
            if (!url || !['LINK', 'URL'].includes(String(entity?.type || '').toUpperCase())) return null;
            const offset = Number(range.offset);
            const length = Number(range.length);
            if (!Number.isInteger(offset) || !Number.isInteger(length) || offset < 0 || length <= 0 || offset + length > text.length) {
                return null;
            }
            return { offset, length, url: String(url) };
        })
        .filter(Boolean)
        .sort((a, b) => b.offset - a.offset);

    let result = text;
    let lastStart = Infinity;
    for (const edit of linkEdits) {
        if (edit.offset + edit.length > lastStart) continue;
        const label = result.slice(edit.offset, edit.offset + edit.length);
        const replacement = label.trim() === edit.url ? label : `[${label}](${edit.url})`;
        result = result.slice(0, edit.offset) + replacement + result.slice(edit.offset + edit.length);
        lastStart = edit.offset;
    }
    return result;
}

function formatDraftJsBlocks(blocks = [], entityMap = {}) {
    if (!Array.isArray(blocks) || blocks.length === 0) return '';
    const orderedCounters = new Map();
    const rendered = [];

    for (const block of blocks) {
        if (!block || typeof block !== 'object') continue;
        const type = String(block.type || 'unstyled');
        const depth = Math.max(0, Math.min(Number(block.depth) || 0, 6));
        const rawText = String(block.text || '');
        const text = type === 'code-block'
            ? rawText
            : applyDraftEntityLinks(rawText, block.entityRanges, entityMap).trim();

        if (type !== 'ordered-list-item') {
            orderedCounters.clear();
        }

        if (type === 'atomic' && !text) continue;
        if (!text && type !== 'code-block') continue;

        switch (type) {
            case 'header-one':
                rendered.push(`# ${text}`);
                break;
            case 'header-two':
                rendered.push(`## ${text}`);
                break;
            case 'header-three':
                rendered.push(`### ${text}`);
                break;
            case 'header-four':
            case 'header-five':
            case 'header-six':
                rendered.push(`#### ${text}`);
                break;
            case 'blockquote':
                rendered.push(text.split(/\r?\n/).map(line => `> ${line}`).join('\n'));
                break;
            case 'unordered-list-item':
                rendered.push(`${'  '.repeat(depth)}- ${text}`);
                break;
            case 'ordered-list-item': {
                const nextIndex = (orderedCounters.get(depth) || 0) + 1;
                orderedCounters.set(depth, nextIndex);
                rendered.push(`${'  '.repeat(depth)}${nextIndex}. ${text}`);
                break;
            }
            case 'code-block':
                if (rawText.trim()) {
                    rendered.push(`\`\`\`\n${rawText}\n\`\`\``);
                }
                break;
            default:
                rendered.push(text);
                break;
        }
    }

    return rendered.join('\n\n').trim();
}

function formatFxTwitterResponse(payload, sourceUrl) {
    const tweet = payload?.tweet;
    if (!tweet || typeof tweet !== 'object') return null;

    const lines = [];
    const articleTitle = String(tweet.article?.title || '').trim();
    if (articleTitle) {
        lines.push(`# ${articleTitle}`);
    }

    const authorName = String(tweet.author?.name || '').trim();
    const screenName = String(tweet.author?.screen_name || '').trim();
    if (authorName || screenName) {
        const authorLabel = screenName
            ? (authorName ? `${authorName} (@${screenName})` : `@${screenName}`)
            : authorName;
        lines.push(`作者: ${authorLabel}`);
    }
    if (tweet.created_at) {
        lines.push(`发布时间: ${tweet.created_at}`);
    }
    lines.push(`来源: ${tweet.url || sourceUrl}`);

    const articleBody = formatDraftJsBlocks(
        tweet.article?.content?.blocks,
        tweet.article?.content?.entityMap
    ) || String(tweet.article?.preview_text || '').trim();

    const tweetText = String(tweet.text || '').trim();
    if (articleBody) {
        lines.push('', articleBody);
        if (tweetText && !articleBody.includes(tweetText)) {
            lines.push('', `推文附言: ${tweetText}`);
        }
    } else if (tweetText) {
        lines.push('', tweetText);
    }

    if (tweet.quote && (tweet.quote.text || tweet.quote.author?.screen_name)) {
        const quoteAuthor = tweet.quote.author?.screen_name
            ? `@${tweet.quote.author.screen_name}`
            : (tweet.quote.author?.name || '引用推文');
        const quoteText = String(tweet.quote.text || '').trim();
        if (quoteText) {
            lines.push('', `> 引用 ${quoteAuthor}:`, ...quoteText.split(/\r?\n/).map(line => `> ${line}`));
        }
    }

    if (!articleBody && !tweetText && !tweet.quote?.text) {
        return null;
    }

    const statParts = [];
    if (Number.isFinite(tweet.likes)) statParts.push(`点赞 ${tweet.likes}`);
    if (Number.isFinite(tweet.retweets)) statParts.push(`转发 ${tweet.retweets}`);
    if (Number.isFinite(tweet.replies)) statParts.push(`回复 ${tweet.replies}`);
    if (Number.isFinite(tweet.views)) statParts.push(`浏览 ${tweet.views}`);
    if (statParts.length > 0) {
        lines.push('', `互动数据: ${statParts.join(' · ')}`);
    }

    return lines.join('\n').trim();
}

module.exports = {
    parseXStatusUrl,
    applyDraftEntityLinks,
    formatDraftJsBlocks,
    formatFxTwitterResponse
};
