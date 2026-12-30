/**
 * UrlFetch 代理旁路与浏览器代理端口选择策略（零外部依赖）。
 */

function parseBypassDomains(rawBypass) {
    if (Array.isArray(rawBypass)) {
        return rawBypass.map(v => String(v || '').trim().toLowerCase()).filter(Boolean);
    }
    return String(rawBypass || '')
        .split(',')
        .map(v => v.trim().toLowerCase())
        .filter(Boolean);
}

function isDomainBypassed(targetUrl, bypassList = []) {
    const domains = parseBypassDomains(bypassList);
    if (!domains.length) return false;
    try {
        const host = new URL(targetUrl).hostname.toLowerCase();
        return domains.some(domain => host === domain || host.endsWith(`.${domain}`));
    } catch {
        return false;
    }
}

function normalizeProxyPort(rawPort) {
    const port = String(rawPort || '').trim();
    if (!/^\d{1,5}$/.test(port)) return null;
    const numericPort = Number(port);
    if (numericPort < 1 || numericPort > 65535) return null;
    return port;
}

function resolvePreferredBrowserProxyPort(targetUrl, rawPort, bypassList = []) {
    const port = normalizeProxyPort(rawPort);
    if (!port) return null;
    return isDomainBypassed(targetUrl, bypassList) ? null : port;
}

module.exports = {
    parseBypassDomains,
    isDomainBypassed,
    normalizeProxyPort,
    resolvePreferredBrowserProxyPort
};
