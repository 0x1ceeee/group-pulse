(function (root) {
  function escapeText(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function escapeRegExp(value) {
    return String(value).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  }

  /** 只放行 http / https。这些链接来自第三方接口（GMGN、DexScreener），
      字符串直接进 href 的话，`javascript:` 之类的就能变成点得动的链接。 */
  function safeHttpUrl(value) {
    const raw = String(value || "").trim();
    if (!raw) return "";
    try {
      const parsed = new URL(raw);
      if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return "";
      return parsed.href;
    } catch {
      return "";
    }
  }

  /** 推特字段可能是 @handle，也可能是整条链接，两种都收，其余丢掉。 */
  function twitterHref(value) {
    const raw = String(value || "").trim();
    if (!raw) return "";
    const handle = raw.replace(/^@/, "");
    if (/^[A-Za-z0-9_]{1,15}$/.test(handle)) return `https://x.com/${handle}`;
    const url = safeHttpUrl(raw);
    return /^https:\/\/(www\.)?(x|twitter)\.com\//i.test(url) ? url : "";
  }

  const CA_PATTERN = String.raw`0x[a-fA-F0-9]{40,64}|\bT[1-9A-HJ-NP-Za-km-z]{33}\b|\b(?:EQ|UQ)[A-Za-z0-9_-]{46}\b|\b[1-9A-HJ-NP-Za-km-z]{32,44}pump\b`;
  // 常见的主流计价币。底池用这些之外的币（股票代币、项目方自己的币）要标出来提醒。
  const POOL_MAJORS = new Set([
    "BNB", "SOL", "ETH", "USDT", "USDC", "DAI", "TRX", "HYPE", "AVAX", "SUI",
    "TON", "BTC", "SEI", "MNT", "POL", "MATIC", "USD1", "BUSD", "WBNB", "WSOL",
  ]);
  const EMOTE_SLUGS = {
    "微笑": "0",
    "撇嘴": "1",
    "色": "2",
    "发呆": "3",
    "得意": "4",
    "流泪": "5",
    "害羞": "6",
    "闭嘴": "7",
    "睡": "8",
    "大哭": "9",
    "尴尬": "10",
    "发怒": "11",
    "调皮": "12",
    "呲牙": "13",
    "惊讶": "14",
    "难过": "15",
    "酷": "16",
    "冷汗": "17",
    "抓狂": "18",
    "吐": "19",
    "偷笑": "20",
    "愉快": "21",
    "可爱": "21",
    "白眼": "22",
    "傲慢": "23",
    "饥饿": "24",
    "困": "25",
    "惊恐": "26",
    "流汗": "27",
    "憨笑": "28",
    "大笑": "28",
    "悠闲": "29",
    "奋斗": "30",
    "咒骂": "31",
    "疑问": "32",
    "嘘": "33",
    "晕": "34",
    "折磨": "35",
    "衰": "36",
    "骷髅": "37",
    "敲打": "38",
    "再见": "39",
    "擦汗": "40",
    "抠鼻": "41",
    "鼓掌": "42",
    "糗大了": "43",
    "坏笑": "44",
    "左哼哼": "45",
    "右哼哼": "46",
    "哈欠": "47",
    "鄙视": "48",
    "委屈": "49",
    "快哭了": "50",
    "阴险": "51",
    "亲亲": "52",
    "吓": "53",
    "可怜": "54",
    "菜刀": "55",
    "西瓜": "56",
    "啤酒": "57",
    "篮球": "58",
    "乒乓": "59",
    "咖啡": "60",
    "饭": "61",
    "猪头": "62",
    "玫瑰": "63",
    "凋谢": "64",
    "嘴唇": "65",
    "爱心": "66",
    "心碎": "67",
    "蛋糕": "68",
    "闪电": "69",
    "炸弹": "70",
    "刀": "71",
    "足球": "72",
    "瓢虫": "73",
    "便便": "74",
    "月亮": "75",
    "太阳": "76",
    "礼物": "77",
    "拥抱": "78",
    "强": "79",
    "弱": "80",
    "握手": "81",
    "胜利": "82",
    "抱拳": "83",
    "勾引": "84",
    "拳头": "85",
    "差劲": "86",
    "爱你": "87",
    "NO": "88",
    "OK": "89",
    "爱情": "90",
    "飞吻": "91",
    "跳跳": "92",
    "发抖": "93",
    "怄火": "94",
    "转圈": "95",
    "磕头": "96",
    "回头": "97",
    "跳绳": "98",
    "投降": "99",
    "激动": "100",
    "乱舞": "101",
    "献吻": "102",
    "左太极": "103",
    "右太极": "104",
    "囧": "jiong",
    "生病": "sb",
    "脸红": "lh",
    "破涕为笑": "ptwx",
    "恐惧": "kj",
    "失望": "sw",
    "无语": "wy",
    "嘿哈": "hh",
    "捂脸": "wl",
    "奸笑": "jx",
    "机智": "jz",
    "皱眉": "zm2",
    "耶": "ye",
    "吃瓜": "cg",
    "加油": "jy2",
    "汗": "han",
    "天啊": "ta",
    "Emm": "emm",
    "社会社会": "shsh",
    "旺柴": "doge",
    "好的": "hd",
    "打脸": "dl",
    "哇": "wa",
    "翻白眼": "fby",
    "666": "666",
    "让我看看": "rwkk",
    "叹气": "tq",
    "苦涩": "ks",
    "裂开": "lk",
    "合十": "hs",
    "庆祝": "qz",
    "红包": "hb",
    "發": "fa",
    "福": "fu",
    "烟花": "yh",
    "爆竹": "bz2",
    "加油加油": "jyjy",
  };

  const CHAIN_ALIAS = {
    bnb: "bsc", binance: "bsc", "binance-smart-chain": "bsc",
    ethereum: "eth", solana: "sol", matic: "polygon", trx: "tron",
    avalanche: "avax", optimism: "op", arbitrum: "arb", "x-layer": "xlayer",
  };
  const CHAIN_UI = {
    sol: { label: "Solana", cls: "is-sol" },
    base: { label: "Base", cls: "is-base" },
    bsc: { label: "BNB", cls: "is-bsc" },
    eth: { label: "Ethereum", cls: "is-eth" },
    robinhood: { label: "Robinhood", cls: "is-robinhood" },
    arc: { label: "Arc", cls: "is-arc" },
    tron: { label: "Tron", cls: "is-tron" },
    ton: { label: "TON", cls: "is-ton" },
    sui: { label: "Sui", cls: "is-sui" },
    polygon: { label: "Polygon", cls: "is-polygon" },
    arb: { label: "Arbitrum", cls: "is-arb" },
    avax: { label: "Avalanche", cls: "is-avax" },
    op: { label: "Optimism", cls: "is-op" },
    blast: { label: "Blast", cls: "is-blast" },
    monad: { label: "Monad", cls: "is-monad" },
    linea: { label: "Linea", cls: "is-linea" },
    scroll: { label: "Scroll", cls: "is-scroll" },
    zksync: { label: "zkSync", cls: "is-zksync" },
    sei: { label: "Sei", cls: "is-sei" },
    mantle: { label: "Mantle", cls: "is-mantle" },
    ape: { label: "Ape", cls: "is-ape" },
    hyperevm: { label: "HyperEVM", cls: "is-hyperevm" },
    plasma: { label: "Plasma", cls: "is-plasma" },
    xlayer: { label: "X Layer", cls: "is-xlayer" },
  };

  function chainKey(value) {
    const raw = String(value || "").trim().toLowerCase();
    return CHAIN_ALIAS[raw] || raw;
  }

  function caKey(address) {
    const text = String(address || "").trim();
    return text.slice(0, 2).toLowerCase() === "0x" ? text.toLowerCase() : text;
  }

  function chainMeta(value) {
    const key = chainKey(value);
    return key ? CHAIN_UI[key] || null : null;
  }

  function chainIcon(value) {
    const key = chainKey(value);
    if (!CHAIN_UI[key]) return "";
    const src = escapeText(`/api/chainicon?n=${encodeURIComponent(key)}`);
    return `<img class="wf-chain-ico" src="${src}" alt="" />`;
  }

  function chainBadge(value) {
    const key = chainKey(value);
    if (!key) return "";
    const meta = chainMeta(key);
    const label = escapeText(meta ? meta.label : String(value).toUpperCase());
    const cls = meta ? meta.cls : "is-unknown";
    return `<span class="wf-chain ${cls}" title="${label}">${chainIcon(key)}${label}</span>`;
  }

  function chainMap(card) {
    const map = Object.create(null);
    const put = (addr, chain) => {
      const key = caKey(addr);
      if (!key || !chain || map[key]) return;
      map[key] = chain;
    };
    for (const token of card.tokenCards || []) put(token.address, token.chain);
    for (const item of card.cas || []) put(item.address, item.chain);
    return map;
  }

  function caChip(address, chain) {
    const text = escapeText(address);
    return `<span class="wf-ca"><span class="wf-ca-main">${chainIcon(chain)}<code>${text}</code></span></span>`;
  }

  /** 「不看此CA」屏蔽掉的那一段：卡片照留，只把这个合约盖住。 */
  function maskedChip() {
    return `<span class="wf-ca is-masked" title="这个合约被你屏蔽了，页面下方可以恢复">已屏蔽的合约</span>`;
  }

  /** 这张卡上被屏蔽的合约地址。由 app.js 在 present() 里标好。 */
  function maskedSet(card) {
    return new Set((card.maskedCas || []).map(caKey));
  }

  /** 全局「不看此CA」名单：正文、引用、上下文邻居里出现也要盖掉，
      不然屏蔽过的合约会从别的地方又露出来。 */
  function blockedSet(card) {
    const list = card.blockedCas || card.maskedCas || [];
    return new Set(list.map(caKey));
  }

  /** 这条消息里的合约**全都**被屏蔽了 → 整张卡片不显示。
      只屏蔽了一部分（比如一条消息里喊了三个币）时卡片留着，只盖掉那一段。 */
  function allCasBlocked(card, settings) {
    const blocked = settings.blocked_cas || [];
    if (!blocked.length) return false;
    const surgeAddress = card.synthetic === "surge" && card.surge
      ? card.surge.address
      : "";
    const list = [
      ...(card.addresses || []),
      ...(card.cas || []).map((item) => (item && item.address) || ""),
      surgeAddress,
    ].filter(Boolean).map(caKey);
    if (!list.length) return false;
    const gone = new Set(blocked.map(caKey));
    return list.every((item) => gone.has(item));
  }

  function knownAddresses(card) {
    return [
      ...(card.tokenCards || []).map((token) => token.address),
      ...(card.cas || []).map((item) => item.address),
      ...(card.addresses || []),
    ];
  }

  // 规避分隔符只在 URL 片段里还原成 `.` / `:` / `/`，避免「这一点」误伤。
  const URL_DOT = String.raw`[.\u00B7\u2024\u2027\u30FB\uFF0E\u3002点點丶‧]`;
  const URL_TLD = String.raw`(?:finance|online|website|exchange|market|space|store|cloud|tech|info|site|shop|blog|wiki|live|news|link|page|meme|cash|swap|nft|dao|fun|app|xyz|pro|dev|net|org|com|top|vip|club|biz|icu|wang|xin|gov|edu|mil|int|near|sol|eth|ton|defi|io|ai|cc|me|co|gg|cn|hk|tv|to|so|fi|uk|us)`;
  const URL_SCHEME = String.raw`(?:https?|hxxps?)[:：][/／]{0,2}`;
  const URL_BODY = String.raw`[A-Za-z0-9\-._~:/?#@!$&*+,;=%|点點。．·・丶‧／：\[\]()（）【】]+`;
  const URL_LABEL = String.raw`[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?`;
  const URL_PATH = String.raw`(?:[/／#?]${URL_BODY})?`;
  const URL_PATTERN = String.raw`(?:(?<![@A-Za-z0-9])${URL_SCHEME}${URL_BODY})|(?:(?<![@A-Za-z0-9])${URL_LABEL}(?:${URL_DOT}${URL_LABEL})*${URL_DOT}${URL_TLD}\b${URL_PATH})`;
  const URL_TRAIL = /[),.;:!?，。、；：！？》>】\]"'`]+$/;

  function restoreHref(raw) {
    let text = String(raw || "").trim();
    if (!text) return "";
    text = text.replace(/\[\s*\.\s*\]|\(\s*\.\s*\)|（\s*\.\s*）|【\s*\.\s*】/g, ".");
    text = text.replace(/^hxxps/i, "https").replace(/^hxxp/i, "http");
    text = text.replace(/^(https?)[:：][/／]*/i, "$1://");
    text = text.replace(/[点點。．·・丶‧]/g, ".");
    text = text.replace(/／/g, "/");
    text = text.replace(/：/g, ":");
    if (!/^[a-z][a-z0-9+.-]*:/i.test(text)) text = `https://${text}`;
    const hostPart = text.replace(/^[a-z][a-z0-9+.-]*:\/\//i, "").split(/[/?#]/)[0].split("@").pop().split(":")[0];
    if (hostPart !== "localhost" && !/[A-Za-z0-9]/.test(hostPart)) return "";
    try {
      const url = new URL(text);
      if (url.protocol !== "http:" && url.protocol !== "https:") return "";
      const host = String(url.hostname || "");
      if (host !== "localhost" && !/^[a-z0-9.-]+$/i.test(host)) return "";
      if (host !== "localhost" && !host.includes(".")) return "";
      return url.href;
    } catch (error) {
      return "";
    }
  }

  function trimUrlToken(raw) {
    let text = String(raw || "");
    while (text && URL_TRAIL.test(text)) text = text.replace(URL_TRAIL, "");
    return text;
  }

  function webLink(raw, href) {
    return `<a class="wf-text-link" href="${escapeText(href)}" target="_blank" rel="noreferrer">${escapeText(raw)}</a>`;
  }

  function decoratePlain(text) {
    return escapeText(text).replace(/\n/g, "<br>").replace(/\[([^\]\[]{1,8})\]/g, (all, name) => {
      if (!Object.prototype.hasOwnProperty.call(EMOTE_SLUGS, name)) return all;
      const src = escapeText(`/api/wxemote?n=${encodeURIComponent(name)}`);
      return `<img class="wf-emote" src="${src}" alt="${all}" title="${all}" />`;
    });
  }

  // 一次扫描切出网页和地址。URL 优先，避免路径里的 0x 把链接打断。
  function highlight(value, addresses, chains, masked) {
    const source = String(value ?? "");
    const extra = [...new Set((addresses || []).map(String))]
      .filter((item) => item && !item.startsWith("0x"))
      .map(escapeRegExp);
    const caRe = new RegExp([...extra, CA_PATTERN].join("|"), "g");
    const urlRe = new RegExp(URL_PATTERN, "gi");
    const marks = [];
    for (const match of source.matchAll(urlRe)) {
      const raw = trimUrlToken(match[0]);
      if (!raw) continue;
      const href = restoreHref(raw);
      if (!href) continue;
      marks.push({ start: match.index, end: match.index + raw.length, kind: "url", raw, href });
    }
    for (const match of source.matchAll(caRe)) {
      marks.push({
        start: match.index,
        end: match.index + match[0].length,
        kind: "ca",
        raw: match[0],
      });
    }
    marks.sort((a, b) => a.start - b.start || b.end - a.end);
    let html = "";
    let last = 0;
    for (const mark of marks) {
      if (mark.start < last) continue;
      html += decoratePlain(source.slice(last, mark.start));
      if (mark.kind === "url") html += webLink(mark.raw, mark.href);
      else if (masked && masked.has(caKey(mark.raw))) html += maskedChip();
      else html += caChip(mark.raw, chains ? chains[caKey(mark.raw)] : "");
      last = mark.end;
    }
    return html + decoratePlain(source.slice(last));
  }

  function formatTime(seconds) {
    const time = Number(seconds) || 0;
    if (!time) return "";
    const date = new Date(time * 1000);
    const pad = (value) => `${value}`.padStart(2, "0");
    const clock = `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
    const now = new Date();
    const sameDay = date.getFullYear() === now.getFullYear()
      && date.getMonth() === now.getMonth()
      && date.getDate() === now.getDate();
    if (sameDay) return clock;
    return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${clock}`;
  }

  /** 相对时间：首发时间后面跟一句“12分钟前 / 2小时13分钟前”。 */
  function formatAgo(seconds) {
    const time = Number(seconds) || 0;
    if (!time) return "";
    const diff = Math.max(0, Math.floor(Date.now() / 1000 - time));
    if (diff < 60) return "刚刚";
    const minutes = Math.floor(diff / 60);
    if (minutes < 60) return `${minutes}分钟前`;
    const hours = Math.floor(minutes / 60);
    if (hours < 24) {
      const rest = minutes % 60;
      return rest ? `${hours}小时${rest}分钟前` : `${hours}小时前`;
    }
    const days = Math.floor(hours / 24);
    const restHours = hours % 24;
    return restHours ? `${days}天${restHours}小时前` : `${days}天前`;
  }

  function initial(name) {
    const text = String(name || "").trim();
    return text ? text.slice(0, 1) : "群";
  }

  function hue(seed) {
    let value = 0;
    const text = String(seed || "");
    for (let index = 0; index < text.length; index += 1) {
      value = (value * 33 + text.charCodeAt(index)) % 360;
    }
    return value;
  }

  function shortAddress(address) {
    const text = String(address || "");
    if (text.length <= 14) return text;
    return `${text.slice(0, 6)}…${text.slice(-4)}`;
  }

  function formatCreated(seconds) {
    const time = Number(seconds) || 0;
    if (!time) return "";
    const date = new Date(time * 1000);
    const pad = (value) => `${value}`.padStart(2, "0");
    return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
  }

  function caRow(address, chain) {
    const full = String(address || "");
    if (!full) return "";
    const copy = escapeText(full);
    return `<div class="wf-ca-row">
      <span class="wf-ca-label">合约</span>
      ${chainIcon(chain)}
      <code class="wf-ca-addr" title="${copy}">${escapeText(shortAddress(full))}</code>
      <button type="button" class="wf-copy-btn" data-copy="${copy}">复制</button>
    </div>`;
  }

  /** 市值一律 K / M / B（全站统一口径，不再提供万/亿） */
  function formatUsd(value) {
    const number = Number(value);
    if (!Number.isFinite(number) || number <= 0) return { text: "", unit: "" };
    // 统一保留两位小数（按需求：市值要精确到小数点后两位）
    if (number >= 1e9) return { text: (number / 1e9).toFixed(2), unit: "B" };
    if (number >= 1e6) return { text: (number / 1e6).toFixed(2), unit: "M" };
    if (number >= 1e3) return { text: (number / 1e3).toFixed(2), unit: "K" };
    return { text: number.toFixed(2), unit: "" };
  }

  function mcapTone(value) {
    const number = Number(value) || 0;
    if (number >= 5e7) return "hot";
    if (number >= 1e7) return "amber";
    if (number >= 1e6) return "green";
    if (number >= 1e5) return "blue";
    return "muted";
  }

  function moneyHtml(value, fallback) {
    const parts = formatUsd(value);
    if (parts.text) {
      const unit = parts.unit ? `<span class="wf-metric-unit">${escapeText(parts.unit)}</span>` : "";
      return `${escapeText(parts.text)}${unit}`;
    }
    if (fallback && fallback !== "—") return escapeText(fallback);
    return "";
  }

  /** 峰值是发现后最高值，任何旧缓存下都必须至少覆盖当前市值。 */
  function peakThroughNow(token, value) {
    const source = value && typeof value === "object" ? value : {};
    const sourceMcap = Number(source.mcap) || 0;
    const sourceMultiple = Number(source.multiple) || 0;
    if (!sourceMcap && !sourceMultiple) return source;
    const call = token && token.call && typeof token.call === "object"
      ? token.call
      : {};
    const liveMcap = Number(token && token.marketCap) || 0;
    const baseMcap = Number(source.baseMcap || call.baseMcap) || 0;
    const liveMultiple = baseMcap && liveMcap ? liveMcap / baseMcap : 0;
    return {
      ...source,
      mcap: Math.max(sourceMcap, liveMcap),
      multiple: Math.max(sourceMultiple, liveMultiple),
    };
  }

  const ICON_X = `<svg class="wf-tag-ico" viewBox="0 0 16 16" aria-hidden="true"><path fill="currentColor" d="M9.4 6.9 14.7 1h-1.5L8.9 6 5.7 1H1.2l5.6 8.1L1.2 15h1.5L7 9.8 10.4 15h4.5L9.4 6.9zm-1.5 2.2-.4-.6L3.5 2.2h1.8l3.2 4.6.4.6 4.1 5.9h-1.8L7.9 9.1z"/></svg>`;
  const ICON_WEB = `<svg class="wf-tag-ico" viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="6" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M2.2 8h11.6M8 2.2c1.9 2 2.9 3.8 2.9 5.8S9.9 11.8 8 13.8C6.1 11.8 5.1 10 5.1 8S6.1 4.2 8 2.2z" fill="none" stroke="currentColor" stroke-width="1.4"/></svg>`;

  function tokenHtml(token, mentions, options) {
    const showPeak = !options || options.showPeak !== false;
    const isWallet = token.kind === "wallet" || token.source === "gmgn-wallet";
    const headLogo = token.logo
      ? `<img class="wf-token-logo" src="${escapeText(token.logo)}" alt="" loading="lazy" decoding="async" />`
      : `<span class="wf-token-logo wf-token-fallback">${escapeText((token.symbol || (isWallet ? "钱" : "?")).slice(0, 1))}</span>`;
    const symbol = isWallet
      ? "钱包地址"
      : token.symbol
        ? `$${escapeText(token.symbol)}`
        : "未知代币";
    const symbolHtml = token.address
      ? `<button type="button" class="wf-symbol" data-copy="${escapeText(token.address)}" data-copy-label="${symbol}" title="点击复制 ${symbol} 的合约地址">${symbol}</button>`
      : `<strong>${symbol}</strong>`;
    const chain = token.chain ? chainBadge(token.chain) : "";
    const launch = token.launchpad
      ? `<span class="wf-tag">${escapeText(token.launchpad)}</span>`
      : "";
    const tw = twitterHref(token.twitter);
    const twitter = tw
      ? `<a class="wf-tag twitter" href="${escapeText(tw)}" target="_blank" rel="noreferrer">${ICON_X}推特</a>`
      : "";
    const site = safeHttpUrl(token.website);
    const website = site
      ? `<a class="wf-tag web" href="${escapeText(site)}" target="_blank" rel="noreferrer">${ICON_WEB}官网</a>`
      : "";
    const tg = safeHttpUrl(token.telegram);
    const telegram = tg
      ? `<a class="wf-tag web" href="${escapeText(tg)}" target="_blank" rel="noreferrer">Telegram</a>`
      : "";
    const tokenLink = safeHttpUrl(token.url);
    const tokenLinkHtml = tokenLink
      ? `<a class="wf-token-link" href="${escapeText(tokenLink)}" target="_blank" rel="noreferrer">${isWallet ? "GMGN 钱包" : "GMGN"}</a>`
      : "";
    const tax = token.buyTax || token.sellTax
      ? `<span class="wf-tax buy">买 ${escapeText(token.buyTax || "0%")}</span><span class="wf-tax">卖 ${escapeText(token.sellTax || "0%")}</span>`
      : "";
    // 底池要的是"用什么币做底池"（BNB 池 / SOL 池 / 股票池），不是池子里有多少钱。
    // 放在市值那格的右上角：主流币池（BNB/SOL/USDT…）是常规样式，
    // 其它（股票代币、项目方自己的币）标成醒目色 —— 那才是要留神的情况。
    const poolHint = [token.poolQuote ? `${token.poolQuote} 底池` : "", token.poolType || ""]
      .filter(Boolean)
      .join(" · ");
    const poolChip =
      !isWallet && token.poolQuote
        ? `<span class="wf-mcap-pool${POOL_MAJORS.has(String(token.poolQuote).toUpperCase()) ? "" : " is-odd"}" title="${escapeText(poolHint)}">${escapeText(token.poolQuote)} 底池</span>`
        : "";
    const flags = [
      token.localCached
        ? `<span class="wf-flag is-mute">本地行情</span>`
        : "",
      token.honeypot === "yes" ? `<span class="wf-flag bad">貔貅：是</span>` : "",
      token.honeypot === "no" ? `<span class="wf-flag ok">貔貅：否</span>` : "",
      token.openSource === "yes" ? `<span class="wf-flag ok">开源：是</span>` : "",
      token.openSource === "no" ? `<span class="wf-flag">开源：否</span>` : "",
      token.renounced === "yes" ? `<span class="wf-flag ok">弃权：是</span>` : "",
      token.renounced === "no" ? `<span class="wf-flag">弃权：否</span>` : "",
      token.top10 ? `<span class="wf-flag">前10 ${escapeText(token.top10)}</span>` : "",
      !isWallet && !Number(token.securityCheckedAt || 0)
        ? '<span class="wf-flag is-mute">安全待补</span>'
        : "",
    ].join("");
    const cap = moneyHtml(token.marketCap, token.marketCapText);
    const peak = peakThroughNow(token, token.peak);
    const peakCap = showPeak ? moneyHtml(peak.mcap) : "";
    const peakMultiple = Number(peak.multiple) || 0;
    const peakMultipleHtml = peakMultiple
      ? `<span class="wf-peak-mult">${peakMultiple.toFixed(2)}×</span>`
      : "";
    const liq = moneyHtml(token.liquidity, token.liquidityText);
    const holders = token.holders ? escapeText(String(token.holders)) : "";
    const created = formatCreated(token.createdAt);
    const note = token.note ? `<div class="wf-wallet-note">${escapeText(token.note)}</div>` : "";
    const tags = `${tax}${flags}${twitter}${website}${telegram}`;
    // 当前市值和发现后最高并排；人工行情卡外层已经展示峰值，因此可传
    // { showPeak: false }，避免同一张卡重复两遍。
    const peakPost = peakCap
      ? `<div class="wf-mcap is-peak" title="从群里首次发现起，本地快照和市值 K 线合并的最高值">
          <div class="wf-mcap-head">
            <span class="wf-mcap-k">发现后最高</span>
            ${peakMultipleHtml}
          </div>
          <strong class="wf-mcap-v">${peakCap}</strong>
        </div>`
      : "";
    const metrics = isWallet
      ? ""
      : cap || peakPost
        ? `<div class="wf-stats${peakPost ? " has-peak" : ""}">
            <div class="wf-mcap is-${mcapTone(token.marketCap)}">
              <div class="wf-mcap-head">
                <span class="wf-mcap-k">市值</span>
                ${poolChip}
              </div>
              <strong class="wf-mcap-v">${cap}</strong>
            </div>
            ${peakPost}
          </div>`
        : "";
    const links = isWallet && (twitter || website || telegram)
      ? `<div class="wf-token-tags">${twitter}${website}${telegram}</div>`
      : tags
        ? `<div class="wf-token-tags">${tags}</div>`
        : "";
    return `<div class="wf-token${isWallet ? " is-wallet" : ""}">
      <div class="wf-token-top">
        ${headLogo}
        <div class="wf-token-id">
          <div class="wf-token-title">
            ${symbolHtml}
            ${isWallet ? `<span class="wf-tag">钱包</span>` : ""}${chain}${launch}
            ${tokenLinkHtml}
          </div>
          ${token.name ? `<em>${escapeText(token.name)}</em>` : ""}
          ${caRow(token.address, token.chain)}
        </div>
      </div>
      ${note}
      ${metrics}
      ${token.call ? callHtml(token.call, mentions, token.peak) : mentionStats(mentions)}
      ${links}
    </div>`;
  }

  /** 「首发 → 现在」那一行。同一张卡片只挂主合约的，字号小、不抢注意力。 */
  function callHtml(call, mentions, peak) {
    const stats = mentionStats(mentions);
    if (!call || !call.at) return stats;
    const peakMcap = peak && peak.mcap ? moneyHtml(peak.mcap) : "";
    const peakMultiple = Number(peak && peak.multiple) || 0;
    const peakText = peakMcap
      ? `峰值 <span class="wf-call-mcap" style="color:#c58a00">${peakMcap}</span>${peakMultiple ? ` · <b class="peak">${peakMultiple.toFixed(2)}×</b>` : ""}`
      : "";
    const when = escapeText(formatTime(call.at));
    const ago = formatAgo(call.at);
    const stamp = ago
      ? `${when} · <span class="wf-ago" data-wf-ago="${Number(call.at) || 0}">${escapeText(ago)}</span>`
      : when;
    let detail = "";
    if (peakText || call.nowText) {
      const to = escapeText(call.nowText || "—");
      let mult = "";
      if (call.multiple) {
        const up = Number(call.multiple) >= 1;
        mult = ` · <b class="${up ? "up" : "down"}">${Number(call.multiple).toFixed(2)}×</b>`;
      }
      const currentText = call.nowText
        ? `当前 <span class="wf-call-mcap" style="color:#c58a00">${to}</span>${mult}`
        : "";
      detail = `首发→ ${[peakText, currentText].filter(Boolean).join(" · ")}`;
    }
    const pending = call.baseStatus === "unavailable"
      ? " · 首发基准无法核实"
      : call.baseStatus === "pending"
        ? " · 首发基准待补"
        : "";
    const startText = call.mcapText
      ? `${stamp} · <span class="wf-call-mcap" style="color:#c58a00">${escapeText(call.mcapText)}</span>`
      : `${stamp}${pending}`;
    return `<div class="wf-call wf-call-lines">
      <div class="wf-call-line">⏱ 首发 ${startText}</div>
      ${detail ? `<div class="wf-call-line wf-call-detail">${detail}</div>` : ""}
    </div>${stats}`;
  }

  /** 同时显示近 12 小时活动和 14 天累计；累计群数按不同群去重。 */
  function mentionStats(mentions) {
    const recent = mentions && mentions.recent
      ? mentions.recent
      : { count: (mentions && mentions.count) || 0, groups: (mentions && mentions.groups) || 0 };
    const total = mentions && mentions.total ? mentions.total : recent;
    const recentCount = Number(recent.count) || 0;
    const recentGroups = Number(recent.groups) || 0;
    const totalCount = Number(total.count) || 0;
    const totalGroups = Number(total.groups) || 0;
    const totalDays = Number(total.days) || 14;
    if (!totalCount) return "";
    const first = mentions && mentions.first;
    const who = first && (first.displayName || first.senderName || "群友");
    const group = first && (first.displayGroup || first.conversationName || "群聊");
    const firstText = who && group
      ? ` · ${escapeText(who)} 在 ${escapeText(group)} 首次提到`
      : "";
    return `<div class="wf-call is-mentions">📣 近 12 小时在 ${recentGroups} 个群提到 ${recentCount} 次｜${totalDays} 天累计在 ${totalGroups} 个群提到 ${totalCount} 次${firstText}</div>`;
  }

  function surgeMoney(value) {
    const parts = formatUsd(value);
    return parts.text ? `${escapeText(parts.text)}${escapeText(parts.unit)}` : "—";
  }

  function surgeWindow(seconds) {
    const total = Math.max(1, Number(seconds) || 0);
    if (total < 60) return `${total} 秒`;
    return `${Math.max(1, Math.round(total / 60))} 分钟`;
  }

  /** 异动卡沿用 CA 行情卡的两格倍数，数据不足时保留空位等补峰回填。 */
  function surgeMetricsHtml(token) {
    const peak = peakThroughNow(token, token && token.peak);
    const call = token && token.call && typeof token.call === "object"
      ? token.call
      : {};
    const baseMcap = Number(peak.baseMcap || call.baseMcap) || 0;
    const peakMcap = Number(peak.mcap) || 0;
    const liveMcap = Number(token && token.marketCap) || 0;
    const peakX = Math.max(
      Number(peak.multiple) || 0,
      baseMcap && peakMcap ? peakMcap / baseMcap : 0,
    );
    const liveX = Math.max(
      Number(call.multiple) || 0,
      baseMcap && liveMcap ? liveMcap / baseMcap : 0,
    );
    const trend = liveX >= 1 ? "up" : "down";
    const peakValue = peakX > 0 ? `${peakX.toFixed(2)}×` : "—";
    const liveValue = liveX > 0 ? `${liveX.toFixed(2)}×` : "—";
    return `<div class="wf-surge-metrics">
      <div class="wf-surge-metric" title="从群里第一次发现这个 CA 起，到之后记录到的最高市值">
        <span>峰值倍数</span>
        <strong class="${peakX >= 1 ? "up" : trend}">${peakValue}</strong>
        <em>发现后最高市值 ${surgeMoney(peakMcap)}</em>
      </div>
      <div class="wf-surge-metric">
        <span>实时倍数</span>
        <strong class="${liveX > 0 ? trend : ""}">${liveValue}</strong>
        <em>当前市值 ${surgeMoney(liveMcap)}</em>
      </div>
    </div>`;
  }

  function gmgnTokenHref(chain, address) {
    const net = String(chain || "bsc").trim().toLowerCase() || "bsc";
    return `https://gmgn.ai/${encodeURIComponent(net)}/token/${encodeURIComponent(String(address || ""))}`;
  }

  /** 异动摘要里的真正首发行，和下面 CA 卡片共用首发时间与基准市值。 */
  function surgeOriginHtml(surge) {
    const firstAt = Number(surge && surge.firstAt) || 0;
    if (!firstAt) return "";
    const ago = formatAgo(firstAt);
    const stamp = ago
      ? `${escapeText(formatTime(firstAt))} · <span class="wf-ago" data-wf-ago="${firstAt}">${escapeText(ago)}</span>`
      : escapeText(formatTime(firstAt));
    const firstMcap = Number(surge && surge.firstMcap) || 0;
    const base = firstMcap > 0
      ? ` · ${surgeMoney(firstMcap)}`
      : surge && surge.baseStatus === "unavailable"
        ? " · 首发基准无法核实"
        : surge && surge.baseStatus === "pending"
          ? " · 首发基准待补"
          : "";
    return `<div class="wf-surge-origin">⏱ 首发 ${stamp}${base}</div>`;
  }

  /** 自动检测卡的摘要头；下面是同一张 CA 行情卡。 */
  function surgeHtml(card) {
    const surge = card && card.surge;
    if (!surge) return "";
    const address = String(surge.address || "");
    const blocked = new Set(
      [...(card.blockedCas || []), ...(card.maskedCas || [])].map((item) =>
        caKey(item),
      ),
    );
    if (!address || blocked.has(caKey(address))) return "";
    const symbolText = surge.symbol ? `$${surge.symbol}` : "合约";
    const symbol = escapeText(symbolText);
    const pct = Math.max(0, Math.round((Number(surge.ratio) - 1) * 100));
    const count = Math.max(1, Number(surge.count) || 0);
    const groups = Number(surge.groups) || 1;
    const groupText = groups > 1 ? `${groups} 个群` : "1 个群";
    const fromName = escapeText(surge.fromName || "群友");
    const toName = escapeText(surge.toName || "群友");
    const fromGroup = surge.fromGroup
      ? `（${escapeText(surge.fromGroup)}）`
      : "";
    const chain = String(surge.chain || "").trim().toUpperCase();
    const fromAgo = formatAgo(surge.fromAt);
    const toAgo = formatAgo(surge.toAt);
    const fromStamp = fromAgo
      ? `${escapeText(formatTime(surge.fromAt))}（<span class="wf-ago" data-wf-ago="${Number(surge.fromAt) || 0}">${escapeText(fromAgo)}</span>）`
      : escapeText(formatTime(surge.fromAt));
    const toStamp = toAgo
      ? `${escapeText(formatTime(surge.toAt))}（<span class="wf-ago" data-wf-ago="${Number(surge.toAt) || 0}">${escapeText(toAgo)}</span>）`
      : escapeText(formatTime(surge.toAt));
    const copyAttrs = address
      ? `data-copy="${escapeText(address)}" data-copy-label="${symbol}" title="点击复制 ${symbol} 的合约地址"`
      : "";
    const muteAttrs = address && !blockedSet(card).has(caKey(address))
      ? `data-mute-ca="${escapeText(address)}" title="谁发这个合约都不显示"`
      : "";
    return `<section class="wf-surge" role="status" aria-label="市值异动提醒">
      <div class="wf-surge-mark" aria-hidden="true">⚡</div>
      <div class="wf-surge-main">
        <div class="wf-surge-kicker">
          <span>市值急速拉升</span>
          <button type="button" class="wf-surge-symbol" ${copyAttrs}>${symbol}</button>
          ${chain ? chainBadge(surge.chain) : ""}
        </div>
        <div class="wf-surge-numbers">
          <strong class="wf-surge-pct">+${pct}%</strong>
          <span class="wf-surge-fromto">${surgeMoney(surge.fromMcap)} <span aria-hidden="true">→</span> ${surgeMoney(surge.toMcap)}</span>
          <span class="wf-surge-window">${escapeText(surgeWindow(surge.seconds))}</span>
        </div>
        <div class="wf-surge-meta">10 分钟内提到 ${count} 次 · ${fromStamp} ${fromName}${fromGroup} → ${toStamp} ${toName} · ${groupText}</div>
        ${surgeOriginHtml(surge)}
      </div>
      <div class="wf-surge-actions">
        <button type="button" class="wf-surge-copy" ${copyAttrs}>⧉ 复制 CA</button>
        ${muteAttrs ? `<button type="button" class="wf-surge-mute" ${muteAttrs}>不看此CA</button>` : ""}
        <a class="wf-surge-link" href="${escapeText(gmgnTokenHref(surge.chain, address))}" target="_blank" rel="noreferrer">GMGN ↗</a>
      </div>
    </section>`;
  }

  /** 自动检测出来的异动卡：独立一条，不挂到任何聊天消息上。 */
  function surgeCardHtml(card) {
    const alert = surgeHtml(card);
    if (!alert) return "";
    const tokenCards = card.tokenCards || [];
    const metrics = tokenCards.length ? surgeMetricsHtml(tokenCards[0]) : "";
    const tokens = tokenCards
      .map((token) => tokenHtml(token, null, { showPeak: false }))
      .join("");
    return `<article class="wf-surge-item" data-id="${escapeText(card.id)}" data-group="${escapeText(card.conversationId || "")}" style="--wf-hue:${hue(card.conversationId || "surge")}">
      ${alert}
      ${metrics}
      ${tokens}
    </article>`;
  }

  function manualMultiple(value) {
    const number = Number(value) || 0;
    return number > 0 ? `${number.toFixed(2)}×` : "—";
  }

  /** 主动插入沿用原来的独立行情卡样式；持久化后仍由同一条信息流记录驱动。 */
  function manualInsertHtml(card) {
    const tokenCards = (card.tokenCards || []).filter(
      (token) => token && typeof token === "object",
    );
    const loading = tokenCards.length === 0;
    const token = tokenCards[0] || {};
    const lookup = card.manualLookup || {};
    const mentions = card.mentions || {};
    const first = mentions.first || {};
    const call = token.call || {};
    const peak = token.peak || {};
    const baseInfo = token.baseInfo || {};
    const address = String(
      token.address || (card.addresses || [])[0] || "",
    );
    const tokenMcap = Number(token.marketCap) || 0;
    const liveMcap = tokenMcap || Number(lookup.liveMcap) || 0;
    const peakMcap = Math.max(
      Number(lookup.peakMcap) || 0,
      Number(peak.mcap) || 0,
      liveMcap,
    );
    const baseMcap = Number(
      call.baseMcap || baseInfo.baseMcap || lookup.baseMcap,
    ) || 0;
    const liveX = baseMcap && liveMcap
      ? liveMcap / baseMcap
      : Number(call.multiple || lookup.liveX) || 0;
    const peakX = baseMcap && peakMcap
      ? peakMcap / baseMcap
      : Number(lookup.peakX) || 0;
    const baseSource = String(
      lookup.baseSource || call.baseSource || baseInfo.source || "",
    );
    const firstAt = Number(first.at || call.at) || 0;
    const baseAt = Number(call.baseAt || lookup.baseAt) || firstAt;
    const quotedAt = Number(token.quoteAt || lookup.refreshedAt) || 0;
    const stamp = escapeText(formatTime(card.createTime));
    const refreshedNote = loading
      ? " · 行情补全中…"
      : quotedAt
      ? ` · 行情 ${escapeText(formatTime(quotedAt))}`
      : "";
    const refreshButton = `<button type="button" class="token-pin-refresh"
      data-manual-refresh="${escapeText(card.id || "")}">刷新行情</button>`;

    let basis = loading
      ? "已写入信息流，正在后台补全行情、安全和峰值。"
      : "还没有拿到市值，倍数暂时为空。";
    const baseText = surgeMoney(baseMcap);
    if (!loading && (baseSource === "group" || baseSource === "call")) {
      const who = String(first.displayName || first.senderName || "");
      const group = String(first.displayGroup || first.conversationName || "");
      if (who === "我" && group === "group-pulse") {
        basis = `我 在 group-pulse 首次提到 · 本次查询市值 ${baseText}`;
      } else {
        const firstStamp = formatTime(firstAt || baseAt) || "本地记录";
        basis = `群内 ${firstStamp} 首次发现 · 发现时市值 ${baseText}`;
      }
    } else if (!loading && (baseSource === "kline" || baseSource === "verified")) {
      const firstStamp = formatTime(firstAt) || "本地记录";
      basis = `群内 ${firstStamp} 首次发现 · 用 ${formatTime(baseAt)} 的最早 K 线回补基准 ${baseText}`;
    } else if (!loading && baseSource === "first_local") {
      const firstStamp = formatTime(firstAt) || "本地记录";
      basis = `群内 ${firstStamp} 首次发现 · 当时无行情，暂用 ${formatTime(baseAt)} 的首个本地价格 ${baseText}`;
    } else if (!loading && baseSource === "query") {
      if (firstAt) {
        basis = `我 在 group-pulse 首次提到 · 本次查询市值 ${baseText}`;
      } else {
        basis = `群里还没有这个 CA 的价格记录，以本次查询的 ${baseText} 为基准。`;
      }
    }
    const recent = mentions.recent || {
      count: mentions.count,
      groups: mentions.groups,
    };
    const total = mentions.total || recent;
    if (Number(total.count)) {
      const totalDays = Number(total.days) || 14;
      basis += ` · 近 12 小时在 ${Number(recent.groups) || 0} 个群提到 ${
        Number(recent.count) || 0
      } 次 · ${totalDays} 天累计在 ${Number(total.groups) || 0} 个群提到 ${
        Number(total.count) || 0
      } 次`;
    }
    if (lookup.limited || token.limited) {
      basis += " · GMGN 限频中，行情可能不是最新";
    }
    const symbol = token.symbol
      ? `$${token.symbol}`
      : address
        ? `${address.slice(0, 8)}…`
        : "合约";
    const title = `${escapeText(symbol)}${
      token.name ? ` · ${escapeText(token.name)}` : ""
    }`;
    return `<section class="wf-card token-pin" data-id="${escapeText(card.id || "")}" aria-live="polite">
      <div class="token-pin-head">
        <div class="token-pin-title">
          <span class="token-pin-kicker">CA 行情卡 · ${stamp}${refreshedNote}</span>
          <strong>${title}</strong>
          <span>${escapeText(basis)}</span>
        </div>
        ${refreshButton}
      </div>
      <div class="token-pin-metrics">
        <div class="token-pin-metric" title="从第一次发现这个 CA 起，到之后记录到的最高市值">
          <span>峰值倍数</span>
          <strong class="${peakX >= 1 ? "up" : "down"}">${manualMultiple(peakX)}</strong>
          <em>发现后最高市值 ${surgeMoney(peakMcap)}</em>
        </div>
        <div class="token-pin-metric">
          <span>实时倍数</span>
          <strong class="${liveX >= 1 ? "up" : "down"}">${manualMultiple(liveX)}</strong>
          <em>当前市值 ${surgeMoney(liveMcap)}</em>
        </div>
      </div>
      <div class="wf-tokens">${tokenCards.length
        ? tokenHtml(token, mentions, { showPeak: false })
        : rawAddressHtml(address)}</div>
    </section>`;
  }

  function rawAddressHtml(address) {
    return `<div class="wf-token is-pending">${caRow(address)}<div class="wf-token-pending">正在查询代币信息…</div></div>`;
  }

  function contextBodyHtml(
    card,
    addresses,
    chains,
    meta,
    before,
    after,
  ) {
    const hasCa = Boolean((card.cas || []).length || (card.addresses || []).length);
    // 连发的那一串：这一格说的是「整串前后」三句，不是单独这一条
    const marker = (meta && meta.stackPos === "start" ? "这一串连发" : "本条")
      + (hasCa ? " · 含合约" : "");
    const blocked = blockedSet(card);
    // 自己这条也照邻居的格式列出来，前后连起来读才是一段完整的对话
    const ownText = String(card.text || "")
      || (card.renderType === "emoji" ? "[表情]" : card.mediaUrl ? "[图片]" : "…");
    const ownQuote = card.quoteText
      ? `<em class="wf-context-quote">${highlight(card.quoteText, addresses, chains, blocked)}</em>`
      : "";
    const line = (item, tag) => {
      const quote = item.quoteText
        ? `<em class="wf-context-quote">${highlight(item.quoteText, addresses, chains, blocked)}</em>`
        : "";
      // 上下文是聊天里挨着的几句，谁发的都算，所以每条都写上发言人
      const who = item.displayName || item.senderName || "群友";
      return `<div class="wf-context-item ${tag}">
        <div class="wf-context-meta">
          <span class="wf-context-who">${escapeText(who)}</span>
          <time>${escapeText(formatTime(item.createTime))}</time>
        </div>
        <p>${highlight(item.text || "…", addresses, chains, blocked)}${quote}</p>
      </div>`;
    };
    const own = `<div class="wf-context-item is-now">
      <div class="wf-context-meta">
        <span class="wf-context-who is-now">${marker}</span>
        <time>${escapeText(formatTime(card.createTime))}</time>
      </div>
      <p>${highlight(ownText, addresses, chains, blocked)}${ownQuote}</p>
    </div>`;
    const empty = !before.length && !after.length
      ? `<div class="wf-context-empty">这是附近能看到的全部消息。</div>`
      : "";
    return `${before.map((item) => line(item, "before")).join("")}
      ${own}
      ${after.map((item) => line(item, "after")).join("")}
      ${empty}`;
  }

  function contextBody(card, before, after, meta) {
    return contextBodyHtml(
      card,
      knownAddresses(card),
      chainMap(card),
      meta || {},
      before || [],
      after || [],
    );
  }

  function contextHtml(card, addresses, chains, meta) {
    const before = card.contextBefore || [];
    const after = card.contextAfter || [];
    const cached = Boolean(before.length || after.length || card.contextLoaded);
    const body = cached
      ? contextBodyHtml(card, addresses, chains, meta, before, after)
      : `<div class="wf-context-loading">展开时加载…</div>`;
    return `<details class="wf-context" data-context-id="${escapeText(card.id || "")}"
      data-stack-pos="${escapeText((meta && meta.stackPos) || "")}"
      data-context-loaded="${cached ? "1" : "0"}">
      <summary class="wf-context-label">前后 3 句</summary>
      <div class="wf-context-body">${body}</div>
    </details>`;
  }

  function lazyImg(url, className) {
    const src = escapeText(url || "");
    if (!src) return "";
    return `<img class="${className}" src="${src}" alt="" loading="lazy" decoding="async" onerror="this.remove()" />`;
  }

  function mediaHtml(card) {
    const sticker = card.renderType === "emoji";
    const kind = sticker ? "wf-emoji" : "wf-media";
    const miss = sticker ? "[表情]" : "[图片]";
    const src = escapeText(card.mediaUrl || "");
    const full = !sticker && card.mediaFullUrl ? ` data-wf-full="${escapeText(card.mediaFullUrl)}"` : "";
    if (!src) return "";
    return `<img class="${kind}" src="${src}"${full} alt="${miss}" loading="lazy" decoding="async" onerror="this.replaceWith('${miss}')" />`;
  }

  function avatarHtml(card, size) {
    const name = card.displayName || card.senderName || "群";
    const fallback = `background:hsl(${hue(card.senderUsername || name)} 62% 46%)`;
    const dim = size ? `style="${fallback};width:${size}px;height:${size}px"` : `style="${fallback}"`;
    if (card.avatarUrl) {
      return `<div class="wf-avatar" ${dim}>${lazyImg(card.avatarUrl, "")}<span>${escapeText(initial(name))}</span></div>`;
    }
    return `<div class="wf-avatar" ${dim}>${escapeText(initial(name))}</div>`;
  }

  function identityHtml(card) {
    const name = card.displayName || card.senderName || "群成员";
    const group = card.displayGroup || card.conversationName || "群聊";
    // 带合约的卡片多一个「不看此CA」：谁发这个 CA 都拦掉
    const address = (card.addresses || [])[0] || "";
    const alreadyMasked = maskedSet(card).has(caKey(address));
    const muteCa = address && !alreadyMasked
      ? `<button type="button" class="wf-mute" data-mute-ca="${escapeText(address)}" title="谁发这个合约都不显示">不看此CA</button>`
      : "";
    const nameClass = `wf-name${card.nameRemarked ? " is-remarked" : ""}${card.starred ? " is-starred" : ""}`;
    const groupClass = `wf-group${card.groupRemarked ? " is-remarked" : ""}`;
    const vip = card.starred
      ? `<span class="wf-vip${card.focusStarred ? " is-focus" : ""}">${card.focusStarred ? "重点关注" : "关注"}</span>`
      : "";
    const starLabel = card.starred
      ? card.focusStarred
        ? "重点关注用户（点击修改）"
        : "正常星标用户（点击修改）"
      : "设为星标或重点关注";
    const starClass = `wf-star${card.starred ? " on" : ""}${card.focusStarred ? " is-focus" : ""}`;
    return `
      <div class="wf-who">
        <button type="button" class="${nameClass}" data-remark-user title="${escapeText(name)} · 点击备注此人">${escapeText(name)}</button>
        ${vip}
        <span class="wf-in">在</span>
        <button type="button" class="${groupClass}" data-remark-group title="${escapeText(group)} · 点击给这个群写备注">${escapeText(group)}</button>
        ${card.demo ? `<span class="wf-demo">样例</span>` : ""}
        <button type="button" class="${starClass}" data-star title="${starLabel}">${card.starred ? "★" : "☆"}</button>
        <span class="wf-mutes">
          <button type="button" class="wf-mute" data-mute-user>不看此人</button>
          <button type="button" class="wf-mute" data-mute>不看此群</button>
          ${muteCa}
        </span>
      </div>`;
  }

  function quoteBlock(card, addresses, chains, masked) {
    if (!card.quoteText) return "";
    const who = {
      displayName: card.quoteName || "群友",
      senderUsername: card.quoteUsername || "",
      avatarUrl: card.quoteAvatarUrl || "",
    };
    const name = card.quoteName
      ? `<div class="wf-quote-name">${escapeText(card.quoteName)}</div>`
      : "";
    return `<div class="wf-quote">
      <div class="wf-quote-who">${avatarHtml(who, 28)}${name}</div>
      <div class="wf-quote-text">${highlight(card.quoteText, addresses, chains, masked)}</div>
    </div>`;
  }

  function hasTranslatableText(text) {
    const visible = String(text || "")
      .replace(/https?:\/\/\S+|www\.\S+|0x[a-fA-F0-9]{40,64}|\$[A-Za-z][A-Za-z0-9]{1,15}/g, " ")
      .replace(/\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g, " ")
      .replace(/(?<![\w.])@[A-Za-z_][A-Za-z0-9_.-]{0,63}\b/g, " ")
      .replace(/\[(?:图片|表情|视频|语音|位置|文件|转账|链接|消息)\]/g, " ");
    return (visible.match(/[A-Za-z]{2}/) || []).length > 0;
  }

  function translationHtml(card, addresses, chains, masked) {
    const translated = card.translation && String(card.translation.text || "");
    const translatedQuote = card.translation && String(card.translation.quoteText || "");
    const needsText = hasTranslatableText(card.text) && !translated;
    const needsQuote = hasTranslatableText(card.quoteText) && !translatedQuote;
    const buttonTitle = needsQuote && !needsText ? "翻译引用成中文" : "翻译成中文";
    const button = (needsText || needsQuote)
      ? `<button type="button" class="wf-translate-btn" data-translate-card="${escapeText(card.id || "")}" title="${buttonTitle}" aria-label="${buttonTitle}">译</button>`
      : "";
    if (translated || translatedQuote) {
      const collapsed = Boolean(card.translationCollapsed);
      const parts = [];
      if (translated) {
        parts.push(`<div class="wf-translation-text">${highlight(translated, addresses, chains, masked)}</div>`);
      }
      if (translatedQuote) {
        parts.push(`<div class="wf-translation-quote">
          <span>引用</span>
          <div>${highlight(translatedQuote, addresses, chains, masked)}</div>
        </div>`);
      }
      return `<section class="wf-translation${collapsed ? " is-collapsed" : ""}">
        <button type="button" class="wf-translation-head" data-translation-toggle="${escapeText(card.id || "")}">
          <span>中文翻译</span><em>${collapsed ? "展开" : "收起"}</em>
        </button>
        ${collapsed ? "" : parts.join("")}
      </section>${button}`;
    }
    if (card.translationLoading) {
      return '<div class="wf-translation-state is-loading">正在调用系统翻译…</div>';
    }
    if (card.translationError) {
      return `<div class="wf-translation-state is-error">
        <span>${escapeText(card.translationError)}</span>
        <button type="button" data-translate-card="${escapeText(card.id || "")}">重试</button>
      </div>`;
    }
    return button;
  }

  function bodyHtml(card, meta) {
    const tokens = card.tokenCards || [];
    const known = knownAddresses(card);
    const chains = chainMap(card);
    const masked = maskedSet(card);
    const blocked = blockedSet(card);
    const quote = quoteBlock(card, known, chains, blocked);
    const reply = card.quoteName ? `<div class="wf-reply">回复 ${escapeText(card.quoteName)}</div>` : "";
    // 被屏蔽的合约那一段盖成一行「已屏蔽的合约」，卡片和其余内容照旧
    const shownTokens = tokens.filter((token) => !masked.has(caKey(token.address)));
    const shownAddresses = (card.addresses || []).filter((item) => !masked.has(caKey(item)));
    // 「在 N 个群提到 M 次」只挂在主合约（第一个地址）那张小卡上
    const headAddress = caKey((card.addresses || [])[0] || "");
    const headMentions = (token) =>
      caKey(token.address) === headAddress ? card.mentions : null;
    const squares = shownTokens.length
      ? shownTokens.map((token) => tokenHtml(
        token,
        headMentions(token),
        { showPeak: false },
      )).join("")
      : shownAddresses.map(rawAddressHtml).join("");
    const maskedRow = masked.size ? `<div class="wf-token is-masked-slot">${maskedChip()}</div>` : "";
    const tokenStrip = squares || maskedRow
      ? `<div class="wf-tokens">${squares}${maskedRow}</div>`
      : "";
    // 有图时「[图片]」占位字就不重复显示了，图加载失败会换回这几个字。
    const onlyPlaceholder = Boolean(card.mediaUrl) && (
      (card.renderType === "image" && card.text === "[图片]")
      || (card.renderType === "emoji" && card.text === "[表情]")
    );
    const text = onlyPlaceholder
      ? ""
      : `<div class="wf-text">${highlight(card.text || "", known, chains, blocked)}</div>`;
    // 一串连发里每条都带同一份上下文，只在最上面那条挂出来，别重复 5 遍
    const context = showsContext(meta) ? contextHtml(card, known, chains, meta) : "";
    const translation = translationHtml(card, known, chains, blocked);
    return `${reply}
      ${text}
      ${card.mediaUrl ? mediaHtml(card) : ""}
      ${tokenStrip}
      ${context}
      ${quote}
      ${translation}`;
  }

  const STAR_COLORS = [
    { id: "mint", name: "薄荷绿（特别关注）", hex: "#b4eebf" },
    { id: "amber", name: "琥珀", hex: "#d97706" },
    { id: "red", name: "赤红", hex: "#dc2626" },
    { id: "rose", name: "玫红", hex: "#db2777" },
    { id: "violet", name: "紫罗兰", hex: "#7c3aed" },
    { id: "indigo", name: "靛蓝", hex: "#2563eb" },
    { id: "cyan", name: "青色", hex: "#0891b2" },
    { id: "green", name: "翠绿", hex: "#059669" },
    { id: "lime", name: "柠檬", hex: "#65a30d" },
    { id: "orange", name: "橙色", hex: "#ea580c" },
    { id: "slate", name: "石墨", hex: "#334155" },
  ];

  function starColorId(card) {
    const id = String(card.starColor || "mint");
    return STAR_COLORS.some((item) => item.id === id) ? id : "mint";
  }

  function cardClass(card) {
    const parts = ["wf-card"];
    if (card.starred) parts.push("is-starred", `star-${starColorId(card)}`);
    if (card.focusStarred) parts.push("is-priority-star");
    if (card.demo) parts.push("is-demo");
    if ((card.cas || []).length || (card.addresses || []).length) parts.push("is-ca");
    return parts.join(" ");
  }

  // 信息流新消息在上。同一人同一群、间隔不超过 5 分钟的连续发言，簇顶出昵称，后续只留头像。
  const STACK_GAP_SEC = 300;
  // 名字和群名一律显示完整（长名字靠 CSS 换行，不再截断加省略号）

  function sameSpeaker(a, b) {
    if (!a || !b) return false;
    if (a.manualInsert || b.manualInsert) return false;
    const user = a.senderUsername || "";
    const group = a.conversationId || "";
    if (!user || !group) return false;
    return user === (b.senderUsername || "") && group === (b.conversationId || "");
  }

  function closeInTime(a, b, gap) {
    const left = Number(a && a.createTime) || 0;
    const right = Number(b && b.createTime) || 0;
    if (!left || !right) return false;
    return Math.abs(left - right) <= gap;
  }

  function stackMeta(cards, index, gapSec) {
    const list = Array.isArray(cards) ? cards : [];
    const card = list[index];
    const raw = Number(gapSec);
    const gap = Number.isFinite(raw) && raw > 0 ? raw : STACK_GAP_SEC;
    if (!card) return { stacked: false, stackPos: "solo" };
    const newer = list[index - 1];
    const older = list[index + 1];
    const stacked = sameSpeaker(card, newer) && closeInTime(card, newer, gap);
    const continues = sameSpeaker(card, older) && closeInTime(card, older, gap);
    let stackPos = "solo";
    if (stacked && continues) stackPos = "mid";
    else if (stacked) stackPos = "end";
    else if (continues) stackPos = "start";
    return { stacked, stackPos };
  }

  function stackClass(meta) {
    const pos = meta && meta.stackPos;
    return pos && pos !== "solo" ? ` is-stack-${pos}` : "";
  }

  /** 上下文只挂在一串连发的最上面那条（stackPos=start），单条就是它自己。
      后端给同一串里的每条都填了同一份上下文，这里负责别重复渲染。 */
  function showsContext(meta) {
    const pos = meta && meta.stackPos;
    return !pos || pos === "start" || pos === "solo";
  }

  function cardHtml(card, meta) {
    if (card && card.synthetic === "surge") return surgeCardHtml(card);
    if (card && card.manualInsert) return manualInsertHtml(card);
    const tone = hue(card.conversationId || card.displayGroup || "g");
    const stacked = Boolean(meta && meta.stacked);
    const avatar = avatarHtml(card, stacked ? 36 : undefined);
    const head = stacked
      ? ""
      : `<div class="wf-head">
          ${identityHtml(card)}
          <time>${escapeText(formatTime(card.createTime))}</time>
        </div>`;
    const stackTime = stacked
      ? `<time class="wf-stack-time">${escapeText(formatTime(card.createTime))}</time>`
      : "";
    return `<article class="${cardClass(card)}${stackClass(meta)}" data-id="${escapeText(card.id)}" data-group="${escapeText(card.conversationId || "")}" data-user="${escapeText(card.senderUsername || "")}" style="--wf-hue:${tone}">
      ${avatar}
      <div class="wf-main">
        ${head}
        ${stackTime}
        ${bodyHtml(card, meta)}
      </div>
    </article>`;
  }

  function feedGroupIds(settings) {
    // 四个分组共用同一份群来源。
    const list = settings.all_feed_groups || [];
    return Array.isArray(list) ? list.filter(Boolean) : [];
  }

  function monitoredGroupIds(settings) {
    return (settings.groups || []).map((item) => item && item.id).filter(Boolean);
  }

  function selectedFeedGroups(stored, monitoredIds) {
    const all = Array.isArray(monitoredIds) ? monitoredIds.filter(Boolean) : [];
    const storedList = Array.isArray(stored) ? stored.filter(Boolean) : [];
    if (!storedList.length) return all.slice();
    return storedList.slice();
  }

  function nextFeedGroups(stored, groupId, monitoredIds) {
    const all = Array.isArray(monitoredIds) ? monitoredIds.filter(Boolean) : [];
    if (!groupId) return [];
    const selected = new Set(selectedFeedGroups(stored, all));
    if (selected.has(groupId)) selected.delete(groupId);
    else selected.add(groupId);
    const next = (selected.size <= all.length ? all.filter((id) => selected.has(id)) : Array.from(selected));
    if (!next.length || (all.length && next.length === all.length && next.every((id) => all.includes(id)))) {
      return [];
    }
    return next;
  }

  function groupListenUsers(settings, groupId) {
    const map = settings.group_users || {};
    if (!Object.prototype.hasOwnProperty.call(map, groupId)) return null;
    const list = map[groupId];
    return Array.isArray(list) ? list.filter(Boolean) : [];
  }

  function senderInFeed(card, settings) {
    if ((settings.blocked_users || []).includes(card.senderUsername)) return false;
    const users = groupListenUsers(settings, card.conversationId);
    if (users === null) return true;
    return users.includes(card.senderUsername);
  }

  function cardMentionsKeyword(card, keywords) {
    const text = [card && card.text, card && card.quoteText]
      .join("\n")
      .toLowerCase();
    return (keywords || []).some((word) => {
      const needle = String(word || "").trim().toLowerCase();
      return Boolean(needle) && text.includes(needle);
    });
  }

  /** 群来源、屏蔽、监听成员这些基础可见性；分组规则在 cardInMode 里再加。 */
  function cardInFeed(card, settings) {
    if ((settings.blocked_groups || []).includes(card.conversationId)) return false;
    if (card.synthetic === "surge") {
      const surge = card.surge || {};
      if (surge.fromUser && (settings.blocked_users || []).includes(surge.fromUser)) {
        return false;
      }
      const listeners = groupListenUsers(
        settings,
        surge.fromConv || card.conversationId,
      );
      if (surge.fromUser && listeners !== null && !listeners.includes(surge.fromUser)) {
        return false;
      }
      return !allCasBlocked(card, settings);
    }
    if (!senderInFeed(card, settings)) return false;
    // 「不看此CA」：整条都是被屏蔽的合约，卡片整个不显示
    if (allCasBlocked(card, settings)) return false;
    // 主动插入来自 group-pulse 自身，不受群来源勾选影响。
    if (card.manualInsert) return true;
    // Telegram 的群是登录时单独勾的，不走微信那套「群来源」筛选
    if (String(card.conversationId || "").startsWith("tg:")) return true;
    const selected = feedGroupIds(settings);
    if (selected.length) return selected.includes(card.conversationId);
    const monitored = monitoredGroupIds(settings);
    if (!monitored.length || card.demo) return true;
    return monitored.includes(card.conversationId);
  }

  /**
   * 四个分组共用的展示规则：
   * - 全部消息：所有监控消息；
   * - 只看 CA：任何人的 CA + 重点关注用户的全部发言 + 命中高亮关键词的发言；
   * - 只看星标：星标用户和重点关注用户的全部发言；
   * - 重点 CA：只展示重点关注用户发出的 CA，普通星标和普通发言都不放行。
   * 市值异动卡和主动插入卡不绑定发言人，只在「全部消息」「只看 CA」显示。
   */
  function cardInMode(card, settings, mode) {
    if (!cardInFeed(card, settings)) return false;
    // 系统异动卡和主动插入卡只在「全部消息」「只看 CA」展示。
    if (card.synthetic === "surge" || card.manualInsert) {
      return mode === "all" || mode === "ca";
    }
    if (mode === "all") return true;
    const hasCa = Boolean((card.addresses || []).length || (card.cas || []).length);
    const sender = String(card.senderUsername || "");
    const starred = new Set(settings.starred_users || []);
    const focused = new Set(settings.focus_starred_users || []);
    const tracked = starred.has(sender) || focused.has(sender);
    if (mode === "ca") {
      return (
        hasCa
        || focused.has(sender)
        || cardMentionsKeyword(card, settings.highlight_keywords)
      );
    }
    if (mode === "star") return tracked;
    if (mode === "focusCa") return focused.has(sender) && hasCa;
    return false;
  }

  root.WechatFeed = {
    cardHtml,
    formatUsd,
    formatAgo,
    stackMeta,
    contextBody,
    cardMentionsKeyword,
    cardInFeed,
    cardInMode,
    groupListenUsers,
    monitoredGroupIds,
    selectedFeedGroups,
    nextFeedGroups,
    allCasBlocked,
    hasTranslatableText,
  };
})(globalThis);
