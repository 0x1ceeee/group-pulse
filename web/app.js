// 用 ?t= 登录成功后，把令牌从地址栏抹掉：cookie 已经种好，URL 不必再留着它。
(() => {
  const url = new URL(location.href);
  if (!url.searchParams.has("t")) return;
  url.searchParams.delete("t");
  history.replaceState(null, "", `${url.pathname}${url.search}${url.hash}`);
})();

const PAGE_SIZE = 30;
// 两个上限，各管一件事：
//   MAX_RENDERED 管画多少 —— 每来一条新消息都要重绘一遍，画得越多越卡，
//                            真正吃资源的是 DOM，所以这个卡得紧。
//   MAX_LOADED   管存多少 —— 只是内存里的数组，轻得多；留大一点，
//                            这样"往下翻看更早的消息"仍然有用。
const MAX_RENDERED = 200;
const MAX_LOADED = 2000;
const RENDER_STEP = 100;
const FEED_SNAPSHOT_VERSION = 1;
const FEED_SNAPSHOT_MAX = 24;
const FEED_SNAPSHOT_TTL = 12 * 3600;
const FEED_SNAPSHOT_PREFIX = "wf.feedSnapshot.";
// 服务端一次返回足够多的命中；不再把几十页消息拉到浏览器里逐个筛。
const SEARCH_LIMIT = 200;

// 本地页的四个分组共用一套规则（web/feed.js 的 cardInMode，服务端按相同口径查询）：
//   「只看 CA」= 任何人的 CA + 重点关注用户的全部发言 + 命中高亮关键词的发言；
//   「只看星标」= 星标用户和重点关注用户的全部发言；
//   「重点 CA」= 只展示重点关注用户发出的 CA（普通星标用户的 CA 和普通发言都不展示）。
// 重点关注和关键词的额外放行不能漏到「重点 CA」里。
const MODE_ALL = "all";
const MODE_CA = "ca";
const MODE_STAR = "star";
const MODE_FOCUS_CA = "focusCa";
const MODES = [MODE_ALL, MODE_CA, MODE_STAR, MODE_FOCUS_CA];
const MODE_KEY = "wf.mode"; // 存在浏览器里，不占服务端配置
const LEGACY_FOCUS_MODE = "starCa"; // 旧版「星标 CA」，读到就迁成「重点 CA」
const LEGACY_STAR_KEY = "wf.starOnly"; // 旧版只有一个「只看星标」布尔值，读到就顺势升上来
const TG_CHAT_LIMIT = 300; // 跟后端 config._CHAT_LIMIT 对齐，超了保存会报错

/** 读回上次的分组。空字符串表示还没定，等拿到服务端设置再按 ca_only 补。 */
function readFeedMode() {
  const saved = localStorage.getItem(MODE_KEY);
  if (saved === LEGACY_FOCUS_MODE) {
    localStorage.setItem(MODE_KEY, MODE_FOCUS_CA);
    return MODE_FOCUS_CA;
  }
  if (MODES.includes(saved)) return saved;
  if (localStorage.getItem(LEGACY_STAR_KEY) === "1") return MODE_STAR;
  return "";
}

const state = {
  settings: {
    groups: [],
    gmgn_overlay: false,
    float_panel: false,
    blocked_groups: [],
    blocked_users: [],
    user_remarks: {},
    group_remarks: {},
    starred_users: [],
    focus_starred_users: [],
    group_users: {},
    ca_only: false,
    gmgn_ca_only: false,
    float_ca_only: false,
    all_feed_groups: [],
    ca_feed_groups: [],
    highlight_keywords: [],
    collapse_spam: true,
    board_allow_unverified: true,
    compact_ui: false,
    context_collapsed: true,
  },
  runtime: { upstream: "idle", detail: "正在读取状态" },
  messages: [],
  expandedRepeat: new Set(),
  expandedContract: new Set(),
  contextToggled: new Map(),
  contextVersions: new Map(),
  mode: readFeedMode(),
  renderLimit: MAX_RENDERED,
  directory: [],
  directoryQuery: "",
  query: "",
  search: {
    query: "",
    mode: "",
    messages: [],
    loaded: false,
    loading: false,
    hasMore: false,
    examined: 0,
  },
  hasMore: false,
  oldest: 0,
  oldestReceived: 0,
  loadingMore: false,
  feeds: {
    all: emptyFeedCache(),
    ca: emptyFeedCache(),
    star: emptyFeedCache(),
    focusCa: emptyFeedCache(),
  },
};

function emptyFeedCache() {
  return {
    messages: [],
    hasMore: false,
    oldest: 0,
    oldestReceived: 0,
    oldestId: "",
    loaded: false,
    loading: false,
    pendingReset: false,
  };
}

/** 清掉四个分组各自的缓存；切回去的时候再按需重新拉。 */
function resetFeeds() {
  for (const key of MODES) state.feeds[key] = emptyFeedCache();
  state.renderLimit = MAX_RENDERED;
  syncViewFromCache();
}

function resetAfterServerClear() {
  clearSearchResults();
  clearFeedSnapshots();
  resetFeeds();
  clearBoardCache();
  board.rows = [];
  board.at = 0;
  board.loaded = false;
  renderFeed();
  renderBoard();
}

function feedKey(mode = state.mode) {
  const normalized = mode === LEGACY_FOCUS_MODE ? MODE_FOCUS_CA : mode;
  return MODES.includes(normalized) ? normalized : MODE_ALL;
}

function activeCache() {
  return state.feeds[feedKey()];
}

function syncViewFromCache() {
  const cache = activeCache();
  state.messages = cache.messages;
  state.hasMore = cache.hasMore;
  state.oldest = cache.oldest;
  state.oldestReceived = cache.oldestReceived;
  state.loadingMore = cache.loading;
}

function feedSnapshotKey(mode) {
  return `wf.feedSnapshot.v${FEED_SNAPSHOT_VERSION}.${feedKey(mode)}`;
}

/** 聊天正文只放当前标签页的 sessionStorage，关掉标签页就消失。 */
function feedSnapshotStorage() {
  try {
    return window.sessionStorage;
  } catch {
    return null;
  }
}

function legacyFeedSnapshotStorage() {
  try {
    return window.localStorage;
  } catch {
    return null;
  }
}

function clearFeedSnapshots() {
  for (const storage of [feedSnapshotStorage(), legacyFeedSnapshotStorage()]) {
    if (!storage) continue;
    try {
      for (let index = storage.length - 1; index >= 0; index -= 1) {
        const key = storage.key(index) || "";
        if (key.startsWith(FEED_SNAPSHOT_PREFIX)) storage.removeItem(key);
      }
    } catch {
      // 浏览器禁用存储时没有需要清理的持久内容。
    }
  }
}

function clearLegacyFeedSnapshots() {
  const storage = legacyFeedSnapshotStorage();
  if (!storage) return;
  try {
    for (let index = storage.length - 1; index >= 0; index -= 1) {
      const key = storage.key(index) || "";
      if (key.startsWith(FEED_SNAPSHOT_PREFIX)) storage.removeItem(key);
    }
  } catch {
    // 老版本快照清理失败不影响当前页面。
  }
}

function persistFeedSnapshot(mode) {
  const key = feedKey(mode);
  const cache = state.feeds[key];
  if (!cache || !cache.loaded) return;
  const storage = feedSnapshotStorage();
  if (!storage) return;
  try {
    storage.setItem(
      feedSnapshotKey(key),
      JSON.stringify({
        at: Math.floor(Date.now() / 1000),
        messages: cache.messages.slice(0, FEED_SNAPSHOT_MAX),
        hasMore: cache.hasMore,
        oldest: cache.oldest,
        oldestReceived: cache.oldestReceived,
        oldestId: cache.oldestId,
      }),
    );
  } catch {
    try {
      storage.removeItem(feedSnapshotKey(key));
    } catch {
      // 浏览器禁用存储不影响当前页面。
    }
  }
}

function restoreFeedSnapshot(mode) {
  const key = feedKey(mode);
  const cache = state.feeds[key];
  const storage = feedSnapshotStorage();
  if (!storage) return false;
  let saved = null;
  try {
    saved = JSON.parse(storage.getItem(feedSnapshotKey(key)) || "null");
  } catch {
    storage.removeItem(feedSnapshotKey(key));
    return false;
  }
  if (
    !saved
    || Math.floor(Date.now() / 1000) - Number(saved.at || 0) > FEED_SNAPSHOT_TTL
    || !Array.isArray(saved.messages)
    || !saved.messages.length
  ) {
    storage.removeItem(feedSnapshotKey(key));
    return false;
  }
  cache.messages = saved.messages.slice(0, FEED_SNAPSHOT_MAX);
  cache.hasMore = Boolean(saved.hasMore);
  cache.oldest = Number(saved.oldest) || 0;
  cache.oldestReceived = Number(saved.oldestReceived) || 0;
  cache.oldestId = String(saved.oldestId || "");
  cache.loaded = true;
  return true;
}

let feedSnapshotTimer = 0;

function scheduleFeedSnapshotSave(mode = state.mode) {
  clearTimeout(feedSnapshotTimer);
  feedSnapshotTimer = window.setTimeout(() => persistFeedSnapshot(mode), 400);
}

const feed = document.querySelector("#feed");
const more = document.querySelector("#more");
const blockedBox = document.querySelector("#blocked");
const directory = document.querySelector("#directory");
const directorySearch = document.querySelector(".directory-search");
const directoryQuery = document.querySelector("#directory-query");
const notice = document.querySelector("#notice");
const backToTop = document.querySelector("#back-to-top");
const historyToast = document.querySelector("#history-toast");
const historyToastText = document.querySelector("#history-toast-text");
const historyToastRefresh = document.querySelector("#history-toast-refresh");
const historyToastClose = document.querySelector("#history-toast-close");
const runtime = document.querySelector("#runtime");
const query = document.querySelector("#query");
const caPin = document.querySelector("#ca-pin");
const modeBar = document.querySelector(".modebar .mode");
const notifyStarBox = document.querySelector("#notify-star");
const keywordsStatus = document.querySelector("#keywords-status");
const collapseSpamBox = document.querySelector("#collapse-spam");
const kwOpen = document.querySelector("#kw-open");
const kwCount = document.querySelector("#kw-count");
const kwDialog = document.querySelector("#kw-dialog");
const kwList = document.querySelector("#kw-list");
const kwForm = document.querySelector("#kw-form");
const kwInput = document.querySelector("#kw-input");
const uiToggle = document.querySelector("#ui-toggle");
const contextBox = document.querySelector("#context-collapsed");
const translationPrepare = document.querySelector("#translation-prepare");
const translationStatus = document.querySelector("#translation-status");
const starAlertSelect = document.querySelector("#star-alert");
const starAlertTest = document.querySelector("#star-alert-test");
const surgeAlertSelect = document.querySelector("#surge-alert");
const surgeAlertTest = document.querySelector("#surge-alert-test");
const keywordAlertSelect = document.querySelector("#keyword-alert");
const keywordAlertTest = document.querySelector("#keyword-alert-test");

// 页面向下滚出首屏后，才露出右下角的「回到顶部」按钮。
const BACK_TO_TOP_AFTER = 480;
let backToTopFrame = 0;

function syncBackToTop() {
  backToTopFrame = 0;
  const visible = window.scrollY > BACK_TO_TOP_AFTER;
  backToTop.classList.toggle("is-visible", visible);
  backToTop.tabIndex = visible ? 0 : -1;
}

window.addEventListener("scroll", () => {
  if (backToTopFrame) return;
  backToTopFrame = requestAnimationFrame(syncBackToTop);
}, { passive: true });

backToTop.addEventListener("click", () => {
  const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  backToTop.blur();
  window.scrollTo({ top: 0, behavior: reduceMotion ? "auto" : "smooth" });
});

syncBackToTop();

// 声音是浏览器在放，所以这个开关存在浏览器里，不动服务端配置。
const STAR_ALERT_KEY = "wf.starAlert";
const SURGE_ALERT_KEY = "wf.surgeAlert";
const KEYWORD_ALERT_KEY = "wf.keywordAlert";
const STAR_SOUNDS_KEY = "wf.starSounds"; // { 用户id: 声音id }，取消关注时删掉
const SURGE_ALERT_DEFAULT = "star-harp";
const KEYWORD_ALERT_DEFAULT = "keyword-voice";
const STAR_ALERT_SENDER_GAP = 60_000; // 同一个人 60 秒内只响一次
const STAR_ALERT_MAX_AGE = 120; // 超过 2 分钟的旧消息（回拉出来的）不响
let starAlertLast = { sender: "", at: 0 };
let starAlertUnlocked = false;
// 同一个提醒只响一次：卡片后来补行情、刷新都会再 patch，不能每次都响。
const seenSurgeAlerts = new Set();
const seenKeywordAlerts = new Set();

const SOUND_CHOICES = [
  { id: "star-bell", name: "清亮钟声", file: "star-bell.wav", contexts: ["star", "surge", "keyword"] },
  { id: "star-harp", name: "竖琴上行", file: "star-harp.wav", contexts: ["star", "surge", "keyword"] },
  { id: "star-voice", name: "语音播报", file: "star-voice.wav", contexts: ["star", "surge", "keyword"] },
  { id: "surge-voice", name: "市值急拉语音", file: "surge-voice.wav", contexts: ["surge"] },
  { id: "keyword-voice", name: "关键词语音", file: "keyword-voice.wav", contexts: ["keyword"] },
  { id: "sms", name: "短信提示音", file: "sms.mp3", contexts: ["star", "surge", "keyword"] },
  { id: "off", name: "不响", file: "", contexts: ["star", "surge", "keyword"] },
];
const STAR_SOUND_CHOICES = SOUND_CHOICES.filter((item) => item.contexts.includes("star"));
const SURGE_SOUND_CHOICES = SOUND_CHOICES.filter((item) => item.contexts.includes("surge"));
const KEYWORD_SOUND_CHOICES = SOUND_CHOICES.filter((item) => item.contexts.includes("keyword"));

/** 声音 id → 实际文件名。扩展名不一样（语音是 wav，短信那个是 mp3），
    所以不能拿 id 拼后缀，必须在这里写死。 */
function soundFile(id) {
  const found = SOUND_CHOICES.find((item) => item.id === id);
  return found ? found.file : "";
}

function starAlertMode() {
  const saved = localStorage.getItem(STAR_ALERT_KEY);
  return STAR_SOUND_CHOICES.some((item) => item.id === saved) ? saved : "star-bell";
}

function surgeAlertMode() {
  const saved = localStorage.getItem(SURGE_ALERT_KEY);
  return SURGE_SOUND_CHOICES.some((item) => item.id === saved)
    ? saved
    : SURGE_ALERT_DEFAULT;
}

function keywordAlertMode() {
  const saved = localStorage.getItem(KEYWORD_ALERT_KEY);
  return KEYWORD_SOUND_CHOICES.some((item) => item.id === saved)
    ? saved
    : KEYWORD_ALERT_DEFAULT;
}

function starSoundMap() {
  try {
    const parsed = JSON.parse(localStorage.getItem(STAR_SOUNDS_KEY) || "{}");
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function setStarSound(userId, sound) {
  const map = starSoundMap();
  if (sound) {
    map[userId] = sound;
  } else {
    delete map[userId];
  }
  localStorage.setItem(STAR_SOUNDS_KEY, JSON.stringify(map));
}

/** 这个人单独设过就用他的，没设过就跟着全局默认走。 */
function soundForUser(userId) {
  const map = starSoundMap();
  return Object.prototype.hasOwnProperty.call(map, userId) ? map[userId] : starAlertMode();
}

let starAlertAudio = null;
const soundAudioCache = new Map();

function loadSoundAudio(file) {
  let audio = soundAudioCache.get(file);
  if (audio) return audio;
  audio = new Audio(`/assets/sounds/${file}`);
  audio.preload = "auto";
  audio.load();
  soundAudioCache.set(file, audio);
  return audio;
}

// 页面加载后先把可选声音取到本地，第一次点「试听」就能立即响。
for (const item of SOUND_CHOICES) {
  if (item.file) loadSoundAudio(item.file);
}

function playStarSound(name, preview = false) {
  const file = soundFile(name);
  if (!file) return;
  const audio = loadSoundAudio(file);
  if (starAlertAudio && starAlertAudio !== audio) {
    try {
      starAlertAudio.pause();
    } catch {
      /* 忽略：上一段没播完而已 */
    }
  }
  // 同一个声音连续点「试听」时，从头再放一遍；提前预载后不必等网络。
  starAlertAudio = audio;
  try {
    audio.pause();
    audio.currentTime = 0;
    audio.volume = 1;
  } catch {
    /* 忽略：换音源时浏览器偶尔不允许改 currentTime */
  }
  audio
    .play()
    .then(() => {
      starAlertUnlocked = true;
    })
    .catch((error) => {
      // 不再静默失败：出问题必须看得见，否则根本不知道是文件找不到还是被浏览器拦了。
      setNotice(
        preview
          ? `播放失败（${file}）：${(error && error.name) || "未知原因"}`
          : "浏览器还没放行声音：点一下页面任意位置，之后就能正常响了。",
      );
    });
}

const NOTIFY_KEY = "wf.notifyStar";

function notifyWanted() {
  if (localStorage.getItem(NOTIFY_KEY) !== "1") return false;
  if (typeof Notification === "undefined" || Notification.permission !== "granted") return false;
  return document.hidden; // 页面就在眼前的话，弹通知只会碍事
}

function pushNotification(card) {
  const who = card.senderName || "星标用户";
  const where = groupLabel(card.conversationId, card.conversationName);
  const body = String(card.text || "").replace(/\s+/g, " ").trim().slice(0, 90);
  try {
    const note = new Notification(`⭐ ${who} 发了合约 · ${where}`, {
      body: body || (card.addresses || [])[0] || "",
      tag: String(card.id || ""),
    });
    note.onclick = () => {
      window.focus();
      note.close();
    };
  } catch {
    /* 通知被系统拦掉就算了，别影响页面 */
  }
}

/** 比较合约地址：EVM 十六进制不区分大小写；Solana 等 base58 地址保留原样。 */
function caKey(address) {
  const text = String(address || "").trim();
  return text.slice(0, 2).toLowerCase() === "0x" ? text.toLowerCase() : text;
}

function caSet(card) {
  return [...new Set((card.addresses || []).map(caKey).filter(Boolean))].sort();
}

function isCaBlocked(address) {
  const key = caKey(address);
  if (!key) return false;
  return (state.settings.blocked_cas || []).some((item) => caKey(item) === key);
}

/** 星标用户发合约才响/弹。自己发的、回拉的旧消息、非星标的人都不算。 */
function alertOnStarredContract(card) {
  if (!card) return;
  const mode = soundForUser(card.senderUsername);
  const wantSound = mode !== "off";
  const wantNote = notifyWanted();
  if (!wantSound && !wantNote) return;
  if (card.isSent) return;
  const now = Date.now();
  const created = Number(card.createTime || 0) * 1000;
  if (!created || now - created > STAR_ALERT_MAX_AGE * 1000) return;
  if (!(card.addresses || []).length) return;
  // 「不看此CA」过的合约不响：屏蔽就是要它彻底安静
  if ((card.addresses || []).some(isCaBlocked)) return;
  if (!new Set(state.settings.starred_users || []).has(card.senderUsername)) return;
  if (starAlertLast.sender === card.senderUsername && now - starAlertLast.at < STAR_ALERT_SENDER_GAP) {
    return;
  }
  starAlertLast = { sender: card.senderUsername, at: now };
  if (wantSound) playStarSound(mode);
  if (wantNote) pushNotification(card);
}

/** 市值异动是 token 级的，提示音单独设置，不走星标用户的判断。 */
function alertOnSurge(card) {
  const surge = card && card.surge;
  if (!surge) return;
  if (card.isSent) return;
  if (isCaBlocked(surge.address)) return;
  if ((state.settings.blocked_groups || []).includes(card.conversationId)) return;
  if (surge.fromUser && (state.settings.blocked_users || []).includes(surge.fromUser)) return;
  const listeners = window.WechatFeed.groupListenUsers(
    state.settings,
    surge.fromConv || card.conversationId,
  );
  if (surge.fromUser && listeners !== null && !listeners.includes(surge.fromUser)) return;
  const alertedAt = Number(surge.alertAt || 0);
  if (!alertedAt || Date.now() / 1000 - alertedAt > STAR_ALERT_MAX_AGE) return;
  const mode = surgeAlertMode();
  if (mode !== "off") playStarSound(mode);
  if (!notifyWanted()) return;
  const symbol = surge.symbol ? `$${surge.symbol}` : "合约";
  const pct = Math.max(0, Math.round((Number(surge.ratio) - 1) * 100));
  const minutes = Math.max(1, Math.round((Number(surge.seconds) || 0) / 60));
  try {
    const note = new Notification(`⚡ ${symbol} 市值急速拉升`, {
      body: `+${pct}% · ${minutes} 分钟 · 10 分钟内 ${surge.count || 1} 次提到`,
      tag: String(surge.id || ""),
    });
    note.onclick = () => {
      window.focus();
      note.close();
    };
  } catch {
    /* 通知被系统拦掉就算了，异动条已经插进信息流 */
  }
}

/** 关键词语音只给星标和重点关注用户，且每条消息首次到达时只响一次。 */
function alertOnKeyword(card) {
  if (!card || card.synthetic === "surge" || card.isSent) return;
  const keywords = state.settings.highlight_keywords || [];
  if (!window.WechatFeed.cardMentionsKeyword(card, keywords)) return;
  const starred = new Set(state.settings.starred_users || []);
  const focusStarred = new Set(state.settings.focus_starred_users || []);
  if (!starred.has(card.senderUsername) && !focusStarred.has(card.senderUsername)) {
    return;
  }
  if ((state.settings.blocked_groups || []).includes(card.conversationId)) return;
  if ((state.settings.blocked_users || []).includes(card.senderUsername)) return;
  const listeners = window.WechatFeed.groupListenUsers(
    state.settings,
    card.conversationId,
  );
  if (listeners !== null && !listeners.includes(card.senderUsername)) return;
  if (window.WechatFeed.allCasBlocked(card, state.settings)) return;
  // 这个人自己的星标/重点关注提示音设为「不响」时，关键词提醒也保持安静。
  // 没单独设置的人继续沿用星标全局提示音。
  if (soundForUser(card.senderUsername) === "off") return;
  const created = Number(card.createTime || 0) * 1000;
  if (!created || Date.now() - created > STAR_ALERT_MAX_AGE * 1000) return;
  const mode = keywordAlertMode();
  if (mode !== "off") playStarSound(mode);
}

function trackKeywordAlert(card) {
  if (!card || !window.WechatFeed.cardMentionsKeyword(
    card,
    state.settings.highlight_keywords || [],
  )) return;
  const id = String(card.id || "");
  if (!id || seenKeywordAlerts.has(id)) return;
  seenKeywordAlerts.add(id);
  if (seenKeywordAlerts.size > 500) {
    const oldest = seenKeywordAlerts.values().next().value;
    if (oldest) seenKeywordAlerts.delete(oldest);
  }
  alertOnKeyword(card);
}

function trackSurgeAlert(card) {
  const surge = card && card.surge;
  if (!surge || !surge.id || seenSurgeAlerts.has(surge.id)) return;
  seenSurgeAlerts.add(surge.id);
  if (seenSurgeAlerts.size > 500) {
    const oldest = seenSurgeAlerts.values().next().value;
    if (oldest) seenSurgeAlerts.delete(oldest);
  }
  alertOnSurge(card);
}

/* ---- 标签页标题上的未读数：切到别的标签也能一眼看到有没有新合约 ----
   四个分组各记一份，标题只报「只看 CA」那一份：普通闲聊不会把数字顶上去。
   计数沿用列表的同一套规则（群来源、屏蔽的人、只听部分人），跟「只看 CA」里看到的一致。
   想让数字跟着当前分组走，把下面 renderTitle() 里的 MODE_CA 换成 feedKey() 就行。 */
const BASE_TITLE = document.title || "群脉";
const unreadByMode = Object.fromEntries(MODES.map((mode) => [mode, 0]));

/** 这条消息算不算某个分组里的。四个分组都走 web/feed.js 的同一套规则。 */
function modeHasCard(mode, card) {
  return window.WechatFeed.cardInMode(card, state.settings, mode);
}

function renderTitle() {
  const count = unreadByMode[MODE_CA] || 0;
  document.title = count ? `(${count}) ${BASE_TITLE}` : BASE_TITLE;
}

function bumpUnread(card) {
  let hit = false;
  for (const mode of MODES) {
    if (!modeHasCard(mode, card)) continue;
    unreadByMode[mode] += 1;
    hit = true;
  }
  if (hit) renderTitle();
}

function clearUnread() {
  let had = false;
  for (const mode of MODES) {
    if (unreadByMode[mode]) had = true;
    unreadByMode[mode] = 0;
  }
  if (had) renderTitle();
}

document.addEventListener("visibilitychange", () => {
  if (!document.hidden) clearUnread();
});
window.addEventListener("focus", clearUnread);

function esc(text) {
  return String(text ?? "").replace(
    /[&<>"']/g,
    (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[ch],
  );
}

function escapeRegExp(text) {
  return String(text).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** 重复发言的指纹。合约优先：同一个群里发同一个合约就算重复，配文不一样也认，
    谁发的不管 —— 不同人发同一个 CA 一样算重复。没有合约的就看正文。
    perSender 为真时把发言人算进指纹（重点 CA 用：那里要看"谁在喊"，不跨人合并）。
    只有图片 / 表情的认不出是不是重复，返回空字符串（不折）。 */
function repeatKey(card, perSender = false) {
  const addresses = caSet(card);
  const text = String(card.text || "").trim();
  const content = addresses.length ? addresses.join(",") : text;
  if (!content) return "";
  const parts = [card.conversationId || ""];
  if (perSender) parts.push(card.senderUsername || "");
  parts.push(content);
  return parts.join("::");
}

/**
 * 两条**紧挨着**的记录是否重复。第一条和第三条一样、中间隔着别的消息时不算重复。
 *
 * - 同一个群里的同一个 CA / 同一段正文：由「折叠重复」开关控制；
 * - 不同群转发同一个 CA：只要两条记录紧挨着就折，「重点 CA」不做这层；
 * - 「重点 CA」只折同一个人的重复，不同人喊同一个 CA 要分开看。
 */
function isManualInsertCard(card) {
  // 用户主动插入的 CA：永远单独成条，不参与连发堆叠或重复折叠。
  return Boolean(card && card.manualInsert);
}

/** 星标用户（包括其中的重点关注用户）发的任何消息都单独成条，CA 也不折。 */
function isStarredSender(card) {
  const sender = String(card && card.senderUsername || "");
  if (!sender) return false;
  return (
    (state.settings.starred_users || []).includes(sender)
    || (state.settings.focus_starred_users || []).includes(sender)
  );
}

function collapseExempt(card) {
  return isManualInsertCard(card) || isStarredSender(card);
}

function adjacentDuplicateKey(left, right, perSender, collapseSpam) {
  // 星标消息既不能被折，也不能把旁边的普通消息带进同一个折叠组。
  if (collapseExempt(left) || collapseExempt(right)) return "";
  const leftCas = caSet(left);
  const rightCas = caSet(right);
  const sameCas = leftCas.length > 0 && leftCas.join("\0") === rightCas.join("\0");

  if (sameCas) {
    const contractKey = leftCas.join(",");
    if (String(left.conversationId || "") === String(right.conversationId || "")) {
      if (!collapseSpam) return "";
      if (perSender && left.senderUsername !== right.senderUsername) return "";
      const sender = perSender ? String(left.senderUsername || "") : "";
      return `ca::${sender}::${contractKey}`;
    }
    if (state.mode === MODE_FOCUS_CA) return "";
    return `ca::${contractKey}`;
  }

  if (!collapseSpam) return "";
  if (String(left.conversationId || "") !== String(right.conversationId || "")) return "";
  if (perSender && left.senderUsername !== right.senderUsername) return "";
  const leftKey = repeatKey(left, perSender);
  if (!leftKey || leftKey !== repeatKey(right, perSender)) return "";
  return `repeat::${leftKey}`;
}

/** 只折连续重复：从最新一条往后扫，遇到不同的记录就断开当前这一组。 */
function collapseCards(cards) {
  const perSender = state.mode === MODE_FOCUS_CA;
  const collapseSpam = state.settings.collapse_spam !== false;
  const rows = [];
  let index = 0;

  while (index < cards.length) {
    const anchor = cards[index];
    if (collapseExempt(anchor)) {
      rows.push({ kind: "card", card: anchor });
      index += 1;
      continue;
    }
    if (anchor.synthetic) {
      rows.push({ kind: "card", card: anchor });
      index += 1;
      continue;
    }

    const run = [anchor];
    let key = "";
    let next = index + 1;
    while (next < cards.length) {
      if (cards[next].synthetic) break;
      const relation = adjacentDuplicateKey(
        run[run.length - 1],
        cards[next],
        perSender,
        collapseSpam,
      );
      if (!relation || (key && relation !== key)) break;
      key = relation;
      run.push(cards[next]);
      next += 1;
    }

    if (!key) {
      rows.push({ kind: "card", card: anchor });
      index += 1;
      continue;
    }

    const rest = run.slice(1);
    const groups = [...new Set(run.map((card) => String(card.conversationId || "")))];
    const isContract = key.startsWith("ca::") && groups.length > 1;
    if (isContract) {
      const addresses = caSet(anchor).join(",");
      if (state.expandedContract.has(addresses)) {
        for (const card of run) rows.push({ kind: "card", card });
      } else {
        rows.push({ kind: "card", card: anchor });
        rows.push({
          kind: "fold",
          fold: {
            kind: "contract",
            key: addresses,
            anchorId: String(anchor.id || ""),
            count: rest.length,
            groups: groups.length,
            names: [...new Set(
              rest.map((card) => groupLabel(card.conversationId, card.conversationName)),
            )],
          },
        });
      }
    } else if (state.expandedRepeat.has(key)) {
      for (const card of run) rows.push({ kind: "card", card });
    } else {
      const shown = present(anchor);
      const anchorSender = String(anchor.senderUsername || "");
      const others = new Set(
        rest
          .map((card) => String(card.senderUsername || ""))
          .filter((id) => id && id !== anchorSender),
      );
      rows.push({ kind: "card", card: anchor });
      rows.push({
        kind: "fold",
        fold: {
          kind: "repeat",
          key,
          anchorId: String(anchor.id || ""),
          count: rest.length,
          others: others.size,
          name: shown.displayName,
          group: shown.displayGroup,
        },
      });
    }
    index += run.length;
  }
  return rows;
}

function foldHtml(fold) {
  if (fold.kind === "contract") {
    const names = fold.names.slice(0, 3).map(esc).join("、");
    const more = fold.names.length > 3 ? " 等" : "";
    return (
      `<div class="wf-fold wf-fold-ca" data-fold-ca="${esc(fold.key)}" role="button" tabindex="0">` +
      `同一合约还有 ${fold.count} 条重复 · 涉及 ${fold.groups} 个群：${names}${more} · 点击展开</div>`
    );
  }
  const who = esc(fold.name);
  const where = fold.group ? `（${esc(fold.group)}）` : "";
  const others = Number(fold.others) || 0;
  const alsoBy = others ? `（另有 ${others} 人也在发）` : "";
  return (
    `<div class="wf-fold" data-fold="${esc(fold.key)}" role="button" tabindex="0">` +
    `<strong>${who}</strong>${where} 还有 ${fold.count} 条重复内容${alsoBy}被折叠 · 点击展开</div>`
  );
}

/** 「前后 3 句」可折叠。状态按卡片 id 记，重渲染后不会塌陷/弹开。 */
function findFeedCard(cardId) {
  if (!cardId) return null;
  for (const mode of MODES) {
    const found = state.feeds[mode].messages.find((item) => item.id === cardId);
    if (found) return found;
  }
  const searched = state.search.messages.find((item) => item.id === cardId);
  if (searched) return searched;
  return state.messages.find((item) => item.id === cardId) || null;
}

function updateFeedCard(cardId, patch) {
  if (!cardId) return null;
  const seen = new Set();
  let found = null;
  const lists = [
    ...MODES.map((mode) => state.feeds[mode].messages),
    state.search.messages,
    state.messages,
  ];
  for (const list of lists) {
    for (const card of list) {
      if (!card || card.id !== cardId || seen.has(card)) continue;
      seen.add(card);
      Object.assign(card, patch);
      found = card;
    }
  }
  return found;
}

async function translateCard(cardId) {
  const card = findFeedCard(cardId);
  if (!card || card.translationLoading) return;
  updateFeedCard(cardId, {
    translationLoading: true,
    translationError: "",
  });
  renderFeed({ incremental: true });
  try {
    const payload = await readJson(await fetch("/api/translate", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ cardId }),
    }));
    updateFeedCard(cardId, {
      translation: payload.translation,
      translationLoading: false,
      translationError: "",
      translationCollapsed: false,
    });
    scheduleFeedSnapshotSave();
  } catch (error) {
    updateFeedCard(cardId, {
      translationLoading: false,
      translationError: error.message,
    });
    setNotice(error.message);
  }
  renderFeed({ incremental: true });
}

async function prepareSystemTranslation() {
  if (!translationPrepare || !translationStatus) return;
  translationPrepare.disabled = true;
  translationStatus.textContent = "正在检查…";
  try {
    const status = await readJson(await fetch("/api/translation/status"));
    if (status.ready) {
      translationStatus.textContent = "中英语言包已就绪";
      return;
    }
    if (status.status !== "supported") {
      translationStatus.textContent = status.message || "系统翻译不可用";
      return;
    }
    translationStatus.textContent = "等待系统准备语言包…";
    const ready = await readJson(
      await fetch("/api/translation/prepare", { method: "POST" }),
    );
    translationStatus.textContent = ready.ready
      ? "中英语言包已就绪"
      : ready.message || "语言包尚未准备好";
  } catch (error) {
    translationStatus.textContent = error.message;
  } finally {
    translationPrepare.disabled = false;
  }
}

/** 同一群来了新消息后，已经展开过的「后 3 句」需要重新加载。 */
function invalidateContexts(conversationId) {
  if (!conversationId) return;
  const lists = [
    ...MODES.map((mode) => state.feeds[mode].messages),
    state.search.messages,
    state.messages,
  ];
  const seen = new Set();
  for (const list of lists) {
    for (const card of list) {
      if (!card || seen.has(card.id) || card.conversationId !== conversationId) continue;
      seen.add(card.id);
      if (!card.contextLoaded && !card.contextBefore && !card.contextAfter) continue;
      state.contextVersions.set(card.id, (state.contextVersions.get(card.id) || 0) + 1);
      card.contextLoaded = false;
      delete card.contextBefore;
      delete card.contextAfter;
    }
  }
}

async function loadContext(box, cardId) {
  if (!box || !cardId || box.dataset.contextLoaded === "1") return;
  const body = box.querySelector(".wf-context-body");
  if (!body) return;
  box.dataset.contextLoaded = "1";
  const version = (state.contextVersions.get(cardId) || 0) + 1;
  state.contextVersions.set(cardId, version);
  body.innerHTML = '<div class="wf-context-loading">加载中…</div>';
  try {
    const payload = await readJson(
      await fetch(`/api/context?id=${encodeURIComponent(cardId)}`),
    );
    if (state.contextVersions.get(cardId) !== version) return;
    const card = findFeedCard(cardId) || payload.card;
    if (card) {
      card.contextBefore = payload.before || [];
      card.contextAfter = payload.after || [];
      card.contextLoaded = true;
    }
    body.innerHTML = WechatFeed.contextBody(
      card,
      payload.before || [],
      payload.after || [],
      { stackPos: box.dataset.stackPos || "" },
    );
    markKeywords(body);
  } catch (error) {
    if (state.contextVersions.get(cardId) !== version) return;
    box.dataset.contextLoaded = "0";
    body.innerHTML = `<div class="wf-context-empty">上下文加载失败：${esc(error.message)}</div>`;
  }
}

function applyContextState(root = feed) {
  const defaultOpen = state.settings.context_collapsed === false;
  for (const box of root.querySelectorAll("details.wf-context")) {
    const host = box.closest("[data-id]");
    const key = host ? host.dataset.id || "" : "";
    box.open = state.contextToggled.has(key) ? state.contextToggled.get(key) : defaultOpen;
    box.addEventListener("toggle", () => {
      if (key) state.contextToggled.set(key, box.open);
      if (box.open) loadContext(box, key).catch((error) => setNotice(error.message));
    });
    if (box.open) loadContext(box, key).catch((error) => setNotice(error.message));
  }
}

/** 把命中的词包起来。搜索词优先于设置里的固定关键词。只动文本节点，不碰已有标签。 */
function markTerms(root, selectors, words, searchWords = []) {
  const terms = [];
  const seen = new Set();
  for (const word of [...searchWords, ...words]) {
    const text = String(word || "");
    const key = text.toLowerCase();
    if (!text || seen.has(key)) continue;
    seen.add(key);
    terms.push(text);
  }
  if (!terms.length) return;
  const searchKeys = new Set(searchWords.map((word) => String(word || "").toLowerCase()));
  const pattern = new RegExp(terms.map(escapeRegExp).join("|"), "gi");
  for (const host of root.querySelectorAll(selectors)) {
    const walker = document.createTreeWalker(host, NodeFilter.SHOW_TEXT);
    const targets = [];
    while (walker.nextNode()) {
      if (pattern.test(walker.currentNode.nodeValue || "")) targets.push(walker.currentNode);
      pattern.lastIndex = 0;
    }
    for (const node of targets) {
      const text = node.nodeValue || "";
      const fragment = document.createDocumentFragment();
      let last = 0;
      pattern.lastIndex = 0;
      for (let match = pattern.exec(text); match; match = pattern.exec(text)) {
        if (match.index > last) {
          fragment.append(document.createTextNode(text.slice(last, match.index)));
        }
        const mark = document.createElement("mark");
        mark.className = searchKeys.has(match[0].toLowerCase())
          ? "wf-kw is-search"
          : "wf-kw";
        mark.textContent = match[0];
        fragment.append(mark);
        last = match.index + match[0].length;
        if (!match[0].length) pattern.lastIndex += 1;
      }
      if (last < text.length) fragment.append(document.createTextNode(text.slice(last)));
      node.parentNode.replaceChild(fragment, node);
    }
  }
}

/** 合约行只显示缩写，但搜索的是完整 CA：命中的代币名和合约缩写一起标黄。 */
function markAddressTerms(root, address) {
  const needle = String(address || "").toLowerCase();
  if (!needle) return;
  for (const host of root.querySelectorAll(".wf-ca-addr[title], .wf-symbol[data-copy]")) {
    const value = host.classList.contains("wf-ca-addr")
      ? host.getAttribute("title")
      : host.getAttribute("data-copy");
    if (!String(value || "").toLowerCase().includes(needle)) continue;
    const text = host.textContent || "";
    if (!text || host.querySelector(".wf-kw.is-search")) continue;
    const mark = document.createElement("mark");
    mark.className = "wf-kw is-search";
    mark.textContent = text;
    host.replaceChildren(mark);
  }
}

function markKeywords(root) {
  const fixedWords = (state.settings.highlight_keywords || []).filter((word) => word);
  const searchQuery = parseSearchQuery();
  const searchWords = searchQuery.needle ? [searchQuery.needle] : [];
  const contentSearchWords = searchQuery.people || searchQuery.groups ? [] : searchWords;
  const contentSelectors = [
    ".wf-text",
    ".wf-quote-text",
    ".wf-context-item > p",
    ".wf-ca-addr",
    ".wf-symbol",
    ".wf-token-id > em",
    ".wf-chain",
    ".wf-mcap-pool",
    ".wf-token-tags .wf-tag",
  ].join(", ");
  markTerms(
    root,
    contentSelectors,
    fixedWords,
    contentSearchWords,
  );
  if (searchQuery.people) markTerms(root, ".wf-name", [], searchWords);
  if (searchQuery.groups) markTerms(root, ".wf-group", [], searchWords);
  if (!searchQuery.people && !searchQuery.groups) {
    const rawSearch = String(state.query || "").trim();
    markAddressTerms(root, contractInQuery(rawSearch));
  }
}

function setNotice(text) {
  notice.textContent = text || "";
}

function hideTelegramHistoryToast() {
  if (historyToast) historyToast.hidden = true;
}

/** 补历史只发这一条轻量事件；不自动刷新，也不逐条重绘页面。 */
function showTelegramHistoryToast(count) {
  if (!historyToast) return;
  historyToastText.textContent = `Telegram 历史已补入 ${Number(count || 0)} 条，刷新后查看`;
  historyToast.hidden = false;
}

if (historyToastRefresh) {
  historyToastRefresh.addEventListener("click", async () => {
    hideTelegramHistoryToast();
    try {
      await reloadFeeds();
      setNotice("已刷新，Telegram 历史消息已载入");
    } catch (error) {
      setNotice(error.message);
    }
  });
}
if (historyToastClose) {
  historyToastClose.addEventListener("click", hideTelegramHistoryToast);
}

function watchedGroupName(groupId, fallback) {
  const watched = (state.settings.groups || []).find((item) => item.id === groupId);
  if (watched && watched.name && !String(watched.name).endsWith("@chatroom")) return watched.name;
  if (fallback && !String(fallback).endsWith("@chatroom")) return fallback;
  const fromMsg = state.messages.find((item) => item.conversationId === groupId);
  const fromName = fromMsg && fromMsg.conversationName;
  if (fromName && !String(fromName).endsWith("@chatroom")) return fromName;
  return "未命名群";
}

function groupLabel(groupId, fallback) {
  if (!groupId) return "全部群";
  const remark = (state.settings.group_remarks || {})[groupId];
  if (remark) return remark;
  return watchedGroupName(groupId, fallback);
}

function present(card) {
  const userRemarks = state.settings.user_remarks || {};
  const groupRemarks = state.settings.group_remarks || {};
  const starred = new Set(state.settings.starred_users || []);
  const focusStarred = new Set(state.settings.focus_starred_users || []);
  const blockedCas = state.settings.blocked_cas || [];
  const remarkName = userRemarks[card.senderUsername] || "";
  const remarkGroup = groupRemarks[card.conversationId] || "";
  const originalName = card.senderName || "群成员";
  const originalGroup = watchedGroupName(card.conversationId, card.conversationName);
  // 前后 3 句里谁发的都可能：备注名一样要跟上，别在一张卡片里两种叫法
  const neighbour = (item) => ({
    ...item,
    displayName: userRemarks[item.senderUsername] || item.senderName || "群友",
  });
  return {
    ...card,
    contextBefore: (card.contextBefore || []).map(neighbour),
    contextAfter: (card.contextAfter || []).map(neighbour),
    displayName: remarkName || originalName,
    displayGroup: remarkGroup || originalGroup,
    nameRemarked: Boolean(remarkName),
    groupRemarked: Boolean(remarkGroup),
    originalName: remarkName && remarkName !== originalName ? originalName : "",
    originalGroup: remarkGroup && remarkGroup !== originalGroup ? originalGroup : "",
    starred: starred.has(card.senderUsername),
    focusStarred: focusStarred.has(card.senderUsername),
    // 全局「不看此CA」名单：feed.js 拿去把正文/引用/上下文里的屏蔽合约盖掉
    blockedCas,
    maskedCas: (card.addresses || []).filter(isCaBlocked),
    starColor: (state.settings.star_colors || {})[card.senderUsername] || "mint",
    // Telegram 账号当前不拉头像，直接使用首字占位；避免对不受支持的用户名发请求。
    avatarUrl: card.senderUsername && !String(card.senderUsername).startsWith("tg:")
      ? `/api/avatar?username=${encodeURIComponent(card.senderUsername)}`
      : "",
    quoteUsername: card.quoteUsername || "",
    quoteAvatarUrl: card.quoteUsername && !String(card.quoteUsername).startsWith("tg:")
      ? `/api/avatar?username=${encodeURIComponent(card.quoteUsername)}`
      : card.quoteAvatarUrl || "",
  };
}

function visibleMessages() {
  const searchQuery = parseSearchQuery();
  const search = state.search;
  const source = (
    searchQuery.needle
    && search.loaded
    && search.query === searchQuery.key
    && search.mode === feedKey()
  )
    ? search.messages
    : state.messages;
  return source.filter((card) => {
    if (!modeHasCard(state.mode, card)) return false;
    if (!searchQuery.needle) return true;
    return cardMatchesSearch(card, searchQuery);
  });
}

function parseSearchQuery(raw = state.query) {
  const text = String(raw || "").trim();
  const people = text.startsWith("@");
  const groups = text.startsWith("#");
  const needle = (people || groups ? text.slice(1) : text).trim().toLowerCase();
  return { key: text.toLowerCase(), needle, people, groups };
}

/** 普通搜索只看消息内容和 CA 卡片；`#群名` 单独走群名匹配。 */
function contentSearchBlob(card) {
  return [
    card.text,
    card.quoteText,
    ...(card.addresses || []),
    ...(card.tokenCards || []).flatMap((token) => [
      token.address,
      token.symbol,
      token.name,
      token.chain,
      token.poolQuote,
      token.poolType,
      token.launchpad,
    ]),
  ]
    .join("\n")
    .toLowerCase();
}

/** `@名字` 只找发言人：当前备注和原始昵称都算，wxid 不参与。 */
function speakerSearchBlob(card) {
  const shown = present(card);
  return [shown.displayName, card.senderName]
    .join("\n")
    .toLowerCase();
}

/** `#群名` 只找群或频道：当前备注、配置名称和原始名称都算，群 ID 不算。 */
function groupSearchBlob(card) {
  const shown = present(card);
  return [shown.displayGroup, card.conversationName]
    .join("\n")
    .toLowerCase();
}

function cardMatchesSearch(card, query = parseSearchQuery()) {
  const blob = query.people
    ? speakerSearchBlob(card)
    : query.groups
      ? groupSearchBlob(card)
      : contentSearchBlob(card);
  return blob.includes(query.needle);
}

function renderRuntime() {
  const status = state.runtime.upstream || "idle";
  runtime.className = `runtime ${status === "live" ? "live" : status === "error" ? "error" : ""}`;
  runtime.textContent = state.runtime.detail || status;
  // 精简模式下一律藏起来；但状态不正常时（没连上、在连接、出错）必须露出来，
  // 不然出问题了你根本看不到。
  runtime.hidden = state.settings.compact_ui === true && status === "live";
}

function renderMode() {
  if (!modeBar) return;
  for (const button of modeBar.querySelectorAll("[data-mode]")) {
    button.classList.toggle("active", button.dataset.mode === state.mode);
  }
}

const expandedGroups = new Set();
const memberCache = new Map();
const memberQuery = new Map();

async function ensureMembers(groupId) {
  const cached = memberCache.get(groupId);
  if (cached && Date.now() - cached.at < 15000) return cached.members;
  const payload = await readJson(await fetch(`/api/groups/${encodeURIComponent(groupId)}/members`));
  const members = payload.members || [];
  memberCache.set(groupId, { at: Date.now(), members });
  return members;
}

async function saveGroupUsers(groupId, users) {
  const map = { ...(state.settings.group_users || {}) };
  if (users === null) delete map[groupId];
  else map[groupId] = users;
  await saveSettings({ group_users: map }, { skipFeed: true });
  renderGroups();
  renderFeed();
  await reloadFeeds();
}

function renderMemberPanel(panel, groupId, members) {
  panel.replaceChildren();
  const users = window.WechatFeed.groupListenUsers(state.settings, groupId);
  const partial = users !== null;
  const mode = document.createElement("div");
  mode.className = "listen-mode";
  const allBtn = document.createElement("button");
  allBtn.type = "button";
  allBtn.textContent = "监听全员";
  allBtn.classList.toggle("on", !partial);
  const partBtn = document.createElement("button");
  partBtn.type = "button";
  partBtn.textContent = "只听部分";
  partBtn.classList.toggle("on", partial);
  allBtn.addEventListener("click", () => {
    saveGroupUsers(groupId, null).catch((error) => setNotice(error.message));
  });
  partBtn.addEventListener("click", () => {
    saveGroupUsers(groupId, users || []).catch((error) => setNotice(error.message));
  });
  mode.append(allBtn, partBtn);
  panel.append(mode);
  if (partial && !users.length) {
    const hint = document.createElement("p");
    hint.className = "hint";
    hint.textContent = "勾选要听的人。现在这个群不会显示任何人。";
    panel.append(hint);
  }
  const filter = document.createElement("input");
  filter.type = "search";
  filter.className = "member-filter";
  filter.placeholder = "筛选成员";
  filter.value = memberQuery.get(groupId) || "";
  const list = document.createElement("div");
  list.className = "member-list";
  const starred = new Set(state.settings.starred_users || []);
  const focusStarred = new Set(state.settings.focus_starred_users || []);
  const muted = new Set(state.settings.blocked_users || []);
  const listenSet = new Set(users || []);
  const rank = (id) => (muted.has(id) ? 3 : focusStarred.has(id) ? 0 : starred.has(id) ? 1 : 2);
  const sorted = members.slice().sort((a, b) => {
    const diff = rank(a.id) - rank(b.id);
    if (diff) return diff;
    return String(a.name || a.id).localeCompare(String(b.name || b.id), "zh");
  });
  for (const member of sorted) {
    const row = document.createElement("div");
    row.className = "member-row";
    row.dataset.id = member.id;
    row.dataset.name = member.name || "";
    if (partial) {
      const check = document.createElement("input");
      check.type = "checkbox";
      check.checked = listenSet.has(member.id);
      check.addEventListener("change", () => {
        const next = new Set(users || []);
        if (check.checked) next.add(member.id);
        else next.delete(member.id);
        saveGroupUsers(groupId, Array.from(next)).catch((error) => setNotice(error.message));
      });
      row.append(check);
    }
    const img = document.createElement("img");
    img.src = `/api/avatar?username=${encodeURIComponent(member.id)}`;
    img.alt = "";
    // 一展开就是几十个头像，别一次性全要；滚到跟前再加载。
    img.loading = "lazy";
    img.decoding = "async";
    img.addEventListener("error", () => img.remove());
    const name = document.createElement("span");
    name.className = "name";
    name.textContent = member.name || member.id;
    name.title = member.id;
    const star = document.createElement("button");
    star.type = "button";
    const focus = focusStarred.has(member.id);
    star.className = `member-star${starred.has(member.id) ? " on" : ""}${focus ? " is-focus" : ""}`;
    star.textContent = starred.has(member.id) ? "★" : "☆";
    star.title = starred.has(member.id)
      ? focus
        ? "重点关注用户：改星标类型、提示音或取消"
        : "正常星标用户：改星标类型、提示音或取消"
      : "设为正常星标或重点关注";
    star.addEventListener("click", () => {
      toggleStar(member.id, star).catch((error) => setNotice(error.message));
    });
    const mute = document.createElement("button");
    mute.type = "button";
    mute.className = `member-mute${muted.has(member.id) ? " on" : ""}`;
    mute.textContent = muted.has(member.id) ? "已屏蔽" : "屏蔽";
    mute.title = muted.has(member.id) ? "恢复这个人的发言" : "不看这个人的发言";
    mute.addEventListener("click", () => {
      toggleMuteUser(member.id).catch((error) => setNotice(error.message));
    });
    if (muted.has(member.id)) row.classList.add("is-blocked");
    row.append(img, name, star, mute);
    list.append(row);
  }
  if (!members.length) {
    const empty = document.createElement("p");
    empty.className = "hint";
    empty.textContent = "这个群暂时读不到成员。";
    list.append(empty);
  }
  const miss = document.createElement("p");
  miss.className = "hint";
  miss.textContent = "没有匹配的成员。";
  list.append(miss);
  /** 筛选：按备注名或微信号匹配。靠 hidden 收起来，说明见 app.css 里那条 [hidden] 规则。 */
  const applyFilter = () => {
    const text = filter.value.trim().toLowerCase();
    let hits = 0;
    for (const row of list.querySelectorAll(".member-row")) {
      const name = (row.dataset.name || "").toLowerCase();
      const id = (row.dataset.id || "").toLowerCase();
      const hit = !text || name.includes(text) || id.includes(text);
      row.hidden = !hit;
      if (hit) hits += 1;
    }
    miss.hidden = !text || hits > 0 || !members.length;
  };
  applyFilter();
  filter.addEventListener("input", () => {
    memberQuery.set(groupId, filter.value);
    applyFilter();
  });
  panel.append(filter, list);
}

function fillGroupList(box, storedKey) {
  if (!box) return;
  const top = box.scrollTop;
  const monitored = window.WechatFeed.monitoredGroupIds(state.settings);
  const stored = state.settings[storedKey] || [];
  const selected = new Set(window.WechatFeed.selectedFeedGroups(stored, monitored));
  const allOn = !stored.length;
  box.replaceChildren();
  const allLabel = document.createElement("label");
  allLabel.className = "all";
  const allBox = document.createElement("input");
  allBox.type = "checkbox";
  allBox.checked = allOn;
  allLabel.append(allBox, document.createTextNode("全选监控群"));
  allBox.addEventListener("change", () => {
    if (!allBox.checked) {
      allBox.checked = true;
      return;
    }
    toggleFeedGroup(storedKey, "");
  });
  box.append(allLabel);
  for (const item of state.settings.groups || []) {
    if ((state.settings.blocked_groups || []).includes(item.id)) continue;
    const wrap = document.createElement("div");
    wrap.className = "group-item";
    const row = document.createElement("div");
    row.className = "group-row";
    const label = document.createElement("label");
    const check = document.createElement("input");
    check.type = "checkbox";
    check.checked = selected.has(item.id);
    const name = groupLabel(item.id, item.name);
    label.append(check, document.createTextNode(name));
    label.title = `${item.id} · 双击改备注`;
    check.addEventListener("change", () => toggleFeedGroup(storedKey, item.id));
    label.addEventListener("dblclick", (event) => {
      event.preventDefault();
      remarkGroup(item.id, name);
    });
    const listen = window.WechatFeed.groupListenUsers(state.settings, item.id);
    const membersBtn = document.createElement("button");
    membersBtn.type = "button";
    membersBtn.className = "group-members";
    membersBtn.textContent = listen === null ? "成员" : `${listen.length}人`;
    membersBtn.title = listen === null ? "查看成员、星标、屏蔽、只听部分人" : "正在只听部分用户";
    membersBtn.addEventListener("click", () => {
      if (expandedGroups.has(item.id)) expandedGroups.delete(item.id);
      else expandedGroups.add(item.id);
      renderGroups();
    });
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "group-remove";
    remove.textContent = "移除";
    remove.title = "停止监控这个群";
    remove.addEventListener("click", () => {
      removeGroup(item.id).catch((error) => setNotice(error.message));
    });
    row.append(label, membersBtn, remove);
    wrap.append(row);
    if (expandedGroups.has(item.id)) {
      const panel = document.createElement("div");
      panel.className = "member-panel";
      const cached = memberCache.get(item.id);
      if (cached && Date.now() - cached.at < 15000) {
        renderMemberPanel(panel, item.id, cached.members);
      } else {
        panel.textContent = "正在读取成员…";
        ensureMembers(item.id)
          .then(() => renderGroups())
          .catch((error) => {
            panel.textContent = error.message;
          });
      }
      wrap.append(panel);
    }
    box.append(wrap);
  }
  box.scrollTop = top;
}

function renderGroups() {
  fillGroupList(document.querySelector("#groups-all"), "all_feed_groups");
}

async function toggleFeedGroup(storedKey, groupId) {
  const monitored = window.WechatFeed.monitoredGroupIds(state.settings);
  const next = window.WechatFeed.nextFeedGroups(state.settings[storedKey] || [], groupId, monitored);
  try {
    await saveSettings({ [storedKey]: next }, { skipFeed: true });
    renderGroups();
    await reloadFeeds();
  } catch (error) {
    setNotice(error.message);
  }
}

function userLabel(userId) {
  const remark = (state.settings.user_remarks || {})[userId];
  if (remark) return remark;
  for (const card of state.messages) {
    if (card.senderUsername === userId) return card.senderName || userId;
  }
  for (const cached of memberCache.values()) {
    for (const member of cached.members || []) {
      if (member.id === userId) return member.name || userId;
    }
  }
  return userId;
}

/** 屏蔽项的名字：先看屏蔽时记下的，再翻已加载的消息，最后看 Telegram 群列表。 */
function blockName(key) {
  const labels = state.settings.block_labels || {};
  if (labels[key]) return labels[key];
  const text = String(key || "");
  for (const card of state.messages) {
    if (String(card.conversationId || "") === text && card.conversationName) {
      return card.conversationName;
    }
    if (String(card.senderUsername || "") === text && card.senderName) {
      return card.senderName;
    }
  }
  if (text.startsWith("tg:")) {
    const raw = text.slice(3);
    const hit = (tgChats || []).find((chat) => String(chat.id) === raw);
    if (hit) return hit.title;
  }
  return "";
}

/** 被屏蔽用户的文案：优先用屏蔽时记下的（已含群名），否则从消息里回查名字+群。 */
function blockUserDescriptor(userId) {
  const text = String(userId || "");
  const labels = state.settings.block_labels || {};
  if (labels[text]) return labels[text];
  for (const card of state.messages) {
    if (String(card.senderUsername || "") !== text) continue;
    const composed = withGroup(card.senderName, card.conversationName);
    if (composed) return composed;
  }
  return "";
}

function renderBlocked() {
  if (!blockedBox) return;
  const groups = state.settings.blocked_groups || [];
  const users = state.settings.blocked_users || [];
  const cas = state.settings.blocked_cas || [];
  const total = groups.length + users.length + cas.length;
  blockedBox.replaceChildren();
  if (!total) return;

  const wechat = [];
  const telegram = [];
  const push = (list, item) => list.push(item);
  for (const groupId of groups) {
    const isTg = String(groupId).startsWith("tg:");
    const name = blockName(groupId) || (isTg ? groupId : groupLabel(groupId, groupId));
    push(isTg ? telegram : wechat, {
      label: `恢复群 ${name}`,
      title: groupId,
      onClick: () => unmuteGroup(groupId).catch((error) => setNotice(error.message)),
    });
  }
  for (const userId of users) {
    const isTg = String(userId).startsWith("tg:");
    const name = blockUserDescriptor(userId) || blockName(userId) || userLabel(userId);
    push(isTg ? telegram : wechat, {
      label: `恢复 ${name}`,
      title: userId,
      onClick: () => unmuteUser(userId).catch((error) => setNotice(error.message)),
    });
  }

  const panel = document.createElement("details");
  panel.className = "blocked-panel";
  panel.open = blockedBox.dataset.open === "1";
  const summary = document.createElement("summary");
  const parts = [`微信 ${wechat.length}`];
  if (telegram.length) parts.push(`Telegram ${telegram.length}`);
  if (cas.length) parts.push(`合约 ${cas.length}`);
  summary.textContent = `已屏蔽 ${total} 项（${parts.join(" · ")}）`;
  panel.append(summary);

  const body = document.createElement("div");
  body.className = "blocked-body";
  const section = (title, items) => {
    if (!items.length) return;
    const wrap = document.createElement("div");
    wrap.className = "blocked-section";
    const head = document.createElement("strong");
    head.textContent = title;
    const chips = document.createElement("div");
    chips.className = "blocked-chips";
    for (const item of items) {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "blocked-chip";
      button.textContent = item.label;
      button.title = item.title;
      button.addEventListener("click", item.onClick);
      chips.append(button);
    }
    wrap.append(head, chips);
    body.append(wrap);
  };
  section("微信", wechat);
  section("Telegram", telegram);
  section(
    "合约（两个来源通用）",
    cas.map((address) => ({
      label: `恢复 CA ${shortAddress(address)}`,
      title: address,
      onClick: () => unmuteCa(address).catch((error) => setNotice(error.message)),
    })),
  );

  panel.append(body);
  panel.addEventListener("toggle", () => {
    blockedBox.dataset.open = panel.open ? "1" : "0";
  });
  blockedBox.append(panel);
}

/** 0x1234…abcd 那种短写，列表里够认就行。 */
function shortAddress(address) {
  const text = String(address || "");
  return text.length > 14 ? `${text.slice(0, 6)}…${text.slice(-4)}` : text;
}

/** 列表空着的时候，说清楚是为什么空。 */
function emptyHint() {
  if (activeCache().loading) return "正在读取消息…";
  if (!state.messages.length) {
    if (state.mode === MODE_STAR) return "星标的人还没发过言。点卡片上或成员列表里的星星关注几个人，这里就会出现。";
    if (state.mode === MODE_FOCUS_CA) return "重点关注的人还没发过合约。换个分组，或者多设几个重点关注用户。";
    if (state.mode === MODE_CA) return "还没有符合条件的消息。出现合约、重点关注用户发言或关键词命中后会自动出现。";
    return "还没有群消息。微信数据服务连上后，新发言会出现在这里。";
  }
  return "当前筛选下没有发言。可继续下拉加载更早的消息。";
}

let feedRenderQueued = false;
let renderedFeedScope = "";
const renderedFeedHtml = new Map();

/** 消息一条条推过来时，别每条都重画整屏，攒到下一帧画一次。
    数据本身是立刻进 state 的，所以页面内容不会漏，只是画得少几轮。 */
function scheduleFeedRender() {
  if (feedRenderQueued) return;
  feedRenderQueued = true;
  requestAnimationFrame(() => {
    feedRenderQueued = false;
    renderFeed({ incremental: true });
  });
}

/** 只替换或插入一张卡，不清空四个信息流缓存，也不触发整页加载。 */
function upsertCardInCaches(card) {
  if (!card || !card.id) return;
  for (const mode of MODES) {
    if (!modeHasCard(mode, card)) continue;
    const cache = state.feeds[mode];
    const index = cache.messages.findIndex((item) => item.id === card.id);
    if (index >= 0) {
      cache.messages[index] = card;
    } else {
      cache.messages.unshift(card);
      if (cache.messages.length > MAX_LOADED) cache.messages.length = MAX_LOADED;
    }
  }
  const searchIndex = state.search.messages.findIndex((item) => item.id === card.id);
  if (searchIndex >= 0) state.search.messages[searchIndex] = card;
  invalidateContexts(card.conversationId);
  syncViewFromCache();
  scheduleFeedSnapshotSave();
  scheduleFeedRender();
}

// 「插入」只认合约地址。按从具体到宽泛的顺序找，避免把 0x… 里的片段当成 Solana。
const LOOKUP_CA_PATTERNS = [
  /0x[a-fA-F0-9]{40,64}/,
  /\bT[1-9A-HJ-NP-Za-km-z]{33}\b/,
  /\b(?:EQ|UQ)[A-Za-z0-9_-]{46}\b/,
  /\b[1-9A-HJ-NP-Za-km-z]{32,44}pump\b/,
  /\b[1-9A-HJ-NP-Za-km-z]{32,44}\b/,
];

function contractInQuery(value) {
  const text = String(value || "").trim();
  for (const pattern of LOOKUP_CA_PATTERNS) {
    const hit = text.match(pattern);
    if (hit) return hit[0];
  }
  return "";
}

async function insertTokenCard() {
  const address = contractInQuery(query.value);
  if (!address) {
    setNotice("搜索框里先粘一个合约地址，再点「插入」。");
    query.focus();
    return;
  }
  const originalQuery = query.value;
  // 只在点「插入」时清空：这条 CA 会作为行情卡进入信息流；非首次发现时保留 12 小时。
  state.query = "";
  query.value = "";
  scheduleSearchBackfill();
  if (caPin) {
    caPin.disabled = true;
    caPin.textContent = "插入中…";
  }
  setNotice("正在写入信息流…");
  try {
    const payload = await readJson(
      await fetch(`/api/token/insert?address=${encodeURIComponent(address)}`, {
        method: "POST",
      }),
    );
    upsertCardInCaches(payload.card);
    setNotice("已插入并开始后台补全行情。");
  } catch (error) {
    state.query = originalQuery;
    query.value = originalQuery;
    scheduleSearchBackfill();
    setNotice(`插入失败：${error.message}`);
  } finally {
    if (caPin) {
      caPin.disabled = false;
      caPin.textContent = "插入";
    }
  }
}

async function refreshManualTokenCard(cardId, button) {
  if (!cardId || (button && button.disabled)) return;
  if (button) {
    button.disabled = true;
    button.textContent = "刷新中…";
  }
  try {
    const payload = await readJson(
      await fetch(
        `/api/token/insert/${encodeURIComponent(cardId)}/refresh`,
        { method: "POST" },
      ),
    );
    upsertCardInCaches(payload.card);
    setNotice("行情已刷新，插入卡仍保留在信息流。");
  } catch (error) {
    setNotice(`刷新失败：${error.message}`);
  } finally {
    if (button) {
      button.disabled = false;
      button.textContent = "刷新行情";
    }
  }
}

function feedRowKey(row) {
  if (row.kind === "fold") {
    return `fold:${row.fold.kind}:${row.fold.key}:${row.fold.anchorId || ""}`;
  }
  return `card:${row.card.id || row.card.createTime}`;
}

function feedNode(html, key) {
  const template = document.createElement("template");
  template.innerHTML = String(html || "").trim();
  const node = template.content.firstElementChild;
  if (node) node.dataset.feedKey = key;
  return node;
}

function renderFeed({ incremental = false } = {}) {
  const cards = visibleMessages();
  if (!cards.length) {
    feed.innerHTML = "";
    renderedFeedHtml.clear();
    renderedFeedScope = "";
    const empty = document.createElement("div");
    empty.className = "empty";
    empty.dataset.feedKey = "empty";
    empty.textContent = emptyHint();
    feed.append(empty);
    more.hidden = true;
    wireTokenLogos();
    return;
  }
  // 只画前 renderLimit 条：DOM 才是真正吃资源的部分
  const shown = cards.slice(0, state.renderLimit);
  const pending = cards.length - shown.length;
  // 搜索是在找具体记录：重复发言和同一 CA 的跨群转发都不折，全部原样列出来。
  const searching = Boolean(state.query.trim());
  const rows = searching
    ? shown.map((card) => ({ kind: "card", card }))
    : collapseCards(shown);
  const kept = rows
    .filter((row) => row.kind === "card")
    .map((row) => row.card);
  const position = new Map(kept.map((card, index) => [card, index]));
  const descriptors = rows.map((row) => ({
    key: feedRowKey(row),
    html: row.kind === "fold"
      ? foldHtml(row.fold)
      : WechatFeed.cardHtml(
        present(row.card),
        WechatFeed.stackMeta(kept, position.get(row.card) || 0),
      ),
  }));
  const scope = `${feedKey()}\u0000${state.query.trim()}\u0000${state.renderLimit}`;
  if (incremental && renderedFeedScope !== scope) incremental = false;
  const touched = [];
  if (!incremental) {
    const nodes = descriptors.map((row) => feedNode(row.html, row.key));
    feed.replaceChildren(...nodes);
    renderedFeedHtml.clear();
    for (const row of descriptors) renderedFeedHtml.set(row.key, row.html);
    touched.push(...nodes);
  } else {
    const existing = new Map(
      [...feed.children]
        .filter((node) => node.dataset && node.dataset.feedKey)
        .map((node) => [node.dataset.feedKey, node]),
    );
    const seen = new Set();
    let cursor = feed.firstElementChild;
    for (const row of descriptors) {
      let node = existing.get(row.key);
      const changed = !node || renderedFeedHtml.get(row.key) !== row.html;
      if (changed) {
        const replacement = feedNode(row.html, row.key);
        if (node) {
          if (cursor === node) cursor = node.nextElementSibling;
          node.replaceWith(replacement);
        } else {
          feed.insertBefore(replacement, cursor);
        }
        node = replacement;
        touched.push(node);
      } else if (node !== cursor) {
        feed.insertBefore(node, cursor);
      }
      if (node === cursor) cursor = cursor.nextElementSibling;
      seen.add(row.key);
    }
    for (const child of [...feed.children]) {
      if (!seen.has(child.dataset.feedKey || "")) child.remove();
    }
    renderedFeedHtml.clear();
    for (const row of descriptors) renderedFeedHtml.set(row.key, row.html);
  }
  renderedFeedScope = scope;
  more.hidden = searching || (!state.hasMore && !pending);
  more.textContent = pending
    ? `显示更早的 ${Math.min(pending, RENDER_STEP)} 条（已加载 ${pending} 条更早的）`
    : state.loadingMore
      ? "正在加载…"
      : "加载更早的消息…";
  const wireFold = (fold) => {
    fold.addEventListener("click", () => {
      const contract = fold.dataset.foldCa;
      if (contract) {
        state.expandedContract.add(contract);
        renderFeed();
        return;
      }
      const key = fold.dataset.fold || "";
      if (key) state.expandedRepeat.add(key);
      renderFeed();
    });
  };
  if (!incremental) {
    markKeywords(feed);
    applyContextState();
    feed.querySelectorAll(".wf-fold").forEach(wireFold);
    wireTokenLogos();
  } else {
    for (const node of touched) {
      markKeywords(node);
      applyContextState(node);
      if (node.matches(".wf-fold")) wireFold(node);
      else node.querySelectorAll(".wf-fold").forEach(wireFold);
      wireTokenLogos(node);
    }
  }
}

/** 代币头像加载失败时换回首字母占位；行情卡和普通消息卡共用这一套。 */
function wireTokenLogos(root = feed) {
  for (const img of root.querySelectorAll(".wf-token-logo[src], .wf-token-hero[src]")) {
    img.addEventListener("error", () => {
      if (img.classList.contains("wf-token-logo")) {
        const letter = document.createElement("span");
        letter.className = "wf-token-logo wf-token-fallback";
        const sym = img.closest(".wf-token")?.querySelector(".wf-token-title strong, .wf-token-title .wf-symbol")?.textContent || "?";
        letter.textContent = String(sym).replace("$", "").slice(0, 1) || "?";
        img.replaceWith(letter);
        return;
      }
      img.remove();
    });
  }
}

// 页面一直开着时，「几分钟前」也要自己往前走；只改这一小段文字，不重画画整条信息流。
setInterval(() => {
  for (const el of feed.querySelectorAll("[data-wf-ago]")) {
    el.textContent = WechatFeed.formatAgo(Number(el.dataset.wfAgo));
  }
}, 30_000);

function renderDirectory() {
  const needle = state.directoryQuery.trim().toLowerCase();
  const rows = (state.directory || []).filter((group) => {
    if (!needle) return true;
    return `${group.name || ""} ${group.id}`.toLowerCase().includes(needle);
  });
  const watched = new Set((state.settings.groups || []).map((item) => item.id));
  directorySearch.hidden = !state.directory.length;
  directory.replaceChildren();
  for (const group of rows) {
    const label = document.createElement("label");
    if (watched.has(group.id)) label.className = "on";
    const check = document.createElement("input");
    check.type = "checkbox";
    check.checked = watched.has(group.id);
    const name = document.createElement("strong");
    name.textContent = groupLabel(group.id, group.name || "未命名群");
    const id = document.createElement("span");
    id.textContent = group.id;
    label.title = group.name && group.name !== name.textContent ? group.name : group.id;
    label.append(check, name, id);
    check.addEventListener("change", () => {
      const action = check.checked
        ? addGroup(group.id, group.name)
        : removeGroup(group.id);
      action.catch((error) => {
        check.checked = !check.checked;
        setNotice(error.message);
      });
    });
    directory.append(label);
  }
  if (!rows.length && state.directory.length) {
    const hint = document.createElement("p");
    hint.className = "notice";
    hint.textContent = "没有匹配的群，换个关键字再筛。";
    directory.append(hint);
  }
}

function mergeSettings(next) {
  const incoming = { ...(next || {}) };
  delete incoming.gmgn_api_key;
  state.settings = { ...state.settings, ...incoming };
}

function renderKey() {
  const keyInput = document.querySelector("#gmgn-key");
  const status = document.querySelector("#key-status");
  const proxyInput = document.querySelector("#proxy-url");
  const proxyStatus = document.querySelector("#proxy-status");
  const tgId = document.querySelector("#tg-id");
  const tgStatus = document.querySelector("#tg-status");
  if (!keyInput) return;
  if (!keyInput.dataset.dirty) {
    keyInput.value = "";
    keyInput.placeholder = state.settings.has_gmgn_key
      ? "已保存。输入新 Key 可覆盖，留空再保存则清空"
      : "gmgn_ 开头的 Key，用于代币头像和税率";
  }
  if (status) status.textContent = state.settings.has_gmgn_key ? "本机已保存 Key" : "尚未填写";
  if (proxyInput && !proxyInput.dataset.dirty) {
    proxyInput.value = state.settings.proxy_url || "";
  }
  if (proxyStatus) {
    proxyStatus.textContent = state.settings.proxy_url ? "代币查询走代理" : "直连";
  }
  if (tgId && !tgId.dataset.dirty) {
    tgId.value = state.settings.telegram_api_id || "";
  }
  if (tgStatus) {
    const chats = (state.settings.telegram_chats || []).length;
    const base = state.settings.has_telegram_key ? "已保存凭据" : "尚未填写";
    // 把上限一起写出来：满了的时候才知道是卡在哪儿（这个上限是我们自己的，不是 Telegram 的）
    tgStatus.textContent = chats ? `${base} · 跟 ${chats} / ${TG_CHAT_LIMIT} 个群` : base;
  }
}

function render() {
  renderKey();
  renderBoardSettings();
  renderShowbar();
  renderChrome();
  renderRuntime();
  renderMode();
  renderGroups();
  renderBlocked();
  renderDirectory();
  renderTelegramList();
  renderFeed();
}

function renderShowbar() {
  const words = state.settings.highlight_keywords || [];
  if (kwCount) kwCount.textContent = String(words.length);
  if (collapseSpamBox) {
    collapseSpamBox.checked = state.settings.collapse_spam !== false;
  }
  if (contextBox) {
    contextBox.checked = state.settings.context_collapsed !== false;
  }
  renderKeywordList();
}

/** 顶部整套设置区可以整体收起，收起来之后一进页面就是消息列表。 */
function renderChrome() {
  const compact = state.settings.compact_ui === true;
  document.body.classList.toggle("compact", compact);
  if (uiToggle) uiToggle.textContent = compact ? "展开设置 ▼" : "收起设置 ▲";
}

function renderKeywordList() {
  if (!kwList) return;
  const words = state.settings.highlight_keywords || [];
  kwList.replaceChildren();
  if (!words.length) {
    const empty = document.createElement("span");
    empty.className = "kw-empty";
    empty.textContent = "还没有关键词。加几个试试：刚发、埋伏、上线";
    kwList.append(empty);
    return;
  }
  for (const word of words) {
    const chip = document.createElement("button");
    chip.type = "button";
    chip.className = "kw-chip";
    chip.textContent = word;
    chip.title = "点一下删除";
    chip.addEventListener("click", () => removeKeyword(word));
    kwList.append(chip);
  }
}

async function saveKeywords(words, note) {
  try {
    await saveSettings({ highlight_keywords: words });
    if (keywordsStatus) keywordsStatus.textContent = note || "";
  } catch (error) {
    if (keywordsStatus) keywordsStatus.textContent = error.message;
  }
}

function addKeywords(raw) {
  const words = (state.settings.highlight_keywords || []).slice();
  const seen = new Set(words.map((word) => word.toLowerCase()));
  let added = 0;
  for (const piece of String(raw).split(/[\n,，、;；]+/)) {
    const word = piece.trim();
    if (!word || seen.has(word.toLowerCase())) continue;
    seen.add(word.toLowerCase());
    words.push(word);
    added += 1;
  }
  if (!added) {
    if (keywordsStatus) keywordsStatus.textContent = "没有新增（空的或已经在了）";
    return;
  }
  if (kwInput) kwInput.value = "";
  saveKeywords(words, `已添加 ${added} 个关键词`);
}

function removeKeyword(word) {
  const words = (state.settings.highlight_keywords || []).filter((item) => item !== word);
  saveKeywords(words, `已删除「${word}」`);
}

async function readJson(response) {
  const payload = await response.json();
  if (!response.ok) {
    throw new Error(payload.detail || "请求失败");
  }
  return payload;
}

async function saveSettings(patch, { skipFeed = false } = {}) {
  const settings = await readJson(
    await fetch("/api/settings", {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(patch),
    }),
  );
  mergeSettings(settings);
  const boardChanged = Boolean(
    patch
    && [
      "blocked_cas",
      "blocked_groups",
      "blocked_users",
      "all_feed_groups",
      "group_users",
      "telegram_chats",
      "board_allow_unverified",
    ].some((key) => key in patch),
  );
  const visibilityChanged = Boolean(
    patch
    && [
      "groups",
      "blocked_groups",
      "blocked_users",
      "blocked_cas",
      "all_feed_groups",
      "group_users",
      "telegram_chats",
    ].some((key) => key in patch),
  );
  if (visibilityChanged) {
    clearFeedSnapshots();
    clearSearchResults();
  }
  if (boardChanged) await invalidateBoardForSettingsChange();
  // 星标名单换了，星标那两份 feed 得重新拉；关注等级还会影响「只看 CA」。
  if (patch && ("starred_users" in patch || "focus_starred_users" in patch)) {
    state.feeds.star = emptyFeedCache();
    state.feeds.focusCa = emptyFeedCache();
    if ("focus_starred_users" in patch) state.feeds.ca = emptyFeedCache();
    if (
      state.mode === MODE_STAR ||
      state.mode === MODE_FOCUS_CA ||
      ("focus_starred_users" in patch && state.mode === MODE_CA)
    ) {
      syncViewFromCache();
      loadFeed({ reset: true, mode: state.mode }).catch((error) => setNotice(error.message));
    }
  }
  if (patch && "highlight_keywords" in patch) {
    state.feeds.ca = emptyFeedCache();
    if (state.mode === MODE_CA) {
      syncViewFromCache();
      loadFeed({ reset: true, mode: state.mode }).catch((error) => setNotice(error.message));
      if (state.query.trim()) scheduleSearchBackfill();
    }
  }
  if (skipFeed) {
    renderKey();
    renderRuntime();
    renderMode();
    renderGroups();
    renderBlocked();
  } else if (visibilityChanged) {
    await reloadFeeds();
    if (state.query.trim()) scheduleSearchBackfill();
  } else {
    render();
  }
  if (boardChanged) renderBoard();
  return state.settings;
}

async function loadFeed({ reset = false, mode = state.mode, renderAfter = true } = {}) {
  const key = feedKey(mode);
  const cache = state.feeds[key];
  if (cache.loading) {
    if (reset) cache.pendingReset = true;
    while (cache.loading) {
      await new Promise((resolve) => setTimeout(resolve, 40));
    }
    if (cache.pendingReset) {
      cache.pendingReset = false;
      return loadFeed({ reset: true, mode, renderAfter });
    }
    if (renderAfter && key === feedKey()) {
      syncViewFromCache();
      renderFeed();
    }
    return;
  }
  if (!reset && cache.loaded && !cache.hasMore) return;
  cache.loading = true;
  if (key === feedKey()) {
    state.loadingMore = true;
    renderFeed();
  }
  try {
    const params = new URLSearchParams({ limit: String(PAGE_SIZE) });
    const caOnly = mode === MODE_CA || mode === MODE_FOCUS_CA;
    if (caOnly) params.set("ca_only", "true");
    if (mode === MODE_STAR) params.set("star_only", "true");
    if (mode === MODE_FOCUS_CA) params.set("focus_ca_only", "true");
    if (!reset && cache.oldest) {
      params.set("before", String(cache.oldest));
      if (cache.oldestReceived) params.set("before_received", String(cache.oldestReceived));
      if (cache.oldestId) params.set("before_id", cache.oldestId);
    }
    const payload = await readJson(await fetch(`/api/messages?${params}`));
    const incoming = payload.messages || [];
    if (reset) {
      cache.messages = incoming;
    } else {
      const seen = new Set(cache.messages.map((item) => item.id));
      cache.messages = cache.messages.concat(incoming.filter((item) => !seen.has(item.id)));
    }
    // 超出上限就砍掉最老的，别让列表无限长下去
    if (cache.messages.length > MAX_LOADED) cache.messages.length = MAX_LOADED;
    cache.hasMore = Boolean(payload.has_more);
    cache.loaded = true;
    persistFeedSnapshot(key);
    if (incoming.length) {
      const last = incoming[incoming.length - 1];
      cache.oldest = Number(last.createTime) || 0;
      cache.oldestReceived = Number(last.receivedAt) || 0;
      cache.oldestId = String(last.id || "");
    }
    if (reset && !incoming.length) {
      cache.oldest = 0;
      cache.oldestReceived = 0;
      cache.oldestId = "";
    }
  } finally {
    cache.loading = false;
    if (key === feedKey()) {
      syncViewFromCache();
      renderFeed();
    }
  }
}

async function addGroup(id, name) {
  const next = state.settings.groups.filter((item) => item.id !== id);
  next.push({ id, name: name || "" });
  const blocked = (state.settings.blocked_groups || []).filter((item) => item !== id);
  await saveSettings({ groups: next, blocked_groups: blocked });
  setNotice(`已监控 ${name || id}`);
}

async function removeGroup(id) {
  if (!id) return;
  const next = (state.settings.groups || []).filter((item) => item.id !== id);
  const allFeed = (state.settings.all_feed_groups || []).filter((item) => item !== id);
  const caFeed = (state.settings.ca_feed_groups || []).filter((item) => item !== id);
  const users = { ...(state.settings.group_users || {}) };
  delete users[id];
  await saveSettings({
    groups: next,
    all_feed_groups: allFeed,
    ca_feed_groups: caFeed,
    group_users: users,
  });
  setNotice(`已停止监控 ${groupLabel(id, id)}`);
}

async function reloadFeeds() {
  resetFeeds();
  await loadFeed({ reset: true, mode: state.mode });
  if (state.mode !== MODE_ALL) loadFeed({ reset: true, mode: MODE_ALL }).catch(() => {});
}

/** 记下屏蔽项的显示名字，界面上就不用只看到一串 id 了。 */
function withBlockLabel(labels, key, name) {
  const next = { ...(labels || {}) };
  const text = String(name || "").trim();
  if (key && text) next[key] = text;
  return next;
}

/** 「午饭取消（来自 金狗王群）」：屏蔽的人带上他当时所在的群，方便认人。 */
function withGroup(name, groupName) {
  const base = String(name || "").trim();
  const group = String(groupName || "").trim();
  if (!base) return "";
  return group ? `${base}（来自 ${group}）` : base;
}

async function muteGroup(groupId, name) {
  if (!groupId) return;
  const key = String(groupId);
  const label =
    String(name || "").trim() ||
    blockName(key) ||
    (key.startsWith("tg:") ? key.slice(3) : "") ||
    key;
  const patch = {
    blocked_groups: Array.from(new Set([...(state.settings.blocked_groups || []), key])),
    block_labels: withBlockLabel(state.settings.block_labels, key, name),
  };
  if (key.startsWith("tg:")) {
    // Telegram 的「不看此群」= 取消跟这个群，服务别再拉了
    const raw = key.slice(3);
    const chats = (state.settings.telegram_chats || []).filter((id) => String(id) !== raw);
    patch.telegram_chats = chats;
    if (!chats.length) patch.telegram_enabled = false;
  }
  await saveSettings(patch);
  setNotice(
    key.startsWith("tg:")
      ? `已取消跟「${label}」这个 Telegram 群/频道。在下面「Telegram 群 / 频道」里可以重新勾上。`
      : "已屏蔽这个群。点上方红色按钮可恢复。",
  );
}

async function unmuteGroup(groupId) {
  const key = String(groupId);
  const blocked = (state.settings.blocked_groups || []).filter((item) => item !== groupId);
  const patch = { blocked_groups: blocked };
  if (key.startsWith("tg:")) {
    const raw = key.slice(3);
    patch.telegram_chats = Array.from(new Set([...(state.settings.telegram_chats || []), raw]));
    patch.telegram_enabled = true;
  }
  await saveSettings(patch, { skipFeed: true });
  renderBlocked();
  renderGroups();
  await reloadFeeds();
}

async function muteUser(userId, name) {
  if (!userId) return;
  const key = String(userId);
  await saveSettings({
    blocked_users: Array.from(new Set([...(state.settings.blocked_users || []), key])),
    block_labels: withBlockLabel(state.settings.block_labels, key, name),
  });
  setNotice("已屏蔽这个人的发言。点上方红色按钮可恢复。");
}

/** 不看此 CA：谁发这个合约都拦掉（列表里不显示，提示音也不响）。 */
async function muteCa(address) {
  const key = String(address || "").trim();
  if (!key) return;
  const blocked = Array.from(new Set([...(state.settings.blocked_cas || []), key]));
  await saveSettings({ blocked_cas: blocked });
  setNotice(`已屏蔽这个合约（${shortAddress(key)}）。谁发都不再显示，提示音也不响。`);
}

async function unmuteCa(address) {
  const blocked = (state.settings.blocked_cas || []).filter((item) => item !== address);
  await saveSettings({ blocked_cas: blocked });
  renderBlocked();
}

async function unmuteUser(userId) {
  const blocked = (state.settings.blocked_users || []).filter((item) => item !== userId);
  await saveSettings({ blocked_users: blocked }, { skipFeed: true });
  renderBlocked();
  renderGroups();
  renderFeed();
  await reloadFeeds();
}

async function toggleMuteUser(userId) {
  if (!userId) return;
  if ((state.settings.blocked_users || []).includes(userId)) {
    await unmuteUser(userId);
    return;
  }
  await muteUser(userId);
}

/** 点星星弹出的小面板：先选星标类型，再选提示音；声音点一下就试听。 */
function pickStarOptions(anchor, userId, starred, focus) {
  return new Promise((resolve) => {
    const host = document.createElement("div");
    host.className = "star-palette star-menu";
    const rect = anchor.getBoundingClientRect();
    host.style.left = `${Math.max(8, Math.min(rect.left, window.innerWidth - 292))}px`;
    host.style.top = `${Math.min(rect.bottom + 6, Math.max(8, window.innerHeight - 458))}px`;
    let level = focus ? "focus" : "normal";
    let sound = starred ? soundForUser(userId) : starAlertMode();
    const current = starred ? soundForUser(userId) : starAlertMode();
    host.innerHTML =
      `<div class="star-menu-label">星标类型</div>
      <div class="star-levels">
        <button type="button" data-level="normal" class="${level === "normal" ? "on" : ""}">
          <strong>正常星标</strong>
          <small>只看 CA 只显示合约；只看星标显示全部发言；重点 CA 不显示</small>
        </button>
        <button type="button" data-level="focus" class="${level === "focus" ? "on" : ""}">
          <strong>重点关注</strong>
          <small>只看 CA、只看星标显示全部发言；重点 CA 只显示合约</small>
        </button>
      </div>
      <div class="star-menu-label">提示音 <span>点击试听</span></div>
      <div class="star-sounds">
        ${STAR_SOUND_CHOICES.map(
          (item) =>
            `<button type="button" data-sound="${item.id}"` +
            `${item.id === current ? ' class="on"' : ""}>` +
            `<span class="wf-sound-dot ${item.id}"></span>` +
            `<span class="wf-sound-name">${esc(item.name)}</span>` +
            `<span class="star-sound-preview">${item.id === "off" ? "" : "试听"}</span></button>`,
        ).join("")}
      </div>
      <div class="star-preview-status" data-preview-status>选中后点「保存」才会应用到这个人</div>
      <div class="star-menu-actions">
        ${starred ? `<button type="button" data-unstar class="danger">取消星标</button>` : ""}
        <button type="button" data-save class="primary">保存</button>
      </div>`;
    const close = (value) => {
      host.remove();
      document.removeEventListener("mousedown", outside);
      document.removeEventListener("keydown", onKey);
      resolve(value);
    };
    const outside = (event) => {
      if (!host.contains(event.target)) close(null);
    };
    const onKey = (event) => {
      if (event.key === "Escape") close(null);
    };
    host.addEventListener("click", (event) => {
      const levelButton = event.target.closest("[data-level]");
      if (levelButton) {
        level = levelButton.dataset.level === "focus" ? "focus" : "normal";
        for (const button of host.querySelectorAll("[data-level]")) {
          button.classList.toggle("on", button.dataset.level === level);
        }
        return;
      }
      const soundButton = event.target.closest("[data-sound]");
      if (soundButton) {
        sound = soundButton.dataset.sound || "";
        for (const button of host.querySelectorAll("[data-sound]")) {
          button.classList.toggle("on", button.dataset.sound === sound);
        }
        const status = host.querySelector("[data-preview-status]");
        const label = STAR_SOUND_CHOICES.find((item) => item.id === sound)?.name || sound;
        if (sound === "off") {
          status.textContent = "「不响」不会试听；保存后关闭这个人的提示音";
        } else {
          status.textContent = `正在试听：${label}`;
          playStarSound(sound, true);
        }
        return;
      }
      if (event.target.closest("[data-unstar]")) {
        close("__unstar");
        return;
      }
      if (event.target.closest("[data-save]")) close({ level, sound });
    });
    document.body.append(host);
    setTimeout(() => {
      document.addEventListener("mousedown", outside);
      document.addEventListener("keydown", onKey);
    }, 0);
  });
}

async function toggleStar(userId, anchor) {
  if (!userId) return;
  const starredSet = new Set(state.settings.starred_users || []);
  const focusSet = new Set(state.settings.focus_starred_users || []);
  const starred = starredSet.has(userId);
  const focus = focusSet.has(userId);
  const picked = await pickStarOptions(anchor, userId, starred, focus);
  if (picked === null) return; // 点外面或按 Esc，什么都不改
  if (picked === "__unstar") {
    setStarSound(userId, "");
    starredSet.delete(userId);
    focusSet.delete(userId);
    await saveSettings({
      starred_users: Array.from(starredSet),
      focus_starred_users: Array.from(focusSet),
    });
    setNotice("已取消星标");
    return;
  }
  starredSet.add(userId);
  if (picked.level === "focus") focusSet.add(userId);
  else focusSet.delete(userId);
  setStarSound(userId, picked.sound);
  await saveSettings({
    starred_users: Array.from(starredSet),
    focus_starred_users: Array.from(focusSet),
  });
  const label = STAR_SOUND_CHOICES.find((item) => item.id === picked.sound)?.name || picked.sound;
  setNotice(
    `已设为${picked.level === "focus" ? "重点关注用户" : "正常星标用户"}，提示音：${label}`,
  );
}

function ask(title, value) {
  const root = document.querySelector("#dialog");
  const titleNode = document.querySelector("#dialog-title");
  const input = document.querySelector("#dialog-input");
  const ok = root.querySelector("[data-ok]");
  const cancel = root.querySelector("[data-cancel]");
  titleNode.textContent = title;
  input.value = value || "";
  root.hidden = false;
  input.focus();
  input.select();
  return new Promise((resolve) => {
    const finish = (result) => {
      root.hidden = true;
      ok.onclick = null;
      cancel.onclick = null;
      root.onclick = null;
      resolve(result);
    };
    ok.onclick = () => finish(input.value);
    cancel.onclick = () => finish(null);
    root.onclick = (event) => {
      if (event.target === root) finish(null);
    };
    input.onkeydown = (event) => {
      if (event.key === "Enter") finish(input.value);
      if (event.key === "Escape") finish(null);
    };
  });
}

async function remarkUser(userId, current) {
  const next = await ask("给这个人的备注", current || "");
  if (next === null) return;
  const remarks = { ...(state.settings.user_remarks || {}) };
  if (next.trim()) remarks[userId] = next.trim();
  else delete remarks[userId];
  await saveSettings({ user_remarks: remarks });
}

async function remarkGroup(groupId, current) {
  const next = await ask("给这个群的备注", current || "");
  if (next === null) return;
  const remarks = { ...(state.settings.group_remarks || {}) };
  if (next.trim()) remarks[groupId] = next.trim();
  else delete remarks[groupId];
  await saveSettings({ group_remarks: remarks });
}

/** 切分组。四个分组互斥，一次只亮一个；每个分组各自有一份服务端 feed。 */
async function setMode(next) {
  if (!MODES.includes(next) || next === state.mode) return;
  state.mode = next;
  state.renderLimit = MAX_RENDERED;
  localStorage.setItem(MODE_KEY, next);
  localStorage.removeItem(LEGACY_STAR_KEY);
  const wantCa = next === MODE_CA || next === MODE_FOCUS_CA;
  const changedSource = wantCa !== Boolean(state.settings.ca_only);
  state.settings.ca_only = wantCa;
  syncViewFromCache();
  renderMode();
  renderTitle();
  renderFeed();
  if (changedSource) {
    saveSettings({ ca_only: wantCa }, { skipFeed: true }).catch((error) => setNotice(error.message));
  }
  if (!state.feeds[feedKey(next)].loaded) {
    try {
      await loadFeed({ reset: true, mode: next });
    } catch (error) {
      setNotice(error.message);
    }
  }
  // 换分组时搜索词还留着：新分组的数据是另一份，接着往回翻
  if (state.query.trim()) scheduleSearchBackfill();
}

async function load() {
  const savedMode = state.mode;
  const expectedMode = savedMode || MODE_ALL;
  // 设置和消息互不依赖；首屏先并行发出消息请求，省掉一轮网络往返。
  const preloadedFeed = loadFeed({
    reset: true,
    mode: expectedMode,
    renderAfter: false,
  });
  const [settings, health] = await Promise.all([
    fetch("/api/settings", { cache: "no-store" }).then(readJson),
    fetch("/api/health").then(readJson),
  ]);
  mergeSettings(settings);
  // 浏览器里存的是具体分组，服务端只记着「本地页走不走 CA 那份来源」，两边对一下
  state.mode = state.mode || (settings.ca_only ? MODE_CA : MODE_ALL);
  const wantCa = state.mode === MODE_CA || state.mode === MODE_FOCUS_CA;
  if (wantCa !== Boolean(state.settings.ca_only)) {
    saveSettings({ ca_only: wantCa }, { skipFeed: true }).catch(() => {});
  }
  state.settings.ca_only = wantCa;
  state.runtime = health.runtime || state.runtime;
  render();
  if (board.rows.length) renderBoard(); // 设置里的备注名就位后，榜单上的群名/人名跟着刷新
  await preloadedFeed;
  if (feedKey(expectedMode) !== feedKey()) {
    await loadFeed({ reset: true, mode: state.mode });
  }
  syncViewFromCache();
  renderFeed();
  if (state.mode !== MODE_ALL) loadFeed({ reset: true, mode: MODE_ALL }).catch(() => {});
}

// 正在跑的搜索令牌：改词 / 清空 / 换分组后，旧请求就作废。
let searchToken = 0;
let searchTimer = 0;

function clearSearchResults() {
  state.search = {
    query: "",
    mode: "",
    messages: [],
    loaded: false,
    loading: false,
    hasMore: false,
    examined: 0,
  };
}

function scheduleSearchBackfill() {
  const token = (searchToken += 1);
  clearTimeout(searchTimer);
  const raw = state.query.trim();
  if (!raw) {
    clearSearchResults();
    setNotice("");
    renderFeed();
    return;
  }
  const parsed = parseSearchQuery(raw);
  if (!parsed.needle) {
    clearSearchResults();
    setNotice(
      parsed.people
        ? "输入 @ 后面的名字或备注"
        : parsed.groups
          ? "输入 # 后面的群名或频道名"
          : "请输入搜索词",
    );
    renderFeed();
    return;
  }
  setNotice(`正在搜索「${raw}」…`);
  searchTimer = setTimeout(() => {
    runServerSearch(raw, token).catch((error) => {
      if (token !== searchToken) return;
      state.search.loading = false;
      renderFeed();
      setNotice(error.message);
    });
  }, 260);
}

/** 由服务端直接在保留期记录里筛选，避免拉几十页消息回浏览器再逐条过滤。 */
async function runServerSearch(raw, token) {
  const query = parseSearchQuery(raw);
  const mode = state.mode;
  state.search = {
    query: query.key,
    mode: feedKey(mode),
    messages: [],
    loaded: false,
    loading: true,
    hasMore: false,
    examined: 0,
  };
  renderFeed();
  const params = new URLSearchParams({
    q: raw,
    mode: feedKey(mode),
    limit: String(SEARCH_LIMIT),
  });
  const payload = await readJson(await fetch(`/api/search?${params}`));
  if (token !== searchToken) return;
  if (parseSearchQuery().key !== query.key || feedKey() !== mode) return;
  state.search = {
    query: query.key,
    mode: feedKey(mode),
    messages: payload.messages || [],
    loaded: true,
    loading: false,
    hasMore: Boolean(payload.has_more),
    examined: Number(payload.examined) || 0,
  };
  state.renderLimit = MAX_RENDERED;
  renderFeed();
  const hits = visibleMessages().length;
  setNotice(
    hits
      ? `搜到 ${hits} 条匹配${state.search.hasMore ? "（只显示最近 200 条）" : ""}`
      : `${
        query.people
          ? "没有找到这个发言人"
          : query.groups
            ? "没有找到这个群或频道"
            : "保留记录里没找到"
      }「${
        query.people || query.groups ? query.needle : raw
      }」${searchModeHint()}`,
  );
}

/** 搜不到时提醒一句：是当前分组的规则把结果挡住了，别以为是没说过。 */
function searchModeHint() {
  if (state.mode === MODE_CA) return "（当前是「只看 CA」，只保留 CA、重点关注用户发言和命中关键词的消息）";
  if (state.mode === MODE_FOCUS_CA) return "（当前是「重点 CA」，只留重点关注用户发出的 CA）";
  if (state.mode === MODE_STAR) return "（当前是「只看星标」，只留星标用户和重点关注用户的发言）";
  return "";
}

query.addEventListener("input", () => {
  state.query = query.value;
  renderFeed();
  scheduleSearchBackfill();
});

if (caPin) {
  caPin.addEventListener("click", () => {
    insertTokenCard().catch((error) => setNotice(error.message));
  });
}

directoryQuery.addEventListener("input", () => {
  state.directoryQuery = directoryQuery.value;
  renderDirectory();
});

if (modeBar) {
  modeBar.addEventListener("click", (event) => {
    const button = event.target.closest("[data-mode]");
    if (button) setMode(button.dataset.mode).catch((error) => setNotice(error.message));
  });
}

if (notifyStarBox) {
  notifyStarBox.checked =
    localStorage.getItem(NOTIFY_KEY) === "1" &&
    typeof Notification !== "undefined" &&
    Notification.permission === "granted";
  notifyStarBox.addEventListener("change", async () => {
    if (!notifyStarBox.checked) {
      localStorage.setItem(NOTIFY_KEY, "0");
      return;
    }
    if (typeof Notification === "undefined") {
      notifyStarBox.checked = false;
      setNotice("这个浏览器不支持系统通知。");
      return;
    }
    let permission = Notification.permission;
    if (permission === "default") permission = await Notification.requestPermission();
    if (permission === "granted") {
      localStorage.setItem(NOTIFY_KEY, "1");
      setNotice("已开启：页面切到后台时，星标用户发合约会弹系统通知。");
    } else {
      notifyStarBox.checked = false;
      localStorage.setItem(NOTIFY_KEY, "0");
      setNotice("浏览器拒绝了通知权限，去地址栏左边的图标里可以改。");
    }
  });
}

document.querySelector("#add-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const id = document.querySelector("#group-id").value.trim();
  const name = document.querySelector("#group-name").value.trim();
  try {
    await addGroup(id, name);
    event.target.reset();
  } catch (error) {
    setNotice(error.message);
  }
});

document.querySelector("#load-groups").addEventListener("click", async () => {
  setNotice("正在读取本机群列表");
  try {
    const payload = await readJson(await fetch("/api/groups"));
    state.directory = payload.groups || [];
    const named = Object.fromEntries(state.directory.map((item) => [item.id, item.name || ""]));
    const nextGroups = (state.settings.groups || []).map((item) => {
      const current = item.name || "";
      const incoming = named[item.id] || "";
      if (current && !current.endsWith("@chatroom")) return item;
      if (incoming && !incoming.endsWith("@chatroom")) return { ...item, name: incoming };
      return item;
    });
    if (JSON.stringify(nextGroups) !== JSON.stringify(state.settings.groups)) {
      await saveSettings({ groups: nextGroups });
    }
    renderDirectory();
    setNotice(
      state.directory.length
        ? "输入关键字筛选群。勾选加入监控，取消勾选即从监控里移除。"
        : "没有读到群会话。",
    );
  } catch (error) {
    setNotice(error.message);
  }
});

document.querySelector("#demo").addEventListener("click", async () => {
  try {
    // 带 JSON 头：服务端拿它挡掉"别的网页偷偷往信息流里塞样例卡片"。
    await readJson(
      await fetch("/api/demo", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
      }),
    );
  } catch (error) {
    setNotice(error.message);
  }
});

document.querySelector("#clear").addEventListener("click", async () => {
  try {
    await readJson(await fetch("/api/messages", { method: "DELETE" }));
    resetAfterServerClear();
  } catch (error) {
    setNotice(error.message);
  }
});

if (translationPrepare) {
  translationPrepare.addEventListener("click", () => {
    prepareSystemTranslation().catch((error) => {
      if (translationStatus) translationStatus.textContent = error.message;
    });
  });
}

document.querySelector("#gmgn-key").addEventListener("input", () => {
  document.querySelector("#gmgn-key").dataset.dirty = "1";
});

document.querySelector("#save-key").addEventListener("click", async () => {
  const key = document.querySelector("#gmgn-key").value.trim();
  try {
    await saveSettings({ gmgn_api_key: key });
    document.querySelector("#gmgn-key").dataset.dirty = "";
    setNotice(key ? "GMGN Key 已保存，新合约会走 OpenAPI 补全头像和税率。" : "已清空 GMGN Key。");
  } catch (error) {
    setNotice(error.message);
  }
});

const proxyInputEl = document.querySelector("#proxy-url");
const proxyStatusEl = document.querySelector("#proxy-status");
const saveProxyBtn = document.querySelector("#save-proxy");
const tgIdEl = document.querySelector("#tg-id");
const tgHashEl = document.querySelector("#tg-hash");
const tgStatusEl = document.querySelector("#tg-status");
const saveTgBtn = document.querySelector("#save-tg");

if (tgIdEl && tgHashEl && tgStatusEl && saveTgBtn) {
  tgIdEl.addEventListener("input", () => {
    tgIdEl.dataset.dirty = "1";
  });
  tgHashEl.addEventListener("input", () => {
    tgHashEl.dataset.dirty = "1";
  });
  saveTgBtn.addEventListener("click", async () => {
    const patch = { telegram_api_id: tgIdEl.value.trim() };
    // api_hash 留空表示"不改"，输入了才覆盖
    const hash = tgHashEl.value.trim();
    if (hash) patch.telegram_api_hash = hash;
    try {
      await saveSettings(patch);
      tgIdEl.dataset.dirty = "";
      tgHashEl.dataset.dirty = "";
      tgHashEl.value = "";
      setNotice("Telegram 凭据已保存在本机。下一步：终端里跑 ./group-pulse.sh telegram 完成登录和选群。");
    } catch (error) {
      tgStatusEl.textContent = error.message;
    }
  });
}

if (proxyInputEl && proxyStatusEl && saveProxyBtn) {
  proxyInputEl.addEventListener("input", () => {
    proxyInputEl.dataset.dirty = "1";
  });
  saveProxyBtn.addEventListener("click", async () => {
    try {
      await saveSettings({ proxy_url: proxyInputEl.value.trim() });
      proxyInputEl.dataset.dirty = "";
      const saved = state.settings.proxy_url;
      proxyStatusEl.textContent = saved ? "代币查询走代理" : "直连";
      setNotice(
        saved
          ? `已保存：代币查询走 ${saved}（本机请求仍然直连）`
          : "已保存：代币查询直连。行情一直查不到的话，填上本机代理地址再试。",
      );
    } catch (error) {
      proxyStatusEl.textContent = error.message;
    }
  });
}

if (kwOpen && kwDialog) {
  const closeDialog = () => {
    kwDialog.hidden = true;
  };
  kwOpen.addEventListener("click", () => {
    renderKeywordList();
    kwDialog.hidden = false;
    if (kwInput) kwInput.focus();
  });
  kwDialog.querySelector("[data-close]")?.addEventListener("click", closeDialog);
  kwDialog.addEventListener("mousedown", (event) => {
    if (event.target === kwDialog) closeDialog();
  });
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && !kwDialog.hidden) closeDialog();
  });
}

if (kwForm) {
  kwForm.addEventListener("submit", (event) => {
    event.preventDefault();
    addKeywords(kwInput ? kwInput.value : "");
  });
}

if (collapseSpamBox) {
  collapseSpamBox.addEventListener("change", () => {
    state.expandedRepeat.clear();
    saveSettings({ collapse_spam: collapseSpamBox.checked });
  });
}

if (uiToggle) {
  uiToggle.addEventListener("click", () => {
    saveSettings({ compact_ui: state.settings.compact_ui !== true });
  });
}

if (contextBox) {
  contextBox.addEventListener("change", () => {
    state.contextToggled.clear();
    saveSettings({ context_collapsed: contextBox.checked });
  });
}

/* ---- Telegram 群/频道选择：像「微信群聊选择管理」那样铺开，勾一下立刻保存 ---- */
const tgList = document.querySelector("#tg-list");
const tgListStatus = document.querySelector("#tg-list-status");
const tgRefreshBtn = document.querySelector("#tg-refresh");
let tgChats = [];
let tgChatsLoaded = false;
let tgQuery = "";
const expandedTelegramChats = new Set();
const tgMemberQueries = new Map();
const tgMemberCache = new Map();

async function telegramMembers(chatId, query) {
  const key = `${chatId}\u0000${query}`;
  const cached = tgMemberCache.get(key);
  if (cached && Date.now() - cached.at < 60_000) return cached.payload;
  const params = new URLSearchParams({ q: query, limit: "200" });
  const payload = await readJson(
    await fetch(`/api/telegram/chats/${encodeURIComponent(chatId)}/members?${params}`),
  );
  tgMemberCache.set(key, { at: Date.now(), payload });
  return payload;
}

async function setTelegramMemberStar(member, level) {
  const userId = String(member && member.id ? member.id : "");
  if (!userId) return;
  const starred = new Set(state.settings.starred_users || []);
  const focused = new Set(state.settings.focus_starred_users || []);
  let action = "";
  if (level === "focus") {
    if (focused.has(userId)) {
      focused.delete(userId);
      action = "已取消重点关注";
    } else {
      starred.add(userId);
      focused.add(userId);
      action = "已设为重点关注";
    }
  } else if (focused.has(userId)) {
    focused.delete(userId);
    action = "已改为正常星标";
  } else if (starred.has(userId)) {
    starred.delete(userId);
    focused.delete(userId);
    setStarSound(userId, "");
    action = "已取消星标";
  } else {
    starred.add(userId);
    action = "已设为星标";
  }
  await saveSettings({
    starred_users: Array.from(starred),
    focus_starred_users: Array.from(focused),
  });
  setNotice(`${action}：${member.name || userId}`);
}

function renderTelegramMemberPanel(panel, chat) {
  const queryBox = document.createElement("input");
  queryBox.type = "search";
  queryBox.className = "member-filter";
  queryBox.placeholder = `搜索这个${chat.kind}的成员：姓名或 @用户名`;
  queryBox.value = tgMemberQueries.get(String(chat.id)) || "";
  const status = document.createElement("p");
  status.className = "tg-member-status";
  const list = document.createElement("div");
  list.className = "member-list";
  panel.append(queryBox, status, list);

  let serial = 0;
  let timer = 0;
  const applyQuery = () => {
    const query = queryBox.value.trim();
    tgMemberQueries.set(String(chat.id), query);
    const current = ++serial;
    status.textContent = query ? `正在搜索「${query}」…` : "正在读取成员…";
    list.replaceChildren();
    telegramMembers(String(chat.id), query)
      .then((payload) => {
        if (current !== serial) return;
        const starred = new Set(state.settings.starred_users || []);
        const focused = new Set(state.settings.focus_starred_users || []);
        const rank = (id) => (focused.has(id) ? 0 : starred.has(id) ? 1 : 2);
        const members = (payload.members || []).slice();
        // 广播频道通常不公开订阅者；频道自己的帖子仍会以频道 ID 进入信息流。
        if (chat.kind === "频道") {
          const channelMember = {
            id: `tg:${chat.id}`,
            name: chat.title || "这个频道",
            handle: "频道本身",
            source: "channel",
          };
          const blob = `${channelMember.name} ${channelMember.handle} ${channelMember.id}`.toLowerCase();
          if (!query || blob.includes(query.toLowerCase())) {
            const at = members.findIndex((item) => item.id === channelMember.id);
            if (at >= 0) members[at] = channelMember;
            else members.unshift(channelMember);
          }
        }
        members.sort((left, right) => {
          const level = rank(left.id) - rank(right.id);
          if (level) return level;
          return String(left.name || left.id).localeCompare(
            String(right.name || right.id),
            "zh",
          );
        });
        status.textContent = payload.warning
          ? `${members.length} 个可设置项 · ${payload.warning}`
          : `找到 ${members.length} 个可设置项${query ? `（搜索：${query}）` : ""}`;
        for (const member of members) {
          const row = document.createElement("div");
          row.className =
            `member-row tg-member-row${member.source === "channel" ? " tg-channel-self" : ""}`;
          row.dataset.id = member.id;
          row.dataset.name = member.name || "";

          const avatar = document.createElement("span");
          avatar.className = "tg-member-avatar";
          avatar.textContent = String(member.name || member.id).trim().slice(0, 1) || "?";

          const who = document.createElement("span");
          who.className = "tg-member-who";
          const name = document.createElement("strong");
          name.textContent = member.name || member.id;
          name.title = [member.id, member.handle].filter(Boolean).join(" · ");
          who.append(name);
          if (member.handle) {
            const handle = document.createElement("small");
            handle.textContent = member.handle;
            who.append(handle);
          }

          const isStar = starred.has(member.id);
          const isFocus = focused.has(member.id);
          const actions = document.createElement("span");
          actions.className = "tg-member-actions";
          const normal = document.createElement("button");
          normal.type = "button";
          normal.className = `tg-member-level${isStar && !isFocus ? " on" : ""}`;
          normal.textContent = isFocus ? "改为星标" : isStar ? "取消星标" : "星标";
          normal.title = isStar && !isFocus ? "取消这个人的星标" : "设为正常星标";
          normal.addEventListener("click", () => {
            setTelegramMemberStar(member, "normal").catch((error) =>
              setNotice(error.message),
            );
          });
          const focus = document.createElement("button");
          focus.type = "button";
          focus.className = `tg-member-level focus${isFocus ? " on" : ""}`;
          focus.textContent = isFocus ? "取消重点" : "重点关注";
          focus.title = isFocus
            ? "取消重点关注，但保留普通星标"
            : "设为重点关注，并自动加入星标";
          focus.addEventListener("click", () => {
            setTelegramMemberStar(member, "focus").catch((error) =>
              setNotice(error.message),
            );
          });
          actions.append(normal, focus);
          row.append(avatar, who, actions);
          list.append(row);
        }
        if (!members.length) {
          const empty = document.createElement("p");
          empty.className = "hint";
          empty.textContent = query
            ? `没有搜到「${query}」。换个名字或 @用户名再试。`
            : "没有可设置的成员或频道。";
          list.append(empty);
        }
      })
      .catch((error) => {
        if (current !== serial) return;
        status.textContent = error.message;
      });
  };
  queryBox.addEventListener("input", () => {
    window.clearTimeout(timer);
    timer = window.setTimeout(applyQuery, queryBox.value.trim() ? 350 : 0);
  });
  applyQuery();
}

function renderTelegramList() {
  if (!tgList) return;
  const followed = new Set((state.settings.telegram_chats || []).map(String));
  tgList.replaceChildren();
  if (!tgChats.length) {
    const hint = document.createElement("p");
    hint.className = "notice";
    hint.textContent = tgChatsLoaded
      ? "没找到群或频道。"
      : "还没拉到列表——确认代理开着、服务在跑，然后点「刷新列表」。";
    tgList.append(hint);
    return;
  }
  const needle = tgQuery.trim().toLowerCase();
  const visibleChats = needle
    ? tgChats.filter((chat) =>
        `${chat.title} ${chat.id} ${chat.kind}`.toLowerCase().includes(needle),
      )
    : tgChats;
  // 已勾选的群/频道置顶；同一组内继续沿用后端的“类型 + 名称”顺序。
  const rows = visibleChats.slice().sort((left, right) => {
    const leftFollowed = followed.has(String(left.id));
    const rightFollowed = followed.has(String(right.id));
    return Number(rightFollowed) - Number(leftFollowed);
  });
  if (!rows.length) {
    const hint = document.createElement("p");
    hint.className = "notice";
    hint.textContent = `没有匹配「${tgQuery.trim()}」的群或频道。`;
    tgList.append(hint);
    return;
  }
  for (const chat of rows) {
    const item = document.createElement("div");
    item.className = "group-item";
    const row = document.createElement("div");
    row.className = "group-row";
    const label = document.createElement("label");
    const box = document.createElement("input");
    box.type = "checkbox";
    box.checked = followed.has(String(chat.id));
    label.append(box, document.createTextNode(`${chat.kind} ${chat.title}`));
    label.title = chat.id;
    box.addEventListener("change", () => toggleTelegramChat(chat.id, box.checked, chat.title));
    const membersButton = document.createElement("button");
    membersButton.type = "button";
    membersButton.className = "group-members tg-members";
    const expanded = expandedTelegramChats.has(String(chat.id));
    membersButton.textContent = expanded ? "收起成员" : "成员星标";
    membersButton.title = `搜索这个${chat.kind}的成员，设置星标或重点关注`;
    membersButton.addEventListener("click", () => {
      const key = String(chat.id);
      if (expandedTelegramChats.has(key)) expandedTelegramChats.delete(key);
      else expandedTelegramChats.add(key);
      renderTelegramList();
    });
    row.append(label, membersButton, document.createElement("em"));
    row.lastChild.className = "tg-id";
    row.lastChild.textContent = chat.id;
    item.append(row);
    if (expanded) {
      const panel = document.createElement("div");
      panel.className = "member-panel tg-member-panel";
      item.append(panel);
      renderTelegramMemberPanel(panel, chat);
    }
    tgList.append(item);
  }
}

async function toggleTelegramChat(chatId, on, name = "") {
  const current = new Set((state.settings.telegram_chats || []).map(String));
  if (on) current.add(String(chatId));
  else current.delete(String(chatId));
  const picked = [...current];
  const label = String(name || "").trim() || String(chatId);
  try {
    await saveSettings({ telegram_chats: picked, telegram_enabled: picked.length > 0 });
    setNotice(
      on
        ? `已重新勾选「${label}」，30 秒内生效。`
        : `已取消跟「${label}」这个 Telegram 群/频道。在下面「Telegram 群 / 频道」里可以重新勾上。`,
    );
    if (tgListStatus) {
      tgListStatus.textContent = picked.length
        ? `已保存 ${picked.length} 个，30 秒内生效`
        : "已全部取消，Telegram 开关也关了";
    }
  } catch (error) {
    if (tgListStatus) tgListStatus.textContent = error.message;
  }
}

async function loadTelegramChats(force = false) {
  if (!tgList) return;
  if (tgChatsLoaded && !force) {
    renderTelegramList();
    return;
  }
  if (tgListStatus) tgListStatus.textContent = "正在拉取…";
  try {
    const response = await fetch("/api/telegram/chats");
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.detail || "拉取失败");
    tgChats = payload.chats || [];
    tgChatsLoaded = true;
    if (tgListStatus) tgListStatus.textContent = `共 ${tgChats.length} 个`;
    // 榜单里的 Telegram 群名靠这份列表补，拉到之后重画一下
    if (board.rows.length) renderBoard();
  } catch (error) {
    tgChats = [];
    tgChatsLoaded = false;
    if (tgListStatus) tgListStatus.textContent = error.message;
  }
  renderTelegramList();
}

if (tgRefreshBtn) {
  tgRefreshBtn.addEventListener("click", () => loadTelegramChats(true).catch(() => {}));
}

const tgQueryInput = document.querySelector("#tg-query");
if (tgQueryInput) {
  tgQueryInput.addEventListener("input", () => {
    tgQuery = tgQueryInput.value;
    renderTelegramList();
  });
}

if (starAlertSelect) {
  starAlertSelect.value = starAlertMode();
  starAlertSelect.addEventListener("change", () => {
    localStorage.setItem(STAR_ALERT_KEY, starAlertSelect.value);
    if (starAlertSelect.value !== "off") playStarSound(starAlertSelect.value, true);
  });
}

if (starAlertTest) {
  starAlertTest.addEventListener("click", (event) => {
    event.preventDefault();
    playStarSound(starAlertMode(), true);
  });
}

if (surgeAlertSelect) {
  surgeAlertSelect.value = surgeAlertMode();
  surgeAlertSelect.addEventListener("change", () => {
    localStorage.setItem(SURGE_ALERT_KEY, surgeAlertSelect.value);
    if (surgeAlertSelect.value !== "off") {
      playStarSound(surgeAlertSelect.value, true);
    }
  });
}

if (surgeAlertTest) {
  surgeAlertTest.addEventListener("click", (event) => {
    event.preventDefault();
    playStarSound(surgeAlertMode(), true);
  });
}

if (keywordAlertSelect) {
  keywordAlertSelect.value = keywordAlertMode();
  keywordAlertSelect.addEventListener("change", () => {
    localStorage.setItem(KEYWORD_ALERT_KEY, keywordAlertSelect.value);
    if (keywordAlertSelect.value !== "off") {
      playStarSound(keywordAlertSelect.value, true);
    }
  });
}

if (keywordAlertTest) {
  keywordAlertTest.addEventListener("click", (event) => {
    event.preventDefault();
    playStarSound(keywordAlertMode(), true);
  });
}

// 浏览器规定"用户交互过才允许自动播放声音"。第一次点页面时先试播一次，
// 之后新消息才能自动响。
document.addEventListener("pointerdown", () => {
  if (starAlertUnlocked) return;
  const file = (
    soundFile(starAlertMode())
    || soundFile(surgeAlertMode())
    || soundFile(keywordAlertMode())
  );
  if (!file) return;
  const audio = new Audio(`/assets/sounds/${file}`);
  audio.volume = 0;
  audio
    .play()
    .then(() => {
      starAlertUnlocked = true;
    })
    .catch(() => {});
});

let imagePreview = null;

/** 往下翻：先把已经加载但没画的显示出来，都画完了才去服务端要更早的。 */
async function loadOlder() {
  if (state.query.trim()) return;
  if (state.messages.length > state.renderLimit) {
    state.renderLimit += RENDER_STEP;
    renderFeed();
    return;
  }
  await loadFeed();
}

function sizeToBox(el, maxW, maxH) {
  const nw = el.naturalWidth;
  const nh = el.naturalHeight;
  if (!nw || !nh) return false;
  const scale = Math.min(maxW / nw, maxH / nh);
  el.style.width = `${Math.round(nw * scale)}px`;
  el.style.height = `${Math.round(nh * scale)}px`;
  return true;
}

function placePreview(el, img) {
  const rect = img.getBoundingClientRect();
  const previewWidth = el.offsetWidth || Math.min(480, window.innerWidth - 24);
  const previewHeight = el.offsetHeight || 80;
  let left = rect.right + 12;
  if (left + previewWidth > window.innerWidth - 8) left = Math.max(8, rect.left - previewWidth - 12);
  const top = Math.max(8, Math.min(rect.top, window.innerHeight - previewHeight - 8));
  el.style.left = `${left}px`;
  el.style.top = `${top}px`;
}

function showImagePreview(img) {
  const src = img.currentSrc || img.getAttribute("src") || "";
  if (!src) return;
  if (!imagePreview) {
    imagePreview = document.createElement("img");
    imagePreview.alt = "预览";
    imagePreview.style.cssText = "position:fixed;z-index:40;border-radius:12px;box-shadow:0 18px 50px rgba(0,0,0,.38);pointer-events:none;background:#111;object-fit:contain;";
    document.body.append(imagePreview);
  }
  const full = img.dataset.wfFull;
  const maxW = Math.min(480, window.innerWidth - 24);
  const maxH = Math.min(560, window.innerHeight - 24);
  const layout = () => {
    sizeToBox(imagePreview, maxW, maxH);
    placePreview(imagePreview, img);
  };
  imagePreview.onload = layout;
  imagePreview.onerror = full ? () => {
    imagePreview.onerror = null;
    imagePreview.src = src;
  } : null;
  imagePreview.src = full || src;
  if (imagePreview.complete) layout();
  imagePreview.hidden = false;
}

function hideImagePreview() {
  if (imagePreview) imagePreview.hidden = true;
}

function showImageLightbox(img) {
  hideImagePreview();
  const src = img.currentSrc || img.getAttribute("src") || "";
  if (!src) return;
  const full = img.dataset.wfFull;
  const overlay = document.createElement("div");
  overlay.style.cssText = "position:fixed;inset:0;z-index:80;background:rgba(0,0,0,.78);display:flex;align-items:center;justify-content:center;cursor:zoom-out;";
  const picture = document.createElement("img");
  picture.alt = "";
  picture.style.cssText = "border-radius:12px;box-shadow:0 18px 50px rgba(0,0,0,.45);background:#111;object-fit:contain;";
  const maxW = window.innerWidth * 0.92;
  const maxH = window.innerHeight * 0.92;
  picture.onload = () => sizeToBox(picture, maxW, maxH);
  picture.onerror = full ? () => {
    picture.onerror = null;
    picture.src = src;
  } : null;
  picture.src = full || src;
  overlay.append(picture);
  overlay.addEventListener("click", () => overlay.remove());
  document.body.append(overlay);
}

feed.addEventListener("mouseover", (event) => {
  const img = event.target.closest(".wf-media, .wf-emoji");
  if (img) showImagePreview(img);
});

feed.addEventListener("mouseout", (event) => {
  const img = event.target.closest(".wf-media, .wf-emoji");
  if (!img) return;
  if (event.relatedTarget && img.contains(event.relatedTarget)) return;
  hideImagePreview();
});

feed.addEventListener("click", (event) => {
  if (event.target.closest("a.wf-text-link, a.wf-token-link")) return;
  const translate = event.target.closest("[data-translate-card]");
  if (translate) {
    translateCard(translate.dataset.translateCard).catch((error) =>
      setNotice(error.message),
    );
    return;
  }
  const translationToggle = event.target.closest("[data-translation-toggle]");
  if (translationToggle) {
    const card = findFeedCard(translationToggle.dataset.translationToggle);
    if (card) {
      card.translationCollapsed = !card.translationCollapsed;
      renderFeed({ incremental: true });
    }
    return;
  }
  const manualRefresh = event.target.closest("[data-manual-refresh]");
  if (manualRefresh) {
    refreshManualTokenCard(
      manualRefresh.dataset.manualRefresh,
      manualRefresh,
    ).catch((error) => setNotice(error.message));
    return;
  }
  const media = event.target.closest(".wf-media, .wf-emoji");
  if (media) {
    showImageLightbox(media);
    return;
  }
  const copy = event.target.closest("[data-copy]");
  if (copy) {
    const label = copy.dataset.copyLabel || "";
    navigator.clipboard.writeText(copy.dataset.copy || "").then(
      () => setNotice(label ? `已复制 ${label} 的 CA` : "已复制合约"),
      () => setNotice("复制失败，请手动复制"),
    );
    return;
  }
  const star = event.target.closest("[data-star]");
  if (star) {
    const card = star.closest(".wf-card");
    toggleStar(card && card.dataset.user, star).catch((error) =>
      setNotice(error.message),
    );
    return;
  }
  const muteUserBtn = event.target.closest("[data-mute-user]");
  if (muteUserBtn) {
    const card = muteUserBtn.closest(".wf-card");
    const found = state.messages.find((item) => item.id === (card && card.dataset.id)) || {};
    muteUser(
      card && card.dataset.user,
      withGroup(found.senderName, found.conversationName),
    ).catch((error) => setNotice(error.message));
    return;
  }
  const mute = event.target.closest("[data-mute]");
  if (mute) {
    const card = mute.closest(".wf-card");
    const found = state.messages.find((item) => item.id === (card && card.dataset.id)) || {};
    const groupId = card && card.dataset.group;
    const groupName = groupLabel(groupId, found.conversationName);
    muteGroup(groupId, groupName).catch((error) => setNotice(error.message));
    return;
  }
  const muteCaBtn = event.target.closest("[data-mute-ca]");
  if (muteCaBtn) {
    muteCa(muteCaBtn.dataset.muteCa).catch((error) => setNotice(error.message));
    return;
  }
  const user = event.target.closest("[data-remark-user]");
  if (user) {
    const card = user.closest(".wf-card");
    remarkUser(card && card.dataset.user, user.textContent).catch((error) =>
      setNotice(error.message),
    );
    return;
  }
  const group = event.target.closest("[data-remark-group]");
  if (group) {
    const card = group.closest(".wf-card");
    remarkGroup(card && card.dataset.group, group.textContent).catch((error) =>
      setNotice(error.message),
    );
  }
});

const source = new EventSource("/api/events");
let sseWasDown = false;
let sseResyncTimer = 0;

function reloadAfterStreamGap() {
  resetFeeds();
  loadFeed({ reset: true, mode: state.mode }).catch((error) => setNotice(error.message));
  if (state.mode !== MODE_ALL) {
    loadFeed({ reset: true, mode: MODE_ALL }).catch(() => {});
  }
}

source.onopen = () => {
  if (!sseWasDown) return;
  sseWasDown = false;
  // EventSource 会自动重连，但不会补断线期间的事件；重连成功后重新拉一次
  // 当前分组和「全部消息」，避免页面看起来正常却漏了几条。
  reloadAfterStreamGap();
};
source.onerror = () => {
  sseWasDown = true;
  state.runtime = {
    ...state.runtime,
    upstream: "error",
    detail: "实时连接中断，正在重连…",
  };
  renderRuntime();
};
source.onmessage = (event) => {
  const payload = JSON.parse(event.data);
  if (payload.type === "hello" || payload.type === "status") {
    state.runtime = payload.status || state.runtime;
    if (payload.settings) mergeSettings(payload.settings);
    renderRuntime();
    renderKey();
    return;
  }
  if (payload.type === "telegram_history") {
    showTelegramHistoryToast(payload.count);
    return;
  }
  if (payload.type === "resync") {
    window.clearTimeout(sseResyncTimer);
    sseResyncTimer = window.setTimeout(() => {
      setNotice("实时事件有积压，已自动从本地记录补齐");
      reloadAfterStreamGap();
    }, 120);
    return;
  }
  if (payload.type === "settings" && payload.settings) {
    mergeSettings(payload.settings);
    render();
    return;
  }
  if (payload.type === "cleared") {
    resetAfterServerClear();
    return;
  }
  if (payload.type === "patch" && payload.card) {
    trackSurgeAlert(payload.card);
    const apply = (list) => list.map((item) => {
      if (item.id !== payload.card.id) return item;
      return {
        ...payload.card,
        translation: item.translation || payload.card.translation,
        translationError: item.translationError || "",
        translationLoading: false,
        translationCollapsed: item.translationCollapsed,
      };
    });
    for (const key of MODES) state.feeds[key].messages = apply(state.feeds[key].messages);
    state.search.messages = apply(state.search.messages);
    syncViewFromCache();
    scheduleFeedSnapshotSave();
    scheduleFeedRender();
    return;
  }
  if (payload.type === "message" && payload.card) {
    invalidateContexts(payload.card.conversationId);
    const remember = (cache, card) => {
      if (!cache.messages.some((item) => item.id === card.id)) {
        cache.messages.unshift(card);
        if (cache.messages.length > MAX_LOADED) cache.messages.length = MAX_LOADED;
      }
    };
    // 四个缓存都按同一套分组规则收消息，避免实时推送和分页接口口径不一致。
    const modeMatches = modeHasCard(state.mode, payload.card);
    for (const mode of MODES) {
      if (modeHasCard(mode, payload.card)) remember(state.feeds[mode], payload.card);
    }
    const searchQuery = parseSearchQuery();
    if (
      searchQuery.needle
      && state.search.loaded
      && state.search.mode === feedKey()
      && modeMatches
      && cardMatchesSearch(payload.card, searchQuery)
    ) {
      remember(state.search, payload.card);
    }
    alertOnStarredContract(payload.card);
    trackKeywordAlert(payload.card);
    trackSurgeAlert(payload.card);
    if (document.hidden) bumpUnread(payload.card);
    syncViewFromCache();
    scheduleFeedSnapshotSave();
    scheduleFeedRender();
  }
};

const sentinel = new IntersectionObserver((entries) => {
  if (entries.some((entry) => entry.isIntersecting)) {
    loadOlder().catch((error) => setNotice(error.message));
  }
});
sentinel.observe(more);
more.addEventListener("click", () => {
  loadOlder().catch((error) => setNotice(error.message));
});

/* 设置区里的折叠块（连接与密钥 / 显示与提醒 / 微信群聊选择管理 / TG 群 / 喊单排行榜）
   统一用原生 <details>：点标题展开收起，状态记在浏览器里，不占服务端配置。 */
const MGR_KEY = "wf.mgrOpen";

function readMgrOpen() {
  try {
    const raw = JSON.parse(localStorage.getItem(MGR_KEY) || "{}");
    if (!raw || typeof raw !== "object") return {};
    // 旧版「群管理」和「群聊选择管理」已经合并；沿用原折叠状态，避免升级后找不到入口。
    if (!("groups" in raw) && "manage" in raw) raw.groups = raw.manage;
    delete raw.manage;
    return raw;
  } catch {
    return {};
  }
}

function applyMgrOpen() {
  const open = readMgrOpen();
  for (const box of document.querySelectorAll("details.settings-group[data-group]")) {
    box.open = Boolean(open[box.dataset.group]);
  }
}

document.querySelectorAll("details.settings-group[data-group]").forEach((box) => {
  box.addEventListener("toggle", () => {
    const open = readMgrOpen();
    open[box.dataset.group] = box.open;
    try {
      localStorage.setItem(MGR_KEY, JSON.stringify(open));
    } catch {
      /* 存不下就算了，这次点开照样有效 */
    }
    if (box.dataset.group === "board" && box.open) {
      renderBoard();
    }
  });
});

applyMgrOpen();

/* ---------- 喊单排行榜 ---------- */
const boardListEl = document.querySelector("#board-list");
const boardStatusEl = document.querySelector("#board-status");
const boardRefreshBtn = document.querySelector("#board-refresh");
const boardCancelBtn = document.querySelector("#board-cancel");
const boardAllowUnverifiedEl = document.querySelector("#board-allow-unverified");
const BOARD_DEFAULT_META = {
  cacheSeconds: 60,
  windows: {
    peakHours: 12,
    liveHours: 12,
    discussHours: 12,
    goldHours: 12,
    maxLaunchAgeHours: 24,
    goldMaxLaunchAgeHours: 24,
  },
  thresholds: {
    boardMinMentions: 2,
    peakMinMcap: 40_000,
    minPeakMultiple: 1.5,
    discussMinGroups: 2,
    discussMinMentions: 5,
    discussMinSenders: 2,
    discussMinMcap: 15_000,
    discussMaxMcap: 5_000_000,
    goldMinMentions: 2,
    goldMinPeakMcap: 200_000,
    smallMinMcap: 15_000,
    smallMaxMcap: 400_000,
  },
  limits: { peak: 15, live: 15, gold: 15, discuss: 15, mcap: 15 },
};
const BOARD_CACHE_KEY = "wf.leaderboard.latest";
const BOARD_CACHE_VERSION = 5;
const BOARD_CACHE_MAX_AGE_SECONDS = 15 * 60;
const board = {
  rows: [],
  at: 0,
  tab: "peak",
  loading: false,
  limited: 0,
  stale: false,
  complete: false,
  degraded: false,
  diagnostics: null,
  meta: BOARD_DEFAULT_META,
  lastForce: 0,
  loaded: false,
  fromCache: false,
  persistedAt: 0,
  refreshing: false,
  refreshStartedAt: 0,
  refreshFinishedAt: 0,
  refreshError: "",
  repairProgress: null,
  cancelling: false,
  invalidated: false,
};
let boardPollTimer = 0;
let boardPollFailures = 0;
let boardPollGeneration = 0;

function boardThreshold(name, fallback) {
  const value = Number(board.meta && board.meta.thresholds && board.meta.thresholds[name]);
  return Number.isFinite(value) ? value : fallback;
}

function boardWindow(name, fallback) {
  const value = Number(board.meta && board.meta.windows && board.meta.windows[name]);
  return Number.isFinite(value) ? value : fallback;
}

function boardLimit(tab, fallback = 15) {
  const value = Number(board.meta && board.meta.limits && board.meta.limits[tab]);
  return Number.isFinite(value) ? Math.max(1, value) : fallback;
}

function boardLaunchMaxAgeSeconds() {
  const hours = boardWindow(
    "maxLaunchAgeHours",
    boardWindow("goldMaxLaunchAgeHours", 24),
  );
  return hours * 3600;
}

function boardLaunchEligible(row, now = Date.now() / 1000) {
  const launchAt = Number(row && row.launchAt) || 0;
  return launchAt > 0 && now - launchAt <= boardLaunchMaxAgeSeconds();
}

function setBoardStatus(text) {
  if (boardStatusEl) boardStatusEl.textContent = text || "";
}

function renderBoardSettings() {
  if (!boardAllowUnverifiedEl) return;
  boardAllowUnverifiedEl.checked = state.settings.board_allow_unverified !== false;
}

function syncBoardCancelButton() {
  if (!boardCancelBtn) return;
  const active = board.loading || board.refreshing || board.cancelling;
  const scanning = board.repairProgress?.phase === "scanning";
  boardCancelBtn.hidden = !active;
  boardCancelBtn.disabled = board.cancelling;
  boardCancelBtn.textContent = board.cancelling
    ? "正在中断…"
    : scanning
      ? "中断扫描"
      : "中断补全";
}

let boardCooldownTimer = 0;

function boardCooldownWait() {
  const cooldownMs = (Number(board.meta.cacheSeconds) || 60) * 1000;
  return Math.max(0, Math.ceil((board.lastForce + cooldownMs - Date.now()) / 1000));
}

function syncBoardRefreshButton() {
  syncBoardCancelButton();
  if (!boardRefreshBtn) return;
  const wait = boardCooldownWait();
  if (board.loading || board.refreshing) {
    const started = Number(board.refreshStartedAt) || 0;
    const elapsed = started ? Math.max(0, Math.round(Date.now() / 1000 - started)) : 0;
    const repair = board.repairProgress || {};
    const remaining = repair.remaining || {};
    const remainingTotal = ["market", "security", "base", "kline"]
      .reduce((sum, name) => sum + (Number(remaining[name]) || 0), 0);
    const scanning = repair.phase === "scanning";
    const scanRemaining = Number(repair.candidateRemaining) || 0;
    const scanScanned = Number(repair.candidateScanned) || 0;
    const scanTotal = Number(repair.candidateTotal) || 0;
    const scanWaitUntil = Number(repair.waitUntil) || 0;
    const scanWait = scanWaitUntil
      ? Math.max(0, Math.ceil(scanWaitUntil - Date.now() / 1000))
      : Number(repair.waitSeconds) || 0;
    boardRefreshBtn.disabled = true;
    boardRefreshBtn.textContent = scanning
      ? scanWait
        ? `扫描等待 ${scanWait}s`
        : `扫描 ${scanScanned}/${scanTotal}`
      : repair.active && remainingTotal
        ? `补全 ${remainingTotal} 条`
        : elapsed ? `刷新中 ${elapsed}s` : "刷新中…";
    boardRefreshBtn.title = scanning
      ? `已查询 ${scanScanned}/${scanTotal}，剩余 ${scanRemaining} 条；全部扫描完成后统一筛选排名`
      : repair.active
        ? "行情、安全和首发基准正在后台轮转补全；补全结束后会自动更新排行榜"
        : "正在后台拉取行情并检查合约安全状态；可以继续查看当前榜单";
    boardRefreshBtn.setAttribute("aria-busy", "true");
    return;
  }
  boardRefreshBtn.removeAttribute("aria-busy");
  if (wait > 0) {
    boardRefreshBtn.disabled = true;
    boardRefreshBtn.textContent = `${wait} 秒后可刷新`;
    boardRefreshBtn.title = "触发刷新后会冷却 60 秒，避免连续请求 GMGN";
    return;
  }
  boardRefreshBtn.disabled = false;
  boardRefreshBtn.textContent = "刷新行情";
  boardRefreshBtn.title = "重新拉取榜单行情与安全检查";
  if (boardCooldownTimer) {
    window.clearInterval(boardCooldownTimer);
    boardCooldownTimer = 0;
  }
}

function startBoardCooldownClock() {
  if (boardCooldownTimer) window.clearInterval(boardCooldownTimer);
  syncBoardRefreshButton();
  boardCooldownTimer = window.setInterval(syncBoardRefreshButton, 1000);
}

function boardClock(seconds) {
  const stamp = Number(seconds) || 0;
  if (!stamp) return "—";
  const date = new Date(stamp * 1000);
  const pad = (value) => String(value).padStart(2, "0");
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function boardAgo(seconds) {
  const stamp = Number(seconds) || 0;
  if (!stamp) return "";
  const diff = Math.max(0, Date.now() / 1000 - stamp);
  if (diff < 3600) return `${Math.max(1, Math.round(diff / 60))} 分钟前`;
  if (diff < 86400) return `${Math.round(diff / 3600)} 小时前`;
  return `${Math.round(diff / 86400)} 天前`;
}

function boardStorage() {
  try {
    return window.localStorage;
  } catch {
    return null;
  }
}

function clearBoardCache(storage = boardStorage()) {
  try {
    storage?.removeItem(BOARD_CACHE_KEY);
  } catch {
    // 浏览器禁用存储时，本次页面仍可以正常使用。
  }
}

function applyBoardPayload(payload, { fromCache = false } = {}) {
  const nextRows = Array.isArray(payload.rows) ? payload.rows : [];
  const nextAt = Number(payload.at) || 0;
  const hasServerSnapshot = nextAt > 0;
  // 服务端只把可采用的空结果写入带时间的快照；带 refreshIncomplete 的
  // 才是“本轮失败，保留旧榜”。仅缺首发基准的当前空榜仍应替换旧结果。
  const currentEmptySnapshot = hasServerSnapshot
    && nextRows.length === 0
    && payload.diagnostics?.refreshIncomplete !== true;
  const keepExistingRows = !fromCache
    && nextRows.length === 0
    && board.rows.length > 0
    && !currentEmptySnapshot;
  const wasInvalidated = board.invalidated;
  if (!keepExistingRows) {
    board.rows = nextRows;
    board.at = nextAt;
    board.complete = Boolean(payload.complete);
    board.degraded = Boolean(payload.degraded);
  }
  board.limited = Number(payload.limited) || 0;
  board.stale = keepExistingRows ? true : Boolean(payload.stale);
  board.refreshing = Boolean(payload.refreshing);
  board.refreshStartedAt = Number(payload.refreshStartedAt) || 0;
  board.refreshFinishedAt = Number(payload.refreshFinishedAt) || 0;
  board.refreshError = String(payload.refreshError || "");
  board.repairProgress = payload.repairProgress && typeof payload.repairProgress === "object"
    ? payload.repairProgress
    : null;
  board.diagnostics = payload.diagnostics && typeof payload.diagnostics === "object"
    ? payload.diagnostics
    : null;
  board.meta = payload.meta && typeof payload.meta === "object"
    ? payload.meta
    : BOARD_DEFAULT_META;
  board.loaded = true;
  board.fromCache = fromCache;
  board.invalidated = Boolean(payload.invalidated)
    || (keepExistingRows && wasInvalidated);
}

/** 只保留最近一次成功刷新的整份榜单；没有缓存或格式过期时不展示旧结构。 */
function restoreBoardCache() {
  const storage = boardStorage();
  if (!storage) return false;
  let raw = "";
  try {
    raw = storage.getItem(BOARD_CACHE_KEY) || "";
  } catch {
    return false;
  }
  if (!raw) return false;
  try {
    const saved = JSON.parse(raw);
    const payload = saved?.payload;
    const invalidated = payload?.invalidated === true;
    if (
      saved?.version !== BOARD_CACHE_VERSION
      || !payload
      || !Array.isArray(payload.rows)
      || !(Number(payload.at) > 0)
      || (
        !invalidated
        && Date.now() / 1000 - Number(payload.at) > BOARD_CACHE_MAX_AGE_SECONDS
      )
    ) {
      clearBoardCache(storage);
      return false;
    }
    applyBoardPayload(payload, { fromCache: true });
    // 刷新进度、错误和补全完成态只属于当次页面请求，不能跨服务重启恢复。
    board.refreshing = false;
    board.refreshStartedAt = 0;
    board.refreshFinishedAt = 0;
    board.refreshError = "";
    board.repairProgress = null;
    board.persistedAt = board.at;
    return true;
  } catch {
    clearBoardCache(storage);
    return false;
  }
}

/** 新结果覆盖同一条缓存记录，不保留上一版榜单。 */
function persistBoardCache() {
  const storage = boardStorage();
  if (!storage || !board.loaded || !(board.at > 0)) return false;
  const failedRefresh = board.diagnostics?.refreshIncomplete === true;
  const payload = {
    rows: board.rows,
    at: board.at,
    limited: failedRefresh ? 0 : board.limited,
    stale: failedRefresh ? false : board.stale,
    complete: board.complete,
    degraded: failedRefresh ? false : board.degraded,
    refreshing: false,
    diagnostics: failedRefresh ? null : board.diagnostics,
    meta: board.meta,
    invalidated: board.invalidated,
  };
  try {
    storage.setItem(
      BOARD_CACHE_KEY,
      JSON.stringify({
        version: BOARD_CACHE_VERSION,
        savedAt: Math.floor(Date.now() / 1000),
        payload,
      }),
    );
    board.persistedAt = board.at;
    return true;
  } catch {
    // 写入失败时页面上仍有本次新榜单；同时删掉旧缓存，避免下次打开又回退。
    clearBoardCache(storage);
    board.persistedAt = 0;
    return false;
  }
}

/** 服务器返回更晚的榜单就立即落盘；刷新尚未结束也不能继续保留旧缓存。 */
function persistBoardIfNewer() {
  if (!(board.at > Number(board.persistedAt || 0))) return false;
  return persistBoardCache();
}

function stopBoardPoll() {
  if (boardPollTimer) window.clearTimeout(boardPollTimer);
  boardPollTimer = 0;
  boardPollGeneration += 1;
}

async function invalidateBoardForSettingsChange() {
  stopBoardPoll();
  if (board.loading || board.refreshing) {
    try {
      const payload = await readJson(
        await fetch("/api/leaderboard/cancel", { method: "POST" }),
      );
      applyBoardPayload(payload);
    } catch {
      // 即使中断请求失败，也保留本地旧榜；下一次刷新会按新设置重建。
    }
  }
  board.loading = false;
  board.refreshing = false;
  board.cancelling = false;
  board.lastForce = 0;
  if (board.loaded) {
    board.invalidated = true;
    persistBoardCache();
  }
  syncBoardRefreshButton();
  renderBoard();
}

function scheduleBoardPoll(delay = 1500) {
  stopBoardPoll();
  if (!board.refreshing) return;
  boardPollTimer = window.setTimeout(pollBoard, delay);
}

async function pollBoard() {
  if (!board.refreshing) return;
  const generation = boardPollGeneration;
  try {
    const payload = await readJson(
      await fetch("/api/leaderboard?background=1"),
    );
    if (generation !== boardPollGeneration) return;
    if (!payload || typeof payload !== "object" || !Array.isArray(payload.rows)) {
      throw new Error("排行榜状态返回格式异常");
    }
    boardPollFailures = 0;
    applyBoardPayload(payload);
    persistBoardIfNewer();
    renderBoard();
    if (board.refreshing) {
      scheduleBoardPoll();
    } else {
      if (board.refreshError) board.lastForce = 0;
    }
  } catch (error) {
    if (generation !== boardPollGeneration) return;
    boardPollFailures += 1;
    scheduleBoardPoll(Math.min(10000, 2500 + (boardPollFailures - 1) * 1000));
    setBoardStatus(
      `后台仍在运行，页面暂时读不到进度（第 ${boardPollFailures} 次），继续重试：${error.message}`,
    );
  } finally {
    syncBoardRefreshButton();
  }
}

/** 榜单只在用户点击「刷新行情」时请求，不在页面或设置区打开时自动加载。 */
async function loadBoard({ force = false } = {}) {
  if (board.loading || board.refreshing) return;
  const loadGeneration = boardPollGeneration;
  const cacheSeconds = Number(board.meta.cacheSeconds) || 60;
  const fresh = board.rows.length && Date.now() / 1000 - board.at < cacheSeconds;
  if (!force && fresh) {
    renderBoard();
    return;
  }
  board.loading = true;
  syncBoardRefreshButton();
  setBoardStatus("已开始后台刷新，正在拉行情、查貔貅…");
  try {
    const params = new URLSearchParams({ background: "1" });
    if (force) params.set("refresh", "1");
    const payload = await readJson(await fetch(`/api/leaderboard?${params}`));
    if (loadGeneration !== boardPollGeneration) return;
    if (!payload || typeof payload !== "object" || !Array.isArray(payload.rows)) {
      throw new Error("排行榜返回格式异常，已保留上次结果");
    }
    applyBoardPayload(payload);
    persistBoardIfNewer();
    renderBoard();
    if (board.refreshing) {
      scheduleBoardPoll();
    }
  } finally {
    board.loading = false;
    syncBoardRefreshButton();
  }
}

function boardRows() {
  const minMentions = boardThreshold("boardMinMentions", 2);
  const rows = board.rows
    .slice()
    .filter((row) => Number(row.mentions) >= minMentions);
  const tagged = rows.some((row) => row.board);
  const now = Date.now() / 1000;
  if (board.tab === "mcap") {
    if (tagged) {
      return rows
        .filter((row) => row.board === "mcap")
        .slice(0, boardLimit("mcap"));
    }
    const byAddress = new Map();
    const priority = { live: 0, peak: 1, gold: 2, discuss: 3 };
    for (const row of rows) {
      // 小市值榜从其余四个榜的并集里筛，同一个币优先复用实时榜那行。
      if (tagged && !["peak", "live", "gold", "discuss"].includes(row.board)) continue;
      const key = caKey(row.address);
      if (!key) continue;
      const previous = byAddress.get(key);
      if (!previous || priority[row.board] < priority[previous.board]) {
        byAddress.set(key, row);
      }
    }
    return [...byAddress.values()]
      .filter(
        (row) => Number(row.liveMcap) >= boardThreshold("smallMinMcap", 15_000)
          && Number(row.liveMcap) <= boardThreshold("smallMaxMcap", 400_000)
          && boardLaunchEligible(row, now),
      )
      .sort((a, b) => b.liveMcap - a.liveMcap)
      .slice(0, boardLimit("mcap"));
  }
  if (board.tab === "discuss") {
    if (tagged) {
      return rows.filter((row) => row.board === "discuss").slice(0, boardLimit("discuss"));
    }
    const pool = rows;
    return pool
      .filter(
        (row) => Number(row.groups) >= boardThreshold("discussMinGroups", 2)
          && Number(row.mentions) >= boardThreshold("discussMinMentions", 5)
          && Number(row.uniqueSenders) >= boardThreshold("discussMinSenders", 2)
          && Number(row.liveMcap) >= boardThreshold("discussMinMcap", 15_000)
          && Number(row.liveMcap) <= boardThreshold("discussMaxMcap", 5_000_000),
      )
      .sort((a, b) => {
        return Number(b.uniqueSenders) - Number(a.uniqueSenders)
          || Number(b.mentions) - Number(a.mentions)
          || Number(b.groups) - Number(a.groups);
      })
      .slice(0, boardLimit("discuss"));
  }
  if (board.tab === "gold") {
    if (tagged) {
      return rows
        .filter((row) => row.board === "gold" && boardLaunchEligible(row, now))
        .slice(0, boardLimit("gold"));
    }
    const pool = rows;
    return pool
      .filter(
        (row) => Number(row.mentions) >= boardThreshold("goldMinMentions", 2)
          && Number(row.peakMcap) >= boardThreshold("goldMinPeakMcap", 200_000)
          && boardLaunchEligible(row, now),
      )
      .sort((a, b) => {
        const byPeak = Number(b.peakMcap) - Number(a.peakMcap);
        return byPeak || Number(b.mentions) - Number(a.mentions);
      })
      .slice(0, boardLimit("gold"));
  }
  if (board.tab === "live") {
    if (tagged) {
      return rows
        .filter((row) => row.board === "live" && boardLaunchEligible(row, now))
        .slice(0, boardLimit("live"));
    }
    const pool = rows;
    return pool
      // 实时榜 = 从第一次被发现到现在的实时倍数：只排当前仍 ≥1× 的币。
      .filter((row) => Number(row.liveX) >= 1 && boardLaunchEligible(row, now))
      .sort((a, b) => b.liveX - a.liveX)
      .slice(0, boardLimit("live"));
  }
  if (tagged) {
    return rows
      .filter((row) => row.board === "peak" && boardLaunchEligible(row, now))
      .slice(0, boardLimit("peak"));
  }
  return rows
    .filter((row) => Number(row.peakX) > 0 && boardLaunchEligible(row, now))
    .slice(0, boardLimit("peak"));
}

function boardMcap(value) {
  const num = Number(value) || 0;
  if (!num) return "—";
  const parts = window.WechatFeed.formatUsd(num);
  return parts.text ? `${parts.text}${parts.unit}` : "—";
}

/** Telegram 群的显示名：卡片上没带名字时，用登录时拉到的群/频道列表补。
    卡片里的 id 是 "tg:-100…"，对话列表里是 "-100…"，两种都认。 */
function tgChatTitle(conversationId) {
  const raw = String(conversationId || "");
  if (!raw.startsWith("tg:")) return "";
  const id = raw.slice(3);
  const found = (tgChats || []).find((item) => String(item.id) === id);
  return found ? String(found.title || "") : "";
}

function boardMult(value, label, extra) {
  const num = Number(value) || 0;
  const tail = extra ? `<em class="board-range">${esc(extra)}</em>` : "";
  if (!num) return `<b class="is-mute">—</b><em>${esc(label)}</em>${tail}`;
  return `<b class="${num >= 1 ? "up" : "down"}">${num.toFixed(2)}×</b><em>${esc(label)}</em>${tail}`;
}

function boardUpdateLabel() {
  if (board.diagnostics?.refreshIncomplete) return "上次可用结果更新于";
  if (board.invalidated) return "上次结果更新于";
  if (board.fromCache) return "上次刷新于";
  return board.complete ? "完整更新于" : "最近结果更新于";
}

function renderBoard() {
  if (!boardListEl) return;
  if (!board.loaded) {
    boardListEl.innerHTML =
      board.invalidated
        ? '<div class="board-empty">榜单设置已变化；点上方「刷新行情」生成新榜后替换。</div>'
        : '<div class="board-empty">排行榜不会自动请求行情。点上方「刷新行情」后再加载。</div>';
    setBoardStatus(
      board.invalidated
        ? "榜单设置已变化；旧结果会保留到新榜生成"
        : "等待手动加载",
    );
    return;
  }
  const rows = boardRows();
  const diagnostics = board.diagnostics || {};
  const boardMinMentions = boardThreshold("boardMinMentions", 2);
  const discussMinGroups = boardThreshold("discussMinGroups", 2);
  const discussMinMentions = boardThreshold("discussMinMentions", 5);
  const discussMinSenders = boardThreshold("discussMinSenders", 2);
  const discussMinMcap = boardThreshold("discussMinMcap", 15_000);
  const discussMaxMcap = boardThreshold("discussMaxMcap", 5_000_000);
  const goldMinMentions = boardThreshold("goldMinMentions", 2);
  const goldMinPeakMcap = boardThreshold("goldMinPeakMcap", 200_000);
  const maxLaunchAgeHours = boardWindow(
    "maxLaunchAgeHours",
    boardWindow("goldMaxLaunchAgeHours", 24),
  );
  const peakMinMcap = boardThreshold("peakMinMcap", 40_000);
  const minPeakMultiple = boardThreshold("minPeakMultiple", 1.5);
  const smallMinMcap = boardThreshold("smallMinMcap", 15_000);
  const smallMaxMcap = boardThreshold("smallMaxMcap", 400_000);
  const fallbackMarketStale =
    !board.diagnostics
    && board.rows.length > 0
    && !board.rows.some((row) => Number(row.liveMcap) > 0);
  const stale =
    board.stale
    || !board.complete
    || fallbackMarketStale;
  const wait = board.limited ? Math.max(1, Math.ceil(board.limited / 60)) : 0;
  const refreshElapsed = board.refreshStartedAt
    ? Math.max(0, Math.round(Date.now() / 1000 - board.refreshStartedAt))
    : 0;
  const repair = board.repairProgress || {};
  const repairRemaining = repair.remaining || {};
  const repairAttempts = repair.attempts || {};
  const repairCompleted = repair.completed || {};
  const repairAttemptTotal = ["market", "security", "base", "kline"]
    .reduce((sum, name) => sum + (Number(repairAttempts[name]) || 0), 0);
  const repairCompletedTotal = ["market", "security", "base", "kline"]
    .reduce((sum, name) => sum + (Number(repairCompleted[name]) || 0), 0);
  const repairAbandoned = repair.abandoned || {};
  const repairAbandonedTotal = ["market", "security", "base", "kline"]
    .reduce((sum, name) => sum + (Number(repairAbandoned[name]) || 0), 0);
  const abandonedReasons = repair.abandonedReasons || {};
  const abandonedReasonText = Object.entries({
    market_unavailable: "无行情或无效地址",
    security_unknown: "安全无法确认",
    base_unavailable: "无可用历史基准",
    gmgn_cooldown: "GMGN 限频",
    unsupported_chain: "不支持链",
    kline_unavailable: "峰值 K 线无数据",
  })
    .map(([key, label]) => [label, Number(abandonedReasons[key]) || 0])
    .filter(([, count]) => count > 0)
    .map(([label, count]) => `${label} ${count}`)
    .join("、");
  const scanning = Boolean(repair.phase === "scanning" && board.refreshing);
  const repairActive = Boolean(repair.active && board.refreshing && !scanning);
  const repairDone = Boolean(repair.complete && !board.refreshing);
  const nowSeconds = Date.now() / 1000;
  const storedWait = Math.max(0, Number(repair.waitSeconds) || 0);
  const waitUntil = Number(repair.waitUntil) || (Number(repair.updatedAt) || 0) + storedWait;
  const repairWait = waitUntil
    ? Math.max(0, Math.ceil(waitUntil - nowSeconds))
    : storedWait;
  const targetStarted = Number(repair.currentTargetStartedAt) || 0;
  const targetSeconds = targetStarted
    ? Math.max(0, Math.round(nowSeconds - targetStarted))
    : 0;
  const repairPhase = {
    market: "行情",
    security: "安全状态",
    base: "首发基准",
    kline: "峰值 K 线",
    card_priority: "消息卡片",
    applying: "更新榜单",
  }[repair.phase] || "缺失数据";
  const repairNotice = repairActive
    ? repair.phase === "applying"
      ? "补全流程已结束，正在用补到的数据更新排行榜"
      : `后台补全中：行情剩 ${Number(repairRemaining.market) || 0}、安全剩 ${Number(repairRemaining.security) || 0}、首发基准剩 ${Number(repairRemaining.base) || 0}、峰值 K 线剩 ${Number(repairRemaining.kline) || 0}`
      + ` · 已尝试 ${repairAttemptTotal} 次、完成 ${repairCompletedTotal} 条`
      + (repairAbandonedTotal
        ? ` · 本轮已放弃 ${repairAbandonedTotal} 条${abandonedReasonText ? `（${abandonedReasonText}）` : ""}`
        : "")
      + (repair.phase === "card_priority"
        ? " · 暂停自动补全，优先处理消息卡片"
        : repairWait
        ? ` · 等待 ${repairWait} 秒后继续`
        : targetStarted
          ? ` · 正在查${repairPhase}（${targetSeconds} 秒）`
          : " · 准备下一轮")
      + " · 当前榜单保持上次结果"
    : "";
  const scanScanned = Number(repair.candidateScanned) || 0;
  const scanTotal = Number(repair.candidateTotal) || 0;
  const scanRemaining = Math.max(
    0,
    Number(repair.candidateRemaining) || scanTotal - scanScanned,
  );
  const scanNotice = scanning
    ? `全量扫描近 12 小时候选：已查询 ${scanScanned}/${scanTotal}，剩 ${scanRemaining} 条`
      + (repairWait ? ` · 等待 ${repairWait} 秒后继续` : "")
      + " · 全部查完后统一按规则筛选排名"
    : "";
  const repairDoneText = repairDone
    ? repair.interrupted
      ? "后台补全已中断；排行榜已按当前已补全数据更新"
      : board.rows.length
        ? "后台补全已完成；排行榜已自动更新"
          + (abandonedReasonText ? `；无法补全：${abandonedReasonText}` : "")
        : "后台补全已完成；当前没有符合条件的合约"
          + (abandonedReasonText ? `；无法补全：${abandonedReasonText}` : "")
    : "";
  const partial = [];
  if (board.refreshError) {
    partial.push(board.refreshError);
  }
  if (diagnostics.refreshTimeout) {
    partial.push("刷新超时");
  }
  if (Number(diagnostics.marketMissing) > 0) {
    partial.push(`行情未取得 ${Number(diagnostics.marketMissing)} 条`);
  }
  if (Number(diagnostics.marketFailed) > 0) {
    partial.push(`行情查询失败 ${Number(diagnostics.marketFailed)} 条`);
  }
  if (Number(diagnostics.securityUnknown) + Number(diagnostics.securityFailed) > 0) {
    partial.push(
      `安全未确认 ${Number(diagnostics.securityUnknown) + Number(diagnostics.securityFailed)} 条`,
    );
  }
  if (Number(diagnostics.baseMissing) > 0) {
    partial.push(`首发基准未补齐 ${Number(diagnostics.baseMissing)} 条`);
  }
  if (diagnostics.gmgnBudgetExhausted) {
    const calls = Number(diagnostics.gmgnBudget) || 0;
    const seconds = Number(diagnostics.gmgnTimeBudget) || 0;
    partial.push(
      diagnostics.gmgnBudgetReason === "time"
        ? `本次 GMGN 查询达到 ${seconds} 秒上限`
        : `本次 GMGN 查询达到 ${calls} 次上限`,
    );
  }
  if (diagnostics.candidateExhausted) {
    partial.push("候选扫描达到上限");
  }
  if (diagnostics.requiredTimeBudgetExhausted) {
    partial.push("部分必要查询达到时间上限");
  }
  const degraded = [];
  if (Number(diagnostics.klineMissing) + Number(diagnostics.klineFailed) > 0) {
    degraded.push(
      `${Number(diagnostics.klineMissing) + Number(diagnostics.klineFailed)} 条峰值使用本地快照`,
    );
  }
  if (Number(diagnostics.marketFallback) > 0) {
    degraded.push(`${Number(diagnostics.marketFallback)} 条行情使用 K 线兜底`);
  }
  const degradedText = degraded.length ? ` · ${degraded.join("、")}` : "";
  const invalidatedNote = board.invalidated
    ? partial.length
      ? `榜单设置已变化，当前仍显示上次结果（上次刷新提示：${partial.join("、")}）；点「刷新行情」生成新榜后替换`
      : "榜单设置已变化，当前仍显示上次结果；点「刷新行情」生成新榜后替换"
    : "";
  const note = invalidatedNote
    || (wait
      ? board.stale
        ? board.complete
          ? `GMGN 限频中，先显示上次完整结果，约 ${wait} 分钟后可再刷新`
          : `GMGN 限频中，上次结果也可能不完整，约 ${wait} 分钟后可再刷新`
        : `GMGN 限频中，约 ${wait} 分钟后可再刷新`
      : stale
        ? partial.length
          ? diagnostics.refreshIncomplete && diagnostics.cachedComplete
            ? `本次刷新不完整，先显示上次完整结果：${partial.join("、")}`
            : `部分更新：${partial.join("、")}`
          : "这次构建没有完整完成，点「刷新行情」重试"
        : "");
  if (!rows.length) {
    const empty = repairDone
      ? "当前时间窗口和筛选条件下没有符合条件的合约。"
      : scanning
      ? `${scanNotice}。`
      : repairActive
      ? `${repairNotice}。补全完成后会自动更新排行榜。`
      : board.refreshing
      ? `排行榜正在后台生成（已 ${refreshElapsed} 秒）。行情和安全检查完成后会自动出现在这里，可以继续浏览其他页面。`
      : board.refreshError
        ? `${board.refreshError}。上次没有可用的榜单结果，请稍后再点「刷新行情」。`
      : board.tab === "discuss"
      ? `近 ${boardWindow("discussHours", 12)} 小时还没有当前市值 ${boardMcap(discussMinMcap)}–${boardMcap(discussMaxMcap)}、讨论至少 ${Math.max(boardMinMentions, discussMinMentions)} 次、涉及至少 ${discussMinGroups} 个群和 ${discussMinSenders} 个发送人的合约。`
      : wait
        ? `这次行情没拉到，现在 GMGN 限频中，约 ${wait} 分钟后再点「刷新行情」。`
        : board.tab === "live"
        ? stale
          ? "实时榜是空的：这次行情没拉到（GMGN 可能限频），点「刷新行情」重试。"
          : `实时榜是空的：近 ${boardWindow("liveHours", 12)} 小时还没有讨论 ≥${boardMinMentions} 次、外盘发射 ≤${maxLaunchAgeHours}h、峰值 ≥${minPeakMultiple}× 且当前 ≥1× 的合约。`
        : board.tab === "gold"
          ? `近 ${boardWindow("goldHours", 12)} 小时还没有外盘发射 ≤${maxLaunchAgeHours}h、讨论至少 ${Math.max(boardMinMentions, goldMinMentions)} 次、发现后峰值 ≥${boardMcap(goldMinPeakMcap)} 的合约。`
        : board.tab === "peak"
          ? `近 ${boardWindow("peakHours", 12)} 小时还没有讨论 ≥${boardMinMentions} 次、外盘发射 ≤${maxLaunchAgeHours}h、达到 ${boardMcap(peakMinMcap)} 市值和 ${minPeakMultiple}× 峰值的合约。`
          : board.tab === "mcap"
            ? stale
              ? "小市值榜是空的：这次行情没拉到（GMGN 可能限频），点「刷新行情」重试。"
              : `近 ${boardWindow("peakHours", 12)} 小时没有讨论 ≥${boardMinMentions} 次、${boardMcap(smallMinMcap)}–${boardMcap(smallMaxMcap)}、且上过峰值/实时/讨论榜的合约。`
            : `近 ${boardWindow("peakHours", 12)} 小时还没有能排的合约。`;
    boardListEl.innerHTML = `<div class="board-empty">${empty}</div>`;
    setBoardStatus(
      scanning
        ? scanNotice
        : repairActive
        ? repairNotice
        : repairDone
          ? repairDoneText
          : board.refreshing
            ? `排行榜后台刷新中，已 ${refreshElapsed} 秒；完成后会自动更新`
        : board.refreshError
          ? board.refreshError
        : note
        || `${boardUpdateLabel()} ${boardClock(board.at)}${degradedText}`,
    );
    return;
  }
  boardListEl.innerHTML = rows
    .map((row) => {
      const who = state.settings.user_remarks[row.sender] || row.senderName || row.sender || "群友";
      const group = state.settings.group_remarks[row.conversationId]
        || row.conversationName
        || tgChatTitle(row.conversationId)
        || watchedGroupName(row.conversationId, "");
      const chain = String(row.chain || "");
      const symbol = String(row.symbol || String(row.address || "").slice(0, 6));
      const peakLabel = "发现后最高";
      const baseMcap = Number(row.baseMcap) || 0;
      const peakMcap = Number(row.peakMcap) || baseMcap * (Number(row.peakX) || 0);
      const liveMcap = Number(row.liveMcap) || 0;
      const lastMcap = Number(row.lastMcap) || 0;
      const base = boardMcap(row.baseMcap);
      const peakRange = `${base}→${boardMcap(peakMcap)}`;
      const liveRange = liveMcap > 0 ? `${base}→${boardMcap(liveMcap)}` : "";
      const discuss = row.board === "discuss";
      const gold = row.board === "gold";
      const launchBoard = ["peak", "live", "gold"].includes(row.board);
      const firstAt = Number(row.firstAt) || 0;
      const baseAt = Number(row.baseAt) || 0;
      const baseLabel = row.baseSource === "kline"
        ? "回补基准"
        : row.baseSource === "backup-kline"
          ? "备用 K 线基准"
          : row.baseSource === "first_local"
            ? "首个本地价格"
            : "基准";
      const pendingLabel = row.baseStatus === "unavailable"
        ? "首发基准无法核实"
        : row.baseStatus === "pending"
          ? "首发基准待补"
          : "";
      const timingTitle = baseAt && baseAt !== firstAt
        ? `首发 ${boardClock(firstAt)} · ${baseLabel} ${boardClock(baseAt)}${pendingLabel ? ` · ${pendingLabel}` : ""}`
        : `${boardClock(firstAt)} · ${boardAgo(firstAt)}${pendingLabel ? ` · ${pendingLabel}` : ""}`;
      const timing = `${boardClock(firstAt)}${pendingLabel ? ` · ${pendingLabel}` : ""}`;
      const groups = Number(row.groups) || 0;
      const mentions = Number(row.mentions) || 0;
      const uniqueSenders = Number(row.uniqueSenders) || 0;
      const ambiguousMentions = Number(row.ambiguousMentions) || 0;
      const launchAt = Number(row.launchAt) || 0;
      const distinctWho = who && who !== group ? who : "";
      return `<div class="board-row">
        <div class="board-token">
          <div class="board-token-head">
            <button type="button" class="board-token-name" data-copy="${esc(row.address)}"
              data-symbol="${esc(symbol)}" title="点击复制合约地址：${esc(row.address)}">
              <strong>${esc(symbol)}</strong>
            </button>
            ${liveMcap > 0
              ? `<b class="board-mcap">市值 ${boardMcap(liveMcap)}</b>`
              : lastMcap > 0
                ? `<b class="board-mcap is-mute">上次 ${boardMcap(lastMcap)}</b>`
                : ""}
          </div>
          <div class="board-facts">
            <span class="board-chain">${esc(chain || "未知链")}</span>
            <span title="提及 ${mentions} 次，涉及 ${groups} 个群、${uniqueSenders} 个发送人">${discuss || gold ? `${groups} 群 · ${uniqueSenders} 人 · ${mentions} 次` : `${mentions} 次 · ${groups} 群`}</span>
            ${launchBoard && launchAt > 0 ? `<span>外盘发射 ${esc(boardAgo(launchAt))}</span>` : ""}
            ${row.securityVerified === false
              ? '<span class="board-fact-warn" title="貔貅和卖出税检查没有返回明确结果">防卖检查未确认</span>'
              : ""}
            ${ambiguousMentions > 0
              ? `<span class="board-fact-warn" title="另有 ${ambiguousMentions} 次未知链提及未计入">另 ${ambiguousMentions} 次未计</span>`
              : ""}
          </div>
        </div>
        <div class="board-who">
          <span class="board-group" title="${esc(group)}">${esc(group)}</span>
          <div class="board-byline" title="${esc(`${who} · ${timingTitle}`)}">
            ${distinctWho ? `<span class="board-person">${esc(distinctWho)}</span>` : ""}
            <span class="board-time" title="${esc(timingTitle)}">${esc(timing)}</span>
          </div>
        </div>
        <div class="board-num">${boardMult(row.peakX, peakLabel, peakRange)}</div>
        <div class="board-num">${boardMult(row.liveX, row.quoteMissing ? "实时暂缺" : "现在", liveRange)}</div>
      </div>`;
    })
    .join("");
  let windowLabel = "近 12 小时";
  if (board.tab === "peak") {
    windowLabel = `近 ${boardWindow("peakHours", 12)} 小时 · 讨论 ≥${boardMinMentions} 次 · 外盘发射 ≤${maxLaunchAgeHours}h · 峰值 ≥${boardMcap(peakMinMcap)} · ≥${minPeakMultiple}×`;
  } else if (board.tab === "discuss") {
      windowLabel = `近 ${boardWindow("discussHours", 12)} 小时 · 讨论 ≥${Math.max(boardMinMentions, discussMinMentions)} 次 · ≥${discussMinGroups} 群 · ≥${discussMinSenders} 人 · ${boardMcap(discussMinMcap)}–${boardMcap(discussMaxMcap)}`;
  } else if (board.tab === "gold") {
    windowLabel = `近 ${boardWindow("goldHours", 12)} 小时 · 讨论 ≥${Math.max(boardMinMentions, goldMinMentions)} 次 · 外盘发射 ≤${maxLaunchAgeHours}h · 发现后峰值 ≥${boardMcap(goldMinPeakMcap)}`;
  } else if (board.tab === "mcap") {
    windowLabel = `近 ${boardWindow("peakHours", 12)} 小时 · 讨论 ≥${boardMinMentions} 次 · 外盘发射 ≤${maxLaunchAgeHours}h · ${boardMcap(smallMinMcap)}–${boardMcap(smallMaxMcap)}`;
  } else if (board.tab === "live") {
    windowLabel = `近 ${boardWindow("liveHours", 12)} 小时 · 讨论 ≥${boardMinMentions} 次 · 外盘发射 ≤${maxLaunchAgeHours}h · 峰值 ≥${minPeakMultiple}× · 当前 ≥1×`;
  }
  const sortLabel = board.tab === "live"
    ? "按现在倍数排"
    : board.tab === "gold"
      ? "按发现后最高市值从高到低"
    : board.tab === "discuss"
      ? "按参与人数和讨论次数排"
      : board.tab === "mcap"
        ? "按当前市值从高到低"
        : "按峰值排";
  const missing = rows.filter((row) => row.quoteMissing).length;
  setBoardStatus(
    (scanning
      ? `${scanNotice} · `
      : repairActive
      ? `${repairNotice} · `
      : repairDone
        ? `${repairDoneText} · `
      : board.refreshing
        ? board.invalidated
          ? `榜单设置已变化，正在按新设置生成新榜，已 ${refreshElapsed} 秒；当前仍显示上次结果 · `
          : `排行榜后台刷新中，已 ${refreshElapsed} 秒，当前显示上次结果 · `
        : "")
      + (!scanning && !repairActive && !repairDone && note ? `${note} · ` : "")
      + `${boardUpdateLabel()} ${boardClock(board.at)} · `
      + `${rows.length} 条 · ${windowLabel} · ${sortLabel}`
      + (missing ? ` · ${missing} 条实时行情暂缺` : "")
      + degradedText,
  );
}

if (boardListEl) {
  boardListEl.addEventListener("click", (event) => {
    const copy = event.target.closest("[data-copy]");
    if (!copy) return;
    const text = copy.dataset.copy || "";
    if (!text) return;
    navigator.clipboard.writeText(text).then(
      () => setNotice(`已复制 ${copy.dataset.symbol || "合约"} 的 CA`),
      () => setNotice("复制失败，请手动复制"),
    );
  });
}

document.querySelectorAll("[data-board]").forEach((button) => {
  button.addEventListener("click", () => {
    const tab = button.dataset.board;
    board.tab = ["live", "gold", "mcap", "discuss"].includes(tab) ? tab : "peak";
    document.querySelectorAll("[data-board]").forEach((item) => {
      item.classList.toggle("is-on", item === button);
    });
    renderBoard();
  });
});

if (boardRefreshBtn) {
  boardRefreshBtn.addEventListener("click", () => {
    const wait = boardCooldownWait();
    if (wait > 0) {
      setBoardStatus(`刚刷新过，约 ${wait} 秒后可再刷新`);
      syncBoardRefreshButton();
      return;
    }
    board.lastForce = Date.now();
    startBoardCooldownClock();
    loadBoard({ force: true }).catch((error) => {
      // 请求根本没成功时不要把自己的按钮锁 60 秒。
      board.lastForce = 0;
      syncBoardRefreshButton();
      setBoardStatus(error.message);
    });
  });
}

if (boardAllowUnverifiedEl) {
  boardAllowUnverifiedEl.addEventListener("change", () => {
    boardAllowUnverifiedEl.disabled = true;
    saveSettings({ board_allow_unverified: boardAllowUnverifiedEl.checked })
      .catch((error) => {
        boardAllowUnverifiedEl.checked = state.settings.board_allow_unverified === true;
        setBoardStatus(error.message);
      })
      .finally(() => {
        boardAllowUnverifiedEl.disabled = false;
      });
  });
}

if (boardCancelBtn) {
  boardCancelBtn.addEventListener("click", async () => {
    if (board.cancelling || (!board.loading && !board.refreshing)) return;
    board.cancelling = true;
    syncBoardRefreshButton();
    try {
      const payload = await readJson(
        await fetch("/api/leaderboard/cancel", { method: "POST" }),
      );
      stopBoardPoll();
      applyBoardPayload(payload);
      board.loading = false;
      board.refreshing = false;
      board.lastForce = 0;
      renderBoard();
      setBoardStatus(
        payload.repairProgress?.applied
          ? "已中断补全；已用补到的数据更新当前榜单"
          : "已立即中断；当前榜单保持不变",
      );
    } catch (error) {
      setBoardStatus(`中断失败：${error.message}`);
    } finally {
      board.cancelling = false;
      syncBoardRefreshButton();
    }
  });
}

const bootFeedMode = state.mode || MODE_ALL;
clearLegacyFeedSnapshots();
if (restoreFeedSnapshot(bootFeedMode)) {
  state.mode = bootFeedMode;
  syncViewFromCache();
  renderFeed();
}
restoreBoardCache();
renderBoard();
syncBoardRefreshButton();
const firstLoad = load().catch((error) => setNotice(error.message));

// 首屏聊天优先；排行榜完全手动，Telegram 群列表也等首屏完成后再加载。
firstLoad.finally(() => {
  loadTelegramChats().catch(() => {});
});

/* 设置区的两个折叠分组：记住上次展开/收起的状态 */
for (const group of document.querySelectorAll("details.settings-group")) {
  const key = `wf.settingGroup.${group.dataset.group || ""}`;
  const saved = localStorage.getItem(key);
  group.open = saved === null ? true : saved === "1";
  group.addEventListener("toggle", () => {
    localStorage.setItem(key, group.open ? "1" : "0");
  });
}
