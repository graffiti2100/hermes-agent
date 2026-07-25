const HOST = 'com.nousresearch.hermes_chrome';
let port = null;
const attachedTabs = new Set();
const consoleMessages = new Map();
const jsErrors = new Map();
const pendingDialogs = new Map();

function serializeError(err) {
  return err && err.message ? err.message : String(err || 'unknown error');
}

function connectHost() {
  if (port) return port;
  try {
    port = chrome.runtime.connectNative(HOST);
    port.onMessage.addListener(handleHostMessage);
    port.onDisconnect.addListener(() => { port = null; });
  } catch (err) {
    console.error('Hermes bridge: connectNative failed', err);
    port = null;
  }
  return port;
}

async function ensureAttached(tabId) {
  if (attachedTabs.has(tabId)) return;
  try {
    await chrome.debugger.attach({tabId}, '1.3');
    attachedTabs.add(tabId);
    try {
      await chrome.debugger.sendCommand({tabId}, 'Runtime.enable', {});
      await chrome.debugger.sendCommand({tabId}, 'Page.enable', {});
    } catch (err) {
      console.warn('Hermes bridge: could not enable Runtime/Page domains', err);
    }
  } catch (err) {
    const msg = serializeError(err);
    if (!msg.includes('Another debugger is already attached') && !msg.includes('Cannot access')) {
      throw err;
    }
    attachedTabs.add(tabId);
  }
}

function pushLimited(map, tabId, item) {
  const key = String(tabId);
  const arr = map.get(key) || [];
  arr.push(item);
  if (arr.length > 200) arr.splice(0, arr.length - 200);
  map.set(key, arr);
}

chrome.debugger.onEvent.addListener((source, method, params) => {
  const tabId = source && source.tabId;
  if (!tabId) return;
  if (method === 'Runtime.consoleAPICalled') {
    const args = (params.args || []).map(a => a.value !== undefined ? String(a.value) : (a.description || a.type || '')).join(' ');
    pushLimited(consoleMessages, tabId, {type: params.type || 'log', text: args, timestamp: params.timestamp || Date.now(), source: 'console'});
  } else if (method === 'Runtime.exceptionThrown') {
    const details = params.exceptionDetails || {};
    pushLimited(jsErrors, tabId, {message: details.text || (details.exception && details.exception.description) || 'JavaScript exception', source: 'exception'});
  } else if (method === 'Page.javascriptDialogOpening') {
    const dialog = {
      id: `${tabId}:${Date.now()}`,
      type: params.type || 'alert',
      message: params.message || '',
      defaultPrompt: params.defaultPrompt || '',
      url: params.url || '',
      hasBrowserHandler: params.hasBrowserHandler,
      tabId
    };
    pendingDialogs.set(String(tabId), [dialog]);
  } else if (method === 'Page.javascriptDialogClosed') {
    pendingDialogs.set(String(tabId), []);
  }
});

async function handleRequest(message) {
  const payload = message.payload || {};
  if (message.op === 'listTabs') {
    const tabs = await chrome.tabs.query({});
    return {tabs: tabs.map(t => ({id: t.id, title: t.title, url: t.url, active: t.active, windowId: t.windowId}))};
  }
  if (message.op === 'createTab') {
    const tab = await chrome.tabs.create({url: payload.url || 'about:blank', active: true});
    return {tabId: tab.id};
  }
  if (message.op === 'attach') {
    await ensureAttached(Number(payload.tabId));
    return {attached: true};
  }
  if (message.op === 'cdp') {
    const tabId = Number(payload.tabId);
    await ensureAttached(tabId);
    const result = await chrome.debugger.sendCommand({tabId}, payload.method, payload.params || {});
    return result || {};
  }
  if (message.op === 'console') {
    const tabId = Number(payload.tabId);
    await ensureAttached(tabId);
    const key = String(tabId);
    const result = {messages: consoleMessages.get(key) || [], errors: jsErrors.get(key) || []};
    if (payload.clear) {
      consoleMessages.set(key, []);
      jsErrors.set(key, []);
    }
    return result;
  }
  if (message.op === 'dialog') {
    const tabId = Number(payload.tabId);
    await ensureAttached(tabId);
    const key = String(tabId);
    if (payload.dialogOp === 'list') {
      return {pending_dialogs: pendingDialogs.get(key) || []};
    }
    if (payload.dialogOp === 'respond') {
      const dialogs = pendingDialogs.get(key) || [];
      const dialog = payload.dialogId ? dialogs.find(d => d.id === payload.dialogId) : dialogs[0];
      await chrome.debugger.sendCommand({tabId}, 'Page.handleJavaScriptDialog', {
        accept: payload.action !== 'dismiss',
        promptText: payload.promptText || ''
      });
      pendingDialogs.set(key, []);
      return {dialog: dialog || {tabId}};
    }
    throw new Error(`Unknown dialog op: ${payload.dialogOp}`);
  }
  throw new Error(`Unknown Hermes bridge op: ${message.op}`);
}

async function handleHostMessage(message) {
  if (!port || !message || !message.id) return;
  try {
    const result = await handleRequest(message);
    port.postMessage({id: message.id, ok: true, result});
  } catch (err) {
    port.postMessage({id: message.id, ok: false, error: serializeError(err)});
  }
}

chrome.action.onClicked.addListener(() => connectHost());
chrome.runtime.onInstalled.addListener(() => {
  chrome.alarms.create('hermes-native-host-reconnect', {periodInMinutes: 1});
  connectHost();
});
chrome.runtime.onStartup.addListener(() => {
  chrome.alarms.create('hermes-native-host-reconnect', {periodInMinutes: 1});
  connectHost();
});
chrome.alarms.onAlarm.addListener((alarm) => {
  if (alarm.name === 'hermes-native-host-reconnect' && !port) connectHost();
});
chrome.alarms.create('hermes-native-host-reconnect', {periodInMinutes: 1});
connectHost();
