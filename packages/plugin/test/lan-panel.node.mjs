import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const bundleUrl = new URL('../dist/client.github.js', import.meta.url);
const bundle = readFileSync(bundleUrl, 'utf8');

const t = (key, params) => (params === undefined ? key : `${key}(${JSON.stringify(params)})`);

function extractNamedFunction(source, name) {
  const header = `function ${name}(`;
  const start = source.indexOf(header);
  assert.notEqual(start, -1, `missing ${name} in dist/client.github.js`);
  let i = source.indexOf('{', start);
  let depth = 0;
  let mode = 'code';
  for (; i < source.length; i += 1) {
    const c = source[i];
    const n = source[i + 1];
    if (mode === 'code') {
      if (c === '"' || c === "'") mode = c;
      else if (c === '`') mode = '`';
      else if (c === '/' && n === '/') { mode = 'line'; i += 1; }
      else if (c === '/' && n === '*') { mode = 'block'; i += 1; }
      else if (c === '{') depth += 1;
      else if (c === '}') {
        depth -= 1;
        if (depth === 0) return source.slice(start, i + 1);
      }
    } else if (mode === 'line') {
      if (c === '\n') mode = 'code';
    } else if (mode === 'block') {
      if (c === '*' && n === '/') { mode = 'code'; i += 1; }
    } else if (c === '\\') {
      i += 1;
    } else if (c === mode) {
      mode = 'code';
    }
  }
  throw new Error(`unterminated ${name}`);
}

const lanSource = extractNamedFunction(bundle, 'createLanSection');
const createLanSection = new Function('Chevron', `${lanSource}\nreturn createLanSection;`)(() => null);

function createHarness(factory, initialProps) {
  const hooks = new Map();
  let cursor = 0;
  let tree;
  let dirty = false;
  let draining = false;
  let mounted = false;
  let queuedEffects = [];

  const React = {
    createElement(type, props, ...children) {
      return { type, props: { ...(props ?? {}), children } };
    },
    useState(initial) {
      const index = cursor++;
      if (!hooks.has(index)) {
        hooks.set(index, { kind: 'state', value: typeof initial === 'function' ? initial() : initial });
      }
      const slot = hooks.get(index);
      const setState = (next) => {
        const value = typeof next === 'function' ? next(slot.value) : next;
        if (Object.is(value, slot.value)) return;
        slot.value = value;
        dirty = true;
        if (mounted && !draining) queueMicrotask(drain);
      };
      return [slot.value, setState];
    },
    useRef(initial) {
      const index = cursor++;
      if (!hooks.has(index)) hooks.set(index, { kind: 'ref', ref: { current: initial } });
      return hooks.get(index).ref;
    },
    useEffect(effect, deps) {
      const index = cursor++;
      const previous = hooks.get(index);
      const changed = !previous || !deps || !previous.deps || deps.length !== previous.deps.length
        || deps.some((value, i) => !Object.is(value, previous.deps[i]));
      if (!changed) return;
      hooks.set(index, { kind: 'effect', deps, effect, cleanup: previous?.cleanup });
      queuedEffects.push(index);
    }
  };

  const Component = factory(React);

  function renderOnce() {
    cursor = 0;
    queuedEffects = [];
    tree = Component({ ...initialProps });
  }

  function flushEffects() {
    for (const index of queuedEffects) {
      const slot = hooks.get(index);
      if (typeof slot.cleanup === 'function') {
        const cleanup = slot.cleanup;
        slot.cleanup = undefined;
        cleanup();
      }
      if (mounted) {
        const cleanup = slot.effect();
        slot.cleanup = typeof cleanup === 'function' ? cleanup : undefined;
      }
    }
    queuedEffects = [];
  }

  function drain() {
    if (!mounted || draining) return;
    draining = true;
    try {
      let turns = 0;
      while (dirty && mounted && turns++ < 100) {
        dirty = false;
        renderOnce();
        flushEffects();
      }
    } finally {
      draining = false;
    }
    if (dirty && mounted) queueMicrotask(drain);
  }

  async function settle() {
    for (let i = 0; i < 6; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
  }

  return {
    mount() {
      mounted = true;
      dirty = true;
      drain();
    },
    async unmount() {
      mounted = false;
      for (const slot of hooks.values()) {
        if (slot.kind === 'effect' && typeof slot.cleanup === 'function') {
          const cleanup = slot.cleanup;
          slot.cleanup = undefined;
          cleanup();
        }
      }
    },
    settle,
    tree: () => tree
  };
}

function flatten(node, out = []) {
  if (Array.isArray(node)) {
    for (const child of node) flatten(child, out);
  } else if (node && typeof node === 'object') {
    out.push(node);
    if (node.props?.children !== undefined) flatten(node.props.children, out);
  }
  return out;
}

function textOf(node) {
  if (node === null || node === undefined || node === false || node === true) return '';
  if (typeof node === 'string' || typeof node === 'number') return String(node);
  if (Array.isArray(node)) return node.map(textOf).join('');
  return textOf(node.props?.children);
}

function nodes(runtime) {
  return flatten(runtime.tree());
}

function button(runtime, label) {
  return nodes(runtime).find((node) => node.type === 'button' && textOf(node.props.children) === label);
}

function byAria(runtime, label) {
  return nodes(runtime).find((node) => node.props?.['aria-label'] === label);
}

function text(runtime) {
  return textOf(runtime.tree());
}

function linkInput(runtime) {
  return nodes(runtime).find((node) => node.type === 'input' && node.props?.['aria-label'] === 'goLanLinkLabel');
}

function rootInput(runtime) {
  return nodes(runtime).find((node) => node.type === 'input' && node.props?.['aria-label'] === 'goLanRootPath');
}

function rootList(runtime) {
  const list = nodes(runtime).find((node) => node.type === 'ul' && node.props?.['aria-label'] === 'goLanRoots');
  return list ? flatten(list.props.children).filter((node) => node.type === 'li') : [];
}

function rootPaths(runtime) {
  return rootList(runtime).map((item) => textOf(item.props.children[0]));
}

function withClipboard(clipboard, run) {
  const original = Object.getOwnPropertyDescriptor(globalThis, 'navigator');
  Object.defineProperty(globalThis, 'navigator', {
    value: clipboard === undefined ? {} : { clipboard },
    configurable: true,
    writable: true
  });
  return Promise.resolve().then(run).finally(() => {
    if (original) Object.defineProperty(globalThis, 'navigator', original);
    else delete globalThis.navigator;
  });
}

function view(overrides = {}) {
  return {
    enabled: false,
    listening: false,
    interfaces: [
      { id: 'nic-1', label: 'Wi-Fi', address: '192.168.71.14' },
      { id: 'nic-2', label: 'Ethernet', address: '10.0.0.5' }
    ],
    devices: [],
    ...overrides
  };
}

test('LAN panel starts from host status, defaults off, and requires an explicit interface enable', async (ctx) => {
  const calls = [];
  let clipboardCalls = 0;
  await withClipboard({ writeText: async () => { clipboardCalls += 1; } }, async () => {
    const control = async (...args) => {
      if (args[0] === 'goLan.roots') return { roots: [] };
      calls.push(args);
      if (args[0] === 'goLan.status') return view();
      if (args[0] === 'goLan.enable') return view({ enabled: true, listening: true, interfaceId: 'nic-2', address: '10.0.0.5', port: 43210 });
      throw new Error(`unexpected ${args[0]}`);
    };
    const runtime = createHarness(createLanSection, { control, t, available: true });
    ctx.after(() => runtime.unmount());
    runtime.mount();
    await runtime.settle();

    assert.deepEqual(calls, [['goLan.status']]);
    assert.match(text(runtime), /goLanOff/);
    const select = nodes(runtime).find((node) => node.type === 'select');
    assert.ok(select, 'interface selector is rendered');
  assert.equal(select.props.value, '', 'do not guess the trusted network');
    assert.equal(select.props.disabled, false);
    assert.ok(byAria(runtime, 'goLanSelectInterface'));
    const optionTexts = flatten(select.props.children).filter((node) => node.type === 'option').map(textOf);
    assert.deepEqual(optionTexts, ['goLanChoose', 'Wi-Fi · 192.168.71.14', 'Ethernet · 10.0.0.5']);
    assert.equal(button(runtime, 'goLanDisable'), undefined);
    assert.equal(linkInput(runtime), undefined);
    assert.equal(clipboardCalls, 0);

    assert.ok(button(runtime, 'goLanEnable'));
    assert.equal(button(runtime, 'goLanEnable').props.disabled, true);
    select.props.onChange({ target: { value: 'nic-2' } });
    await runtime.settle();
    assert.equal(nodes(runtime).find((node) => node.type === 'select').props.value, 'nic-2');
    assert.equal(button(runtime, 'goLanEnable').props.disabled, false);
    await button(runtime, 'goLanEnable').props.onClick();
    await runtime.settle();

    assert.deepEqual(calls, [['goLan.status'], ['goLan.enable', { interfaceId: 'nic-2' }]]);
    assert.match(text(runtime), /goLanListening/);
    assert.match(text(runtime), /goLanEndpoint/);
    assert.match(text(runtime), /"address":"10\.0\.0\.5"/);
    assert.match(text(runtime), /"port":43210/);
    assert.ok(button(runtime, 'goLanDisable'));
    assert.ok(button(runtime, 'goLanGenerateLink'));
    assert.equal(button(runtime, 'goLanEnable'), undefined);
    assert.equal(nodes(runtime).find((node) => node.type === 'select').props.disabled, true);
    assert.equal(calls.some(([method]) => method === 'goLan.pair'), false);
    assert.equal(linkInput(runtime), undefined);
    assert.equal(clipboardCalls, 0);
  });
});

test('pair link is generated and copied only on user clicks, supports manual selection, and cancel clears it', async (ctx) => {
  const expires = Date.now() + 300_000;
  const link = 'https://pair.invalid/once/secret-token-123';
  const calls = [];
  const copied = [];
  const clipboard = { writeText: async (value) => { copied.push(value); } };
  await withClipboard(clipboard, async () => {
    const status = view({ enabled: true, listening: true, interfaceId: 'nic-2', address: '10.0.0.5', port: 43210 });
    const control = async (...args) => {
      if (args[0] === 'goLan.roots') return { roots: [] };
      calls.push(args);
      if (args[0] === 'goLan.status') return status;
      if (args[0] === 'goLan.pair') return { ...status, pairing: { link, expires } };
      if (args[0] === 'goLan.cancel') return { ...status };
      throw new Error(`unexpected ${args[0]}`);
    };
    const runtime = createHarness(createLanSection, { control, t, available: true });
    ctx.after(() => runtime.unmount());
    runtime.mount();
    await runtime.settle();

    assert.equal(linkInput(runtime), undefined);
    assert.equal(calls.some(([method]) => method === 'goLan.pair'), false);
    assert.equal(copied.length, 0);
    assert.equal(text(runtime).includes(link), false);

    await button(runtime, 'goLanGenerateLink').props.onClick();
    await runtime.settle();
    assert.deepEqual(calls.at(-1), ['goLan.pair']);
    const field = linkInput(runtime);
    assert.ok(field, 'link input appears after explicit pair');
    assert.equal(field.props.value, link);
    assert.equal(field.props.readOnly, true);
    assert.equal(field.props.type, 'text');
    assert.equal(field.props['aria-label'], 'goLanLinkLabel');
    assert.equal(copied.length, 0, 'generation must not copy or expose automatically');
    assert.match(text(runtime), /goLanLinkExpiresIn/);
    assert.match(text(runtime), /"time":"0[45]:\d\d"/);
    assert.equal(button(runtime, 'goLanGenerateLink'), undefined);

    await button(runtime, 'goLanCopyLink').props.onClick();
    await runtime.settle();
    assert.deepEqual(copied, [link]);
    assert.ok(button(runtime, 'goLanCopied'));
    assert.equal(linkInput(runtime).props.value, link);
    assert.equal(text(runtime).includes('goLanCopyFailed'), false);

    clipboard.writeText = async () => { throw new Error('clipboard denied'); };
    await button(runtime, 'goLanCopied').props.onClick();
    await runtime.settle();
    assert.equal(text(runtime).includes('goLanCopyFailed'), true, 'failed clipboard copy exposes manual fallback hint');
    const manual = linkInput(runtime);
    assert.ok(manual);
    assert.equal(manual.props.readOnly, true);
    assert.equal(manual.props.value, link);

    globalThis.navigator = {};
    await button(runtime, 'goLanCopyLink').props.onClick();
    await runtime.settle();
    assert.equal(text(runtime).includes('goLanCopyFailed'), true, 'missing clipboard falls back to manual selection');

    await button(runtime, 'goLanCancelLink').props.onClick();
    await runtime.settle();
    assert.deepEqual(calls.at(-1), ['goLan.cancel']);
    assert.equal(linkInput(runtime), undefined);
    assert.equal(text(runtime).includes(link), false);
    assert.ok(button(runtime, 'goLanGenerateLink'));
  });
});

test('status and non-pair responses never resurrect a link; a pending invite can be cancelled', async (ctx) => {
  const expires = Date.now() + 60_000;
  const hiddenLink = 'https://pair.invalid/once/never-render-this';
  const calls = [];
  await withClipboard({ writeText: async () => {} }, async () => {
    const control = async (...args) => {
      if (args[0] === 'goLan.roots') return { roots: [] };
      calls.push(args);
      if (args[0] === 'goLan.status') {
        return view({ enabled: true, listening: true, interfaceId: 'nic-1', address: '192.168.71.14', port: 44000, pairing: { link: hiddenLink, expires } });
      }
      if (args[0] === 'goLan.cancel') {
        return view({ enabled: true, listening: true, interfaceId: 'nic-1', address: '192.168.71.14', port: 44000, pairing: { link: 'https://pair.invalid/once/leak-from-cancel', expires } });
      }
      throw new Error(`unexpected ${args[0]}`);
    };
    const runtime = createHarness(createLanSection, { control, t, available: true });
    ctx.after(() => runtime.unmount());
    runtime.mount();
    await runtime.settle();

    assert.equal(text(runtime).includes(hiddenLink), false);
    assert.equal(text(runtime).includes('never-render-this'), false);
    assert.equal(linkInput(runtime), undefined);
    assert.match(text(runtime), /goLanInvitePending/);
    assert.equal(button(runtime, 'goLanGenerateLink'), undefined);
    assert.ok(button(runtime, 'goLanCancelLink'));

    await button(runtime, 'goLanCancelLink').props.onClick();
    await runtime.settle();
    assert.deepEqual(calls.at(-1), ['goLan.cancel']);
    assert.equal(text(runtime).includes('leak-from-cancel'), false);
    assert.equal(linkInput(runtime), undefined);
    assert.equal(text(runtime).includes('goLanInvitePending'), false);
    assert.ok(button(runtime, 'goLanGenerateLink'));
  });
});

test('device revocation targets one device, updates direct/listening state, and keeps the current link', async (ctx) => {
  const expires = Date.now() + 300_000;
  const link = 'https://pair.invalid/once/current-link';
  const calls = [];
  let devices = [
    { id: 'dev-1', name: 'Mate phone', connected: true },
    { id: 'dev-2', name: 'Tablet', connected: false }
  ];
  await withClipboard({ writeText: async () => {} }, async () => {
      const control = async (...args) => {
        if (args[0] === 'goLan.roots') return { roots: [] };
        calls.push(args);
        if (args[0] === 'goLan.status') {
        return view({ enabled: true, listening: true, interfaceId: 'nic-1', address: '192.168.71.14', port: 45000, devices });
      }
      if (args[0] === 'goLan.pair') {
        return view({ enabled: true, listening: true, interfaceId: 'nic-1', address: '192.168.71.14', port: 45000, devices, pairing: { link, expires } });
      }
      if (args[0] === 'goLan.revoke') {
        devices = devices.filter((device) => device.id !== args[1].id);
        return view({ enabled: true, listening: true, interfaceId: 'nic-1', address: '192.168.71.14', port: 45000, devices, pairing: { link: 'https://pair.invalid/once/server-copy-must-not-replace', expires } });
      }
      throw new Error(`unexpected ${args[0]}`);
    };
    const runtime = createHarness(createLanSection, { control, t, available: true });
    ctx.after(() => runtime.unmount());
    runtime.mount();
    await runtime.settle();

    assert.match(text(runtime), /goLanDirect/);
    assert.match(text(runtime), /Mate phone/);
    assert.match(text(runtime), /goLanDeviceConnected/);
    assert.match(text(runtime), /goLanDeviceOffline/);
    assert.ok(byAria(runtime, 'goLanRevokeAria({"name":"Mate phone"})'));
    assert.equal(button(runtime, 'goLanGenerateLink') !== undefined, true);

    await button(runtime, 'goLanGenerateLink').props.onClick();
    await runtime.settle();
    assert.equal(linkInput(runtime).props.value, link);

    await byAria(runtime, 'goLanRevokeAria({"name":"Mate phone"})').props.onClick();
    await runtime.settle();
    assert.deepEqual(calls.at(-1), ['goLan.revoke', { id: 'dev-1' }]);
    assert.match(text(runtime), /Tablet/);
    assert.equal(text(runtime).includes('Mate phone'), false);
    assert.match(text(runtime), /goLanListening/);
    assert.equal(text(runtime).includes('server-copy-must-not-replace'), false);
    assert.equal(linkInput(runtime).props.value, link, 'revocation does not drop or replace the current local link');

    await byAria(runtime, 'goLanRevokeAria({"name":"Tablet"})').props.onClick();
    await runtime.settle();
    assert.deepEqual(calls.at(-1), ['goLan.revoke', { id: 'dev-2' }]);
    assert.match(text(runtime), /goLanNoDevices/);
    assert.equal(button(runtime, 'goLanGenerateLink'), undefined);
    assert.equal(linkInput(runtime).props.value, link);
  });
});

test('while the panel is open a used invitation disappears and the phone becomes visible automatically', async ctx => {
  ctx.mock.timers.enable({ apis: ['setInterval'] });
  const state = view({ enabled: true, listening: true, address: '10.0.0.5', port: 40000 });
  const control = async method => method === 'goLan.roots' ? { roots: [] } : method === 'goLan.pair'
    ? { ...state, pairing: { link: 'dshgo://pair?test', expires: Date.now() + 300000 } } : state;
  const runtime = createHarness(createLanSection, { control, t });
  ctx.after(() => runtime.unmount());
  runtime.mount();
  await runtime.settle();
  await button(runtime, 'goLanGenerateLink').props.onClick();
  await runtime.settle();
  assert.ok(linkInput(runtime));
  state.devices = [{ id: 'phone', name: 'Mate', connected: true }];
  ctx.mock.timers.tick(5000);
  await runtime.settle();
  assert.equal(linkInput(runtime), undefined);
  assert.match(text(runtime), /goLanDirect/);
});

test('address unavailable state, empty interfaces, disable, and generic errors do not leak raw details', async (ctx) => {
  const rawSecret = 'https://pair.invalid/once/raw-secret?token=abc';
  const calls = [];
  await withClipboard({ writeText: async () => {} }, async () => {
    let status = view({ enabled: true, listening: false, interfaceId: 'nic-1', address: '192.168.71.14', error: rawSecret });
    const control = async (...args) => {
      if (args[0] === 'goLan.roots') return { roots: [] };
      calls.push(args);
      if (args[0] === 'goLan.status') return status;
      if (args[0] === 'goLan.disable') {
        status = view({ enabled: false, listening: false, interfaces: [] });
        return status;
      }
      if (args[0] === 'goLan.pair') throw new Error(rawSecret);
      throw new Error(`unexpected ${args[0]}`);
    };
    const runtime = createHarness(createLanSection, { control, t, available: true });
    ctx.after(() => runtime.unmount());
    runtime.mount();
    await runtime.settle();

    assert.match(text(runtime), /goLanNotListening/);
    assert.match(text(runtime), /goLanNotListeningHint/);
    assert.equal(text(runtime).includes('raw-secret'), false);
    assert.equal(text(runtime).includes('token=abc'), false);
    assert.equal(button(runtime, 'goLanGenerateLink'), undefined);
    assert.ok(button(runtime, 'goLanDisable'));

    await button(runtime, 'goLanDisable').props.onClick();
    await runtime.settle();
    assert.deepEqual(calls.at(-1), ['goLan.disable']);
    assert.match(text(runtime), /goLanOff/);
    assert.match(text(runtime), /goLanNoInterfaces/);
    assert.equal(nodes(runtime).find((node) => node.type === 'select').props.disabled, true);
    assert.equal(button(runtime, 'goLanEnable').props.disabled, true);
    assert.equal(button(runtime, 'goLanGenerateLink'), undefined);
  });

  await withClipboard({ writeText: async () => {} }, async () => {
    let mode = 'status';
    const control = async (method) => {
      if (method === 'goLan.roots') return { roots: [] };
      if (method === 'goLan.status') {
        if (mode === 'status') return view({ enabled: true, listening: true, interfaceId: 'nic-1', address: '192.168.71.14', port: 45000 });
        return view({ enabled: false, listening: false });
      }
      if (method === 'goLan.pair') throw new Error(rawSecret);
      throw new Error(`unexpected ${method}`);
    };
    const runtime = createHarness(createLanSection, { control, t, available: true });
    ctx.after(() => runtime.unmount());
    runtime.mount();
    await runtime.settle();
    await button(runtime, 'goLanGenerateLink').props.onClick();
    await runtime.settle();
    assert.match(text(runtime), /goLanPairFailed/);
    assert.equal(text(runtime).includes('raw-secret'), false);
    assert.equal(text(runtime).includes('token=abc'), false);
    assert.equal(linkInput(runtime), undefined);
  });
});

test('a failed poll hides stale live status and the invite, then a manual retry fetches fresh status', async ctx => {
  ctx.mock.timers.enable({ apis: ['setInterval'] });
  let online = true;
  const data = view({enabled:true,listening:true,port:33333,address:'10.0.0.5',devices:[{id:'phone',name:'Phone',connected:true}]});
  const control = async method => {
    if (method === 'goLan.roots') return { roots: [] };
    if (!online) throw Error('not available');
    return method === 'goLan.pair' ? {...data,pairing:{expires:Date.now()+300000,link:'dshgo://pair?test'}} : data;
  };
  const runtime = createHarness(createLanSection, { control, t });
  ctx.after(() => runtime.unmount());
  runtime.mount(); await runtime.settle();
  await button(runtime,'goLanGenerateLink').props.onClick(); await runtime.settle();
  online=false;
  ctx.mock.timers.tick(2500); await runtime.settle();
  assert.doesNotMatch(text(runtime), /goLanDirect|goLanDeviceConnected/);
  assert.equal(linkInput(runtime),undefined);
  online=true;
  await button(runtime,'goLanRetry').props.onClick(); await runtime.settle();
  assert.match(text(runtime), /goLanDirect/);
});

test('a missing saved interface never looks like the first available interface', async ctx => {
  const control = async method => method === 'goLan.roots' ? { roots: [] } : view({ enabled:true, interfaceId:'old', error:'interface-unavailable' });
  const runtime = createHarness(createLanSection, {control,t});
  ctx.after(() => runtime.unmount());
  runtime.mount(); await runtime.settle();
  assert.equal(byAria(runtime,'goLanSelectInterface').props.value,'');
  assert.doesNotMatch(text(runtime), /goLanActionFailed/);
  assert.match(text(runtime), /goLanNotListeningHint/);
});

test('a failed authorization save is visible even when the device already disappeared from memory', async ctx => {
  const control = async method => method === 'goLan.roots' ? { roots: [] } : method === 'goLan.revoke'
    ? view({ error: 'storage-failure' }) : view({ devices: [{ id:'device', name:'phone' }] });
  const runtime = createHarness(createLanSection, { control, t });
  ctx.after(() => runtime.unmount());
  runtime.mount();
  await runtime.settle();
  await button(runtime, 'goLanRevoke').props.onClick();
  await runtime.settle();
  assert.match(text(runtime), /goLanStorageFailed/);
});

test('read-only availability disables LAN mutations while keeping status visible', async (ctx) => {
  const control = async (method) => {
    if (method === 'goLan.roots') return { roots: [] };
    assert.equal(method, 'goLan.status');
    return view({ enabled: false });
  };
  const runtime = createHarness(createLanSection, { control, t, available: false });
  ctx.after(() => runtime.unmount());
  runtime.mount();
  await runtime.settle();
  assert.match(text(runtime), /goLanOff/);
  assert.equal(button(runtime, 'goLanEnable').props.disabled, true);
  assert.equal(nodes(runtime).find((node) => node.type === 'select').props.disabled, true);
});

test('extra read-only folders load and mutate through goLan routes while LAN access stays off', async (ctx) => {
  const calls = [];
  let roots = ['/example/fake-root-a'];
  const control = async (...args) => {
    calls.push(args);
    if (args[0] === 'goLan.status') return view({ enabled: false, listening: false });
    if (args[0] === 'goLan.roots') return { roots: [...roots] };
    if (args[0] === 'goLan.addRoot') {
      roots = [...roots, args[1].path];
      return { roots: [...roots] };
    }
    if (args[0] === 'goLan.removeRoot') {
      roots = roots.filter((root) => root !== args[1].path);
      return { roots: [...roots] };
    }
    throw new Error(`unexpected ${args[0]}`);
  };
  const runtime = createHarness(createLanSection, { control, t, available: true });
  ctx.after(() => runtime.unmount());
  runtime.mount();
  await runtime.settle();

  assert.deepEqual(calls, [['goLan.status'], ['goLan.roots', {}]]);
  assert.match(text(runtime), /goLanOff/);
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-a']);
  assert.equal(rootInput(runtime).props.disabled, false);
  assert.equal(button(runtime, 'goLanAddRoot').props.disabled, true, 'blank paths cannot be added');
  const remove = byAria(runtime, t('goLanRemoveRootAria', { path: '/example/fake-root-a' }));
  assert.ok(remove, 'each folder has a remove action scoped to its path');
  assert.equal(remove.props.disabled, false);

  rootInput(runtime).props.onChange({ target: { value: '  /example/fake-root-b  ' } });
  await runtime.settle();
  assert.equal(rootInput(runtime).props.value, '  /example/fake-root-b  ');
  assert.equal(button(runtime, 'goLanAddRoot').props.disabled, false);
  await button(runtime, 'goLanAddRoot').props.onClick();
  await runtime.settle();
  assert.deepEqual(calls.at(-1), ['goLan.addRoot', { path: '/example/fake-root-b' }]);
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-a', '/example/fake-root-b']);
  assert.equal(rootInput(runtime).props.value, '', 'a successful add clears the draft');
  assert.equal(button(runtime, 'goLanAddRoot').props.disabled, true);
  assert.match(text(runtime), /goLanOff/);

  await byAria(runtime, t('goLanRemoveRootAria', { path: '/example/fake-root-a' })).props.onClick();
  await runtime.settle();
  assert.deepEqual(calls.at(-1), ['goLan.removeRoot', { path: '/example/fake-root-a' }]);
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-b']);
  assert.match(text(runtime), /goLanOff/);

  await byAria(runtime, t('goLanRemoveRootAria', { path: '/example/fake-root-b' })).props.onClick();
  await runtime.settle();
  assert.deepEqual(calls.at(-1), ['goLan.removeRoot', { path: '/example/fake-root-b' }]);
  assert.deepEqual(rootPaths(runtime), []);
  assert.match(text(runtime), /goLanNoRoots/);
  assert.equal(calls.some(([method]) => method === 'goLan.enable' || method === 'goLan.disable'), false, 'folder management never toggles LAN access');
});

test('folder failures show generic copy, keep the draft on add failure, and never log paths', async (ctx) => {
  const secret = 'fake-token-from-host-error';
  const fakePath = '/example/fake-root-add';
  const calls = [];
  const control = async (...args) => {
    calls.push(args);
    if (args[0] === 'goLan.status') return view({ enabled: false });
    if (args[0] === 'goLan.roots') return { roots: ['/example/fake-root-existing'] };
    if (args[0] === 'goLan.addRoot') throw new Error(`add failed for ${args[1].path} ${secret}`);
    if (args[0] === 'goLan.removeRoot') throw new Error(`remove failed ${secret}`);
    throw new Error(`unexpected ${args[0]}`);
  };
  const logged = [];
  const original = {};
  for (const name of ['log', 'info', 'warn', 'error', 'debug']) {
    original[name] = console[name];
    console[name] = (...parts) => { logged.push(parts.map(String).join(' ')); };
  }
  ctx.after(() => {
    for (const name of Object.keys(original)) console[name] = original[name];
  });
  const runtime = createHarness(createLanSection, { control, t, available: true });
  ctx.after(() => runtime.unmount());
  runtime.mount();
  await runtime.settle();

  rootInput(runtime).props.onChange({ target: { value: fakePath } });
  await runtime.settle();
  await button(runtime, 'goLanAddRoot').props.onClick();
  await runtime.settle();
  assert.deepEqual(calls.at(-1), ['goLan.addRoot', { path: fakePath }]);
  assert.match(text(runtime), /goLanRootAddFailed/);
  assert.equal(text(runtime).includes('add failed'), false);
  assert.equal(rootInput(runtime).props.value, fakePath, 'a failed add keeps the draft for correction');
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-existing'], 'a failed add leaves the list unchanged');
  assert.equal(rootInput(runtime).props.disabled, false);

  await byAria(runtime, t('goLanRemoveRootAria', { path: '/example/fake-root-existing' })).props.onClick();
  await runtime.settle();
  assert.deepEqual(calls.at(-1), ['goLan.removeRoot', { path: '/example/fake-root-existing' }]);
  assert.match(text(runtime), /goLanRootRemoveFailed/);
  assert.equal(text(runtime).includes(secret), false);
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-existing'], 'a failed remove leaves the list unchanged');
  assert.equal(logged.length, 0, 'paths and host errors must not be written to the console');
});

test('read-only availability lists extra folders but disables folder mutations', async (ctx) => {
  const calls = [];
  const control = async (...args) => {
    calls.push(args);
    if (args[0] === 'goLan.status') return view({ enabled: false });
    if (args[0] === 'goLan.roots') return { roots: ['/example/fake-root-a'] };
    throw new Error(`unexpected ${args[0]}`);
  };
  const runtime = createHarness(createLanSection, { control, t, available: false });
  ctx.after(() => runtime.unmount());
  runtime.mount();
  await runtime.settle();

  assert.deepEqual(calls, [['goLan.status'], ['goLan.roots', {}]]);
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-a']);
  assert.equal(rootInput(runtime).props.disabled, true);
  assert.equal(button(runtime, 'goLanAddRoot').props.disabled, true);
  const remove = byAria(runtime, t('goLanRemoveRootAria', { path: '/example/fake-root-a' }));
  assert.equal(remove.props.disabled, true);
  rootInput(runtime).props.onChange({ target: { value: '/example/fake-root-b' } });
  await runtime.settle();
  assert.equal(button(runtime, 'goLanAddRoot').props.disabled, true);
  await button(runtime, 'goLanAddRoot').props.onClick();
  await remove.props.onClick();
  await runtime.settle();
  assert.equal(calls.some(([method]) => method === 'goLan.addRoot' || method === 'goLan.removeRoot'), false, 'read-only hosts never mutate folders');
});

test('extra folders stay manageable when LAN status cannot be read and a failed roots load can be retried', async (ctx) => {
  const calls = [];
  let lanOk = false;
  let rootsFail = false;
  let roots = ['/example/fake-root-a'];
  const control = async (...args) => {
    calls.push(args);
    if (args[0] === 'goLan.status') {
      if (!lanOk) throw new Error('lan status unavailable');
      return view({ enabled: false });
    }
    if (args[0] === 'goLan.roots') {
      if (rootsFail) throw new Error('roots read failed details');
      return { roots: [...roots] };
    }
    if (args[0] === 'goLan.addRoot') {
      roots = [...roots, args[1].path];
      return { roots: [...roots] };
    }
    throw new Error(`unexpected ${args[0]}`);
  };
  const runtime = createHarness(createLanSection, { control, t });
  ctx.after(() => runtime.unmount());
  runtime.mount();
  await runtime.settle();
  assert.match(text(runtime), /goLanLoadFailed/);
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-a'], 'folders render even when LAN status fails');
  rootInput(runtime).props.onChange({ target: { value: '/example/fake-root-b' } });
  await runtime.settle();
  await button(runtime, 'goLanAddRoot').props.onClick();
  await runtime.settle();
  assert.deepEqual(rootPaths(runtime), ['/example/fake-root-a', '/example/fake-root-b']);
  await runtime.unmount();

  lanOk = true;
  rootsFail = true;
  const broken = createHarness(createLanSection, { control, t });
  ctx.after(() => broken.unmount());
  broken.mount();
  await broken.settle();
  assert.match(text(broken), /goLanOff/);
  assert.match(text(broken), /goLanRootsLoadFailed/);
  assert.equal(text(broken).includes('roots read failed details'), false, 'raw host errors are not rendered');
  assert.equal(rootInput(broken).props.disabled, false, 'a failed read keeps the add form available');
  rootsFail = false;
  await button(broken, 'goLanRetry').props.onClick();
  await broken.settle();
  assert.equal(text(broken).includes('goLanRootsLoadFailed'), false);
  assert.deepEqual(rootPaths(broken), ['/example/fake-root-a', '/example/fake-root-b']);
});

test('every LAN label is translated in all four locales and both Remote panel branches include the section', () => {
  assert.doesNotThrow(() => new Function(bundle), 'dist/client.github.js must stay syntactically valid');
  const keys = [...new Set([...lanSource.matchAll(/"(goLan[A-Za-z0-9]+)"/g)].map((match) => match[1]))];
  assert.ok(keys.length >= 25, 'expected the LAN panel copy keys');

  const enStart = bundle.indexOf(', en = {');
  const zhStart = bundle.indexOf('}, zh = {', enStart) + 1;
  const ruStart = bundle.indexOf('}, ru = {', zhStart) + 1;
  const ukStart = bundle.indexOf('}, uk = {', ruStart) + 1;
  const ukEnd = bundle.indexOf('\n  };', ukStart) + 1;
  const regions = {
    en: bundle.slice(enStart, zhStart),
    zh: bundle.slice(zhStart, ruStart),
    ru: bundle.slice(ruStart, ukStart),
    uk: bundle.slice(ukStart, ukEnd)
  };
  const values = {};
  for (const [locale, region] of Object.entries(regions)) {
    values[locale] = {};
    for (const key of keys) {
      const match = region.match(new RegExp(`\\n\\s+${key}:\\s+"((?:[^"\\\\]|\\\\.)*)"`));
      assert.ok(match, `${locale} is missing ${key}`);
      assert.ok(match[1].length > 0, `${locale}.${key} must not be empty`);
      values[locale][key] = match[1];
    }
  }
  for (const key of keys) {
    const placeholders = [...values.en[key].matchAll(/\{(\w+)\}/g)].map((match) => match[1]).sort();
    for (const locale of ['zh', 'ru', 'uk']) {
      const actual = [...values[locale][key].matchAll(/\{(\w+)\}/g)].map((match) => match[1]).sort();
      assert.deepEqual(actual, placeholders, `${locale}.${key} placeholders differ from en`);
    }
  }

  assert.match(bundle, /LanSection = createLanSection\(React\)/);
  const lanSites = bundle.match(/React\.createElement\(LanSection, \{\s*control: props\.control,\s*t,\s*available: writable\s*\}\)/g) ?? [];
  assert.equal(lanSites.length, 2, 'both authorized and signed-out host panels render the LAN section');
  assert.equal((bundle.match(/React\.createElement\(ModelSharingSection, \{/g) ?? []).length, 2, 'existing model sharing/relay panel remains');
  assert.ok(bundle.includes('.dshRemoteLanSetting'), 'LAN styling ships with the client bundle');
});
