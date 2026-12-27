import { TransformStream } from 'node:stream/web';
import { randomUUID } from 'node:crypto';

// The computer transport is not a second Desktop web server. Only the DSH
// operations needed by a chat client are forwarded, and HarnessRemoteBridge
// still performs its usual argument, permission and response checks.
const calls = new Set([
  '$events/result', 'agentPresets/list', 'agentPresets/read', 'agentPresets/select',
  'cotTranslation/limits', 'cotTranslation/translate',
  'commands/list', 'goals/get', 'messageFeedback/list', 'messageFeedback/put', 'messageFeedback/delete',
  'models/catalog', 'models/initializeDefaultModel', 'permissionPresets/catalog', 'pluginInventory/list',
  'pluginManager/listBundles', 'pluginManager/listPlugins', 'session/attachment', 'session/cancel',
  'session/create', 'session/events', 'session/fork', 'session/list', 'session/modelCatalog',
  'session/initializeDefaultModel', 'session/page', 'session/projections', 'session/prompt',
  'session/rename', 'session/search', 'session/selectModel', 'session/updateQueue',
  'sessionReferenceResolver/candidates', 'sessionStatus/mark', 'settings/describe', 'skills/list',
  'subagents/list', 'subagents/interruptByUser', 'subagents/selectModelByUser',
  'userQuestions/answer', 'userQuestions/holdTimeout',
  'workspace/archiveSession', 'workspace/unarchiveSession', 'workspace/pinSession', 'workspace/unpinSession'
]);

const streams = new Set([
  '$events', 'workspace/follow', 'session/control', 'session/follow', 'sessionStatus/follow',
  'sessionAutoResume/watch', 'userQuestions/attachWait', 'userQuestions/watchTimeout', 'toolResults/watch'
]);

export function createGoCarrier(createHarness, { isMessageRead = () => false } = {}) {
  const active = new Map();
  const harness = createHarness(async (event, frame) => {
    const slot = active.get(frame.streamId);
    if (!slot) return;
    // Backpressure goes all the way to the Host iterator. Do not duplicate a
    // second queue of chat snapshots between the mux and the original Peer.
    if (event === 'harness.remote.frame') return slot.writer.write(frame.value);
    if (event === 'harness.remote.stream.closed') {
      if (frame.reason === 'failed') slot.stop(new Error('Host stream failed.'));
      else await slot.writer.close();
    }
  });
  let closing;
  return {
    async dispatch(endpoint, payload, signal) {
      if (closing || signal?.aborted || (!calls.has(endpoint) && !isMessageRead(endpoint, payload))) {
        return { ok: false, error: { code: 'METHOD_NOT_ALLOWED', message: 'Unavailable on this connection.', details: {} } };
      }
      try {
        return await harness.call({ endpoint, payload }, false, { additional: false, signal });
      } catch (error) {
        return { ok: false, error: { code: error?.code === 'PERMISSION_DENIED' ? error.code : 'FAILED', message: 'Remote request failed.', details: {} } };
      }
    },
    async openStream(endpoint, payload, uplink, signal) {
      if (closing || !streams.has(endpoint)) throw new Error('Unavailable on this connection.');
      signal.throwIfAborted();
      const streamId = randomUUID();
      let controller;
      const { readable, writable } = new TransformStream({ start(c) { controller = c; } });
      const writer = writable.getWriter();
      const cleanup = () => {
        if (!active.delete(streamId)) return;
        signal.removeEventListener('abort', abort);
        harness.closeStream({ streamId });
      };
      const stop = reason => { cleanup(); controller.error(reason); };
      const abort = () => stop(signal.reason);
      active.set(streamId, { writer, stop });
      signal.addEventListener('abort', abort, { once: true });
      writer.closed.then(cleanup, cleanup);
      try {
        await harness.openStream({ endpoint, payload, streamId }, { uplink, signal });
        return readable;
      } catch (error) {
        stop(error);
        throw error;
      }
    },
    close() {
      if (!closing) {
        for (const slot of active.values()) slot.stop(new Error('Peer disconnected.'));
        closing = harness.closeAll();
      }
      return closing;
    }
  };
}
