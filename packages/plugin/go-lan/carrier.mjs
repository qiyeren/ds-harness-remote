import { TransformStream } from 'node:stream/web';
import { randomUUID } from 'node:crypto';

// Transport only. The authenticated Remote peer owns policy and disposal.
export function createGoCarrier(createHarness, { isStream, maxPending, failure }) {
  const active = new Map();
  const { harness, dispose } = createHarness(async (event, frame) => {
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
  let pending = 0;
  return {
    async dispatch(endpoint, payload, signal) {
      if (closing || signal?.aborted || isStream(endpoint)) {
        return { ok: false, error: { code: 'METHOD_NOT_ALLOWED', message: 'Unavailable on this connection.', details: {} } };
      }
      if (pending >= maxPending) return { ok:false, error:{ code:'RATE_LIMITED', message:'Too many pending requests.', details:{} } };
      pending++;
      try {
        return await harness.call({ endpoint, payload }, false, { signal });
      } catch (error) {
        return { ok: false, error: { code: failure(error), message: 'Remote request failed.', details: {} } };
      } finally { pending--; }
    },
    async openStream(endpoint, payload, uplink, signal) {
      if (closing || !isStream(endpoint)) throw new Error('Unavailable on this connection.');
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
        closing = dispose();
      }
      return closing;
    }
  };
}
