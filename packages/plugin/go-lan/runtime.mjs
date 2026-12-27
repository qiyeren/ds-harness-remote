// Optional, Desktop-only component. No configuration, listeners, or identity
// files are created by importing it. A missing adapter must not take Relay down.
export async function loadGoAdapters() {
  const [{ createGoManager }, { acceptGoSocket }, { createGoBridge }] = await Promise.all([
    import('./manager.mjs'), import('./wire.mjs'), import('./bridge.mjs')
  ]);
  return { createGoManager, acceptGoSocket, createGoBridge };
}

export function createGoRuntime({ load = loadGoAdapters, allowed, identity, directory, version, hostVersion,
  createNoise, createCarrier, WebSocketServer, warn, onPairFailure, onTraffic }) {
  let manager, closed = false;
  let operations = Promise.resolve();
  const serialize = fn => {
    const work = operations.then(fn);
    operations = work.catch(() => {});
    return work;
  };
  async function stop() {
    const old = manager;
    manager = undefined;
    await old?.close();
  }
  const available = () => !closed && allowed();
  async function start() {
    if (manager || !available()) return;
    try {
      const { createGoManager, acceptGoSocket, createGoBridge } = await load();
      if (!available()) return;
      const owner = identity();
      // Keep the authorization store and all callbacks bound to this Host
      // generation. Never hand a replacement Host identity to old sockets.
      const live = () => available() && manager === current && identity().publicKey === owner.publicKey;
      const current = createGoManager({
        directory, identity: () => owner, version, acceptGoSocket, onPairFailure,
        createNoise() {
          if (!live()) throw new Error('Closed Host');
          return createNoise();
        },
        createBridge({ device, token }) {
          if (!live()) throw new Error('Closed Host');
          const carrier = createCarrier(device.id);
          let bridge;
          const release = () => carrier.close().catch(() => warn('LAN_PEER_DISPOSE'));
          try {
            bridge = createGoBridge({ token, name: owner.name, version: hostVersion(), WebSocketServer,
              dispatch: carrier.dispatch, openStream: carrier.openStream, onTraffic });
          } catch (error) {
            void release();
            throw error;
          }
          let ended = false;
          return {
            accept(service, stream) {
              if (ended || !live()) return stream.destroy();
              bridge.accept(service, stream);
            },
            close() {
              if (ended) return;
              ended = true;
              try { Promise.resolve(bridge.close()).catch(() => warn('LAN_BRIDGE_CLOSE')); }
              catch { warn('LAN_BRIDGE_CLOSE'); }
              return release();
            }
          };
        }
      });
      manager = current;
      await current.start();
      if (!live()) await stop();
    } catch {
      await stop().catch(() => warn('LAN_STOP_FAILED'));
      warn('LAN_START_FAILED');
    }
  }
  return {
    get numberedInvites() { return !!manager?.numberedInvites; },
    start: () => serialize(start),
    reset: () => serialize(stop),
    control: (action, input) => serialize(async () => {
      if (!available() || !manager) {
        if (action === 'status') return { enabled: false, listening: false, interfaces: [], devices: [],
          error: available() ? 'LAN_UNAVAILABLE' : 'HOST_DISABLED' };
        throw new Error('LAN service unavailable.');
      }
      return manager.control(action, input);
    }),
    close() {
      closed = true;
      return serialize(stop);
    }
  };
}
