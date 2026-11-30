import { connect } from 'cloudflare:sockets';

const userID = '0fcbbba4-427f-4674-a533-68afec82a483';
const proxyIPs = ['cdn-all.xn--b6gac.eu.org', 'cdn.xn--b6gac.eu.org'];

export default {
  async fetch(request) {
    if (request.headers.get('Upgrade') !== 'websocket') {
      return new Response('OK', { status: 200 });
    }
    const [client, ws] = Object.values(new WebSocketPair());
    ws.accept();
    let remote = null;
    const early = request.headers.get('sec-websocket-protocol') || '';
    const stream = new ReadableStream({
      start(c) {
        ws.addEventListener('message', e => c.enqueue(e.data));
        ws.addEventListener('close', () => { try { c.close(); } catch {} });
        if (early) {
          try {
            const b = atob(early.replace(/-/g, '+').replace(/_/g, '/'));
            c.enqueue(Uint8Array.from(b, ch => ch.charCodeAt(0)).buffer);
          } catch {}
        }
      }
    });

    stream.pipeTo(new WritableStream({
      async write(chunk) {
        const buf = chunk instanceof ArrayBuffer ? chunk : await chunk.arrayBuffer();
        if (remote) {
          const w = remote.writable.getWriter();
          await w.write(buf);
          w.releaseLock();
          return;
        }
        const v = new DataView(buf);
        const u = Array.from(new Uint8Array(buf, 1, 16)).map(b => b.toString(16).padStart(2, '0')).join('');
        const parsedUUID = `${u.slice(0,8)}-${u.slice(8,12)}-${u.slice(12,16)}-${u.slice(16,20)}-${u.slice(20)}`;
        if (parsedUUID !== userID) throw new Error('Invalid UUID');

        const optLen = v.getUint8(17);
        const port = v.getUint16(19 + optLen);
        const atyp = v.getUint8(21 + optLen);
        let host = '', idx = 22 + optLen;
        if (atyp === 1) {
          host = Array.from(new Uint8Array(buf, idx, 4)).join('.');
          idx += 4;
        } else if (atyp === 2) {
          const len = v.getUint8(idx);
          host = new TextDecoder().decode(new Uint8Array(buf, idx + 1, len));
          idx += 1 + len;
        } else if (atyp === 3) {
          host = Array.from({ length: 8 }, (_, i) => v.getUint16(idx + i * 2).toString(16)).join(':');
          idx += 16;
        }

        const payload = buf.slice(idx);
        const connectTarget = async (targetHost) => {
          const sock = connect({ hostname: targetHost, port });
          remote = sock;
          const w = sock.writable.getWriter();
          await w.write(payload);
          w.releaseLock();
          return sock;
        };

        const pipeBack = async (sock, canRetry) => {
          let first = true, gotData = false;
          await sock.readable.pipeTo(new WritableStream({
            write(data) {
              gotData = true;
              if (ws.readyState !== 1) return;
              if (first) {
                first = false;
                const out = new Uint8Array(2 + data.byteLength);
                out.set(Uint8Array.of(0, 0), 0);
                out.set(new Uint8Array(data), 2);
                ws.send(out);
              } else {
                ws.send(data);
              }
            }
          })).catch(() => {});
          if (!gotData && canRetry) {
            const fallback = proxyIPs[Math.floor(Math.random() * proxyIPs.length)];
            const retrySock = await connectTarget(fallback);
            await pipeBack(retrySock, false);
          }
        };

        const sock = await connectTarget(host);
        pipeBack(sock, true);
      }
    })).catch(() => { try { ws.close(); } catch {} });

    return new Response(null, { status: 101, webSocket: client });
  }
};
