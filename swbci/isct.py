"""isct.py: a small iSCSI initiator in user space, the sister of nvt.py: login, read, write, SYNCHRONIZE CACHE, task management, several commands in flight. No kernel state to clean up when a target dies."""
import socket, struct
from nvt import Gone


class Session:
    def __init__(self, addr, iqn, timeout=40, seg=262144, me='iqn.2026-01.io.example:host'):
        self.buf, self.itt, self.r2t, self.data = b'', 0, {}, {}
        try: self.s = socket.create_connection(addr, timeout=timeout)
        except OSError as e: raise Gone(str(e))
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.cmdsn, self.statsn = 1, 0
        kv = {'InitiatorName': me, 'SessionType': 'Normal', 'TargetName': iqn, 'AuthMethod': 'None', 'HeaderDigest': 'None', 'DataDigest': 'None', 'InitialR2T': 'No', 'ImmediateData': 'Yes', 'MaxRecvDataSegmentLength': seg,
              'FirstBurstLength': 262144, 'MaxBurstLength': 16776192, 'MaxOutstandingR2T': 1, 'MaxConnections': 1, 'ErrorRecoveryLevel': 0, 'DefaultTime2Wait': 2, 'DefaultTime2Retain': 0}
        t = b''.join(b'%s=%s\0' % (k.encode(), str(v).encode()) for k, v in kv.items())
        # one round: operational stage, transit to full feature
        self.send(struct.pack('>BBBBI6sHIHHII16x', 0x43, 0x87, 0, 0, len(t), bytes([0, 2, 0x3d, 0, 0, 1]), 0, 0, 0, 0, self.cmdsn, 0), t)
        h, d = self.pdu()
        if h[0] & 0x3f != 0x23 or h[36] or h[1] & 0x83 != 0x83: raise Gone('login: opcode %#x flags %#x status %#x/%#x' % (h[0], h[1], h[36], h[37]))
        self.keys = dict(x.split('=', 1) for x in d.rstrip(b'\0').decode().split('\0') if '=' in x)
        self.first, self.maxburst = int(self.keys.get('FirstBurstLength', 65536)), int(self.keys.get('MaxBurstLength', 262144)); self.tseg = int(self.keys.get('MaxRecvDataSegmentLength', 8192))
        self.imm = self.keys.get('ImmediateData', 'Yes') == 'Yes'; self.maxcmdsn = struct.unpack_from('>I', h, 32)[0]
        self.done(self.cmd(bytes([0, 0, 0, 0, 0, 0]))); self.done(self.cmd(bytes([0, 0, 0, 0, 0, 0])))  # a unit attention goes first, if there is one
        st, d = self.done(self.cmd(bytes([0x9e, 0x10] + [0] * 11 + [32, 0, 0]), rlen=32)); self.blocks, self.bs = struct.unpack_from('>QI', d); self.blocks += 1

    def send(self, bhs, data=b''):
        try: self.s.sendall(bhs + data + b'\0' * (-len(data) % 4))
        except OSError as e: raise Gone('send: %s' % e)

    def recv(self, n):
        while len(self.buf) < n:
            try: b = self.s.recv(max(262144, n - len(self.buf)))
            except OSError as e: raise Gone('recv: %s' % (e or type(e).__name__))
            if not b: raise Gone('closed by the target')
            self.buf += b
        r, self.buf = self.buf[:n], self.buf[n:]
        return r

    def pdu(self):
        h = self.recv(48); n = int.from_bytes(h[5:8], 'big'); self.recv(4 * h[4]); d = self.recv(n + -n % 4)[:n]
        return h, d

    def cmd(self, cdb, data=None, rlen=0):
        """sends a command, returns its tag; what does not fit into the first burst goes out when the target asks for it"""
        self.itt = (self.itt + 1) & 0x7fffffff; t = self.itt; n = len(data) if data is not None else rlen; first = b''
        if data is not None: first = data[:min(self.first, self.tseg)] if self.imm else b''; self.r2t[t] = data
        self.send(struct.pack('>BBHB3sQIIII', 0x01, 0x80 | (0x20 if data is not None else 0x40 if rlen else 0) | 1, 0, 0, len(first).to_bytes(3, 'big'), 0, t, n, self.cmdsn, self.statsn + 1) + cdb.ljust(16, b'\0'), first)
        self.cmdsn = (self.cmdsn + 1) & 0xffffffff
        if rlen: self.data[t] = bytearray(rlen)
        return t

    def write(self, lba, data, fua=False): return self.cmd(struct.pack('>BBQIBB', 0x8a, 8 if fua else 0, lba, len(data) // self.bs, 0, 0), data)
    def read(self, lba, n): return self.cmd(struct.pack('>BBQIBB', 0x88, 0, lba, n, 0, 0), rlen=n * self.bs)
    def sync(self): return self.cmd(struct.pack('>BBQIBB', 0x91, 0, 0, 0, 0, 0))
    def ping(self):
        self.itt = (self.itt + 1) & 0x7fffffff
        self.send(struct.pack('>BBHB3sQIIII16x', 0x40, 0x80, 0, 0, b'\0\0\4', 0, self.itt, 0xffffffff, self.cmdsn, self.statsn + 1), b'ping'); return self.itt
    def task(self, function, ref=0xffffffff):
        self.itt = (self.itt + 1) & 0x7fffffff
        self.send(struct.pack('>BBHB3sQIIIIII8x', 0x42, 0x80 | function, 0, 0, b'\0\0\0', 0, self.itt, ref, self.cmdsn, self.statsn + 1, 0, 0)); return self.itt

    def one(self):
        """the next answer: (tag, status or response, data); an R2T on the way is served"""
        while True:
            h, d = self.pdu(); op, t = h[0] & 0x3f, struct.unpack_from('>I', h, 16)[0]
            if op == 0x31:
                ttt, off, n = struct.unpack_from('>I', h, 20)[0], *struct.unpack_from('>II', h, 40); w = self.r2t[t][off:off + n]
                for sn, i in enumerate(range(0, n, self.tseg)):
                    p = w[i:i + self.tseg]; last = i + self.tseg >= n
                    self.send(struct.pack('>BBHB3sQIIIIIIII', 0x05, 0x80 if last else 0, 0, 0, len(p).to_bytes(3, 'big'), 0, t, ttt, 0, self.statsn + 1, 0, sn, off + i, 0), p)
                continue
            if op == 0x25:
                off = struct.unpack_from('>I', h, 40)[0]; self.data[t][off:off + len(d)] = d
                if not h[1] & 1: continue
                self.sn(h); return t, h[3], bytes(self.data.pop(t))
            if op == 0x21: self.sn(h); self.r2t.pop(t, None); r = self.data.pop(t, None); return t, h[3], (d if h[3] else bytes(r) if r is not None else b'')
            if op == 0x22: self.sn(h); return t, h[2], b''
            if op == 0x20:
                if t == 0xffffffff: continue
                self.sn(h); return t, 0, d
            raise Gone('opcode %#x' % op)

    def sn(self, h):
        n = struct.unpack_from('>I', h, 24)[0]
        if self.statsn and n != (self.statsn + 1) & 0xffffffff: raise Gone('StatSN %d after %d' % (n, self.statsn))
        self.statsn = n; self.maxcmdsn = struct.unpack_from('>I', h, 32)[0]

    def done(self, tag):
        t, st, d = self.one()
        if t != tag: raise Gone('answer for tag %d, waited for %d' % (t, tag))
        return st, d

    def close(self): self.s.close()
