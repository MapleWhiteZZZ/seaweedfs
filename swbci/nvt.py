"""nvt.py: a small NVMe/TCP host in user space: connect, read, write, flush, several commands in flight. No kernel state to clean up when a target dies."""
import socket, struct, uuid


class Err(Exception):
    """A command that the target answered with an error status."""

    def __init__(self, status, what=''):
        self.status = status  # SCT<<8 | SC, without DNR
        self.dnr = False
        super().__init__('%s status %#x' % (what, status))


class Gone(Exception):
    """The connection is gone: what was in flight has an unknown outcome."""


class Queue:
    def __init__(self, addr, nqn, qid, cntlid=0xffff, hostnqn='nqn.2014-08.org.nvmexpress:uuid:11111111-2222-3333-4444-555555555555', timeout=40, qsize=64):
        self.qid = qid
        self.cid = 0
        self.buf = b''
        try:
            self.s = socket.create_connection(addr, timeout=timeout)
        except OSError as e:
            raise Gone(str(e))
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.send(struct.pack('<BBBBIHBBI', 0, 0, 128, 0, 128, 0, 0, 0, 0) + b'\0' * 112)
        h = self.recv(128)
        if h[0] != 1:
            raise Gone('no ICResp')
        self.maxh2c = struct.unpack_from('<I', h, 12)[0]
        d = bytearray(1024)
        d[0:16] = uuid.UUID('11111111-2222-3333-4444-555555555555').bytes
        struct.pack_into('<H', d, 16, cntlid)
        d[256:256 + len(nqn)] = nqn.encode()
        d[512:512 + len(hostnqn)] = hostnqn.encode()
        sqe = bytearray(64)
        sqe[0], sqe[1], sqe[4] = 0x7f, 0x40, 1
        struct.pack_into('<HHH', sqe, 40, 0, qid, (32 if qid == 0 else qsize) - 1)
        struct.pack_into('<I', sqe, 48, 0)
        self.cntlid = self.one(sqe, bytes(d))[0] & 0xffff

    def send(self, b):
        try:
            self.s.sendall(b)
        except OSError as e:
            raise Gone('send: %s' % e)

    def recv(self, n):
        while len(self.buf) < n:
            try:
                b = self.s.recv(max(65536, n - len(self.buf)))
            except OSError as e:
                raise Gone('recv: %s' % (e or type(e).__name__))
            if not b:
                raise Gone('closed by the target')
            self.buf += b
        r, self.buf = self.buf[:n], self.buf[n:]
        return r

    def submit(self, sqe, data=None, rlen=0, inline=True):
        self.cid = (self.cid + 1) & 0x7fff
        struct.pack_into('<H', sqe, 2, self.cid)
        if data is not None and inline:
            struct.pack_into('<QI3xB', sqe, 24, 0, len(data), 0x01)
            self.send(struct.pack('<BBBBI', 4, 0, 72, 72, 72 + len(data)) + bytes(sqe) + data)
        else:
            struct.pack_into('<QI3xB', sqe, 24, 0, len(data) if data is not None else rlen, 0x5a)
            self.send(struct.pack('<BBBBI', 4, 0, 72, 0, 72) + bytes(sqe))
        return self.cid

    def reap(self, want, out=None):
        """Reads until every command in want ({cid: data to send on an R2T or None}) is answered: {cid: (dw0, status, data)}."""
        out = {} if out is None else out
        got = {}
        while any(c not in out for c in want):
            h = self.recv(8)
            typ, flags, hlen, pdo, plen = struct.unpack('<BBBBI', h)
            body = self.recv(plen - 8)
            if typ == 5:
                dw0, dw1, sqhd, sqid, cid, st = struct.unpack_from('<IIHHHH', body, 0)
                out[cid] = (dw0, st >> 1, got.pop(cid, b''))
            elif typ == 7:
                cid, ttag, datao, datal = struct.unpack_from('<HHII', body, 0)
                got[cid] = got.get(cid, b'') + body[pdo - 8:pdo - 8 + datal]
            elif typ == 9:
                cid, ttag, off, ln = struct.unpack_from('<HHII', body, 0)
                data = want[cid]
                while ln:
                    n = min(ln, self.maxh2c)
                    self.send(struct.pack('<BBBBIHHIII', 6, 4 if n == ln else 0, 24, 24, 24 + n, cid, ttag, off, n, 0) + data[off:off + n])
                    off += n
                    ln -= n
            else:
                raise Gone('PDU type %#x' % typ)
        return out

    def one(self, sqe, data=None, rlen=0, what='', inline=True):
        cid = self.submit(sqe, data, rlen, inline)
        dw0, st, d = self.reap({cid: data})[cid]
        if st & 0x7ff:
            e = Err(st & 0x7ff, what)
            e.dnr = bool(st & 0x4000)
            raise e
        return dw0, d

    # -- NVM commands -----------------------------------------------------------
    @staticmethod
    def sqe(op, lba=0, n=0, nsid=1, fua=False):
        q = bytearray(64)
        q[0], q[1] = op, 0x40
        struct.pack_into('<I', q, 4, nsid)
        if n:
            struct.pack_into('<QI', q, 40, lba, (n - 1) | (1 << 30 if fua else 0))
        return q

    def write(self, lba, data, bs=4096, fua=False, inline=True):
        self.one(self.sqe(1, lba, len(data) // bs, fua=fua), data, what='write', inline=inline)

    def read(self, lba, n, bs=4096):
        d = self.one(self.sqe(2, lba, n), None, n * bs, 'read')[1]
        if len(d) != n * bs:
            raise Err(0xfff, 'read returned %d of %d bytes' % (len(d), n * bs))
        return d

    def flush(self):
        self.one(self.sqe(0), what='flush')

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


class Host:
    """One association: the admin queue and n I/O queues."""

    def __init__(self, addr, nqn, queues=1, timeout=40):
        self.admin = Queue(addr, nqn, 0, timeout=timeout)
        self.prop_set(0x14, 0x460001)
        self.q = [Queue(addr, nqn, i + 1, self.admin.cntlid, timeout=timeout) for i in range(queues)]

    def prop_set(self, off, val):
        q = bytearray(64)
        q[0], q[1], q[4] = 0x7f, 0x40, 0
        struct.pack_into('<BxxxIQ', q, 40, 0, off, val)
        self.admin.one(q, what='property set')

    def identify(self, cns, nsid=0):
        q = bytearray(64)
        q[0], q[1] = 6, 0x40
        struct.pack_into('<I', q, 4, nsid)
        struct.pack_into('<I', q, 40, cns)
        return self.admin.one(q, None, 4096, 'identify')[1]

    def close(self):
        for q in self.q + [self.admin]:
            q.close()
