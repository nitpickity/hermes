import java.io.*;
import java.net.*;
import java.util.Arrays;

// Run both wire protocols through Load's scheduler, validator and sample collector.
class Hermes implements Load.Writer {
    final Socket socket = connect(7700);
    final DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 65536));
    final InputStream ack = socket.getInputStream();
    final long expiry = System.currentTimeMillis()/1000 + 3600;
    int pending;

    static Socket connect(int port) throws IOException {
        Socket s = new Socket();
        s.setReceiveBufferSize(1048576);
        s.connect(new InetSocketAddress("127.0.0.1", port), 5000);
        s.setTcpNoDelay(true);
        s.setSoTimeout(120000);
        return s;
    }

    Hermes() throws IOException {}

    public void put(long key, byte[] value) throws IOException {
        out.writeByte(1);
        out.writeLong(0);
        out.writeLong(expiry);
        out.writeInt(8);
        out.writeInt(value.length);
        out.writeLong(Long.reverseBytes(key));
        out.write(value);
        pending++;
        if (Load.live) out.flush();
        if (pending == 16384) flush();
    }

    public void flush() throws IOException {
        out.flush();
        byte[] replies = ack.readNBytes(pending);
        if (replies.length != pending || !Arrays.equals(replies, new byte[pending]))
            throw new IOException("rejected or missing ack");
        pending = 0;
    }

    public void close() throws IOException { socket.close(); }

    static void read(Load.Reader reader) throws IOException {
        try (var s = connect(7701)) {
            var in = new DataInputStream(new BufferedInputStream(s.getInputStream(), 65536));
            byte[] value = new byte[Load.SIZE];
            boolean ready = false;
            while (!reader.done()) {
                int tag = in.readUnsignedByte();
                long seq = in.readLong();
                in.readLong();
                int k = in.readInt(), v = in.readInt();
                if (tag == 3 && !ready && seq == Load.KEYS && k == 0 && v == 0) {
                    reader.ready();
                    ready = true;
                    continue;
                }
                if (tag != 1 || k != 8 || v != value.length || (!ready && seq > Load.KEYS))
                    throw new IOException("bad frame");
                long key = Long.reverseBytes(in.readLong());
                in.readFully(value);
                reader.accept(seq-1, key, value);
            }
        }
    }
}
