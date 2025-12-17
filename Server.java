import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

public class Server {

    private static final int PORT = 5000;
    private static final String FILE_TRANSFER_PREFIX = "FILE_TRANSFER:";

    // Thread-safe list of clients
    private static final List<ClientHandler> clients = Collections.synchronizedList(new ArrayList<>());

    public static void main(String[] args) {
        System.out.println("Starting server on port " + PORT);
        ExecutorService acceptPool = Executors.newSingleThreadExecutor();
        ExecutorService clientPool = Executors.newCachedThreadPool();

        try (ServerSocket serverSocket = new ServerSocket(PORT)) {

            // Thread to type messages from server console and broadcast them
            Thread serverConsole = new Thread(() -> {
                try (Scanner scanner = new Scanner(System.in)) {
                    while (true) {
                        if (!scanner.hasNextLine()) break;
                        String line = scanner.nextLine();
                        broadcast("SERVER: " + line, null);
                    }
                } catch (Exception e) {
                    // ignore on shutdown
                }
            }, "ServerConsole");
            serverConsole.setDaemon(true);
            serverConsole.start();

            // Accept loop (runs indefinitely)
            while (true) {
                Socket socket = serverSocket.accept();
                ClientHandler handler = new ClientHandler(socket);
                clients.add(handler);
                clientPool.submit(handler);
            }

        } catch (IOException e) {
            System.out.println("Server socket closed or error: " + e.getMessage());
        } finally {
            acceptPool.shutdownNow();
            clientPool.shutdownNow();
            // close all clients
            synchronized (clients) {
                for (ClientHandler c : clients) c.close();
                clients.clear();
            }
            System.out.println("Server stopped.");
        }
    }

    // Broadcasts a text message to all clients except the sender (if sender != null)
    private static void broadcast(String msg, ClientHandler sender) {
        synchronized (clients) {
            for (ClientHandler c : clients) {
                if (c != sender && c.isAlive()) {
                    c.sendText(msg);
                }
            }
        }
    }

    // Broadcasts a file to all clients except the sender
    private static void broadcastFile(String filename, byte[] buffer, long size, String fromUser, ClientHandler sender) {
        synchronized (clients) {
            for (ClientHandler c : clients) {
                if (c != sender && c.isAlive()) {
                    c.sendFile(filename, buffer, size, fromUser);
                }
            }
        }
    }

    // --- ClientHandler inner class ---
    private static class ClientHandler implements Runnable {
        private final Socket socket;
        private final DataInputStream in;
        private final DataOutputStream out;
        private String username = "UNKNOWN";
        private volatile boolean alive = true;
        private final Object outLock = new Object();

        ClientHandler(Socket socket) throws IOException {
            this.socket = socket;
            this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
        }

        boolean isAlive() {
            return alive && !socket.isClosed();
        }

        @Override
        public void run() {
            try {
                // First message must be the username (protocol: "USERNAME:theName")
                String initial = readString(in);
                if (initial != null && initial.startsWith("USERNAME:")) {
                    username = initial.substring("USERNAME:".length()).trim();
                }
                System.out.println(username + " connected from " + socket.getRemoteSocketAddress());

                // Listen for messages
                while (isAlive()) {
                    String msg = readString(in); // blocks until a framed string arrives
                    if (msg == null) break; // client closed

                    if (msg.startsWith(FILE_TRANSFER_PREFIX)) {
                        // header: FILE_TRANSFER:filename:size:fromUser
                        String[] parts = msg.substring(FILE_TRANSFER_PREFIX.length()).split(":", 3);
                        if (parts.length < 3) {
                            System.out.println("Bad file header from " + username);
                            continue;
                        }
                        String filename = parts[0];
                        long size = Long.parseLong(parts[1]);
                        String fromUser = parts[2];

                        // Read exactly 'size' bytes from this client's stream (in chunks)
                        byte[] fileBytes = readBytesExact(in, size);
                        if (fileBytes == null) {
                            System.out.println("Failed to read file bytes from " + username);
                            break;
                        }
                        System.out.println("Received file from " + fromUser + ": " + filename + " (" + size + " bytes)");
                        // broadcast file to other clients
                        broadcastFile(filename, fileBytes, size, fromUser, this);

                    } else {
                        // regular text message; broadcast it
                        String full = "[" + username + "] " + msg;
                        System.out.println(full);
                        broadcast(full, this);
                    }
                }
            } catch (EOFException eof) {
                // client disconnected
            } catch (IOException e) {
                System.out.println("IO error with client " + username + ": " + e.getMessage());
            } finally {
                alive = false;
                close();
                synchronized (clients) { clients.remove(this); }
                System.out.println(username + " disconnected.");
            }
        }

        // Send a length-prefixed text string (thread-safe)
        void sendText(String text) {
            synchronized (outLock) {
                try {
                    writeString(out, text);
                    out.flush();
                } catch (IOException e) {
                    // If send fails, mark not alive
                    alive = false;
                }
            }
        }

        // Send a file: first send header string, then raw bytes
        void sendFile(String filename, byte[] buffer, long size, String fromUser) {
            synchronized (outLock) {
                try {
                    String header = FILE_TRANSFER_PREFIX + filename + ":" + size + ":" + fromUser;
                    writeString(out, header);
                    // write bytes in one go (buffer may be large but fits in memory)
                    out.write(buffer);
                    out.flush();
                } catch (IOException e) {
                    alive = false;
                }
            }
        }

        void close() {
            try { in.close(); } catch (Exception ignored) {}
            try { out.close(); } catch (Exception ignored) {}
            try { socket.close(); } catch (Exception ignored) {}
        }

        // Helper to read exact bytes into array
        private static byte[] readBytesExact(InputStream in, long size) throws IOException {
            if (size < 0 || size > Integer.MAX_VALUE) {
                throw new IOException("Unsupported file size: " + size);
            }
            int total = (int) size;
            byte[] data = new byte[total];
            int read = 0;
            while (read < total) {
                int r = in.read(data, read, total - read);
                if (r < 0) return null; // stream closed unexpectedly
                read += r;
            }
            return data;
        }
    }

    // --- Protocol helpers (length-prefixed UTF-8 strings) ---
    private static void writeString(DataOutputStream out, String s) throws IOException {
        byte[] bytes = s.getBytes("UTF-8");
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        int len;
        try {
            len = in.readInt();
        } catch (EOFException e) {
            return null;
        }
        byte[] bytes = new byte[len];
        in.readFully(bytes);
        return new String(bytes, "UTF-8");
    }
}
