import java.io.*;
import java.net.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.CompletableFuture;

public class Client {

    private static final String FILE_TRANSFER_PREFIX = "FILE_TRANSFER:";

    public static void main(String[] args) {

        try (BufferedReader console = new BufferedReader(new InputStreamReader(System.in));
             Socket socket = new Socket("localhost", 5000);
             DataInputStream in = new DataInputStream(socket.getInputStream());
             DataOutputStream out = new DataOutputStream(socket.getOutputStream())) {

            System.out.print("Enter username: ");
            String username = console.readLine();

            System.out.println("Connected to server.");

            // Send username
            writeString(out, "USERNAME:" + username);

            // Thread to receive messages
            Thread receiver = new Thread(() -> {
                try {
                    while (!socket.isClosed()) {
                        String msg = readString(in);

                        if (msg.startsWith(FILE_TRANSFER_PREFIX)) {
                            handleIncomingFile(msg, in);
                        } else {
                            System.out.println(msg);
                        }
                    }
                } catch (Exception e) {
                    System.out.println("Disconnected from server.");
                }
            });

            receiver.start();

            // Sender loop
            while (true) {
                String msg = console.readLine();

                if (msg == null) break;

                if (msg.startsWith("/sendfile ")) {
                    String filename = msg.substring(10).trim();
                    sendFile(filename, username, out);
                } else {
                    writeString(out, msg);
                }
            }

        } catch (Exception e) {
            System.out.println("Client closed.");
        }
    }

    private static void sendFile(String filename, String user, DataOutputStream out) {
        CompletableFuture.runAsync(() -> {
            try {
                byte[] data = Files.readAllBytes(Paths.get(filename));

                System.out.println("Sending file: " + filename);

                writeString(out, FILE_TRANSFER_PREFIX + filename + ":" + data.length + ":" + user);
                out.write(data);
                out.flush();

            } catch (Exception e) {
                System.out.println("Error sending file.");
            }
        });
    }

    private static void handleIncomingFile(String header, DataInputStream in) throws Exception {
        String[] parts = header.substring(FILE_TRANSFER_PREFIX.length()).split(":", 3);
        String filename = parts[0];
        int fileSize = Integer.parseInt(parts[1]);
        String user = parts[2];

        System.out.println("Receiving file from " + user + ": " + filename);

        byte[] data = new byte[fileSize];
        in.readFully(data);

        Files.write(Paths.get("received_" + filename), data);

        System.out.println("File saved as: received_" + filename);
    }

    private static void writeString(DataOutputStream out, String str) throws IOException {
        byte[] data = str.getBytes("UTF-8");
        out.writeInt(data.length);
        out.write(data);
        out.flush();
    }

    private static String readString(DataInputStream in) throws Exception {
        int len = in.readInt();
        byte[] data = new byte[len];
        in.readFully(data);
        return new String(data, "UTF-8");
    }
}
