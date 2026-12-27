import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;

public class Main {
    public static void main(String[] args) {
        ServerSocket serverSocket;
        Socket clientSocket;
        int port = 6379;

        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--port") && i + 1 < args.length) {
                port = Integer.parseInt(args[1 + i]);
            }
            if (args[i].equals("--replicaof") && i + 1 < args.length) {
                ConnectThread.isReplica = true;
            }
        }

        try {
            serverSocket = new ServerSocket(port);
            // Since the tester restarts your program quite often, setting SO_REUSEADDR
            // ensures that we don't run into 'Address already in use' errors
            serverSocket.setReuseAddress(true);

            while (true) {
                // Wait for connection from client.
                // The returned socket is the client's TCP connection
                clientSocket = serverSocket.accept();
                new ConnectThread(clientSocket).start();
            }
        }
        catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        }
    }
}
