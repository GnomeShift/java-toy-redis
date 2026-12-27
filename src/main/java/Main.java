import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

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
                String[] masterArgs = args[i + 1].split(" ");
                ConnectThread.masterHost = masterArgs[0];
                ConnectThread.masterPort = Integer.parseInt(masterArgs[1]);
            }
        }

        try {
            serverSocket = new ServerSocket(port);
            // Since the tester restarts your program quite often, setting SO_REUSEADDR
            // ensures that we don't run into 'Address already in use' errors
            serverSocket.setReuseAddress(true);

            Socket masterSocket;

            if (ConnectThread.isReplica) {
                try {
                    masterSocket = new Socket(ConnectThread.masterHost, ConnectThread.masterPort);
                    masterSocket.getOutputStream().write("*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.UTF_8));
                    RespParser respParser = new RespParser(masterSocket.getInputStream());
                    respParser.readLine();
                    masterSocket.getOutputStream().write(("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$" + Integer.toString(port).length()
                            + "\r\n" + port + "\r\n").getBytes(StandardCharsets.UTF_8));
                    respParser.readLine();
                    masterSocket.getOutputStream().write("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n".getBytes(StandardCharsets.UTF_8));
                    respParser.readLine();
                    masterSocket.getOutputStream().write("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n".getBytes(StandardCharsets.UTF_8));
                }
                catch (IOException e) {
                    System.out.println("Failed to connect to master: " + e.getMessage());
                }
            }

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
