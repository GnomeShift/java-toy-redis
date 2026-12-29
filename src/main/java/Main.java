import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public class Main {
    public static void sendCmd(Socket socket, String... cmd) throws IOException {
        StringBuilder sb = new StringBuilder("*" + cmd.length + "\r\n");

        for (String arg : cmd) {
            sb.append("$").append(arg.getBytes(StandardCharsets.UTF_8).length).append("\r\n");
            sb.append(arg).append("\r\n");
        }

        socket.getOutputStream().write(sb.toString().getBytes(StandardCharsets.UTF_8));
    }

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
            if (args[i].equals("--dir") && i + 1 < args.length) {
                ConnectThread.dir = args[1 + i];
            }
            if (args[i].equals("--dbfilename") && i + 1 < args.length) {
                ConnectThread.dbFileName = args[1 + i];
            }
            if (args[i].equals("--appendonly") && i + 1 < args.length) {
                ConnectThread.appendOnly = args[1 + i];
            }
            if (args[i].equals("--appenddirname") && i + 1 < args.length) {
                ConnectThread.appendDirName = args[1 + i];
            }
            if (args[i].equals("--appendfilename") && i + 1 < args.length) {
                ConnectThread.appendFileName = args[1 + i];
            }
            if (args[i].equals("--appendfsync") && i + 1 < args.length) {
                ConnectThread.appendFsync = args[1 + i];
            }
        }

        try {
            RdbLoader.load(ConnectThread.dir, ConnectThread.dbFileName, ConnectThread.storage);

            if (ConnectThread.appendOnly.equalsIgnoreCase("yes")) {
                try {
                    Path aofDir = Path.of(ConnectThread.dir, ConnectThread.appendDirName);
                    Files.createDirectories(aofDir);

                    Path aofFile = aofDir.resolve(ConnectThread.appendFileName + ".1.incr.aof");

                    if (!Files.exists(aofFile)) {
                        Files.createFile(aofFile);
                    }

                    Path manifestFile = aofDir.resolve(ConnectThread.appendFileName + ".manifest");
                    if (!Files.exists(manifestFile)) {
                        Files.writeString(manifestFile, "file " + ConnectThread.appendFileName + ".1.incr.aof seq 1 type i\n");
                    }

                    String aofFileName = ConnectThread.appendFileName + ".1.incr.aof";

                    for (String line : Files.readAllLines(manifestFile)) {
                        String[] words = line.split(" ");

                        for (int i = 0; i + 1 < words.length; i++) {
                            if (words[i].equals("type") && words[i + 1].equals("i")) {
                                aofFileName = words[1];
                            }
                        }
                    }

                    ConnectThread.aofFilePath = aofDir.resolve(aofFileName).toString();

                    if (ConnectThread.appendOnly.equalsIgnoreCase("yes") && ConnectThread.aofFilePath != null) {
                        ConnectThread.replayingAof = true;

                        try {
                            ConnectThread proc = new ConnectThread(new Socket());

                            try (InputStream in = Files.newInputStream(Path.of(ConnectThread.aofFilePath))) {
                                proc.processMasterCmd(new RespParser(in));
                            }
                        }
                        catch (IOException e) {
                            System.out.println("Failed to replay AOF: " + e.getMessage());
                        }
                        finally {
                            ConnectThread.replayingAof = false;
                        }
                    }
                }
                catch (IOException e) {
                    System.out.println("Failed to create append-only directory: " + e.getMessage());
                }
            }

            serverSocket = new ServerSocket(port);
            // Since the tester restarts your program quite often, setting SO_REUSEADDR
            // ensures that we don't run into 'Address already in use' errors
            serverSocket.setReuseAddress(true);

            Socket masterSocket;

            if (ConnectThread.isReplica) {
                try {
                    masterSocket = new Socket(ConnectThread.masterHost, ConnectThread.masterPort);
                    InputStream masterInput = masterSocket.getInputStream();
                    RespParser respParser = new RespParser(masterInput);
                    sendCmd(masterSocket, "PING");
                    respParser.readLine();
                    sendCmd(masterSocket, "REPLCONF", "listening-port", Integer.toString(port));
                    respParser.readLine();
                    sendCmd(masterSocket, "REPLCONF", "capa", "psync2");
                    respParser.readLine();
                    sendCmd(masterSocket, "PSYNC", "?", "-1");
                    respParser.readLine();

                    String rdbHeader = respParser.readLine();
                    int rdbLength = Integer.parseInt(rdbHeader.substring(1));
                    byte[] rdbBytes = new byte[rdbLength];
                    int offset = 0;

                    while (offset < rdbLength) {
                        int n = masterInput.read(rdbBytes, offset, rdbLength - offset);

                        if (n == -1) {
                            break;
                        }

                        offset += n;
                    }

                    ConnectThread replicaProcessor = new ConnectThread(masterSocket);
                    Thread replicaThread = new Thread(() -> {
                        try {
                            replicaProcessor.processMasterCmd(respParser);
                        }
                        catch (IOException e) {
                            System.out.println("Master connection closed: " + e.getMessage());
                        }
                    });
                    replicaThread.start();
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
