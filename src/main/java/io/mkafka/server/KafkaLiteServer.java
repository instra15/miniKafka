package io.mkafka.server;

import io.mkafka.store.LogStore;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;

public class KafkaLiteServer {
    private final int port;
    private final LogStore logFile;
    private ServerSocket serverSocket;
    private volatile boolean running=true;

    public KafkaLiteServer(int port, LogStore store)
    {
        this.port=port;
        this.logFile=store;
    }

    public static void main(String[] args) {
        LogStore logStore=new LogStore(Path.of(args[0]));
        int port=Integer.parseInt(args[1]);
        KafkaLiteServer server=new KafkaLiteServer(port,logStore);
        server.start();
    }



    public void start()
    {
        try {
            serverSocket=new ServerSocket(port);
        } catch (IOException e) {
            e.printStackTrace();
        }

        if (serverSocket==null)
        {
            System.out.println("Server fail to start");
            return;
        }
        System.out.println("Server started on port "+port);

        while (running)
        {
            try {
                Socket clientSocket=serverSocket.accept();
                System.out.println("client connected: "+clientSocket.getInetAddress().getHostAddress());
                new Thread(new ConnectionHandler(clientSocket,logFile)).start();

            } catch (IOException e) {
                e.printStackTrace();
            }

        }
    }

    public void close()
    {
        try {
            serverSocket.close();
        } catch (IOException e) {
            e.printStackTrace();
        }
        logFile.close();
        System.out.println("Server closed");
    }

}
